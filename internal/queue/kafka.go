package queue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/bruce/go-seckill/internal/model"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// KafkaConfig 留空 Group 表示只生产不消费。
type KafkaConfig struct {
	Brokers           []string
	Topic             string
	Group             string
	Partitions        int32
	ReplicationFactor int16
	// CommitInterval 位点提交的最小间隔。不能每条 ack 都同步提交一次，
	// 那是一次网络往返换一条消息，吞吐会被打死。
	CommitInterval time.Duration
	// PollWait 单次拉取的最长阻塞时间。要短，这样 worker 的循环能按时去做 Claim。
	PollWait time.Duration
	// MaxAttempts 一条消息最多投给业务几次（含第一次），超了就转死信并 ack 掉，
	// 让分区水位能继续推进。<=0 表示不限次数（分区会被毒消息永久卡住）。
	MaxAttempts int
	// DeadLetterTopic 死信 topic，默认 <Topic>.dlq。
	DeadLetterTopic string
}

func (c *KafkaConfig) withDefaults() {
	if c.Topic == "" {
		c.Topic = "sk.order"
	}
	if c.Partitions < 1 {
		c.Partitions = 12
	}
	if c.ReplicationFactor < 1 {
		c.ReplicationFactor = 1
	}
	if c.CommitInterval <= 0 {
		c.CommitInterval = 200 * time.Millisecond
	}
	if c.PollWait <= 0 {
		c.PollWait = 500 * time.Millisecond
	}
	if c.MaxAttempts == 0 {
		c.MaxAttempts = 5
	}
	if c.DeadLetterTopic == "" {
		c.DeadLetterTopic = c.Topic + ".dlq"
	}
}

// KafkaQueue 用 franz-go 实现 Producer / Consumer。
//
// 和 Redis Stream 实现的语义差异，都在这里被抹平：
//   - Kafka 没有单条 ack，只有分区水位提交 -> 由 offsetTracker 翻译（见 offset_tracker.go）；
//   - Kafka 没有 PEL，重投靠 seek 回水位 -> Claim 登记待 seek，由下一次 Consume 执行；
//   - 位点提交是异步批量的，所以 Ack 返回不等于已提交。崩溃时消息会重投，
//     落库本身是幂等的（orders 表唯一索引），所以这是 at-least-once + 幂等消费。
type KafkaQueue struct {
	cl      *kgo.Client
	cfg     KafkaConfig
	tracker *offsetTracker
	log     *slog.Logger

	seekMu      sync.Mutex
	pendingSeek map[topicPartition]ackedOffset

	commitMu   sync.Mutex
	lastCommit time.Time
}

var (
	_ Producer = (*KafkaQueue)(nil)
	_ Consumer = (*KafkaQueue)(nil)
)

// ErrNotConsumer 在只做生产者的实例上调用消费接口时返回。
var ErrNotConsumer = errors.New("kafka queue: 该实例没有配置消费组，不能消费")

func NewKafkaQueue(cfg KafkaConfig, log *slog.Logger) (*KafkaQueue, error) {
	cfg.withDefaults()
	if len(cfg.Brokers) == 0 {
		return nil, errors.New("kafka queue: 没有配置 broker 地址")
	}

	q := &KafkaQueue{
		cfg:         cfg,
		tracker:     newOffsetTracker(),
		log:         log,
		pendingSeek: make(map[topicPartition]ackedOffset),
		lastCommit:  time.Now(),
	}

	opts := []kgo.Opt{
		kgo.SeedBrokers(cfg.Brokers...),
		// 幂等生产 + 全 ISR 确认：生产端重试不会产生重复消息。
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerLinger(5 * time.Millisecond),
		kgo.RetryTimeout(10 * time.Second),
	}
	if cfg.Group != "" {
		opts = append(opts,
			kgo.ConsumerGroup(cfg.Group),
			kgo.ConsumeTopics(cfg.Topic),
			// 自己管位点：失败的消息不能被自动提交跳过。
			kgo.DisableAutoCommit(),
			// SetOffsets 必须在"拉取之后、放开 rebalance 之前"调用，
			// 这个选项提供那个窗口。
			kgo.BlockRebalanceOnPoll(),
			// 没有已提交位点时从最早开始：重复消费是幂等的，丢单不是。
			kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
			kgo.FetchMaxWait(cfg.PollWait),
			// 分区被拿走之前先把水位提交掉，否则这部分已完成的工作会被接手的消费者重做。
			// 回调里用到的 q.cl 在 NewClient 返回后立刻赋值，而 revoke 只会在开始拉取
			// 之后才可能发生，所以这里不会读到空值。
			kgo.OnPartitionsRevoked(func(ctx context.Context, _ *kgo.Client, revoked map[string][]int32) {
				if err := q.Flush(ctx); err != nil {
					q.log.Error("revoke 时提交位点失败", "err", err)
				}
				for topic, parts := range revoked {
					for _, p := range parts {
						q.tracker.forget(topicPartition{topic: topic, partition: p})
					}
				}
			}),
		)
	}

	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("kafka queue: 建客户端失败: %w", err)
	}
	q.cl = cl
	return q, nil
}

// EnsureTopic 建 topic（已存在则跳过）。分区数决定落库的并行上限。
// EnsureTopic 建主 topic 和死信 topic。死信 topic 必须和主 topic 一起建好：
// 等到真有毒消息时才发现死信 topic 不存在，那条消息就只能继续卡着。
func (q *KafkaQueue) EnsureTopic(ctx context.Context) error {
	adm := kadm.NewClient(q.cl)
	topics := []string{q.cfg.Topic}
	if q.cfg.DeadLetterTopic != "" && q.cfg.DeadLetterTopic != q.cfg.Topic {
		topics = append(topics, q.cfg.DeadLetterTopic)
	}
	resp, err := adm.CreateTopics(ctx, q.cfg.Partitions, q.cfg.ReplicationFactor, nil, topics...)
	if err != nil {
		return fmt.Errorf("建 topic %v 失败: %w", topics, err)
	}
	for _, r := range resp {
		if r.Err != nil && !errors.Is(r.Err, kerr.TopicAlreadyExists) {
			return fmt.Errorf("建 topic %s 失败: %w", r.Topic, r.Err)
		}
	}
	return nil
}

func (q *KafkaQueue) PublishOrder(ctx context.Context, msg model.OrderMessage) error {
	b, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	// 用订单号做 key：同一订单永远落同一分区（重投也不会乱序），
	// 同时又能把流量摊到所有分区上。
	rec := &kgo.Record{Topic: q.cfg.Topic, Key: []byte(msg.OrderNo), Value: b}
	return q.cl.ProduceSync(ctx, rec).FirstErr()
}

func (q *KafkaQueue) Consume(ctx context.Context, _ string, count int64) ([]Delivery, error) {
	if q.cfg.Group == "" {
		return nil, ErrNotConsumer
	}
	if count < 1 {
		count = 1
	}

	// 拉取要有上限，否则 worker 循环里的 Claim 定时器永远轮不到。
	pollCtx, cancel := context.WithTimeout(ctx, q.cfg.PollWait)
	fetches := q.cl.PollRecords(pollCtx, int(count))
	cancel()

	// BlockRebalanceOnPoll 给出的窗口：先做 seek，再放开 rebalance。
	q.applySeeks()
	q.cl.AllowRebalance()

	if fetches.IsClientClosed() {
		return nil, errors.New("kafka queue: 客户端已关闭")
	}
	if err := fetches.Err(); err != nil && !isPollTimeout(err) {
		return nil, fmt.Errorf("kafka 拉取失败: %w", err)
	}

	now := time.Now()
	out := make([]Delivery, 0, fetches.NumRecords())
	var poisoned []poisonRecord
	fetches.EachRecord(func(rec *kgo.Record) {
		tp := topicPartition{topic: rec.Topic, partition: rec.Partition}
		attempt, done := q.tracker.delivered(tp, rec.Offset, rec.LeaderEpoch, now)
		if done {
			// seek 回退会把空洞后面已经确认过的消息一起带回来。
			// 这些不必再交给业务（落库虽然幂等，但白跑一遍），
			// 更重要的是不能计入重试次数，否则会被误判成毒消息。
			return
		}

		var msg model.OrderMessage
		if err := json.Unmarshal(rec.Value, &msg); err != nil {
			// 解不出来的消息重试多少次都一样。直接转死信：
			// 以前这里是"ack 掉算了"，那等于把一笔已扣库存的订单悄悄丢掉。
			// 这里记 attempt 本身：这一次确实把消息取出来看过了。
			poisoned = append(poisoned, poisonRecord{rec: rec, attempt: attempt, reason: "decode_failed"})
			return
		}
		if q.cfg.MaxAttempts > 0 && attempt > q.cfg.MaxAttempts {
			// 记 attempt-1，不是 attempt。attempt 是"这将是第几次投递"，
			// 而这一次已经决定不投了 —— 真正交给业务的次数是 attempt-1，
			// 正好等于 MaxAttempts。死信里的 attempts 必须和 Redis 那边同义
			// （都是"投给业务几次"），否则同一个字段在两种后端下含义差一，
			// 运维拿着 attempts=6 去对 SK_MAX_ATTEMPTS=5 会以为限制没生效。
			// 这个差一是接上真 broker 跑集成用例才暴露出来的。
			poisoned = append(poisoned, poisonRecord{rec: rec, attempt: attempt - 1, reason: "retry_exhausted", orderNo: msg.OrderNo})
			return
		}
		out = append(out, Delivery{
			ID:  deliveryID(rec.Topic, rec.Partition, rec.Offset, rec.LeaderEpoch),
			Msg: msg,
		})
	})

	// 转死信放在拉取循环之后：ProduceSync 是一次网络往返，
	// 卡在 EachRecord 里会拖住整批消息的投递。
	for _, p := range poisoned {
		q.park(ctx, p)
	}
	return out, nil
}

type poisonRecord struct {
	rec     *kgo.Record
	attempt int
	reason  string
	orderNo string
}

// park 把一条消息转到死信 topic，然后才 ack 掉它，让分区水位继续推进。
//
// 顺序不能颠倒：先 ack 再转死信，万一转投失败，这条消息就彻底没了
// —— 库存已扣、订单不存在、还没有任何痕迹。先转投、确认落盘、再 ack，
// 转投失败就什么都不做，让它继续卡在水位上（卡住比丢单安全）。
func (q *KafkaQueue) park(ctx context.Context, p poisonRecord) {
	dlq := &kgo.Record{
		Topic: q.cfg.DeadLetterTopic,
		Key:   p.rec.Key,
		Value: p.rec.Value,
		Headers: []kgo.RecordHeader{
			{Key: "sk-reason", Value: []byte(p.reason)},
			{Key: "sk-attempts", Value: []byte(strconv.Itoa(p.attempt))},
			{Key: "sk-origin-topic", Value: []byte(p.rec.Topic)},
			{Key: "sk-origin-partition", Value: []byte(strconv.FormatInt(int64(p.rec.Partition), 10))},
			{Key: "sk-origin-offset", Value: []byte(strconv.FormatInt(p.rec.Offset, 10))},
			{Key: "sk-parked-at", Value: []byte(time.Now().Format(time.RFC3339Nano))},
		},
	}
	produceCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := q.cl.ProduceSync(produceCtx, dlq).FirstErr(); err != nil {
		// 死信都写不进去，就别 ack —— 让水位继续卡着，下一轮 seek 还会重来。
		q.log.Error("转死信失败，消息保留在原分区", "topic", p.rec.Topic,
			"partition", p.rec.Partition, "offset", p.rec.Offset,
			"order_no", p.orderNo, "reason", p.reason, "err", err)
		return
	}
	q.tracker.ack(topicPartition{topic: p.rec.Topic, partition: p.rec.Partition},
		p.rec.Offset, p.rec.LeaderEpoch)

	// ERROR 级别：这是需要人介入的事件。库存由对账任务回补（revert_undelivered），
	// 但这笔订单为什么落不了库，只有看死信才知道。
	q.log.Error("消息转入死信队列", "dlq", q.cfg.DeadLetterTopic, "reason", p.reason,
		"attempts", p.attempt, "order_no", p.orderNo,
		"origin", fmt.Sprintf("%s/%d/%d", p.rec.Topic, p.rec.Partition, p.rec.Offset))
}

// DeadLetterTopic 返回生效的死信 topic 名。给启动日志用 ——
// 配置里留空时真实值是 <topic>.dlq，由 NewKafkaQueue 补上，
// 日志必须打这个补完的值，否则运维照着日志去 broker 上找不到 topic。
func (q *KafkaQueue) DeadLetterTopic() string { return q.cfg.DeadLetterTopic }

func (q *KafkaQueue) Ack(ctx context.Context, ids ...string) error {
	if q.cfg.Group == "" {
		return ErrNotConsumer
	}
	for _, id := range ids {
		topic, partition, offset, epoch, err := parseDeliveryID(id)
		if err != nil {
			q.log.Error("无法解析 delivery id", "id", id, "err", err)
			continue
		}
		q.tracker.ack(topicPartition{topic: topic, partition: partition}, offset, epoch)
	}

	// 攒一攒再提交。Ack 返回不代表已提交 —— 崩溃时消息重投，落库是幂等的。
	q.commitMu.Lock()
	due := time.Since(q.lastCommit) >= q.cfg.CommitInterval
	q.commitMu.Unlock()
	if !due {
		return nil
	}
	return q.Flush(ctx)
}

// Flush 把当前的连续水位提交给 Kafka。提交失败不清状态，下一轮会重试。
func (q *KafkaQueue) Flush(ctx context.Context) error {
	if q.cfg.Group == "" {
		return nil
	}
	q.commitMu.Lock()
	defer q.commitMu.Unlock()

	pending := q.tracker.commits()
	if len(pending) == 0 {
		q.lastCommit = time.Now()
		return nil
	}

	req := make(map[string]map[int32]kgo.EpochOffset, len(pending))
	for tp, off := range pending {
		if req[tp.topic] == nil {
			req[tp.topic] = make(map[int32]kgo.EpochOffset)
		}
		req[tp.topic][tp.partition] = kgo.EpochOffset{Epoch: off.Epoch, Offset: off.Offset}
	}

	var commitErr error
	q.cl.CommitOffsetsSync(ctx, req, func(_ *kgo.Client, _ *kmsg.OffsetCommitRequest,
		resp *kmsg.OffsetCommitResponse, err error) {
		if err != nil {
			commitErr = err
			return
		}
		// 整体成功不代表每个分区都成功，分区级错误码也要看。
		for _, t := range resp.Topics {
			for _, p := range t.Partitions {
				if p.ErrorCode != 0 {
					commitErr = fmt.Errorf("分区 %s/%d 提交失败: %w",
						t.Topic, p.Partition, kerr.ErrorForCode(p.ErrorCode))
				}
			}
		}
	})
	if commitErr != nil {
		return commitErr
	}
	q.tracker.markCommitted(pending)
	q.lastCommit = time.Now()
	return nil
}

// Claim 对应 Redis Stream 的 XAUTOCLAIM：找出投递出去很久还没 ack 的消息，
// 登记把对应分区 seek 回水位。真正的 seek 在下一次 Consume 里执行
// （SetOffsets 必须在拉取之后、放开 rebalance 之前调用），
// 所以这里返回空列表，重投的消息会从下一次 Consume 出来。
//
// seek 会把水位之后已经 ack 过的消息也一并重放，产生重复投递 —— 这是可以接受的，
// 因为落库靠唯一索引幂等。
func (q *KafkaQueue) Claim(_ context.Context, _ string, minIdleMs, _ int64) ([]Delivery, error) {
	if q.cfg.Group == "" {
		return nil, ErrNotConsumer
	}
	stuck := q.tracker.stuck(time.Duration(minIdleMs)*time.Millisecond, time.Now())
	if len(stuck) == 0 {
		return nil, nil
	}
	q.seekMu.Lock()
	for tp, off := range stuck {
		q.pendingSeek[tp] = off
	}
	q.seekMu.Unlock()
	q.log.Warn("kafka 有分区卡住，已登记回退重投", "partitions", len(stuck))
	return nil, nil
}

func (q *KafkaQueue) applySeeks() {
	q.seekMu.Lock()
	if len(q.pendingSeek) == 0 {
		q.seekMu.Unlock()
		return
	}
	seeks := q.pendingSeek
	q.pendingSeek = make(map[topicPartition]ackedOffset)
	q.seekMu.Unlock()

	req := make(map[string]map[int32]kgo.EpochOffset, len(seeks))
	for tp, off := range seeks {
		if req[tp.topic] == nil {
			req[tp.topic] = make(map[int32]kgo.EpochOffset)
		}
		req[tp.topic][tp.partition] = kgo.EpochOffset{Epoch: off.Epoch, Offset: off.Offset}
		q.tracker.rewind(tp)
	}
	q.cl.SetOffsets(req)
	for tp, off := range seeks {
		q.log.Warn("kafka 分区回退重投", "topic", tp.topic, "partition", tp.partition, "offset", off.Offset)
	}
}

// Run 周期提交位点。即使没有新的 ack 也要跑，这样空洞被填上之后水位能及时推进。
func (q *KafkaQueue) Run(ctx context.Context) {
	if q.cfg.Group == "" {
		return
	}
	t := time.NewTicker(q.cfg.CommitInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			// 退出前做一次阻塞提交，否则这批已完成的工作会被重做。
			flushCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			if err := q.Flush(flushCtx); err != nil {
				q.log.Error("退出前提交位点失败", "err", err)
			}
			cancel()
			return
		case <-t.C:
			if err := q.Flush(ctx); err != nil && ctx.Err() == nil {
				q.log.Error("提交位点失败", "err", err)
			}
		}
	}
}

func (q *KafkaQueue) Close() { q.cl.Close() }

func deliveryID(topic string, partition int32, offset int64, epoch int32) string {
	return fmt.Sprintf("%s/%d/%d/%d", topic, partition, offset, epoch)
}

func parseDeliveryID(id string) (topic string, partition int32, offset int64, epoch int32, err error) {
	// topic 名字里不会有 '/'，所以从右边切三刀。
	parts := strings.Split(id, "/")
	if len(parts) < 4 {
		return "", 0, 0, 0, fmt.Errorf("格式不对: %q", id)
	}
	n := len(parts)
	e, err := strconv.ParseInt(parts[n-1], 10, 32)
	if err != nil {
		return "", 0, 0, 0, fmt.Errorf("epoch 不是数字: %q", id)
	}
	o, err := strconv.ParseInt(parts[n-2], 10, 64)
	if err != nil {
		return "", 0, 0, 0, fmt.Errorf("offset 不是数字: %q", id)
	}
	p, err := strconv.ParseInt(parts[n-3], 10, 32)
	if err != nil {
		return "", 0, 0, 0, fmt.Errorf("partition 不是数字: %q", id)
	}
	return strings.Join(parts[:n-3], "/"), int32(p), o, int32(e), nil
}

func isPollTimeout(err error) bool {
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)
}

var _ DeadLetterReader = (*KafkaQueue)(nil)

// DeadLetters 读死信 topic 的尾部。
//
// Kafka 没有"看一眼队列"这种操作，只能真的去消费。所以这里：
//   - 先用 kadm 拿每个分区的低/高水位，算出"从哪读、总共多少条"；
//   - 再另起一个 client 用 ConsumePartitions 精确读那一段，不加入消费组、不提交位点，
//     读完就关 —— 查死信绝不能影响正在跑的落库消费。
//
// 只生产的实例（Group 为空）也能调：这条路径不碰消费组。
func (q *KafkaQueue) DeadLetters(ctx context.Context, limit int64) (DeadLetterPage, error) {
	topic := q.cfg.DeadLetterTopic
	page := DeadLetterPage{Backend: "kafka", Name: topic, Items: []DeadLetterItem{}}
	if topic == "" {
		return page, errors.New("kafka queue: 没有配置死信 topic")
	}
	limit = deadLetterLimit(limit)

	// 不 Close 这个 adm：kadm.NewClient 只是包装，Close 会把底下共用的 kgo client 一起关掉。
	adm := kadm.NewClient(q.cl)
	starts, err := adm.ListStartOffsets(ctx, topic)
	if err != nil {
		return page, fmt.Errorf("查死信 topic 低水位失败: %w", err)
	}
	ends, err := adm.ListEndOffsets(ctx, topic)
	if err != nil {
		return page, fmt.Errorf("查死信 topic 高水位失败: %w", err)
	}

	assign := make(map[int32]kgo.Offset)
	var want int64
	ends.Each(func(e kadm.ListedOffset) {
		// topic 还没建起来时 kadm 会塞一个 partition=-1 的错误项，这不是故障，跳过就行。
		if e.Err != nil || e.Partition < 0 {
			return
		}
		s, ok := starts.Lookup(topic, e.Partition)
		if !ok || s.Err != nil {
			return
		}
		page.Total += e.Offset - s.Offset
		// 每个分区都往回看 limit 条，不按分区数平摊：死信可能全挤在一个分区里
		// （同一个 key 永远落同一分区）。代价是最多拉 分区数 × limit 条再截断。
		from := e.Offset - limit
		if from < s.Offset {
			from = s.Offset
		}
		if e.Offset-from <= 0 {
			return
		}
		assign[e.Partition] = kgo.NewOffset().At(from)
		want += e.Offset - from
	})
	if len(assign) == 0 {
		return page, nil
	}

	// 必须另起一个 client：ConsumePartitions 和消费组互斥，
	// 复用 q.cl 会把这个实例的落库消费搅乱。
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(q.cfg.Brokers...),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: assign}),
	)
	if err != nil {
		return page, fmt.Errorf("建死信读取连接失败: %w", err)
	}
	defer cl.Close()

	// 运维接口不能挂着不返回：读满 want 条、或者超时、或者一轮读空就停。
	readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var recs []*kgo.Record
	for int64(len(recs)) < want {
		f := cl.PollRecords(readCtx, int(want-int64(len(recs))))
		if f.IsClientClosed() || readCtx.Err() != nil {
			break
		}
		// 分区级错误（topic 被删了之类）不该让整个接口报错，记一笔继续读别的分区。
		f.EachError(func(t string, p int32, err error) {
			q.log.Warn("读死信分区出错", "topic", t, "partition", p, "err", err)
		})
		before := len(recs)
		f.EachRecord(func(r *kgo.Record) { recs = append(recs, r) })
		if len(recs) == before {
			break
		}
	}

	// 跨分区没有全局顺序，按 broker 打的时间戳排，最新的在前。
	// 不用 sk-parked-at 排序：那是本地时区格式化出来的字符串，跨时区的机器按字典序排会错位。
	sort.Slice(recs, func(i, j int) bool { return recs[i].Timestamp.After(recs[j].Timestamp) })
	if int64(len(recs)) > limit {
		recs = recs[:limit]
	}
	for _, r := range recs {
		body := string(r.Value)
		attempts, _ := strconv.Atoi(recordHeader(r, "sk-attempts"))
		page.Items = append(page.Items, DeadLetterItem{
			ID:       deliveryID(r.Topic, r.Partition, r.Offset, r.LeaderEpoch),
			Reason:   recordHeader(r, "sk-reason"),
			Attempts: attempts,
			Origin: fmt.Sprintf("%s/%s/%s", recordHeader(r, "sk-origin-topic"),
				recordHeader(r, "sk-origin-partition"), recordHeader(r, "sk-origin-offset")),
			ParkedAt: recordHeader(r, "sk-parked-at"),
			OrderNo:  orderNoOf(body),
			Body:     body,
		})
	}
	return page, nil
}

func recordHeader(rec *kgo.Record, key string) string {
	for _, h := range rec.Headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}
