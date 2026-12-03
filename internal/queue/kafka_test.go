package queue

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/bruce/go-seckill/internal/model"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestDeliveryIDRoundTrip(t *testing.T) {
	cases := []struct {
		topic  string
		part   int32
		offset int64
		epoch  int32
	}{
		{"sk.order", 0, 0, 0},
		{"sk.order", 11, 1234567, 3},
		{"a/b/c", 2, 9, -1}, // topic 名字里带斜杠也要能切回来
	}
	for _, c := range cases {
		id := deliveryID(c.topic, c.part, c.offset, c.epoch)
		gotTopic, gotPart, gotOffset, gotEpoch, err := parseDeliveryID(id)
		if err != nil {
			t.Fatalf("parse %q: %v", id, err)
		}
		if gotTopic != c.topic || gotPart != c.part || gotOffset != c.offset || gotEpoch != c.epoch {
			t.Fatalf("round trip 不一致: %q -> %q/%d/%d/%d", id,
				gotTopic, gotPart, gotOffset, gotEpoch)
		}
	}
}

func TestDeliveryIDRejectsGarbage(t *testing.T) {
	for _, id := range []string{"", "sk.order", "sk.order/0", "sk.order/0/1", "sk.order/x/1/0", "sk.order/0/y/0"} {
		if _, _, _, _, err := parseDeliveryID(id); err == nil {
			t.Fatalf("%q 应该被拒绝", id)
		}
	}
}

// ---- 下面是真 Kafka 集成测试：没有 broker 就跳过 ----
//
// 本地跑法：
//
//	docker compose up -d kafka
//	SK_KAFKA_BROKERS=127.0.0.1:9092 go test ./internal/queue/ -run Kafka -v
//
// 不内置假 broker：franz-go 的 rebalance / offset commit 行为是这套设计的
// 关键假设，用 mock 验证等于验证自己写的 mock。

func kafkaBrokers(t *testing.T) []string {
	t.Helper()
	v := os.Getenv("SK_KAFKA_BROKERS")
	if v == "" {
		t.Skip("未设置 SK_KAFKA_BROKERS，跳过真 Kafka 集成测试")
	}
	return strings.Split(v, ",")
}

func testKafkaConfig(t *testing.T, group string) KafkaConfig {
	return KafkaConfig{
		Brokers:           kafkaBrokers(t),
		Topic:             fmt.Sprintf("sk.test.%d", time.Now().UnixNano()),
		Group:             group,
		Partitions:        3,
		ReplicationFactor: 1,
		CommitInterval:    10 * time.Millisecond,
		PollWait:          500 * time.Millisecond,
		MaxAttempts:       5,
		DeadLetterTopic:   fmt.Sprintf("sk.test.dlq.%d", time.Now().UnixNano()),
	}
}

func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// drain 反复 poll，直到收满 want 条或超时。
func drain(t *testing.T, c *KafkaQueue, want int, timeout time.Duration) []Delivery {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var got []Delivery
	for len(got) < want && time.Now().Before(deadline) {
		ds, err := c.Consume(context.Background(), "t", int64(want))
		if err != nil {
			t.Fatalf("consume: %v", err)
		}
		got = append(got, ds...)
	}
	return got
}

func TestKafkaRoundTrip(t *testing.T) {
	cfg := testKafkaConfig(t, "sk.test.group.roundtrip")
	log := quietLogger()
	ctx := context.Background()

	prodCfg := cfg
	prodCfg.Group = ""
	prod, err := NewKafkaQueue(prodCfg, log)
	if err != nil {
		t.Fatalf("producer: %v", err)
	}
	defer prod.Close()
	if err := prod.EnsureTopic(ctx); err != nil {
		t.Fatalf("ensure topic: %v", err)
	}
	// 重复建同一个 topic 必须是幂等的，不然多实例启动会互相打架
	if err := prod.EnsureTopic(ctx); err != nil {
		t.Fatalf("ensure topic 第二次: %v", err)
	}

	const n = 30
	for i := 0; i < n; i++ {
		msg := model.OrderMessage{
			OrderNo:    fmt.Sprintf("K%03d", i),
			ActivityID: 1,
			UserID:     int64(i),
			Seq:        int64(i),
		}
		if err := prod.PublishOrder(ctx, msg); err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
	}

	cons, err := NewKafkaQueue(cfg, log)
	if err != nil {
		t.Fatalf("consumer: %v", err)
	}
	defer cons.Close()

	got := drain(t, cons, n, 30*time.Second)
	if len(got) != n {
		t.Fatalf("收到 %d 条，期望 %d 条", len(got), n)
	}
	seen := make(map[string]bool, n)
	ids := make([]string, 0, n)
	for _, d := range got {
		if d.Msg.OrderNo == "" {
			t.Fatalf("消息解码失败: %+v", d)
		}
		if seen[d.Msg.OrderNo] {
			t.Fatalf("同一条消息收到两次: %s", d.Msg.OrderNo)
		}
		seen[d.Msg.OrderNo] = true
		ids = append(ids, d.ID)
	}
	if err := cons.Ack(ctx, ids...); err != nil {
		t.Fatalf("ack: %v", err)
	}
	if err := cons.Flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}
}

// 核心语义：Kafka 只有一个 offset 水位，没有逐条 ACK。
// 中间有一条没 ack，水位就不能越过它 —— 新消费者重启后必须从空洞处重投。
func TestKafkaUnackedMessageIsRedelivered(t *testing.T) {
	cfg := testKafkaConfig(t, "sk.test.group.gap")
	log := quietLogger()
	ctx := context.Background()

	prodCfg := cfg
	prodCfg.Group = ""
	prodCfg.Partitions = 1 // 单分区，才能确定地构造"空洞"
	prod, err := NewKafkaQueue(prodCfg, log)
	if err != nil {
		t.Fatalf("producer: %v", err)
	}
	defer prod.Close()
	if err := prod.EnsureTopic(ctx); err != nil {
		t.Fatalf("ensure topic: %v", err)
	}

	const n = 5
	for i := 0; i < n; i++ {
		if err := prod.PublishOrder(ctx, model.OrderMessage{
			OrderNo: fmt.Sprintf("G%d", i), ActivityID: 1, UserID: 1, Seq: int64(i),
		}); err != nil {
			t.Fatalf("publish: %v", err)
		}
	}

	first, err := NewKafkaQueue(cfg, log)
	if err != nil {
		t.Fatalf("consumer1: %v", err)
	}
	got := drain(t, first, n, 30*time.Second)
	if len(got) != n {
		first.Close()
		t.Fatalf("收到 %d 条，期望 %d", len(got), n)
	}
	// 故意跳过第 3 条（index 2）不 ack，模拟落库失败
	var acked []string
	for i, d := range got {
		if i == 2 {
			continue
		}
		acked = append(acked, d.ID)
	}
	if err := first.Ack(ctx, acked...); err != nil {
		first.Close()
		t.Fatalf("ack: %v", err)
	}
	if err := first.Flush(ctx); err != nil {
		first.Close()
		t.Fatalf("flush: %v", err)
	}
	first.Close()

	// 换一个消费者（同组）重新接管：水位停在空洞处，
	// 所以第 3 条以及它之后的都会重投。重投安全是因为落库是幂等的。
	second, err := NewKafkaQueue(cfg, log)
	if err != nil {
		t.Fatalf("consumer2: %v", err)
	}
	defer second.Close()

	redelivered := drain(t, second, n-2, 30*time.Second)
	if len(redelivered) == 0 {
		t.Fatal("空洞之后的消息应该被重投，实际一条都没收到")
	}
	var sawGap bool
	for _, d := range redelivered {
		if d.Msg.OrderNo == "G2" {
			sawGap = true
		}
	}
	if !sawGap {
		t.Fatalf("没 ack 的那条 G2 没有被重投，实际收到 %d 条", len(redelivered))
	}
}

// 读死信 topic 用裸 kgo 客户端：KafkaQueue 只认订单 topic。
func readDLQ(t *testing.T, brokers []string, topic string, want int, timeout time.Duration) []*kgo.Record {
	t.Helper()
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		t.Fatalf("dlq client: %v", err)
	}
	defer cl.Close()

	deadline := time.Now().Add(timeout)
	var out []*kgo.Record
	for len(out) < want && time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		f := cl.PollRecords(ctx, want)
		cancel()
		f.EachRecord(func(r *kgo.Record) { out = append(out, r) })
	}
	return out
}

// 一条怎么都落不了库的消息，重试到次数耗尽后必须转死信并把水位放过去，
// 否则它身后整个分区都别想前进。
func TestKafkaParksAfterMaxAttempts(t *testing.T) {
	cfg := testKafkaConfig(t, "sk.test.group.dlq")
	cfg.Partitions = 1
	cfg.MaxAttempts = 3
	log := quietLogger()
	ctx := context.Background()

	prodCfg := cfg
	prodCfg.Group = ""
	prod, err := NewKafkaQueue(prodCfg, log)
	if err != nil {
		t.Fatalf("producer: %v", err)
	}
	defer prod.Close()
	if err := prod.EnsureTopic(ctx); err != nil {
		t.Fatalf("ensure topic: %v", err)
	}

	// 毒消息在前，健康消息在后：健康的那条必须最终能被处理掉，
	// 这才说明水位真的越过了毒消息。
	if err := prod.PublishOrder(ctx, model.OrderMessage{OrderNo: "POISON", ActivityID: 1, UserID: 1, Seq: 1}); err != nil {
		t.Fatalf("publish: %v", err)
	}
	if err := prod.PublishOrder(ctx, model.OrderMessage{OrderNo: "HEALTHY", ActivityID: 1, UserID: 2, Seq: 2}); err != nil {
		t.Fatalf("publish: %v", err)
	}

	cons, err := NewKafkaQueue(cfg, log)
	if err != nil {
		t.Fatalf("consumer: %v", err)
	}
	defer cons.Close()

	var delivered int
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		ds, err := cons.Consume(ctx, "t", 10)
		if err != nil {
			t.Fatalf("consume: %v", err)
		}
		for _, d := range ds {
			if d.Msg.OrderNo == "POISON" {
				delivered++ // 故意不 ack
				continue
			}
			if err := cons.Ack(ctx, d.ID); err != nil {
				t.Fatalf("ack: %v", err)
			}
		}
		// 模拟落库 worker 的 Claim 节奏：发现卡住就回退重投
		if _, err := cons.Claim(ctx, "t", 1, 10); err != nil {
			t.Fatalf("claim: %v", err)
		}
		if delivered > cfg.MaxAttempts {
			t.Fatalf("毒消息被投了 %d 次，超过上限 %d", delivered, cfg.MaxAttempts)
		}
		recs := readDLQ(t, cfg.Brokers, cfg.DeadLetterTopic, 1, 3*time.Second)
		if len(recs) > 0 {
			if delivered != cfg.MaxAttempts {
				t.Fatalf("毒消息只投了 %d 次就转死信，期望投满 %d 次", delivered, cfg.MaxAttempts)
			}
			if got := recordHeader(recs[0], "sk-reason"); got != "retry_exhausted" {
				t.Fatalf("sk-reason=%q，期望 retry_exhausted", got)
			}
			// 和 Redis 那边同义：投给业务几次，不是"第几次投递被拦下"。
			if got := recordHeader(recs[0], "sk-attempts"); got != strconv.Itoa(cfg.MaxAttempts) {
				t.Fatalf("sk-attempts=%q，期望 %d（= delivered=%d）", got, cfg.MaxAttempts, delivered)
			}
			if got := recordHeader(recs[0], "sk-origin-topic"); got != cfg.Topic {
				t.Fatalf("sk-origin-topic=%q，期望 %q", got, cfg.Topic)
			}
			if !strings.Contains(string(recs[0].Value), "POISON") {
				t.Fatalf("死信里没保住原始消息体: %q", recs[0].Value)
			}
			// 转死信之后水位必须能提交上去
			if err := cons.Flush(ctx); err != nil {
				t.Fatalf("flush: %v", err)
			}
			return
		}
	}
	t.Fatalf("等超时了：毒消息投了 %d 次仍未进死信", delivered)
}

// 解不出来的消息一次都不该重试，直接转死信 —— 以前这里是悄悄 ack 掉。
func TestKafkaParksUndecodableRecord(t *testing.T) {
	cfg := testKafkaConfig(t, "sk.test.group.badjson")
	cfg.Partitions = 1
	log := quietLogger()
	ctx := context.Background()

	prodCfg := cfg
	prodCfg.Group = ""
	prod, err := NewKafkaQueue(prodCfg, log)
	if err != nil {
		t.Fatalf("producer: %v", err)
	}
	defer prod.Close()
	if err := prod.EnsureTopic(ctx); err != nil {
		t.Fatalf("ensure topic: %v", err)
	}
	// 直接塞一条非 JSON
	if err := prod.cl.ProduceSync(ctx, &kgo.Record{
		Topic: cfg.Topic, Key: []byte("bad"), Value: []byte("{这不是 json"),
	}).FirstErr(); err != nil {
		t.Fatalf("produce: %v", err)
	}

	cons, err := NewKafkaQueue(cfg, log)
	if err != nil {
		t.Fatalf("consumer: %v", err)
	}
	defer cons.Close()

	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		ds, err := cons.Consume(ctx, "t", 10)
		if err != nil {
			t.Fatalf("consume: %v", err)
		}
		if len(ds) != 0 {
			t.Fatalf("解不出来的消息不该交给业务，实际返回 %d 条", len(ds))
		}
		recs := readDLQ(t, cfg.Brokers, cfg.DeadLetterTopic, 1, 2*time.Second)
		if len(recs) > 0 {
			if got := recordHeader(recs[0], "sk-reason"); got != "decode_failed" {
				t.Fatalf("sk-reason=%q，期望 decode_failed", got)
			}
			// 和 Redis 那边一致：看过一次就判死，所以是 1。
			if got := recordHeader(recs[0], "sk-attempts"); got != "1" {
				t.Fatalf("sk-attempts=%q，期望 1", got)
			}
			return
		}
	}
	t.Fatal("等超时了：非法消息没有进死信")
}

// 死信查询要能从多分区的死信 topic 里把记录读回来，并且不碰落库消费者的位点。
// 这是运维唯一能看到死信内容的入口，读错了等于没有。
func TestKafkaDeadLettersReadsParkedRecords(t *testing.T) {
	cfg := testKafkaConfig(t, "sk.test.group.dlqread")
	cfg.Partitions = 1
	cfg.MaxAttempts = 2
	log := quietLogger()
	ctx := context.Background()

	prodCfg := cfg
	prodCfg.Group = ""
	prod, err := NewKafkaQueue(prodCfg, log)
	if err != nil {
		t.Fatalf("producer: %v", err)
	}
	defer prod.Close()
	if err := prod.EnsureTopic(ctx); err != nil {
		t.Fatalf("ensure topic: %v", err)
	}

	// 死信 topic 还是空的：要返回"空"，不是报错。
	page, err := prod.DeadLetters(ctx, 10)
	if err != nil {
		t.Fatalf("空死信查询失败: %v", err)
	}
	if page.Backend != "kafka" || page.Name != cfg.DeadLetterTopic {
		t.Fatalf("后端信息不对: %+v", page)
	}
	if page.Total != 0 || len(page.Items) != 0 {
		t.Fatalf("死信本该是空的: %+v", page)
	}

	if err := prod.PublishOrder(ctx, model.OrderMessage{
		OrderNo: "DLQ-READ", ActivityID: 1, UserID: 9, Seq: 1,
	}); err != nil {
		t.Fatalf("publish: %v", err)
	}

	cons, err := NewKafkaQueue(cfg, log)
	if err != nil {
		t.Fatalf("consumer: %v", err)
	}
	defer cons.Close()

	// 一直不 ack，等它投满次数转死信
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := cons.Consume(ctx, "t", 10); err != nil {
			t.Fatalf("consume: %v", err)
		}
		if _, err := cons.Claim(ctx, "t", 1, 10); err != nil {
			t.Fatalf("claim: %v", err)
		}
		// 查死信走的是只生产的实例，和上面的消费者各走各的连接
		page, err = prod.DeadLetters(ctx, 10)
		if err != nil {
			t.Fatalf("查死信: %v", err)
		}
		if len(page.Items) > 0 {
			break
		}
	}
	if len(page.Items) == 0 {
		t.Fatal("等超时了：消息已转死信但查询读不到")
	}

	it := page.Items[0]
	if it.OrderNo != "DLQ-READ" {
		t.Fatalf("order_no=%q，期望 DLQ-READ", it.OrderNo)
	}
	if it.Reason != "retry_exhausted" {
		t.Fatalf("reason=%q，期望 retry_exhausted", it.Reason)
	}
	if it.Attempts != cfg.MaxAttempts {
		t.Fatalf("attempts=%d，期望 %d", it.Attempts, cfg.MaxAttempts)
	}
	// origin 要能指回原 topic 的具体位点，否则没法回查现场
	if !strings.HasPrefix(it.Origin, cfg.Topic+"/") {
		t.Fatalf("origin=%q，期望以 %q 开头", it.Origin, cfg.Topic+"/")
	}
	if it.ID == "" || it.ParkedAt == "" || it.Body == "" {
		t.Fatalf("死信记录字段缺失: %+v", it)
	}
	if page.Total < 1 {
		t.Fatalf("Total=%d，期望至少 1", page.Total)
	}

	// 查完死信之后消费者还要能正常提交位点 —— 证明查询没把消费组搅乱。
	if err := cons.Flush(ctx); err != nil {
		t.Fatalf("查死信之后提交位点失败: %v", err)
	}
}
