// Package queue 用 Redis Stream 做下单消息队列（消费组 + ACK + PEL 重投）。
// 抽成接口，换 Kafka / RocketMQ 只要再实现一个 Producer/Consumer。
package queue

import (
	"context"
	"encoding/json"
	"log/slog"
	"strconv"
	"time"

	"github.com/bruce/go-seckill/internal/cache"
	"github.com/bruce/go-seckill/internal/model"
	"github.com/redis/go-redis/v9"
)

type Producer interface {
	PublishOrder(ctx context.Context, msg model.OrderMessage) error
}

type Delivery struct {
	ID  string
	Msg model.OrderMessage
}

type Consumer interface {
	Consume(ctx context.Context, consumerName string, count int64) ([]Delivery, error)
	Ack(ctx context.Context, ids ...string) error
	// Claim 领取其他消费者卡住的消息（崩溃后的 PEL 回收）。
	Claim(ctx context.Context, consumerName string, minIdleMs int64, count int64) ([]Delivery, error)
}

type StreamQueue struct {
	rdb    redis.Cmdable
	stream string
	group  string
	dlq    string
	// maxAttempts 一条消息最多投给业务几次（含第一次），超了转死信并 ACK 掉。
	// Redis 的 PEL 自己就记着投递次数（XPENDING 的 delivery count），不用我们另外计数。
	maxAttempts int
	log         *slog.Logger
}

// StreamOptions 只有死信相关的几项需要调，其余走默认。
type StreamOptions struct {
	MaxAttempts int
	DeadLetter  string
	Log         *slog.Logger
}

func NewStreamQueue(rdb redis.Cmdable) *StreamQueue {
	return NewStreamQueueWith(rdb, StreamOptions{})
}

func NewStreamQueueWith(rdb redis.Cmdable, o StreamOptions) *StreamQueue {
	if o.MaxAttempts == 0 {
		o.MaxAttempts = 5
	}
	if o.DeadLetter == "" {
		o.DeadLetter = cache.OrderDeadLetterStream
	}
	if o.Log == nil {
		o.Log = slog.Default()
	}
	return &StreamQueue{
		rdb: rdb, stream: cache.OrderStream, group: cache.OrderGroup,
		dlq: o.DeadLetter, maxAttempts: o.MaxAttempts, log: o.Log,
	}
}

func (q *StreamQueue) EnsureGroup(ctx context.Context) error {
	err := q.rdb.XGroupCreateMkStream(ctx, q.stream, q.group, "0").Err()
	if err != nil && err.Error() != "BUSYGROUP Consumer Group name already exists" {
		return err
	}
	return nil
}

func (q *StreamQueue) PublishOrder(ctx context.Context, msg model.OrderMessage) error {
	b, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	return q.rdb.XAdd(ctx, &redis.XAddArgs{
		Stream: q.stream,
		Values: map[string]interface{}{"body": string(b)},
	}).Err()
}

func (q *StreamQueue) Consume(ctx context.Context, consumerName string, count int64) ([]Delivery, error) {
	res, err := q.rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    q.group,
		Consumer: consumerName,
		Streams:  []string{q.stream, ">"},
		Count:    count,
		Block:    500 * time.Millisecond,
	}).Result()
	if err == redis.Nil {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	good, bad := decode(res)
	q.parkBad(ctx, bad)
	return good, nil
}

func (q *StreamQueue) Claim(ctx context.Context, consumerName string, minIdleMs, count int64) ([]Delivery, error) {
	// 先清掉重试耗尽的，再回收剩下的。顺序要紧：
	// 不先清，毒消息每一轮都会被 XAUTOCLAIM 捞回来重投一遍，永远占着名额。
	q.parkExhausted(ctx, minIdleMs, count)

	msgs, _, err := q.rdb.XAutoClaim(ctx, &redis.XAutoClaimArgs{
		Stream:   q.stream,
		Group:    q.group,
		Consumer: consumerName,
		MinIdle:  time.Duration(minIdleMs) * time.Millisecond,
		Start:    "0-0",
		Count:    count,
	}).Result()
	if err != nil {
		return nil, err
	}
	good, bad := decodeMsgs(msgs)
	q.parkBad(ctx, bad)
	return good, nil
}

// parkExhausted 把投递次数超过上限的消息转进死信 stream。
// 投递次数直接读 PEL 里的 delivery count —— Redis 自己在每次 XREADGROUP /
// XAUTOCLAIM 时加一，比我们在进程里计数可靠：它跨重启、跨消费者都成立。
func (q *StreamQueue) parkExhausted(ctx context.Context, minIdleMs, count int64) {
	if q.maxAttempts <= 0 {
		return
	}
	if count < 1 {
		count = 10
	}
	pend, err := q.rdb.XPendingExt(ctx, &redis.XPendingExtArgs{
		Stream: q.stream,
		Group:  q.group,
		// 只看闲置够久的，避免把正在处理中的消息判成毒消息
		Idle:  time.Duration(minIdleMs) * time.Millisecond,
		Start: "-",
		End:   "+",
		Count: count,
	}).Result()
	if err != nil && err != redis.Nil {
		q.log.Error("查 PEL 失败，本轮不做死信判定", "err", err)
		return
	}
	for _, e := range pend {
		// 用 >= 而不是 > ：parkExhausted 跑在 XAUTOCLAIM 之前，
		// 此刻的 RetryCount 还不含本轮这次重投。用 > 的话会多投一次，
		// 和 Kafka 那边的"最多投 MaxAttempts 次"对不上。
		if int(e.RetryCount) < q.maxAttempts {
			continue
		}
		body := q.loadBody(ctx, e.ID)
		q.park(ctx, e.ID, body, "retry_exhausted", int(e.RetryCount))
	}
}

// loadBody 取回原始消息体。可能已经被 XTRIM 掉，那就只能带着空 body 进死信 ——
// 至少留下"这个 ID 失败过"的记录，比直接 ACK 掉什么都不留要好。
func (q *StreamQueue) loadBody(ctx context.Context, id string) string {
	msgs, err := q.rdb.XRangeN(ctx, q.stream, id, id, 1).Result()
	if err != nil || len(msgs) == 0 {
		return ""
	}
	body, _ := msgs[0].Values["body"].(string)
	return body
}

func (q *StreamQueue) parkBad(ctx context.Context, bad []badMessage) {
	for _, b := range bad {
		// 解不出来的消息重试多少次都一样，不等次数耗尽，直接转死信。
		q.park(ctx, b.id, b.body, "decode_failed", 1)
	}
}

// park 先把消息写进死信 stream，确认成功之后才 ACK 原消息。
//
// 顺序不能颠倒：先 ACK 再转投，万一转投失败这条消息就彻底没了
// —— 库存已扣、订单不存在、也没有任何痕迹。转投失败就什么都不做，
// 让它留在 PEL 里下一轮再来（卡住比丢单安全）。
func (q *StreamQueue) park(ctx context.Context, id, body, reason string, attempts int) {
	err := q.rdb.XAdd(ctx, &redis.XAddArgs{
		Stream: q.dlq,
		Values: map[string]interface{}{
			"body":      body,
			"reason":    reason,
			"attempts":  attempts,
			"origin_id": id,
			"parked_at": time.Now().Format(time.RFC3339Nano),
		},
	}).Err()
	if err != nil {
		q.log.Error("转死信失败，消息保留在 PEL", "id", id, "reason", reason, "err", err)
		return
	}
	if err := q.rdb.XAck(ctx, q.stream, q.group, id).Err(); err != nil {
		// 死信已经写进去了，这里 ACK 失败只会导致下一轮再转一次（死信里有重复记录），
		// 不会丢消息。宁可重复也不要漏。
		q.log.Error("转死信后 ACK 原消息失败，下一轮会重复转投", "id", id, "err", err)
		return
	}
	// ERROR 级别：需要人介入。库存由对账任务回补，但失败原因只能从死信里看。
	q.log.Error("消息转入死信队列", "dlq", q.dlq, "reason", reason,
		"attempts", attempts, "origin_id", id)
}

func (q *StreamQueue) Ack(ctx context.Context, ids ...string) error {
	if len(ids) == 0 {
		return nil
	}
	return q.rdb.XAck(ctx, q.stream, q.group, ids...).Err()
}

// badMessage 是解不出来的消息，连同原始 body 一起留下，好进死信时保存证据。
type badMessage struct {
	id   string
	body string
}

func decode(streams []redis.XStream) ([]Delivery, []badMessage) {
	var out []Delivery
	var bad []badMessage
	for _, s := range streams {
		g, b := decodeMsgs(s.Messages)
		out = append(out, g...)
		bad = append(bad, b...)
	}
	return out, bad
}

func decodeMsgs(msgs []redis.XMessage) ([]Delivery, []badMessage) {
	out := make([]Delivery, 0, len(msgs))
	var bad []badMessage
	for _, m := range msgs {
		body, _ := m.Values["body"].(string)
		var msg model.OrderMessage
		if err := json.Unmarshal([]byte(body), &msg); err != nil {
			// 不交给业务，也不悄悄 ACK —— 转死信，否则这是一笔已扣库存却凭空消失的订单。
			bad = append(bad, badMessage{id: m.ID, body: body})
			continue
		}
		out = append(out, Delivery{ID: m.ID, Msg: msg})
	}
	return out, bad
}

var _ DeadLetterReader = (*StreamQueue)(nil)

// DeadLetters 读死信 stream。用 XREVRANGE 从尾部往前取 ——
// 排查永远是从"最近失败的那批"开始看的，不是从最老的开始。
func (q *StreamQueue) DeadLetters(ctx context.Context, limit int64) (DeadLetterPage, error) {
	page := DeadLetterPage{Backend: "redis", Name: q.dlq, Items: []DeadLetterItem{}}
	limit = deadLetterLimit(limit)

	// XLEN 在 key 不存在时返回 0 而不是错误，所以"还没有死信"走的是正常路径。
	n, err := q.rdb.XLen(ctx, q.dlq).Result()
	if err != nil && err != redis.Nil {
		return page, err
	}
	page.Total = n

	msgs, err := q.rdb.XRevRangeN(ctx, q.dlq, "+", "-", limit).Result()
	if err != nil && err != redis.Nil {
		return page, err
	}
	for _, m := range msgs {
		body, _ := m.Values["body"].(string)
		reason, _ := m.Values["reason"].(string)
		origin, _ := m.Values["origin_id"].(string)
		parkedAt, _ := m.Values["parked_at"].(string)
		attempts := 0
		if s, ok := m.Values["attempts"].(string); ok {
			attempts, _ = strconv.Atoi(s)
		}
		page.Items = append(page.Items, DeadLetterItem{
			ID:       m.ID,
			Reason:   reason,
			Attempts: attempts,
			Origin:   origin,
			ParkedAt: parkedAt,
			OrderNo:  orderNoOf(body),
			Body:     body,
		})
	}
	return page, nil
}
