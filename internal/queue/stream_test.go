package queue

import (
	"context"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/bruce/go-seckill/internal/cache"
	"github.com/bruce/go-seckill/internal/model"
	"github.com/redis/go-redis/v9"
)

func newStreamFixture(t *testing.T, maxAttempts int) (*StreamQueue, *redis.Client, *miniredis.Miniredis) {
	t.Helper()
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatalf("miniredis: %v", err)
	}
	t.Cleanup(mr.Close)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	q := NewStreamQueueWith(rdb, StreamOptions{
		MaxAttempts: maxAttempts,
		Log:         slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err := q.EnsureGroup(context.Background()); err != nil {
		t.Fatalf("ensure group: %v", err)
	}
	return q, rdb, mr
}

func dlqEntries(t *testing.T, rdb *redis.Client) []redis.XMessage {
	t.Helper()
	msgs, err := rdb.XRange(context.Background(), cache.OrderDeadLetterStream, "-", "+").Result()
	if err != nil && err != redis.Nil {
		t.Fatalf("读死信: %v", err)
	}
	return msgs
}

func pendingCount(t *testing.T, rdb *redis.Client) int64 {
	t.Helper()
	res, err := rdb.XPending(context.Background(), cache.OrderStream, cache.OrderGroup).Result()
	if err == redis.Nil {
		return 0
	}
	if err != nil {
		t.Fatalf("XPENDING: %v", err)
	}
	return res.Count
}

// 一条怎么都落不了库的消息：反复重投到次数耗尽后应当进死信，
// 并且从 PEL 里消失 —— 否则它会永远占着名额，谁都别想前进。
func TestStreamParksAfterMaxAttempts(t *testing.T) {
	const maxAttempts = 3
	q, rdb, _ := newStreamFixture(t, maxAttempts)
	ctx := context.Background()

	if err := q.PublishOrder(ctx, model.OrderMessage{
		OrderNo: "SK1", ActivityID: 1, UserID: 7, Seq: 1,
	}); err != nil {
		t.Fatalf("publish: %v", err)
	}

	// 第一次投递（delivery count = 1），故意不 ACK，模拟落库一直失败
	ds, err := q.Consume(ctx, "c1", 10)
	if err != nil {
		t.Fatalf("consume: %v", err)
	}
	if len(ds) != 1 || ds[0].Msg.OrderNo != "SK1" {
		t.Fatalf("第一次投递应当拿到 SK1，实际 %+v", ds)
	}

	// 之后每次 Claim 都会把 delivery count 加一；到第 maxAttempts+1 次时转死信。
	var parkedAt int
	for round := 1; round <= maxAttempts+3; round++ {
		if _, err := q.Claim(ctx, "c1", 0, 10); err != nil {
			t.Fatalf("claim 第 %d 轮: %v", round, err)
		}
		if len(dlqEntries(t, rdb)) > 0 {
			parkedAt = round
			break
		}
	}
	if parkedAt == 0 {
		t.Fatal("重试耗尽后消息没有进死信")
	}

	// 次数要卡准：一次 Consume + (maxAttempts-1) 次 Claim 重投 = 共投 maxAttempts 次，
	// 第 maxAttempts 轮 Claim 时发现次数已满，转死信而不再重投。
	// 早了等于把能救回来的订单扔了，晚了等于白占一轮名额。
	if parkedAt != maxAttempts {
		t.Fatalf("第 %d 轮转死信，期望第 %d 轮（上限 %d 次投递）", parkedAt, maxAttempts, maxAttempts)
	}

	entries := dlqEntries(t, rdb)
	if len(entries) != 1 {
		t.Fatalf("死信里应当只有 1 条，实际 %d 条", len(entries))
	}
	e := entries[0]
	if got := e.Values["reason"]; got != "retry_exhausted" {
		t.Fatalf("reason=%v，期望 retry_exhausted", got)
	}
	// attempts 的含义是"投给业务几次"，两种后端必须一致。
	// Kafka 那边曾经记成 MaxAttempts+1（把那次没投出去的也算上了），
	// 运维按这个数去对 SK_MAX_ATTEMPTS 会以为上限没生效。
	if got := e.Values["attempts"]; got != strconv.Itoa(maxAttempts) {
		t.Fatalf("attempts=%v，期望 %d（= 真正投给业务的次数）", got, maxAttempts)
	}
	// 原始消息体必须留着，否则死信只能告诉你"有一条失败了"，没法补救
	body, _ := e.Values["body"].(string)
	if body == "" || !strings.Contains(body, "SK1") {
		t.Fatalf("死信里没保住原始消息体: %q", body)
	}
	if e.Values["origin_id"] == nil || e.Values["parked_at"] == nil {
		t.Fatalf("死信缺少溯源字段: %+v", e.Values)
	}

	if n := pendingCount(t, rdb); n != 0 {
		t.Fatalf("转死信后 PEL 应当清空，实际还剩 %d 条", n)
	}
	// 清掉之后不该再被捞回来
	if _, err := q.Claim(ctx, "c1", 0, 10); err != nil {
		t.Fatalf("claim: %v", err)
	}
	if n := len(dlqEntries(t, rdb)); n != 1 {
		t.Fatalf("死信被重复写入，实际 %d 条", n)
	}
}

// 没超过上限的消息不能动它 —— 转早了等于把能救回来的订单扔了。
func TestStreamKeepsRetryingWithinLimit(t *testing.T) {
	q, rdb, _ := newStreamFixture(t, 50)
	ctx := context.Background()

	if err := q.PublishOrder(ctx, model.OrderMessage{OrderNo: "SK2", ActivityID: 1, UserID: 1, Seq: 1}); err != nil {
		t.Fatalf("publish: %v", err)
	}
	if _, err := q.Consume(ctx, "c1", 10); err != nil {
		t.Fatalf("consume: %v", err)
	}
	for i := 0; i < 5; i++ {
		ds, err := q.Claim(ctx, "c1", 0, 10)
		if err != nil {
			t.Fatalf("claim: %v", err)
		}
		if len(ds) != 1 || ds[0].Msg.OrderNo != "SK2" {
			t.Fatalf("第 %d 轮重投应当拿回 SK2，实际 %+v", i, ds)
		}
	}
	if n := len(dlqEntries(t, rdb)); n != 0 {
		t.Fatalf("上限之内不该进死信，实际 %d 条", n)
	}
}

// 解不出来的消息：重试多少次都一样，直接转死信。
// 以前这里是"ACK 掉算了"，那等于把一笔已扣库存的订单悄悄丢掉。
func TestStreamParksUndecodableMessage(t *testing.T) {
	q, rdb, _ := newStreamFixture(t, 3)
	ctx := context.Background()

	if err := rdb.XAdd(ctx, &redis.XAddArgs{
		Stream: cache.OrderStream,
		Values: map[string]interface{}{"body": "{这不是 json"},
	}).Err(); err != nil {
		t.Fatalf("xadd: %v", err)
	}

	ds, err := q.Consume(ctx, "c1", 10)
	if err != nil {
		t.Fatalf("consume: %v", err)
	}
	if len(ds) != 0 {
		t.Fatalf("解不出来的消息不该交给业务，实际返回 %d 条", len(ds))
	}
	entries := dlqEntries(t, rdb)
	if len(entries) != 1 {
		t.Fatalf("死信里应当有 1 条，实际 %d 条", len(entries))
	}
	if got := entries[0].Values["reason"]; got != "decode_failed" {
		t.Fatalf("reason=%v，期望 decode_failed", got)
	}
	// 解不出来的消息是"看过一次就判死"，所以是 1，不是上限值。
	if got := entries[0].Values["attempts"]; got != "1" {
		t.Fatalf("attempts=%v，期望 1", got)
	}
	if body, _ := entries[0].Values["body"].(string); body != "{这不是 json" {
		t.Fatalf("原始 body 没留住: %q", body)
	}
	if n := pendingCount(t, rdb); n != 0 {
		t.Fatalf("PEL 应当清空，实际 %d 条", n)
	}
}

// 死信写不进去时，绝不能 ACK 原消息 —— 那是丢单。
// 用一个被占成 string 类型的 key 当死信 stream，XADD 必然 WRONGTYPE 失败。
func TestStreamParkFailureKeepsMessagePending(t *testing.T) {
	q, rdb, _ := newStreamFixture(t, 1)
	ctx := context.Background()
	if err := rdb.Set(ctx, cache.OrderDeadLetterStream, "占位", 0).Err(); err != nil {
		t.Fatalf("set: %v", err)
	}

	if err := q.PublishOrder(ctx, model.OrderMessage{OrderNo: "SK3", ActivityID: 1, UserID: 1, Seq: 1}); err != nil {
		t.Fatalf("publish: %v", err)
	}
	if _, err := q.Consume(ctx, "c1", 10); err != nil {
		t.Fatalf("consume: %v", err)
	}
	for i := 0; i < 5; i++ {
		if _, err := q.Claim(ctx, "c1", 0, 10); err != nil {
			t.Fatalf("claim: %v", err)
		}
	}
	if n := pendingCount(t, rdb); n != 1 {
		t.Fatalf("死信写不进去时消息必须留在 PEL，实际剩 %d 条", n)
	}
}
