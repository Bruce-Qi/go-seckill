package queue

import (
	"context"
	"testing"

	"github.com/bruce/go-seckill/internal/cache"
	"github.com/bruce/go-seckill/internal/model"
	"github.com/redis/go-redis/v9"
)

// parkByExhaustion 走真实路径把一条消息送进死信：发布 -> 投递 -> 一直不 ACK -> 次数耗尽。
// 不直接往死信 stream 里 XADD —— 那样测的是测试自己写的格式，不是生产代码写的格式。
func parkByExhaustion(t *testing.T, q *StreamQueue, rdb *redis.Client, maxAttempts int, orderNo string) {
	t.Helper()
	ctx := context.Background()
	if err := q.PublishOrder(ctx, model.OrderMessage{
		OrderNo: orderNo, ActivityID: 1, UserID: 7, Seq: 1,
	}); err != nil {
		t.Fatalf("publish %s: %v", orderNo, err)
	}
	if _, err := q.Consume(ctx, "c1", 10); err != nil {
		t.Fatalf("consume %s: %v", orderNo, err)
	}
	before := len(dlqEntries(t, rdb))
	for round := 1; round <= maxAttempts+3; round++ {
		if _, err := q.Claim(ctx, "c1", 0, 10); err != nil {
			t.Fatalf("claim %s 第 %d 轮: %v", orderNo, round, err)
		}
		if len(dlqEntries(t, rdb)) > before {
			return
		}
	}
	t.Fatalf("%s 重试耗尽后没有进死信", orderNo)
}

// 还没有死信的时候，接口要返回"空"，不是报错也不是 null。
// 运维看到的应当是"干净"，而不是一个看不懂的错误。
func TestStreamDeadLettersEmpty(t *testing.T) {
	q, _, _ := newStreamFixture(t, 3)

	page, err := q.DeadLetters(context.Background(), 0)
	if err != nil {
		t.Fatalf("查死信: %v", err)
	}
	if page.Backend != "redis" || page.Name != cache.OrderDeadLetterStream {
		t.Fatalf("后端信息不对: %+v", page)
	}
	if page.Total != 0 {
		t.Fatalf("Total=%d，期望 0", page.Total)
	}
	// Items 必须是空切片而不是 nil：序列化成 JSON 时 nil 是 null，
	// 调用方得多写一层判空。
	if page.Items == nil || len(page.Items) != 0 {
		t.Fatalf("Items=%#v，期望空切片", page.Items)
	}
}

// 最新失败的那条要排在最前面 —— 排查永远是从"刚刚出了什么事"开始的。
func TestStreamDeadLettersNewestFirst(t *testing.T) {
	const maxAttempts = 2
	q, rdb, _ := newStreamFixture(t, maxAttempts)

	parkByExhaustion(t, q, rdb, maxAttempts, "SK-OLD")
	parkByExhaustion(t, q, rdb, maxAttempts, "SK-NEW")

	page, err := q.DeadLetters(context.Background(), 10)
	if err != nil {
		t.Fatalf("查死信: %v", err)
	}
	if page.Total != 2 || len(page.Items) != 2 {
		t.Fatalf("Total=%d Items=%d，期望都是 2", page.Total, len(page.Items))
	}
	if page.Items[0].OrderNo != "SK-NEW" || page.Items[1].OrderNo != "SK-OLD" {
		t.Fatalf("顺序不对：%s, %s（期望 SK-NEW 在前）",
			page.Items[0].OrderNo, page.Items[1].OrderNo)
	}

	it := page.Items[0]
	if it.Reason != "retry_exhausted" {
		t.Fatalf("reason=%q，期望 retry_exhausted", it.Reason)
	}
	if it.Attempts != maxAttempts {
		t.Fatalf("attempts=%d，期望 %d", it.Attempts, maxAttempts)
	}
	// 这三个字段少一个，死信就从"证据"退化成"一行日志"：
	// body 用来补单，origin 用来回查原队列现场，parked_at 用来对时间线。
	if it.Body == "" {
		t.Fatal("死信没带原始消息体")
	}
	if it.Origin == "" {
		t.Fatal("死信没带原消息在源队列里的位置")
	}
	if it.ParkedAt == "" {
		t.Fatal("死信没带转投时间")
	}
	if it.ID == "" {
		t.Fatal("死信记录没有自己的位置标识")
	}
}

// limit 只限制返回条数，不能顺带把总数也改小：
// 运维看到 3 条里的 2 条是可以的，看到"一共就 2 条"就是被骗了。
func TestStreamDeadLettersLimitDoesNotHideTotal(t *testing.T) {
	const maxAttempts = 2
	q, rdb, _ := newStreamFixture(t, maxAttempts)

	for _, no := range []string{"SK1", "SK2", "SK3"} {
		parkByExhaustion(t, q, rdb, maxAttempts, no)
	}

	page, err := q.DeadLetters(context.Background(), 2)
	if err != nil {
		t.Fatalf("查死信: %v", err)
	}
	if len(page.Items) != 2 {
		t.Fatalf("返回 %d 条，期望 2 条", len(page.Items))
	}
	if page.Total != 3 {
		t.Fatalf("Total=%d，期望 3（limit 不该改总数）", page.Total)
	}
}

// 解不出来的消息同样要查得到，而且必须带着原始 body ——
// 正是这种消息最需要人看一眼才知道是哪儿写坏了。
func TestStreamDeadLettersShowsUndecodable(t *testing.T) {
	q, rdb, _ := newStreamFixture(t, 3)
	ctx := context.Background()

	const garbage = `{"order_no":`
	if err := rdb.XAdd(ctx, &redis.XAddArgs{
		Stream: cache.OrderStream,
		Values: map[string]interface{}{"body": garbage},
	}).Err(); err != nil {
		t.Fatalf("写坏消息: %v", err)
	}
	if _, err := q.Consume(ctx, "c1", 10); err != nil {
		t.Fatalf("consume: %v", err)
	}

	page, err := q.DeadLetters(ctx, 10)
	if err != nil {
		t.Fatalf("查死信: %v", err)
	}
	if len(page.Items) != 1 {
		t.Fatalf("死信里有 %d 条，期望 1 条", len(page.Items))
	}
	it := page.Items[0]
	if it.Reason != "decode_failed" {
		t.Fatalf("reason=%q，期望 decode_failed", it.Reason)
	}
	if it.OrderNo != "" {
		t.Fatalf("order_no=%q，解不出来的消息这里应当为空", it.OrderNo)
	}
	if it.Body != garbage {
		t.Fatalf("body=%q，期望原样保留 %q", it.Body, garbage)
	}
}

// limit 的边界：0 走默认，超过上限要被压回去，不能让一次查询把整个死信拉进内存。
func TestDeadLetterLimitClamped(t *testing.T) {
	cases := []struct {
		in   int64
		want int64
	}{
		{0, 100}, {-5, 100}, {1, 1}, {999, 999}, {1000, 1000}, {5000, 1000},
	}
	for _, c := range cases {
		if got := deadLetterLimit(c.in); got != c.want {
			t.Fatalf("deadLetterLimit(%d)=%d，期望 %d", c.in, got, c.want)
		}
	}
}
