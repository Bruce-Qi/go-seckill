package worker

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/bruce/go-seckill/internal/cache"
	"github.com/bruce/go-seckill/internal/model"
	"github.com/bruce/go-seckill/internal/queue"
	"github.com/bruce/go-seckill/internal/stock"
	"github.com/bruce/go-seckill/internal/store"
	"github.com/redis/go-redis/v9"
)

// 转死信只解决"队列不再被卡住"，它并不把库存还回去。
// 库存归谁管？对账任务。这个测试把整条链路串起来验证：
//
//	扣库存 -> 消息怎么都落不了库 -> 转死信 -> 对账任务回补库存 + 留下流水
//
// 如果这条链断了，死信就变成了"少卖"的黑洞：库存被一笔永远不存在的订单占着。
func TestParkedOrderStockIsRevertedByReconciler(t *testing.T) {
	ctx := context.Background()
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))

	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	st := store.NewMemory()
	act := &model.Activity{
		ID: 1, Title: "测试", SKU: "SKU-1", TotalStock: 10, PerUserLimit: 1,
		StartAt: time.Now().Add(-time.Minute), EndAt: time.Now().Add(time.Hour),
	}
	if err := st.CreateActivity(ctx, act); err != nil {
		t.Fatalf("create activity: %v", err)
	}
	if err := cache.Preheat(ctx, rdb, act.ID, act.TotalStock); err != nil {
		t.Fatalf("preheat: %v", err)
	}

	sm := stock.NewManager(rdb, stock.Options{InstanceCount: 1, LocalBucketRatio: 1})
	q := queue.NewStreamQueueWith(rdb, queue.StreamOptions{MaxAttempts: 1, Log: quiet})
	if err := q.EnsureGroup(ctx); err != nil {
		t.Fatalf("ensure group: %v", err)
	}

	// 1) 扣库存：Lua 里同时写下本地消息表占位
	const orderNo = "SK-DLQ-1"
	res, err := sm.Deduct(ctx, stock.DeductRequest{
		ActivityID: act.ID, UserID: 42, RequestID: "req-dlq-1", OrderNo: orderNo,
		PerUserLimit: act.PerUserLimit, Payload: `{"order_no":"SK-DLQ-1"}`,
		PayTTL: time.Minute, IdemTTL: 10 * time.Minute,
	})
	if err != nil {
		t.Fatalf("deduct: %v", err)
	}
	if res.Code != stock.CodeOK {
		t.Fatalf("扣减应当成功，实际 code=%v", res.Code)
	}
	if got := soldNow(t, rdb, act.ID); got != 1 {
		t.Fatalf("扣减后 sold 应为 1，实际 %d", got)
	}

	// 2) 消息投出去，但业务永远处理不成功（永不 ACK）
	if err := q.PublishOrder(ctx, model.OrderMessage{
		OrderNo: orderNo, ActivityID: act.ID, UserID: 42, Seq: 1,
	}); err != nil {
		t.Fatalf("publish: %v", err)
	}
	if _, err := q.Consume(ctx, "c1", 10); err != nil {
		t.Fatalf("consume: %v", err)
	}

	// 3) 重试耗尽 -> 转死信
	var parked bool
	for i := 0; i < 10 && !parked; i++ {
		if _, err := q.Claim(ctx, "c1", 0, 10); err != nil {
			t.Fatalf("claim: %v", err)
		}
		n, err := rdb.XLen(ctx, cache.OrderDeadLetterStream).Result()
		if err != nil && err != redis.Nil {
			t.Fatalf("xlen dlq: %v", err)
		}
		parked = n > 0
	}
	if !parked {
		t.Fatal("消息没有进死信")
	}
	// 死信只放过了队列，库存还被占着 —— 这正是需要对账兜底的状态
	if got := soldNow(t, rdb, act.ID); got != 1 {
		t.Fatalf("转死信后 sold 仍应为 1（库存还被占着），实际 %d", got)
	}

	// 4) 对账任务：grace / deadline 都设 0，表示已过最后期限
	activities := func(context.Context) []*model.Activity { return []*model.Activity{act} }
	rw := NewReconcileWorker(st, sm, rdb, q, time.Second, 0, 0, quiet, activities)
	rw.Tick(ctx)

	if got := soldNow(t, rdb, act.ID); got != 0 {
		t.Fatalf("对账后库存应当回补到 sold=0，实际 %d —— 库存被幽灵订单占住了", got)
	}
	var found bool
	for _, l := range st.StockLogs() {
		if l.OrderNo == orderNo && l.Reason == "revert_undelivered" {
			found = true
		}
	}
	if !found {
		t.Fatalf("回补必须留下 revert_undelivered 流水，实际流水 %+v", st.StockLogs())
	}

	// 5) 再跑一轮对账不能把库存重复回补（Revert 有 SETNX 守卫）
	rw.Tick(ctx)
	if got := soldNow(t, rdb, act.ID); got != 0 {
		t.Fatalf("重复对账把库存多还了一次，sold=%d", got)
	}
}

func soldNow(t *testing.T, rdb redis.Cmdable, activityID int64) int64 {
	t.Helper()
	v, err := cache.ReadStock(context.Background(), rdb, activityID)
	if err != nil {
		t.Fatalf("read stock: %v", err)
	}
	return v.Sold
}
