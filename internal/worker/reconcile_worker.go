package worker

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/bruce/go-seckill/internal/cache"
	"github.com/bruce/go-seckill/internal/errs"
	"github.com/bruce/go-seckill/internal/model"
	"github.com/bruce/go-seckill/internal/queue"
	"github.com/bruce/go-seckill/internal/stock"
	"github.com/bruce/go-seckill/internal/store"
	"github.com/redis/go-redis/v9"
)

// ReconcileWorker 兜底任务，做两件事：
//
//  1. 扫本地消息表（Redis zset）：占位超过 grace 还没落库的订单重新投递消息；
//     超过 deadline 仍未落库的，回补库存并作废，防止库存被"幽灵订单"永久占住。
//  2. 库存对账：比较 Redis 的 sold 和数据库的有效订单数。
//     只有 redis.sold >= db 才是安全方向；反过来说明可能已经超卖，必须立刻告警并以数据库为准校准。
type ReconcileWorker struct {
	store    store.Store
	stock    *stock.Manager
	redis    stock.Client
	producer queue.Producer
	log      *slog.Logger

	interval time.Duration
	grace    time.Duration
	deadline time.Duration
	// 缓存比数据库多扣多少条以内算正常（在途占位 + 刚取消未回补）
	driftAlert int64

	activities func(ctx context.Context) []*model.Activity
}

func NewReconcileWorker(st store.Store, sm *stock.Manager, rdb stock.Client, p queue.Producer,
	interval, grace, deadline time.Duration, log *slog.Logger,
	activities func(ctx context.Context) []*model.Activity) *ReconcileWorker {
	if interval <= 0 {
		interval = 30 * time.Second
	}
	return &ReconcileWorker{
		store: st, stock: sm, redis: rdb, producer: p, log: log,
		interval: interval, grace: grace, deadline: deadline,
		driftAlert: 100, activities: activities,
	}
}

func (w *ReconcileWorker) Run(ctx context.Context) {
	t := time.NewTicker(w.interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			w.Tick(ctx)
		}
	}
}

func (w *ReconcileWorker) Tick(ctx context.Context) {
	for _, act := range w.activities(ctx) {
		w.drainPending(ctx, act)
		w.checkStock(ctx, act)
	}
}

// drainPending 处理"扣减成功但订单没落库"的所有情况（投递失败、消费者崩溃、DB 抖动）。
func (w *ReconcileWorker) drainPending(ctx context.Context, act *model.Activity) {
	now := time.Now()
	cutoff := now.Add(-w.grace).Unix()
	items, err := w.redis.ZRangeByScoreWithScores(ctx, cache.PendingKey(act.ID), &redis.ZRangeBy{
		Min: "0", Max: itoa(cutoff), Count: 200,
	}).Result()
	if err != nil {
		w.log.Error("scan pending failed", "activity_id", act.ID, "err", err)
		return
	}

	for _, it := range items {
		orderNo, _ := it.Member.(string)
		if orderNo == "" {
			continue
		}
		// 已经落库了，占位是残留，直接清掉。
		if _, err := w.store.GetOrder(ctx, orderNo); err == nil {
			_ = cache.LandedScript.Run(ctx, w.redis,
				[]string{cache.PendingKey(act.ID), cache.PayloadKey(act.ID)}, orderNo).Err()
			continue
		} else if errs.As(err).Code != errs.CodeOrderNotFound {
			continue // DB 本身有问题，下一轮再说
		}

		age := now.Sub(time.Unix(int64(it.Score), 0))
		if age < w.deadline {
			w.republish(ctx, act.ID, orderNo)
			continue
		}

		// 超过最后期限还没落库：回补库存并作废，宁可少卖也不让库存被永久占住。
		msg, ok := w.payload(ctx, act.ID, orderNo)
		userID := int64(0)
		if ok {
			userID = msg.UserID
		}
		reverted, err := w.stock.Revert(ctx, act.ID, userID, orderNo, 24*time.Hour)
		if err != nil {
			w.log.Error("revert undelivered failed", "order_no", orderNo, "err", err)
			continue
		}
		if reverted {
			_ = w.store.AddStockLog(ctx, &model.StockLog{
				ActivityID: act.ID, OrderNo: orderNo, Delta: 1, Reason: "revert_undelivered",
			})
			w.log.Warn("undelivered order reverted", "order_no", orderNo, "age", age.String())
		}
	}
}

func (w *ReconcileWorker) republish(ctx context.Context, activityID int64, orderNo string) {
	msg, ok := w.payload(ctx, activityID, orderNo)
	if !ok {
		return
	}
	if err := w.producer.PublishOrder(ctx, msg); err != nil {
		w.log.Error("republish failed", "order_no", orderNo, "err", err)
		return
	}
	w.log.Warn("order message republished", "order_no", orderNo)
}

func (w *ReconcileWorker) payload(ctx context.Context, activityID int64, orderNo string) (model.OrderMessage, bool) {
	raw, err := w.redis.HGet(ctx, cache.PayloadKey(activityID), orderNo).Result()
	if err != nil {
		return model.OrderMessage{}, false
	}
	var msg model.OrderMessage
	if err := json.Unmarshal([]byte(raw), &msg); err != nil {
		return model.OrderMessage{}, false
	}
	return msg, true
}

func (w *ReconcileWorker) checkStock(ctx context.Context, act *model.Activity) {
	view, err := cache.ReadStock(ctx, w.redis, act.ID)
	if err != nil {
		return
	}
	dbValid, err := w.store.CountValidOrders(ctx, act.ID)
	if err != nil {
		return
	}

	switch {
	case view.Sold < dbValid:
		// 危险方向：缓存少扣了，继续放行就会超卖。立刻以数据库为准校准。
		w.log.Error("stock drift DANGEROUS, rebuilding from db",
			"activity_id", act.ID, "redis_sold", view.Sold, "db_valid", dbValid)
		if err := cache.Rebuild(ctx, w.redis, act.ID, act.TotalStock, dbValid); err != nil {
			w.log.Error("rebuild failed", "activity_id", act.ID, "err", err)
		}
	case view.Sold-dbValid > w.driftAlert:
		// 安全方向（少卖），但差得太多说明落库或回补在堆积，需要告警。
		w.log.Warn("stock drift high", "activity_id", act.ID,
			"redis_sold", view.Sold, "db_valid", dbValid, "drift", view.Sold-dbValid)
	}

	// 活动已结束：强校准一次，把在途占位造成的"幽灵库存"释放掉。
	if act.Window(time.Now()) == model.WindowEnded && view.Sold != dbValid {
		w.log.Info("activity ended, final calibration",
			"activity_id", act.ID, "redis_sold", view.Sold, "db_valid", dbValid)
		_ = cache.Rebuild(ctx, w.redis, act.ID, act.TotalStock, dbValid)
	}
}
