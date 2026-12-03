package worker

import (
	"context"
	"log/slog"
	"time"

	"github.com/bruce/go-seckill/internal/cache"
	"github.com/bruce/go-seckill/internal/errs"
	"github.com/bruce/go-seckill/internal/model"
	"github.com/bruce/go-seckill/internal/stock"
	"github.com/bruce/go-seckill/internal/store"
	"github.com/redis/go-redis/v9"
)

// PaymentGateway 支付网关。超时取消之前必须主动查一次单，
// 否则回调丢失时会把已付款的订单误取消。
type PaymentGateway interface {
	QueryPaid(ctx context.Context, orderNo string) (bool, error)
}

// NopGateway 默认实现：永远返回未支付。接真实网关时替换它。
type NopGateway struct{}

func (NopGateway) QueryPaid(context.Context, string) (bool, error) { return false, nil }

// CancelWorker 超时未支付自动取消并回补库存。
// 两个关键点：
//  1. 取消前必须主动查一次支付网关，否则支付回调丢失时会误取消已付款订单。
//  2. 取消用状态机 CAS（只有 待支付 -> 已取消 成功的那次才回补），
//     所以任务重复执行、多实例并行都不会重复回补。
type CancelWorker struct {
	store    store.Store
	stock    *stock.Manager
	redis    stock.Client
	gateway  PaymentGateway
	interval time.Duration
	log      *slog.Logger

	activities func(ctx context.Context) []int64
}

func NewCancelWorker(st store.Store, sm *stock.Manager, rdb stock.Client,
	gw PaymentGateway, interval time.Duration, log *slog.Logger,
	activities func(ctx context.Context) []int64) *CancelWorker {
	if interval <= 0 {
		interval = time.Second
	}
	return &CancelWorker{store: st, stock: sm, redis: rdb, gateway: gw,
		interval: interval, log: log, activities: activities}
}

func (w *CancelWorker) Run(ctx context.Context) {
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

func (w *CancelWorker) Tick(ctx context.Context) {
	now := time.Now().Unix()
	for _, actID := range w.activities(ctx) {
		dues, err := w.redis.ZRangeByScore(ctx, cache.DelayKey(actID), &redis.ZRangeBy{
			Min: "0", Max: itoa(now), Count: 200,
		}).Result()
		if err != nil {
			w.log.Error("scan delay zset failed", "activity_id", actID, "err", err)
			continue
		}
		for _, orderNo := range dues {
			w.cancelOne(ctx, actID, orderNo)
		}
	}
}

func (w *CancelWorker) cancelOne(ctx context.Context, activityID int64, orderNo string) {
	o, err := w.store.GetOrder(ctx, orderNo)
	if err != nil {
		if errs.As(err).Code == errs.CodeOrderNotFound {
			// 还没落库，归对账任务管（它会重投或到期回补），这里不碰。
			return
		}
		w.log.Error("load order failed", "order_no", orderNo, "err", err)
		return
	}

	if o.Status != model.OrderPending {
		w.redis.ZRem(ctx, cache.DelayKey(activityID), orderNo)
		return
	}

	// 回调可能丢了，取消前强制查单。
	if paid, err := w.gateway.QueryPaid(ctx, orderNo); err == nil && paid {
		if ok, err := w.store.MarkPaid(ctx, orderNo); err == nil && ok {
			w.log.Warn("order paid but callback lost, recovered", "order_no", orderNo)
			_ = w.stock.Confirm(ctx, activityID, orderNo)
			return
		}
	}

	ok, err := w.store.MarkCanceled(ctx, orderNo)
	if err != nil {
		w.log.Error("cancel order failed", "order_no", orderNo, "err", err)
		return
	}
	if !ok {
		// 状态已被别人改掉（支付成功 / 已取消），不回补。
		w.redis.ZRem(ctx, cache.DelayKey(activityID), orderNo)
		return
	}

	reverted, err := w.stock.Revert(ctx, activityID, o.UserID, orderNo, 24*time.Hour)
	if err != nil {
		w.log.Error("revert stock failed", "order_no", orderNo, "err", err)
		return
	}
	if reverted {
		_ = w.store.AddStockLog(ctx, &model.StockLog{
			ActivityID: activityID, OrderNo: orderNo, Delta: 1, Reason: "revert_timeout",
		})
		w.log.Info("order canceled and stock reverted", "order_no", orderNo)
	}
}

func itoa(n int64) string {
	if n == 0 {
		return "0"
	}
	var buf [24]byte
	i := len(buf)
	neg := n < 0
	if neg {
		n = -n
	}
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}
