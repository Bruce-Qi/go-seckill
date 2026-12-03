// Package worker 异步落库、超时取消、对账三类后台任务。
package worker

import (
	"context"
	"log/slog"
	"time"

	"github.com/bruce/go-seckill/internal/cache"
	"github.com/bruce/go-seckill/internal/model"
	"github.com/bruce/go-seckill/internal/queue"
	"github.com/bruce/go-seckill/internal/stock"
	"github.com/bruce/go-seckill/internal/store"
)

// OrderWorker 消费下单消息并落库。
// 幂等靠 orders 表的 UNIQUE(activity_id,user_id,seq)，重复消费不会产生第二张单。
type OrderWorker struct {
	name     string
	consumer queue.Consumer
	store    store.Store
	redis    stock.Client
	log      *slog.Logger
}

func NewOrderWorker(name string, c queue.Consumer, st store.Store, rdb stock.Client, log *slog.Logger) *OrderWorker {
	return &OrderWorker{name: name, consumer: c, store: st, redis: rdb, log: log}
}

func (w *OrderWorker) Run(ctx context.Context) {
	claimTick := time.NewTicker(10 * time.Second)
	defer claimTick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-claimTick.C:
			// 回收上一个消费者崩溃后卡在 PEL 里的消息。
			if ds, err := w.consumer.Claim(ctx, w.name, 30_000, 100); err == nil {
				w.handle(ctx, ds)
			}
		default:
			ds, err := w.consumer.Consume(ctx, w.name, 100)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				w.log.Error("consume failed", "err", err)
				time.Sleep(200 * time.Millisecond)
				continue
			}
			w.handle(ctx, ds)
		}
	}
}

func (w *OrderWorker) handle(ctx context.Context, ds []queue.Delivery) {
	for _, d := range ds {
		if d.Msg.OrderNo == "" {
			// 兜底分支：队列层已经把解不出来的消息转进死信了（见 queue 包的 park），
			// 正常情况下不会走到这里。真走到了也不能留着它卡住位点。
			_ = w.consumer.Ack(ctx, d.ID)
			continue
		}
		if err := w.land(ctx, d.Msg); err != nil {
			// 不 ACK，留在 PEL / 水位上由 Claim 重投；
			// 重投满 MaxAttempts 次后由队列层转死信，库存最终由对账任务兜底。
			w.log.Error("land order failed", "order_no", d.Msg.OrderNo, "err", err)
			continue
		}
		_ = w.consumer.Ack(ctx, d.ID)
	}
}

func (w *OrderWorker) land(ctx context.Context, msg model.OrderMessage) error {
	return Land(ctx, w.store, w.redis, msg)
}

// Land 把一条下单消息落成订单。抽成函数是为了让"同步落库"的降级路径
// 和单元测试复用同一套幂等逻辑。
func Land(ctx context.Context, st store.Store, rdb stock.Client, msg model.OrderMessage) error {
	o := &model.Order{
		OrderNo:     msg.OrderNo,
		ActivityID:  msg.ActivityID,
		UserID:      msg.UserID,
		Seq:         msg.Seq,
		Status:      model.OrderPending,
		AmountCents: msg.AmountCents,
		CreatedAt:   time.UnixMilli(msg.CreatedAtMs),
	}
	inserted, err := st.CreateOrder(ctx, o)
	if err != nil {
		return err
	}
	if inserted {
		_ = st.AddStockLog(ctx, &model.StockLog{
			ActivityID: msg.ActivityID, OrderNo: msg.OrderNo, Delta: -1, Reason: "deduct",
		})
	}
	// 落库成功，撤掉本地消息表占位；延迟取消登记要留着。
	return cache.LandedScript.Run(ctx, rdb,
		[]string{cache.PendingKey(msg.ActivityID), cache.PayloadKey(msg.ActivityID)},
		msg.OrderNo).Err()
}
