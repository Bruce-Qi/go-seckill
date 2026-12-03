package store

import (
	"context"
	"testing"

	"github.com/bruce/go-seckill/internal/errs"
	"github.com/bruce/go-seckill/internal/model"
)

// 同一条消息重复消费是幂等的；但同一个订单号落到不同的单上必须报错，
// 不能当成"已落库"吞掉 —— 那样这一单会凭空消失，库存却已经扣了。
func TestCreateOrderDistinguishesRetryFromOrderNoCollision(t *testing.T) {
	m := NewMemory()
	ctx := context.Background()
	first := &model.Order{OrderNo: "SK1", ActivityID: 1, UserID: 10, Seq: 1, Status: model.OrderPending}

	inserted, err := m.CreateOrder(ctx, first)
	if err != nil || !inserted {
		t.Fatalf("首次落库 inserted=%v err=%v", inserted, err)
	}

	// 同一条消息重复消费
	inserted, err = m.CreateOrder(ctx, first)
	if err != nil || inserted {
		t.Fatalf("重复消费应幂等: inserted=%v err=%v", inserted, err)
	}

	// 订单号撞车：同号，但是另一个用户的单
	collide := &model.Order{OrderNo: "SK1", ActivityID: 1, UserID: 11, Seq: 1, Status: model.OrderPending}
	inserted, err = m.CreateOrder(ctx, collide)
	if inserted {
		t.Fatalf("撞车的单不该被插入")
	}
	if errs.As(err).Code != errs.CodeOrderNoConflict {
		t.Fatalf("err = %v, 期望订单号冲突", err)
	}
}

// 同一用户同一 seq 已有单时，第二个不同订单号被唯一索引拦下，
// 这是防超卖的最后一道物理防线，属于正常幂等，不报错。
func TestCreateOrderUniqueUserSeqIsIdempotent(t *testing.T) {
	m := NewMemory()
	ctx := context.Background()
	if _, err := m.CreateOrder(ctx, &model.Order{
		OrderNo: "SK1", ActivityID: 1, UserID: 10, Seq: 1, Status: model.OrderPending}); err != nil {
		t.Fatalf("首次落库: %v", err)
	}
	inserted, err := m.CreateOrder(ctx, &model.Order{
		OrderNo: "SK2", ActivityID: 1, UserID: 10, Seq: 1, Status: model.OrderPending})
	if err != nil {
		t.Fatalf("唯一索引拦下不应报错: %v", err)
	}
	if inserted {
		t.Fatalf("同一用户同一 seq 不该插入第二单")
	}
}
