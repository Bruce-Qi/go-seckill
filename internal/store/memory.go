package store

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/bruce/go-seckill/internal/errs"
	"github.com/bruce/go-seckill/internal/model"
)

// Memory 仅用于单元测试和本地 demo（SK_STORE=memory）。
// 生产必须用 MySQL —— 验收标准要求"服务重启后数据仍然正确"。
type Memory struct {
	mu         sync.RWMutex
	activities map[int64]*model.Activity
	orders     map[string]*model.Order
	userSeq    map[string]string // activityID:userID:seq -> orderNo，模拟唯一索引
	logs       []*model.StockLog
	nextID     int64
}

func NewMemory() *Memory {
	return &Memory{
		activities: map[int64]*model.Activity{},
		orders:     map[string]*model.Order{},
		userSeq:    map[string]string{},
	}
}

func (m *Memory) CreateActivity(_ context.Context, a *model.Activity) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if a.ID == 0 {
		m.nextID++
		a.ID = m.nextID
	}
	if a.ID > m.nextID {
		m.nextID = a.ID
	}
	a.CreatedAt = time.Now()
	cp := *a
	m.activities[a.ID] = &cp
	return nil
}

func (m *Memory) GetActivity(_ context.Context, id int64) (*model.Activity, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	a, ok := m.activities[id]
	if !ok {
		return nil, errs.ErrActivityNotFound
	}
	cp := *a
	return &cp, nil
}

func (m *Memory) ListActivities(_ context.Context) ([]*model.Activity, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]*model.Activity, 0, len(m.activities))
	for _, a := range m.activities {
		cp := *a
		out = append(out, &cp)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

func (m *Memory) CreateOrder(_ context.Context, o *model.Order) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if existing, ok := m.orders[o.OrderNo]; ok {
		if existing.ActivityID == o.ActivityID && existing.UserID == o.UserID && existing.Seq == o.Seq {
			return false, nil // 同一条消息被重复消费，幂等
		}
		// 同一个订单号落到了不同的单上：发号器撞车了。
		// 绝不能当成"已落库"吞掉，否则这一单会凭空消失。
		return false, errs.ErrOrderNoConflict
	}
	k := seqKey(o.ActivityID, o.UserID, o.Seq)
	if _, ok := m.userSeq[k]; ok {
		return false, nil // 唯一索引冲突
	}
	cp := *o
	if cp.CreatedAt.IsZero() {
		cp.CreatedAt = time.Now()
	}
	m.orders[o.OrderNo] = &cp
	m.userSeq[k] = o.OrderNo
	return true, nil
}

func (m *Memory) GetOrder(_ context.Context, orderNo string) (*model.Order, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	o, ok := m.orders[orderNo]
	if !ok {
		return nil, errs.ErrOrderNotFound
	}
	cp := *o
	cp.StatusText = cp.Status.String()
	return &cp, nil
}

func (m *Memory) ListOrdersByUser(_ context.Context, userID int64) ([]*model.Order, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []*model.Order
	for _, o := range m.orders {
		if o.UserID == userID {
			cp := *o
			cp.StatusText = cp.Status.String()
			out = append(out, &cp)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].CreatedAt.Before(out[j].CreatedAt) })
	return out, nil
}

func (m *Memory) MarkPaid(_ context.Context, orderNo string) (bool, error) {
	return m.cas(orderNo, model.OrderPaid)
}

func (m *Memory) MarkCanceled(_ context.Context, orderNo string) (bool, error) {
	return m.cas(orderNo, model.OrderCanceled)
}

func (m *Memory) cas(orderNo string, to model.OrderStatus) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	o, ok := m.orders[orderNo]
	if !ok {
		return false, errs.ErrOrderNotFound
	}
	if o.Status != model.OrderPending {
		return false, nil
	}
	now := time.Now()
	o.Status = to
	if to == model.OrderPaid {
		o.PaidAt = &now
	} else {
		o.CanceledAt = &now
	}
	return true, nil
}

func (m *Memory) CountValidOrders(_ context.Context, activityID int64) (int64, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var n int64
	for _, o := range m.orders {
		if o.ActivityID == activityID && o.Status != model.OrderCanceled {
			n++
		}
	}
	return n, nil
}

func (m *Memory) AddStockLog(_ context.Context, log *model.StockLog) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.logs = append(m.logs, log)
	return nil
}

func (m *Memory) StockLogs() []*model.StockLog {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]*model.StockLog, len(m.logs))
	copy(out, m.logs)
	return out
}

func seqKey(activityID, userID, seq int64) string {
	return itoa(activityID) + ":" + itoa(userID) + ":" + itoa(seq)
}

func itoa(n int64) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var buf [24]byte
	i := len(buf)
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
