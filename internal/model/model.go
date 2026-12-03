package model

import "time"

// OrderStatus 订单状态机：待支付 -> 已支付 / 已取消，终态不可逆。
type OrderStatus int8

const (
	OrderPending  OrderStatus = 1 // 待支付
	OrderPaid     OrderStatus = 2 // 已支付
	OrderCanceled OrderStatus = 3 // 已取消
)

func (s OrderStatus) String() string {
	switch s {
	case OrderPending:
		return "待支付"
	case OrderPaid:
		return "已支付"
	case OrderCanceled:
		return "已取消"
	}
	return "未知"
}

type Activity struct {
	ID           int64     `json:"id"`
	Title        string    `json:"title"`
	SKU          string    `json:"sku"`
	TotalStock   int64     `json:"total_stock"`
	PerUserLimit int64     `json:"per_user_limit"`
	PriceCents   int64     `json:"price_cents"`
	StartAt      time.Time `json:"start_at"`
	EndAt        time.Time `json:"end_at"`
	CreatedAt    time.Time `json:"created_at"`
}

// WindowState 活动时间窗状态。
type WindowState int

const (
	WindowOpen WindowState = iota
	WindowNotStarted
	WindowEnded
)

// Window 返回活动是否处于可抢购的时间窗内。
func (a *Activity) Window(now time.Time) WindowState {
	if now.Before(a.StartAt) {
		return WindowNotStarted
	}
	if !now.Before(a.EndAt) {
		return WindowEnded
	}
	return WindowOpen
}

type Order struct {
	OrderNo     string      `json:"order_no"`
	ActivityID  int64       `json:"activity_id"`
	UserID      int64       `json:"user_id"`
	Seq         int64       `json:"seq"` // 该用户在本活动内的第几件，和 activity_id+user_id 组成唯一索引
	Status      OrderStatus `json:"status"`
	StatusText  string      `json:"status_text"`
	AmountCents int64       `json:"amount_cents"`
	CreatedAt   time.Time   `json:"created_at"`
	PaidAt      *time.Time  `json:"paid_at,omitempty"`
	CanceledAt  *time.Time  `json:"canceled_at,omitempty"`
}

// StockLog 库存流水，回补/扣减各一条，用于对账和排查。
type StockLog struct {
	ID         int64
	ActivityID int64
	OrderNo    string
	Delta      int64  // -1 扣减，+1 回补
	Reason     string // deduct / revert_timeout / revert_failed
	CreatedAt  time.Time
}

// OrderMessage 投递到队列的下单消息。
type OrderMessage struct {
	OrderNo     string `json:"order_no"`
	ActivityID  int64  `json:"activity_id"`
	UserID      int64  `json:"user_id"`
	Seq         int64  `json:"seq"`
	AmountCents int64  `json:"amount_cents"`
	CreatedAtMs int64  `json:"created_at_ms"`
}
