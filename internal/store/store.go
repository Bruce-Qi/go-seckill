// Package store 持久化层。订单表的唯一索引是防超卖的最后一道物理防线。
package store

import (
	"context"

	"github.com/bruce/go-seckill/internal/model"
)

type Store interface {
	CreateActivity(ctx context.Context, a *model.Activity) error
	GetActivity(ctx context.Context, id int64) (*model.Activity, error)
	ListActivities(ctx context.Context) ([]*model.Activity, error)

	// CreateOrder 必须幂等：靠 UNIQUE(activity_id,user_id,seq) 吃掉重复消费。
	// 返回 inserted=false 表示这条订单之前已经落过库。
	CreateOrder(ctx context.Context, o *model.Order) (inserted bool, err error)
	GetOrder(ctx context.Context, orderNo string) (*model.Order, error)
	ListOrdersByUser(ctx context.Context, userID int64) ([]*model.Order, error)

	// MarkPaid / MarkCanceled 都是状态机 CAS：只在当前状态为待支付时才改，
	// 返回 false 表示状态已经变过了，调用方据此判断自己是不是"赢家"。
	MarkPaid(ctx context.Context, orderNo string) (bool, error)
	MarkCanceled(ctx context.Context, orderNo string) (bool, error)

	// CountValidOrders 统计有效订单（待支付 + 已支付），对账以它为准。
	CountValidOrders(ctx context.Context, activityID int64) (int64, error)

	AddStockLog(ctx context.Context, log *model.StockLog) error
}
