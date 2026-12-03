package cache

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
)

func NewClient(addr, pass string, db int) *redis.Client {
	return redis.NewClient(&redis.Options{
		Addr:         addr,
		Password:     pass,
		DB:           db,
		PoolSize:     200,
		MinIdleConns: 20,
		DialTimeout:  2 * time.Second,
		ReadTimeout:  300 * time.Millisecond, // 秒杀链路宁可快速失败，不要拖住连接
		WriteTimeout: 300 * time.Millisecond,
	})
}

// Preheat 把活动库存写进 Redis。sold 用 HSETNX 避免重复预热把已卖数清零。
func Preheat(ctx context.Context, c redis.Cmdable, activityID, total int64) error {
	key := StockKey(activityID)
	if err := c.HSet(ctx, key, "total", total).Err(); err != nil {
		return err
	}
	return c.HSetNX(ctx, key, "sold", 0).Err()
}

// Rebuild 用数据库里的有效订单数重建缓存库存。
// Redis 丢数据（主从切换、未开持久化）后必须走这里，而不是相信内存里的残值。
func Rebuild(ctx context.Context, c redis.Cmdable, activityID, total, soldFromDB int64) error {
	return c.HSet(ctx, StockKey(activityID), "total", total, "sold", soldFromDB).Err()
}

type StockView struct {
	Total  int64 `json:"total"`
	Sold   int64 `json:"sold"`
	Remain int64 `json:"remain"`
	// Exists 区分"库存为 0"和"库存根本没预热"——
	// 后者不能当成售罄，必须让请求走到 Lua 去触发按数据库重建。
	Exists bool `json:"exists"`
}

func ReadStock(ctx context.Context, c redis.Cmdable, activityID int64) (StockView, error) {
	vals, err := c.HMGet(ctx, StockKey(activityID), "total", "sold").Result()
	if err != nil {
		return StockView{}, err
	}
	v := StockView{Total: toInt64(vals[0]), Sold: toInt64(vals[1]), Exists: vals[0] != nil}
	v.Remain = v.Total - v.Sold
	if v.Remain < 0 {
		v.Remain = 0
	}
	return v, nil
}

func toInt64(v interface{}) int64 {
	s, ok := v.(string)
	if !ok {
		return 0
	}
	var n int64
	for _, ch := range s {
		if ch < '0' || ch > '9' {
			return n
		}
		n = n*10 + int64(ch-'0')
	}
	return n
}
