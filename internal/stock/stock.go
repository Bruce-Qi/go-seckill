// Package stock 实现多级库存扣减：本地库存桶 -> Redis Lua 原子扣减。
// MySQL 不参与并发竞争，只在消费侧做二次校验和最终记录。
package stock

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/bruce/go-seckill/internal/cache"
	"github.com/redis/go-redis/v9"
)

// Client 同时需要普通命令和脚本能力，*redis.Client 天然满足。
type Client interface {
	redis.Cmdable
	redis.Scripter
}

type Code int

const (
	CodeOK Code = iota
	CodeSoldOut
	CodeLimitExceeded
	CodeRepeated
	CodeNotPreheated
	// CodeBusy 本机配额被在途请求打满，但 Redis 里可能还有货。
	// 这是可重试的背压，不是"售罄"——绝不能告诉用户卖完了，
	// 否则并发重试的客户端会在自己其实抢到了的情况下看到售罄。
	CodeBusy
)

type DeductRequest struct {
	ActivityID   int64
	UserID       int64
	RequestID    string
	OrderNo      string
	PerUserLimit int64
	Payload      string
	PayTTL       time.Duration
	IdemTTL      time.Duration
}

type DeductResult struct {
	Code    Code
	OrderNo string // 成功返回新订单号；重复请求返回首次的订单号
	Seq     int64
}

type Options struct {
	InstanceCount    int64
	LocalBucketRatio float64
	// 本地熔断：Redis 报过一次"库存不足"后，这段时间内同活动的请求直接拒，不再打 Redis。
	SoldOutCooldown time.Duration
}

type Manager struct {
	rdb  Client
	opts Options
	// 本地库存桶只在多实例部署下有意义（给每台机器切一份配额）。
	// 单实例时它的 quota 等于剩余库存、used 却按在途请求计数，
	// 结果会把"已抢完"误报成"请重试"，所以单实例直接关掉它，
	// 削峰交给下面那道本地熔断。
	bucketEnabled bool

	mu      sync.RWMutex
	buckets map[int64]*Bucket

	soldOutUntil sync.Map // activityID -> time.Time
}

func NewManager(rdb Client, opts Options) *Manager {
	if opts.LocalBucketRatio <= 0 || opts.LocalBucketRatio > 1 {
		opts.LocalBucketRatio = 0.8
	}
	if opts.InstanceCount < 1 {
		opts.InstanceCount = 1
	}
	if opts.InstanceCount == 1 {
		// 只有一台实例时没必要留共享缓冲，本机就该持有全部库存。
		opts.LocalBucketRatio = 1
	}
	if opts.SoldOutCooldown <= 0 {
		opts.SoldOutCooldown = 2 * time.Second
	}
	return &Manager{
		rdb: rdb, opts: opts,
		bucketEnabled: opts.InstanceCount > 1,
		buckets:       make(map[int64]*Bucket),
	}
}

func (m *Manager) Deduct(ctx context.Context, req DeductRequest) (DeductResult, error) {
	// 第 0 道：本地熔断。库存确认卖空后，洪峰不再触碰那段多 key 的 Lua，
	// 只花一次 GET 确认"这不是一次客户端重试"——重试必须拿到和首次一致的结果，
	// 不能因为活动卖完了就把已经抢到的人也回绝掉。
	if m.isSoldOut(req.ActivityID) {
		if orderNo, ok := m.LookupIdem(ctx, req.ActivityID, req.RequestID); ok {
			return DeductResult{Code: CodeRepeated, OrderNo: orderNo}, nil
		}
		return DeductResult{Code: CodeSoldOut}, nil
	}

	// 第 1 道：本地库存桶（多实例才启用），无锁 CAS，打空即快速失败。
	var bucket *Bucket
	if m.bucketEnabled {
		bucket = m.bucketFor(ctx, req.ActivityID)
		if !bucket.TryAcquire() {
			// 本机配额用完了，但 Redis 可能还有货，花一次往返问清楚再回答。
			return m.probe(ctx, req), nil
		}
	}

	now := time.Now()
	keys := []string{
		cache.StockKey(req.ActivityID),
		cache.UserKey(req.ActivityID),
		cache.IdemKey(req.ActivityID, req.RequestID),
		cache.PendingKey(req.ActivityID),
		cache.PayloadKey(req.ActivityID),
		cache.DelayKey(req.ActivityID),
	}
	args := []interface{}{
		req.UserID,
		req.OrderNo,
		req.PerUserLimit,
		int64(req.IdemTTL.Seconds()),
		now.Unix(),
		now.Add(req.PayTTL).Unix(),
		req.Payload,
	}

	// 第 2 道：唯一的扣减决策点。
	raw, err := cache.DeductScript.Run(ctx, m.rdb, keys, args...).Slice()
	if err != nil {
		release(bucket)
		return DeductResult{}, fmt.Errorf("deduct script: %w", err)
	}
	code, orderNo, seq, err := parseDeduct(raw)
	if err != nil {
		release(bucket)
		return DeductResult{}, err
	}

	if code != CodeOK {
		release(bucket) // 被 Redis 拒掉，归还本地配额
		if code == CodeSoldOut {
			m.markSoldOut(req.ActivityID)
		}
		return DeductResult{Code: code, OrderNo: orderNo}, nil
	}
	return DeductResult{Code: CodeOK, OrderNo: orderNo, Seq: seq}, nil
}

// Revert 回补库存。守卫 key 保证同一订单只回补一次，可被多个任务重复调用。
func (m *Manager) Revert(ctx context.Context, activityID, userID int64, orderNo string, guardTTL time.Duration) (bool, error) {
	keys := []string{
		cache.StockKey(activityID),
		cache.UserKey(activityID),
		cache.RevertGuardKey(activityID, orderNo),
		cache.PendingKey(activityID),
		cache.PayloadKey(activityID),
		cache.DelayKey(activityID),
	}
	n, err := cache.RevertScript.Run(ctx, m.rdb, keys, userID, orderNo, int64(guardTTL.Seconds())).Int()
	if err != nil {
		return false, err
	}
	if n == 1 {
		m.clearSoldOut(activityID) // 有库存回来了，解除本地熔断
	}
	return n == 1, nil
}

// probe 本地桶拒绝后的诚实回答：重试 -> 原结果，真没货 -> 售罄，还有货 -> 忙。
func (m *Manager) probe(ctx context.Context, req DeductRequest) DeductResult {
	raw, err := cache.ProbeScript.Run(ctx, m.rdb,
		[]string{cache.IdemKey(req.ActivityID, req.RequestID), cache.StockKey(req.ActivityID)},
	).Slice()
	if err != nil || len(raw) < 2 {
		return DeductResult{Code: CodeBusy}
	}
	orderNo, _ := raw[0].(string)
	remain, _ := raw[1].(int64)
	if orderNo != "" {
		return DeductResult{Code: CodeRepeated, OrderNo: orderNo}
	}
	if remain == 0 {
		// 确认卖空：打开本地熔断，后续请求零 Redis 调用直接返回售罄。
		m.markSoldOut(req.ActivityID)
		return DeductResult{Code: CodeSoldOut}
	}
	return DeductResult{Code: CodeBusy}
}

// LookupIdem 只读查幂等记录，用于被限流拦下时判断这是不是一次重试。
func (m *Manager) LookupIdem(ctx context.Context, activityID int64, requestID string) (string, bool) {
	orderNo, err := m.rdb.Get(ctx, cache.IdemKey(activityID, requestID)).Result()
	if err != nil || orderNo == "" {
		return "", false
	}
	return orderNo, true
}

// Confirm 订单已支付：清掉占位和延迟取消登记，sold 保持不变。
func (m *Manager) Confirm(ctx context.Context, activityID int64, orderNo string) error {
	keys := []string{cache.PendingKey(activityID), cache.PayloadKey(activityID), cache.DelayKey(activityID)}
	return cache.ConfirmScript.Run(ctx, m.rdb, keys, orderNo).Err()
}

// RefreshBuckets 周期性按 Redis 剩余库存重算各活动的本地配额。
func (m *Manager) RefreshBuckets(ctx context.Context, activityIDs []int64) {
	for _, id := range activityIDs {
		view, err := cache.ReadStock(ctx, m.rdb, id)
		if err != nil || !view.Exists {
			continue
		}
		if m.bucketEnabled {
			m.bucketFor(ctx, id).Reload(view.Remain, m.opts.LocalBucketRatio, m.opts.InstanceCount)
		}
		if view.Remain > 0 {
			m.clearSoldOut(id)
		} else {
			m.markSoldOut(id)
		}
	}
}

func (m *Manager) BucketSnapshot(activityID int64) (quota, used int64) {
	m.mu.RLock()
	b := m.buckets[activityID]
	m.mu.RUnlock()
	if b == nil {
		return 0, 0
	}
	return b.Snapshot()
}

func (m *Manager) bucketFor(ctx context.Context, activityID int64) *Bucket {
	m.mu.RLock()
	b := m.buckets[activityID]
	m.mu.RUnlock()
	if b != nil {
		return b
	}

	m.mu.Lock()
	if b = m.buckets[activityID]; b == nil {
		b = &Bucket{}
		m.buckets[activityID] = b
		m.mu.Unlock()
		// 首次见到这个活动，用 Redis 剩余库存初始化配额。
		// 库存没预热时不要初始化：让请求走到 Lua 去触发按数据库重建。
		if view, err := cache.ReadStock(ctx, m.rdb, activityID); err == nil && view.Exists {
			b.Reload(view.Remain, m.opts.LocalBucketRatio, m.opts.InstanceCount)
		}
		return b
	}
	m.mu.Unlock()
	return b
}

func (m *Manager) isSoldOut(activityID int64) bool {
	v, ok := m.soldOutUntil.Load(activityID)
	if !ok {
		return false
	}
	return time.Now().Before(v.(time.Time))
}

func (m *Manager) markSoldOut(activityID int64) {
	m.soldOutUntil.Store(activityID, time.Now().Add(m.opts.SoldOutCooldown))
}

func (m *Manager) clearSoldOut(activityID int64) { m.soldOutUntil.Delete(activityID) }

func release(b *Bucket) {
	if b != nil {
		b.Release()
	}
}

func parseDeduct(raw []interface{}) (Code, string, int64, error) {
	if len(raw) < 3 {
		return 0, "", 0, fmt.Errorf("deduct script: unexpected reply %v", raw)
	}
	code, ok := raw[0].(int64)
	if !ok {
		return 0, "", 0, fmt.Errorf("deduct script: bad code %T", raw[0])
	}
	orderNo, _ := raw[1].(string)
	seq, _ := raw[2].(int64)
	return Code(code), orderNo, seq, nil
}
