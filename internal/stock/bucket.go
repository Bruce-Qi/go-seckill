package stock

import (
	"math"
	"sync/atomic"
)

// Bucket 是进程内的本地库存桶：只是一道"前置挡板"，不是库存真相。
// 它的作用是让绝大多数注定失败的请求在打到 Redis 之前就被拒掉。
// 最坏情况它只会造成少卖（某台实例配额没用完），永远不会造成超卖，
// 因为通过本地桶的请求还要再过一次 Redis 的 Lua 原子扣减。
type Bucket struct {
	quota int64 // 允许通过的上限（used + 本轮分到的配额）
	used  int64
	ready int64 // 还没拿到过真实库存时为 0，此时必须放行而不是全拦
}

func (b *Bucket) TryAcquire() bool {
	// 配额还没初始化（新活动、Redis 刚丢数据）时一律放行：
	// 一道还不知道库存是多少的闸门，绝不能先把请求拦死。
	if atomic.LoadInt64(&b.ready) == 0 {
		atomic.AddInt64(&b.used, 1)
		return true
	}
	if atomic.AddInt64(&b.used, 1) > atomic.LoadInt64(&b.quota) {
		atomic.AddInt64(&b.used, -1)
		return false
	}
	return true
}

// Release 在 Redis 判定拒绝（库存不足/超限购/重复请求）后归还本地配额，
// 避免被拒的请求把本机配额白白烧掉。
func (b *Bucket) Release() {
	if atomic.AddInt64(&b.used, -1) < 0 {
		atomic.StoreInt64(&b.used, 0)
	}
}

// Reload 按 Redis 的剩余库存重算本机配额。
// 超时回补让 remain 变多时，配额会自己涨回来，所以回补的库存还能被抢到。
func (b *Bucket) Reload(remain int64, ratio float64, instances int64) {
	if instances < 1 {
		instances = 1
	}
	if remain < 0 {
		remain = 0
	}
	allow := int64(math.Ceil(float64(remain) * ratio / float64(instances)))
	atomic.StoreInt64(&b.quota, atomic.LoadInt64(&b.used)+allow)
	atomic.StoreInt64(&b.ready, 1)
}

func (b *Bucket) Ready() bool { return atomic.LoadInt64(&b.ready) == 1 }

func (b *Bucket) Snapshot() (quota, used int64) {
	return atomic.LoadInt64(&b.quota), atomic.LoadInt64(&b.used)
}
