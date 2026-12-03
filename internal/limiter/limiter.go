// Package limiter 三层限流，每层的阈值都有依据，不是拍的数字：
//  1. UserLimiter   —— 按"人的点击速率"定（1 req/s，突发 3），与系统容量无关。
//  2. Inflight      —— 按压测得到的单实例安全并发定（P99 < 100ms 时的并发数 × 安全系数）。
//  3. Adaptive      —— 不设固定 QPS，用 并发 > 最大完成速率 × 最小RT 判定过载（BBR 思路）。
package limiter

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bruce/go-seckill/internal/cache"
	"github.com/redis/go-redis/v9"
)

type UserLimiter struct {
	rdb      redis.Scripter
	capacity float64
	refill   float64
}

func NewUserLimiter(rdb redis.Scripter, capacity, refillPerSec float64) *UserLimiter {
	return &UserLimiter{rdb: rdb, capacity: capacity, refill: refillPerSec}
}

// Allow 对 Redis 故障选择 fail-open：限流不是数据正确性的防线，
// 真正的防超卖在 Lua 扣减那一层；Redis 挂了整个抢购本来就会降级。
func (l *UserLimiter) Allow(ctx context.Context, userID int64) bool {
	n, err := cache.TokenBucketScript.Run(ctx, l.rdb,
		[]string{cache.UserRateKey(userID)},
		l.capacity, l.refill, time.Now().UnixMilli(), 1,
	).Int()
	if err != nil {
		return true
	}
	return n == 1
}

// Inflight 并发闸门：满了立刻拒，不排队，避免请求在队列里堆到超时。
type Inflight struct {
	max int64
	cur int64
}

func NewInflight(max int64) *Inflight {
	if max < 1 {
		max = 1
	}
	return &Inflight{max: max}
}

func (g *Inflight) Acquire() bool {
	if atomic.AddInt64(&g.cur, 1) > g.max {
		atomic.AddInt64(&g.cur, -1)
		return false
	}
	return true
}

func (g *Inflight) Release()       { atomic.AddInt64(&g.cur, -1) }
func (g *Inflight) Current() int64 { return atomic.LoadInt64(&g.cur) }

// Adaptive 自适应过载保护。
// 拒绝条件：inflight > 1 && inflight > maxComplete × minRT(秒)
// 其中 maxComplete 取最近窗口内每秒完成数的最大值，minRT 取最近窗口内的最小响应时间。
// 这两个量就是系统"自己测出来的"吞吐上限，所以不需要人为写死 QPS。
type Adaptive struct {
	inflight int64
	// floor 以下绝不拒绝。没有这个下限，在 RT 只有几十微秒的链路上
	// maxComplete × minRT 会算出一个远小于 1 的容量，导致几乎全量拒绝。
	floor int64

	mu      sync.Mutex
	buckets []secBucket
	size    int
}

type secBucket struct {
	sec       int64
	completed int64
	minRTus   int64
}

func NewAdaptive(floor int64) *Adaptive {
	const size = 10 // 10 个 1 秒桶
	if floor < 1 {
		floor = 1
	}
	return &Adaptive{buckets: make([]secBucket, size), size: size, floor: floor}
}

func (a *Adaptive) Allow() bool {
	cur := atomic.LoadInt64(&a.inflight)
	if cur <= a.floor {
		return true
	}
	maxComplete, minRT := a.stat()
	if maxComplete == 0 || minRT <= 0 {
		return true // 还没采到样本，先放行
	}
	capacity := float64(maxComplete) * minRT.Seconds()
	return float64(cur) <= capacity
}

func (a *Adaptive) Begin() { atomic.AddInt64(&a.inflight, 1) }

func (a *Adaptive) End(rt time.Duration) {
	atomic.AddInt64(&a.inflight, -1)
	sec := time.Now().Unix()
	us := rt.Microseconds()
	if us < 1 {
		us = 1
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	i := int(sec) % a.size
	if a.buckets[i].sec != sec {
		a.buckets[i] = secBucket{sec: sec, completed: 1, minRTus: us}
		return
	}
	a.buckets[i].completed++
	if us < a.buckets[i].minRTus {
		a.buckets[i].minRTus = us
	}
}

func (a *Adaptive) stat() (maxComplete int64, minRT time.Duration) {
	cutoff := time.Now().Unix() - int64(a.size)
	a.mu.Lock()
	defer a.mu.Unlock()
	var minUS int64
	for _, b := range a.buckets {
		if b.sec <= cutoff || b.completed == 0 {
			continue
		}
		if b.completed > maxComplete {
			maxComplete = b.completed
		}
		if minUS == 0 || b.minRTus < minUS {
			minUS = b.minRTus
		}
	}
	return maxComplete, time.Duration(minUS) * time.Microsecond
}

func (a *Adaptive) Inflight() int64 { return atomic.LoadInt64(&a.inflight) }
