package stock

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/bruce/go-seckill/internal/cache"
	"github.com/redis/go-redis/v9"
)

func newManager(t *testing.T, total int64, ratio float64, instances int64) (*Manager, *redis.Client) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	if err := cache.Preheat(context.Background(), rdb, 1, total); err != nil {
		t.Fatalf("preheat: %v", err)
	}
	m := NewManager(rdb, Options{InstanceCount: instances, LocalBucketRatio: ratio})
	return m, rdb
}

func req(user int64, requestID, orderNo string, limit int64) DeductRequest {
	return DeductRequest{
		ActivityID: 1, UserID: user, RequestID: requestID, OrderNo: orderNo,
		PerUserLimit: limit, Payload: `{}`,
		PayTTL: time.Minute, IdemTTL: 10 * time.Minute,
	}
}

func soldOf(t *testing.T, rdb *redis.Client) int64 {
	t.Helper()
	v, err := cache.ReadStock(context.Background(), rdb, 1)
	if err != nil {
		t.Fatalf("read stock: %v", err)
	}
	return v.Sold
}

// N 个并发抢 M 件（N >> M），有效扣减数必须精确等于库存，一件不多。
func TestConcurrentDeductNeverOversells(t *testing.T) {
	const total, concurrency = 50, 2000
	m, rdb := newManager(t, total, 1, 1)
	ctx := context.Background()

	var mu sync.Mutex
	counts := map[Code]int{}

	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start // 所有 goroutine 同一瞬间起跑，尽量制造真实的开场争抢
			res, err := m.Deduct(ctx, req(int64(i+1), fmt.Sprintf("req-%d", i), fmt.Sprintf("SK%d", i), 1))
			if err != nil {
				t.Errorf("deduct: %v", err)
				return
			}
			mu.Lock()
			counts[res.Code]++
			mu.Unlock()
		}(i)
	}
	close(start)
	wg.Wait()

	if got := counts[CodeOK]; got != total {
		t.Fatalf("成功数 = %d, 期望 %d (counts=%v)", got, total, counts)
	}
	if got := soldOf(t, rdb); got != total {
		t.Fatalf("redis sold = %d, 期望 %d", got, total)
	}
	// 落选的请求只允许是"售罄"或"忙，请重试"，不允许出现其他业务码。
	if counts[CodeOK]+counts[CodeSoldOut]+counts[CodeBusy] != concurrency {
		t.Fatalf("成功+售罄+背压 = %d, 期望 %d (counts=%v)",
			counts[CodeOK]+counts[CodeSoldOut]+counts[CodeBusy], concurrency, counts)
	}
}

// 同一个 request_id 并发重复提交：只能扣一次，且每次都返回同一个订单号。
func TestIdempotentSameRequestID(t *testing.T) {
	const concurrency = 500
	m, rdb := newManager(t, 100, 1, 1)
	ctx := context.Background()

	var mu sync.Mutex
	var okCount, busyCount int
	var winner string
	repeated := make([]string, 0, concurrency)

	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			// 同一用户、同一 request_id，但每次重试本地生成的订单号不同，
			// 幂等必须保证只有第一次的订单号生效。
			res, err := m.Deduct(ctx, req(7, "same-request-id", fmt.Sprintf("SK-try-%d", i), 1))
			if err != nil {
				t.Errorf("deduct: %v", err)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			switch res.Code {
			case CodeOK:
				okCount++
				winner = res.OrderNo
			case CodeRepeated:
				repeated = append(repeated, res.OrderNo)
			case CodeBusy:
				// 抢在赢家写下幂等记录之前到达的重试：返回可重试的背压，
				// 这是诚实的答案（此刻确实还没有结果），但绝不能是"售罄"。
				busyCount++
			default:
				t.Errorf("意外的业务码 %v", res.Code)
			}
		}(i)
	}
	close(start)
	wg.Wait()

	if okCount != 1 {
		t.Fatalf("成功数 = %d, 期望 1", okCount)
	}
	if got := soldOf(t, rdb); got != 1 {
		t.Fatalf("redis sold = %d, 期望 1", got)
	}
	if len(repeated)+busyCount != concurrency-1 {
		t.Fatalf("重复命中 %d + 背压 %d != %d", len(repeated), busyCount, concurrency-1)
	}
	if len(repeated) == 0 {
		t.Fatalf("没有任何请求命中幂等记录，幂等没生效")
	}
	for _, no := range repeated {
		if no != winner {
			t.Fatalf("重复请求返回 %q, 期望和首次一致 %q", no, winner)
		}
	}
}

// 限购：同一用户不同 request_id，最多只能买到限购数量。
func TestPerUserLimit(t *testing.T) {
	m, rdb := newManager(t, 100, 1, 1)
	ctx := context.Background()

	var ok, limited int
	for i := 0; i < 10; i++ {
		res, err := m.Deduct(ctx, req(42, fmt.Sprintf("r-%d", i), fmt.Sprintf("SK%d", i), 2))
		if err != nil {
			t.Fatalf("deduct: %v", err)
		}
		switch res.Code {
		case CodeOK:
			ok++
			if res.Seq != int64(ok) {
				t.Fatalf("seq = %d, 期望 %d", res.Seq, ok)
			}
		case CodeLimitExceeded:
			limited++
		default:
			t.Fatalf("意外的业务码 %v", res.Code)
		}
	}
	if ok != 2 || limited != 8 {
		t.Fatalf("成功 %d / 超限 %d, 期望 2 / 8", ok, limited)
	}
	if got := soldOf(t, rdb); got != 2 {
		t.Fatalf("redis sold = %d, 期望 2", got)
	}
}

// 回补只能生效一次，任务重复执行不会把库存越补越多。
func TestRevertIsIdempotent(t *testing.T) {
	m, rdb := newManager(t, 10, 1, 1)
	ctx := context.Background()

	res, err := m.Deduct(ctx, req(1, "r1", "SK-1", 1))
	if err != nil || res.Code != CodeOK {
		t.Fatalf("deduct: %v code=%v", err, res.Code)
	}
	if got := soldOf(t, rdb); got != 1 {
		t.Fatalf("sold = %d, 期望 1", got)
	}

	for i, wantReverted := range []bool{true, false, false} {
		got, err := m.Revert(ctx, 1, 1, "SK-1", time.Hour)
		if err != nil {
			t.Fatalf("revert #%d: %v", i, err)
		}
		if got != wantReverted {
			t.Fatalf("revert #%d = %v, 期望 %v", i, got, wantReverted)
		}
	}
	if got := soldOf(t, rdb); got != 0 {
		t.Fatalf("回补后 sold = %d, 期望 0", got)
	}

	// 名额已归还，同一个用户可以再抢（新的 request_id）。
	res, err = m.Deduct(ctx, req(1, "r2", "SK-2", 1))
	if err != nil || res.Code != CodeOK {
		t.Fatalf("回补后应能再抢: %v code=%v", err, res.Code)
	}
}

// 库存没预热时返回明确的业务码，而不是 panic 或 500。
func TestNotPreheated(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rdb.Close()
	m := NewManager(rdb, Options{InstanceCount: 1})

	res, err := m.Deduct(context.Background(), req(1, "r1", "SK-1", 1))
	if err != nil {
		t.Fatalf("deduct: %v", err)
	}
	if res.Code != CodeNotPreheated {
		t.Fatalf("code = %v, 期望 CodeNotPreheated", res.Code)
	}
}

// 本地库存桶：多实例场景下按配额挡住超额请求，但绝不放过超卖。
func TestLocalBucketLimitsPerInstance(t *testing.T) {
	// 100 件库存，4 台实例，比例 0.8 -> 本机配额 ceil(100*0.8/4) = 20
	m, _ := newManager(t, 100, 0.8, 4)
	ctx := context.Background()

	var ok, rejected int
	for i := 0; i < 60; i++ {
		res, err := m.Deduct(ctx, req(int64(i+1), fmt.Sprintf("r-%d", i), fmt.Sprintf("SK%d", i), 1))
		if err != nil {
			t.Fatalf("deduct: %v", err)
		}
		switch res.Code {
		case CodeOK:
			ok++
		case CodeBusy, CodeSoldOut:
			rejected++
		default:
			t.Fatalf("意外的业务码 %v", res.Code)
		}
	}
	if ok != 20 {
		t.Fatalf("单实例通过 %d 件, 期望 20 (本机配额)", ok)
	}
	if quota, used := m.BucketSnapshot(1); quota != 20 || used != 20 {
		t.Fatalf("bucket quota/used = %d/%d, 期望 20/20", quota, used)
	}
}
