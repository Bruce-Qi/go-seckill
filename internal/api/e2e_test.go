package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/bruce/go-seckill/internal/config"
	"github.com/bruce/go-seckill/internal/model"
	"github.com/bruce/go-seckill/internal/queue"
	"github.com/bruce/go-seckill/internal/seckill"
	"github.com/bruce/go-seckill/internal/stock"
	"github.com/bruce/go-seckill/internal/store"
	"github.com/bruce/go-seckill/internal/worker"
	"github.com/redis/go-redis/v9"
)

// 端到端：真实 HTTP 接口 + 真实 Redis Stream 队列 + 真实落库 worker。
// 跑的是和线上同一条链路，只是把 Redis 换成进程内实现、MySQL 换成内存实现。
type e2e struct {
	ts    *httptest.Server
	store *store.Memory
	actID int64
	total int64
}

func setupE2E(t *testing.T, total, limit int64) *e2e {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr(), PoolSize: 200})
	t.Cleanup(func() { _ = rdb.Close() })

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	cfg := &config.Config{
		NodeID: 1, InstanceCount: 1, LocalBucketRatio: 1,
		UserRateCapacity: 3, UserRateRefill: 1,
		MaxInflight: 1 << 20,
		PayTTL:      15 * time.Minute, IdemTTL: 30 * time.Minute,
		PendingGrace: time.Second, PendingDeadline: time.Minute,
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	mem := store.NewMemory()
	sm := stock.NewManager(rdb, stock.Options{InstanceCount: 1, LocalBucketRatio: 1})

	q := queue.NewStreamQueue(rdb)
	if err := q.EnsureGroup(ctx); err != nil {
		t.Fatalf("ensure group: %v", err)
	}

	svc := seckill.New(cfg, mem, sm, q, rdb, log)
	act, err := svc.CreateActivity(ctx, &model.Activity{
		Title: "端到端活动", SKU: "E2E", TotalStock: total, PerUserLimit: limit,
		PriceCents: 9900, StartAt: time.Now().Add(-time.Minute), EndAt: time.Now().Add(time.Hour),
	})
	if err != nil {
		t.Fatalf("create activity: %v", err)
	}

	for i := 0; i < 2; i++ {
		go worker.NewOrderWorker(fmt.Sprintf("w%d", i), q, mem, rdb, log).Run(ctx)
	}

	ts := httptest.NewServer(NewServer(svc, q, testAdminToken, log).Routes())
	t.Cleanup(ts.Close)
	// httptest 默认客户端每个 host 只留 2 个空闲连接，高并发下会一个请求烧一个
	// 本地端口，把临时端口耗尽。这里放开连接复用，测的才是服务而不是端口数。
	ts.Client().Transport = &http.Transport{
		MaxIdleConns:        512,
		MaxIdleConnsPerHost: 512,
		IdleConnTimeout:     30 * time.Second,
	}
	return &e2e{ts: ts, store: mem, actID: act.ID, total: total}
}

type envelope struct {
	Code int             `json:"code"`
	Msg  string          `json:"msg"`
	Data json.RawMessage `json:"data"`
}

func (e *e2e) place(t *testing.T, userID int64, reqID string) (int, int, string) {
	t.Helper()
	body, _ := json.Marshal(map[string]interface{}{
		"activity_id": e.actID, "user_id": userID, "request_id": reqID,
	})
	resp, err := e.ts.Client().Post(e.ts.URL+"/api/v1/seckill/orders", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	defer resp.Body.Close()
	var env envelope
	if err := json.NewDecoder(resp.Body).Decode(&env); err != nil {
		t.Fatalf("decode: %v", err)
	}
	var out struct {
		OrderNo string `json:"order_no"`
	}
	if len(env.Data) > 0 {
		_ = json.Unmarshal(env.Data, &out)
	}
	return resp.StatusCode, env.Code, out.OrderNo
}

func (e *e2e) stock(t *testing.T) seckill.StockInfo {
	t.Helper()
	// 查库存走 /admin，得带运维密钥。这条顺带证明了一件事：
	// 路由被包进鉴权子路由之后，{id} 这个通配符仍然取得到值。
	req, err := http.NewRequest(http.MethodGet,
		fmt.Sprintf("%s/api/v1/admin/activities/%d/stock", e.ts.URL, e.actID), nil)
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+testAdminToken)
	resp, err := e.ts.Client().Do(req)
	if err != nil {
		t.Fatalf("get stock: %v", err)
	}
	defer resp.Body.Close()
	var env envelope
	if err := json.NewDecoder(resp.Body).Decode(&env); err != nil {
		t.Fatalf("decode: %v", err)
	}
	var info seckill.StockInfo
	if err := json.Unmarshal(env.Data, &info); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	return info
}

// 验收标准：N 个并发请求抢 M 件（N >> M），走完整 HTTP + 队列 + 落库链路后
// 有效订单数不超过库存，且没有任何 5xx。
func TestE2ENoOversellThroughHTTP(t *testing.T) {
	const total, requests, workers = 100, 3000, 200
	e := setupE2E(t, total, 1)

	var (
		mu      sync.Mutex
		okCount int
		codes   = map[int]int{}
		http5xx int
	)

	jobs := make(chan int)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				status, code, _ := e.place(t, int64(i+1), fmt.Sprintf("e2e-%d", i))
				mu.Lock()
				if status >= 500 {
					http5xx++
				}
				if code == 0 {
					okCount++
				} else {
					codes[code]++
				}
				mu.Unlock()
			}
		}()
	}
	for i := 0; i < requests; i++ {
		jobs <- i
	}
	close(jobs)
	wg.Wait()

	if http5xx != 0 {
		t.Fatalf("出现 %d 次 5xx，业务失败必须是明确业务码", http5xx)
	}
	if okCount != total {
		t.Fatalf("下单成功 %d, 期望 %d (其他业务码=%v)", okCount, total, codes)
	}

	// 等异步落库追上
	var info seckill.StockInfo
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		info = e.stock(t)
		if info.DBValid == total {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if info.DBValid > total {
		t.Fatalf("超卖：数据库有效订单 %d > 库存 %d", info.DBValid, total)
	}
	if info.DBValid != total {
		t.Fatalf("数据库有效订单 %d, 期望 %d (缓存已售 %d)", info.DBValid, total, info.Sold)
	}
	if info.Sold != total || info.Remain != 0 {
		t.Fatalf("库存视图异常: %+v", info)
	}
	t.Logf("请求 %d，成功 %d，库存视图 %+v，其他业务码 %v", requests, okCount, info, codes)
}

// 验收标准：同一用户重复请求只产生一个有效订单，重复请求返回一致结果。
func TestE2EIdempotentRetryThroughHTTP(t *testing.T) {
	e := setupE2E(t, 50, 1)
	const userID, retries = int64(777), 100
	reqID := "client-uuid-e2e"

	status, code, first := e.place(t, userID, reqID)
	if status != 200 || code != 0 || first == "" {
		t.Fatalf("首次下单失败: status=%d code=%d", status, code)
	}

	var (
		mu       sync.Mutex
		mismatch int
		wg       sync.WaitGroup
	)
	gate := make(chan struct{})
	for i := 0; i < retries; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-gate
			st, c, no := e.place(t, userID, reqID)
			mu.Lock()
			defer mu.Unlock()
			if st >= 500 {
				t.Errorf("重试返回 5xx")
			}
			// 重试必须拿到和首次一致的订单号；被限流器挡下也会先查幂等记录。
			if c != 0 || no != first {
				mismatch++
			}
		}()
	}
	close(gate)
	wg.Wait()

	if mismatch != 0 {
		t.Fatalf("%d/%d 次重试没有返回首次的订单号 %s", mismatch, retries, first)
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if n, _ := e.store.CountValidOrders(context.Background(), e.actID); n == 1 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	n, err := e.store.CountValidOrders(context.Background(), e.actID)
	if err != nil {
		t.Fatalf("count: %v", err)
	}
	if n != 1 {
		t.Fatalf("有效订单数 %d, 期望 1", n)
	}
}

// 服务重启不影响正确性：换一个全新进程状态（新的 Manager / Service），
// 库存真相仍在 Redis 和数据库里，不依赖任何内存状态。
func TestE2ESurvivesProcessRestart(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rdb.Close()
	ctx := context.Background()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	mem := store.NewMemory()

	cfg := &config.Config{
		NodeID: 1, InstanceCount: 1, LocalBucketRatio: 1,
		UserRateCapacity: 100, UserRateRefill: 100, MaxInflight: 1000,
		PayTTL: time.Hour, IdemTTL: time.Hour,
	}

	newProcess := func() *seckill.Service {
		sm := stock.NewManager(rdb, stock.Options{InstanceCount: 1, LocalBucketRatio: 1})
		q := queue.NewStreamQueue(rdb)
		if err := q.EnsureGroup(ctx); err != nil {
			t.Fatalf("ensure group: %v", err)
		}
		svc := seckill.New(cfg, mem, sm, &directProducer{st: mem, rdb: rdb}, rdb, log)
		svc.RefreshActivities(ctx)
		return svc
	}

	svc := newProcess()
	act, err := svc.CreateActivity(ctx, &model.Activity{
		Title: "重启验证", TotalStock: 3, PerUserLimit: 1,
		StartAt: time.Now().Add(-time.Minute), EndAt: time.Now().Add(time.Hour),
	})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	for i := 1; i <= 2; i++ {
		if _, err := svc.PlaceOrder(ctx, seckill.PlaceRequest{
			ActivityID: act.ID, UserID: int64(i), RequestID: fmt.Sprintf("a%d", i),
		}); err != nil {
			t.Fatalf("下单 %d 失败: %v", i, err)
		}
	}

	// “重启”：丢掉所有进程内状态（本地库存桶、活动缓存、熔断标记）。
	svc = newProcess()

	if _, err := svc.PlaceOrder(ctx, seckill.PlaceRequest{
		ActivityID: act.ID, UserID: 3, RequestID: "a3",
	}); err != nil {
		t.Fatalf("重启后第 3 单应成功: %v", err)
	}
	_, err = svc.PlaceOrder(ctx, seckill.PlaceRequest{
		ActivityID: act.ID, UserID: 4, RequestID: "a4",
	})
	if err == nil {
		t.Fatalf("重启后第 4 单应售罄，但成功了 —— 库存被重置了")
	}

	// 重启后重试旧的 request_id，仍然返回同一个订单号。
	res, err := svc.PlaceOrder(ctx, seckill.PlaceRequest{
		ActivityID: act.ID, UserID: 1, RequestID: "a1",
	})
	if err != nil || !res.Repeated {
		t.Fatalf("重启后幂等失效: res=%+v err=%v", res, err)
	}

	n, _ := mem.CountValidOrders(ctx, act.ID)
	if n != 3 {
		t.Fatalf("有效订单 %d, 期望 3", n)
	}
}

type directProducer struct {
	st  store.Store
	rdb stock.Client
}

func (p *directProducer) PublishOrder(ctx context.Context, msg model.OrderMessage) error {
	return worker.Land(ctx, p.st, p.rdb, msg)
}
