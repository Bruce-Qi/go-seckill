package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/bruce/go-seckill/internal/api"
	"github.com/bruce/go-seckill/internal/cache"
	"github.com/bruce/go-seckill/internal/config"
	"github.com/bruce/go-seckill/internal/model"
	"github.com/bruce/go-seckill/internal/seckill"
	"github.com/bruce/go-seckill/internal/stock"
	"github.com/bruce/go-seckill/internal/store"
	"github.com/bruce/go-seckill/internal/worker"
)

func main() {
	log := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	cfg := config.Load()

	redisAddr := cfg.RedisAddr
	if cfg.RedisEmbedded {
		mr, err := miniredis.Run()
		if err != nil {
			log.Error("start embedded redis failed", "err", err)
			os.Exit(1)
		}
		defer mr.Close()
		redisAddr = mr.Addr()
		log.Warn("使用进程内 Redis 替身，仅供本地试跑，重启即丢数据", "addr", redisAddr)
	}

	rdb := cache.NewClient(redisAddr, cfg.RedisPass, cfg.RedisDB)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	if err := rdb.Ping(ctx).Err(); err != nil {
		cancel()
		log.Error("redis unreachable", "addr", redisAddr, "err", err)
		os.Exit(1)
	}
	cancel()

	st, closeStore, err := openStore(cfg, log)
	if err != nil {
		log.Error("open store failed", "kind", cfg.StoreKind, "err", err)
		os.Exit(1)
	}
	defer closeStore()

	sm := stock.NewManager(rdb, stock.Options{
		InstanceCount:    cfg.InstanceCount,
		LocalBucketRatio: cfg.LocalBucketRatio,
		SoldOutCooldown:  2 * time.Second,
	})

	rootCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	qs, err := openQueue(rootCtx, cfg, rdb, log)
	if err != nil {
		log.Error("open queue failed", "kind", cfg.QueueKind, "err", err)
		os.Exit(1)
	}
	defer qs.close()

	svc := seckill.New(cfg, st, sm, qs.producer, rdb, log)
	svc.RefreshActivities(rootCtx)

	startWorkers(rootCtx, cfg, svc, st, sm, rdb, qs, log)

	warnAdminToken(cfg, log)

	srv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           api.NewServer(svc, qs.dlq, cfg.AdminToken, log).Routes(),
		ReadHeaderTimeout: 3 * time.Second,
	}
	go func() {
		log.Info("seckill server started", "addr", cfg.HTTPAddr, "store", cfg.StoreKind, "queue", cfg.QueueKind)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Error("http server stopped", "err", err)
			stop()
		}
	}()

	<-rootCtx.Done()
	log.Info("shutting down")
	shutCtx, shutCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutCancel()
	_ = srv.Shutdown(shutCtx)
}

// warnAdminToken 启动时把运维密钥的状态喊出来。只喊长度，绝不喊内容 ——
// 启动日志是最容易被整段贴进工单和聊天窗口的东西。
func warnAdminToken(cfg *config.Config, log *slog.Logger) {
	switch {
	case cfg.AdminToken == "":
		log.Warn("没配 SK_ADMIN_TOKEN，/api/v1/admin/* 全部锁闭（建活动、查库存、查死信都会 503）")
	case len(cfg.AdminToken) < 16:
		log.Warn("SK_ADMIN_TOKEN 太短，只够本地试跑用", "len", len(cfg.AdminToken))
	default:
		log.Info("运维接口已启用鉴权", "token_len", len(cfg.AdminToken))
	}
}

func openStore(cfg *config.Config, log *slog.Logger) (store.Store, func(), error) {
	if cfg.StoreKind == "memory" {
		log.Warn("using in-memory store, data is lost on restart (demo only)")
		return store.NewMemory(), func() {}, nil
	}
	db, err := store.NewMySQL(cfg.MySQLDSN)
	if err != nil {
		return nil, nil, err
	}
	return db, func() { _ = db.Close() }, nil
}

func startWorkers(ctx context.Context, cfg *config.Config, svc *seckill.Service,
	st store.Store, sm *stock.Manager, rdb stock.Client, qs *queueSet, log *slog.Logger) {

	host, _ := os.Hostname()

	// 多个消费者并行落库；幂等靠 orders 表唯一索引，不怕重复。
	for i, c := range qs.consumers {
		name := host + "-" + itoa(int64(i))
		go worker.NewOrderWorker(name, c, st, rdb, log).Run(ctx)
	}

	activityIDs := func(ctx context.Context) []int64 {
		list, err := st.ListActivities(ctx)
		if err != nil {
			return nil
		}
		ids := make([]int64, 0, len(list))
		for _, a := range list {
			ids = append(ids, a.ID)
		}
		return ids
	}
	activities := func(ctx context.Context) []*model.Activity {
		list, err := st.ListActivities(ctx)
		if err != nil {
			return nil
		}
		return list
	}

	go worker.NewCancelWorker(st, sm, rdb, worker.NopGateway{}, time.Second, log, activityIDs).Run(ctx)
	go worker.NewReconcileWorker(st, sm, rdb, qs.producer, cfg.ReconcileEvery, cfg.PendingGrace,
		cfg.PendingDeadline, log, activities).Run(ctx)

	go func() {
		t := time.NewTicker(cfg.ActivityRefresh)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				svc.RefreshActivities(ctx)
			}
		}
	}()
}

func itoa(n int64) string {
	if n == 0 {
		return "0"
	}
	var buf [24]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}
