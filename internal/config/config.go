package config

import (
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	HTTPAddr string
	NodeID   int64

	RedisAddr string
	RedisPass string
	RedisDB   int
	// RedisEmbedded 仅供本地试跑：在进程内起一个 Redis 替身，
	// 这样没有 Docker 也能把服务和压测脚本跑起来。生产绝不要打开。
	RedisEmbedded bool

	// AdminToken /api/v1/admin/* 的共享密钥。留空不是"不鉴权"，是"全部锁死"：
	// 漏配环境变量这种事太常见，宁可运维自己进不去，也不能让它裸奔。
	AdminToken string

	StoreKind string // mysql | memory
	MySQLDSN  string

	// 本地库存桶：quota = ceil(剩余库存 * LocalBucketRatio / InstanceCount)
	// 剩下的 (1-ratio) 作为共享缓冲，避免某台实例挂掉导致配额浪费。
	InstanceCount    int64
	LocalBucketRatio float64
	BucketRefresh    time.Duration

	// 单用户令牌桶：阈值按"人的点击速率"定，与系统容量无关。
	UserRateCapacity float64
	UserRateRefill   float64

	// 全局并发闸门：= 压测得到的单实例安全 QPS × 安全系数，热更新由配置中心接管。
	MaxInflight int64

	// 自适应过载保护默认关闭，必须显式打开：
	// 它用 并发 > 最大完成速率 × 最小RT 判定过载，在 RT 极小的链路上会过度拒绝
	// （按 Little's 定律算出来的"所需并发"不到 1），把该放行的请求也刷掉。
	// 打开之前要先用压测确认 AdaptiveMinInflight 这个下限。
	AdaptiveEnabled     bool
	AdaptiveMinInflight int64

	// 队列选型：redis = Redis Stream（零额外依赖）；kafka = 真实 Kafka。
	QueueKind    string
	OrderWorkers int

	KafkaBrokers        []string
	KafkaTopic          string
	KafkaGroup          string
	KafkaPartitions     int64
	KafkaReplication    int64
	KafkaCommitInterval time.Duration
	KafkaPollWait       time.Duration
	KafkaDLQTopic       string

	// MaxAttempts 一条落库消息最多投给业务几次（含第一次），超了转死信。
	// 两种队列后端共用。
	MaxAttempts int

	PayTTL          time.Duration // 下单后多久未支付自动取消
	IdemTTL         time.Duration // 幂等键保留时长，必须 > PayTTL
	ActivityRefresh time.Duration
	ReconcileEvery  time.Duration
	PendingGrace    time.Duration // 占位多久还没落库就重投
	PendingDeadline time.Duration // 超过这个时间仍未落库就回补库存并作废
}

func Load() *Config {
	c := &Config{
		QueueKind:           env("SK_QUEUE", "redis"),
		OrderWorkers:        int(envInt("SK_ORDER_WORKERS", 2)),
		KafkaBrokers:        envList("SK_KAFKA_BROKERS", nil),
		KafkaTopic:          env("SK_KAFKA_TOPIC", "sk.order"),
		KafkaGroup:          env("SK_KAFKA_GROUP", "sk.order.lander"),
		KafkaPartitions:     envInt("SK_KAFKA_PARTITIONS", 12),
		KafkaReplication:    envInt("SK_KAFKA_REPLICATION", 1),
		KafkaCommitInterval: time.Duration(envInt("SK_KAFKA_COMMIT_MS", 200)) * time.Millisecond,
		KafkaPollWait:       time.Duration(envInt("SK_KAFKA_POLL_MS", 500)) * time.Millisecond,
		KafkaDLQTopic:       env("SK_KAFKA_DLQ_TOPIC", ""),
		MaxAttempts:         int(envInt("SK_MAX_ATTEMPTS", 5)),
		HTTPAddr:            env("SK_HTTP_ADDR", ":8080"),
		NodeID:              envInt("SK_NODE_ID", 1),
		RedisAddr:           env("SK_REDIS_ADDR", "127.0.0.1:6379"),
		RedisPass:           env("SK_REDIS_PASS", ""),
		RedisDB:             int(envInt("SK_REDIS_DB", 0)),
		RedisEmbedded:       envInt("SK_REDIS_EMBEDDED", 0) == 1,
		AdminToken:          env("SK_ADMIN_TOKEN", ""),
		StoreKind:           env("SK_STORE", "memory"),
		MySQLDSN:            env("SK_MYSQL_DSN", "seckill:seckill@tcp(127.0.0.1:3306)/seckill?parseTime=true&charset=utf8mb4&loc=Local"),
		InstanceCount:       envInt("SK_INSTANCES", 1),
		LocalBucketRatio:    envFloat("SK_BUCKET_RATIO", 0.8),
		BucketRefresh:       time.Duration(envInt("SK_BUCKET_REFRESH_MS", 500)) * time.Millisecond,
		UserRateCapacity:    envFloat("SK_USER_BURST", 3),
		UserRateRefill:      envFloat("SK_USER_QPS", 1),
		MaxInflight:         envInt("SK_MAX_INFLIGHT", 2000),
		AdaptiveEnabled:     envInt("SK_ADAPTIVE", 0) == 1,
		AdaptiveMinInflight: envInt("SK_ADAPTIVE_MIN_INFLIGHT", 64),
		PayTTL:              time.Duration(envInt("SK_PAY_TTL_SEC", 900)) * time.Second,
		IdemTTL:             time.Duration(envInt("SK_IDEM_TTL_SEC", 1800)) * time.Second,
		ActivityRefresh:     time.Duration(envInt("SK_ACTIVITY_REFRESH_MS", 2000)) * time.Millisecond,
		ReconcileEvery:      time.Duration(envInt("SK_RECONCILE_SEC", 30)) * time.Second,
		PendingGrace:        time.Duration(envInt("SK_PENDING_GRACE_SEC", 20)) * time.Second,
		PendingDeadline:     time.Duration(envInt("SK_PENDING_DEADLINE_SEC", 600)) * time.Second,
	}
	return c
}

func envList(k string, def []string) []string {
	v := os.Getenv(k)
	if v == "" {
		return def
	}
	parts := strings.Split(v, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func envInt(k string, def int64) int64 {
	if v := os.Getenv(k); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			return n
		}
	}
	return def
}

func envFloat(k string, def float64) float64 {
	if v := os.Getenv(k); v != "" {
		if n, err := strconv.ParseFloat(v, 64); err == nil {
			return n
		}
	}
	return def
}
