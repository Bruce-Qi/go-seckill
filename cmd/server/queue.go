package main

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/bruce/go-seckill/internal/config"
	"github.com/bruce/go-seckill/internal/queue"
	"github.com/bruce/go-seckill/internal/stock"
)

// queueSet 把"一个 Producer + N 个 Consumer"这件事抽出来，
// 因为两种后端的实例模型完全不同：
//
//	redis  : 一个 StreamQueue 实例同时当生产者和所有消费者，
//	         并发由消费组的 consumerName 区分，共享一条连接池。
//	kafka  : franz-go 的 PollRecords 配合 BlockRebalanceOnPoll
//	         必须单 goroutine 驱动，所以每个落库 worker 要独占一个 client，
//	         再额外开一个"只生产"的 client 给下单接口和对账 worker 用。
type queueSet struct {
	producer  queue.Producer
	consumers []queue.Consumer
	// dlq 给运维接口查死信用。两种后端都是只读查询，和收发消息互不干扰。
	dlq     queue.DeadLetterReader
	closers []func()
}

func (qs *queueSet) close() {
	for i := len(qs.closers) - 1; i >= 0; i-- {
		qs.closers[i]()
	}
}

func openQueue(ctx context.Context, cfg *config.Config, rdb stock.Client, log *slog.Logger) (*queueSet, error) {
	workers := cfg.OrderWorkers
	if workers < 1 {
		workers = 1
	}

	switch cfg.QueueKind {
	case "", "redis":
		q := queue.NewStreamQueueWith(rdb, queue.StreamOptions{
			MaxAttempts: cfg.MaxAttempts,
			Log:         log,
		})
		if err := q.EnsureGroup(ctx); err != nil {
			return nil, fmt.Errorf("ensure consumer group: %w", err)
		}
		qs := &queueSet{producer: q, dlq: q}
		for i := 0; i < workers; i++ {
			qs.consumers = append(qs.consumers, q)
		}
		return qs, nil

	case "kafka":
		if len(cfg.KafkaBrokers) == 0 {
			return nil, fmt.Errorf("SK_QUEUE=kafka 但未配置 SK_KAFKA_BROKERS")
		}
		base := queue.KafkaConfig{
			Brokers:           cfg.KafkaBrokers,
			Topic:             cfg.KafkaTopic,
			Partitions:        int32(cfg.KafkaPartitions),
			ReplicationFactor: int16(cfg.KafkaReplication),
			CommitInterval:    cfg.KafkaCommitInterval,
			PollWait:          cfg.KafkaPollWait,
			MaxAttempts:       cfg.MaxAttempts,
			DeadLetterTopic:   cfg.KafkaDLQTopic,
		}

		qs := &queueSet{}
		// 只生产：Group 留空，不加入消费组，避免白占一个分区。
		prod, err := queue.NewKafkaQueue(base, log)
		if err != nil {
			return nil, fmt.Errorf("kafka producer: %w", err)
		}
		qs.producer = prod
		// 查死信走只生产的这个实例：它不在消费组里，查询时自己另开一个短连接，
		// 不会碰落库消费者的位点。
		qs.dlq = prod
		qs.closers = append(qs.closers, prod.Close)

		// 建 topic 用生产端的连接，失败直接退出：
		// 分区数决定了落库并发上限，不能让它悄悄跑在默认 1 分区上。
		if err := prod.EnsureTopic(ctx); err != nil {
			qs.close()
			return nil, fmt.Errorf("ensure topic %q: %w", base.Topic, err)
		}

		for i := 0; i < workers; i++ {
			ccfg := base
			ccfg.Group = cfg.KafkaGroup
			c, err := queue.NewKafkaQueue(ccfg, log)
			if err != nil {
				qs.close()
				return nil, fmt.Errorf("kafka consumer %d: %w", i, err)
			}
			qs.consumers = append(qs.consumers, c)
			qs.closers = append(qs.closers, c.Close)
			// 周期性提交水位；ctx 结束时它会做一次阻塞 flush。
			go c.Run(ctx)
		}
		// dlq 取 prod 上生效的值，不是配置里的原始值：留空时真实 topic
		// 是 <topic>.dlq，打空字符串会让运维在 broker 上白找一圈。
		log.Info("kafka queue ready", "brokers", cfg.KafkaBrokers, "topic", base.Topic,
			"dlq", prod.DeadLetterTopic(), "group", cfg.KafkaGroup,
			"consumers", workers, "max_attempts", cfg.MaxAttempts)
		return qs, nil

	default:
		return nil, fmt.Errorf("未知的 SK_QUEUE=%q，只支持 redis / kafka", cfg.QueueKind)
	}
}
