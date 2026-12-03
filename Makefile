.PHONY: test race up down up-kafka run run-dev run-mysql run-kafka test-kafka bench bench-small vet tidy \
        docker-up docker-up-kafka docker-down docker-logs docker-bench

# 本地试跑用的运维密钥。/api/v1/admin/* 没有它一律 503（不配 = 锁死，不是放开），
# 压测要建活动和核对库存，所以也得带上。
# 生产绝不要用这个值：写在 Makefile 里的密钥等于写在仓库里，从环境注入真随机值。
SK_ADMIN_TOKEN ?= dev-only-not-a-secret
export SK_ADMIN_TOKEN

test:
	go test ./...

race:
	go test -race -count=2 ./internal/...

vet:
	go vet ./...

tidy:
	go mod tidy

up:
	docker compose up -d redis mysql

# 单独起 Kafka（KRaft 单节点），给 SK_QUEUE=kafka 用
up-kafka:
	docker compose up -d kafka

down:
	docker compose down -v

# 零依赖试跑：进程内 Redis + 内存订单库，没有 Docker 也能跑通压测
run-dev:
	SK_STORE=memory SK_REDIS_EMBEDDED=1 go run ./cmd/server

# 真 Redis，订单存内存
run:
	SK_STORE=memory go run ./cmd/server

# 依赖 Redis + MySQL，重启后数据仍然正确
run-mysql:
	SK_STORE=mysql go run ./cmd/server

# 真 Redis 存库存 + Kafka 投递落库消息（先 make up-kafka）
run-kafka:
	SK_STORE=memory SK_QUEUE=kafka SK_KAFKA_BROKERS=127.0.0.1:9092 go run ./cmd/server

# 真 Kafka 集成测试；没设 SK_KAFKA_BROKERS 时这些用例会自动 skip
test-kafka:
	SK_KAFKA_BROKERS=127.0.0.1:9092 go test -count=1 -v -run Kafka ./internal/queue/

bench:
	go run ./cmd/bench -n 10000 -c 500 -stock 200 -retries 100

bench-small:
	go run ./cmd/bench -n 500 -c 100 -stock 20

# ---------- 整套跑在容器里 ----------
# 下面这些不需要本机装 Go：镜像里同时打了 server 和 bench 两个二进制。
# 端口被占时用 SK_HTTP_PORT / SK_REDIS_PORT / SK_MYSQL_PORT / SK_KAFKA_PORT 挪开，
# 例如：SK_REDIS_PORT=16379 SK_MYSQL_PORT=13307 make docker-up

# Redis + MySQL + 应用，一键起全套（第一次会构建镜像）
docker-up:
	docker compose --profile app up -d --build

# 换 Kafka 投递。容器内连的是 kafka:9094（INTERNAL 监听器），不是宿主机的 9092
docker-up-kafka:
	SK_QUEUE=kafka docker compose --profile app up -d --build kafka app

docker-down:
	docker compose --profile app down -v

docker-logs:
	docker compose logs -f app

# 在应用容器里跑验收压测：不经过宿主机网络栈，也不需要本机 Go 环境
docker-bench:
	docker compose exec app bench -n 10000 -c 200 -stock 200 -retries 50
