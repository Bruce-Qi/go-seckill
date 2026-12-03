# syntax=docker/dockerfile:1

# ---------- 构建 ----------
FROM golang:1.23-alpine AS build
WORKDIR /src

# 先只拷依赖清单：go.mod/go.sum 没变时这一层命中缓存，改代码不用重新下载模块
COPY go.mod go.sum ./
RUN go mod download

COPY . .
# CGO_ENABLED=0：纯静态二进制，运行镜像不需要 libc，构建机也不需要 C 工具链
# -trimpath 抹掉构建机的绝对路径，-s -w 去掉符号表和调试信息
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags "-s -w" -o /out/seckill ./cmd/server \
 && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags "-s -w" -o /out/bench   ./cmd/bench

# ---------- 运行 ----------
FROM alpine:3.20
# wget 给 HEALTHCHECK 用（distroless 更小，但没有任何工具可以探活和排查）
# tzdata 让日志里的时间是本地时间而不是 UTC
RUN apk add --no-cache ca-certificates tzdata wget \
 && adduser -D -u 10001 seckill
ENV TZ=Asia/Shanghai

COPY --from=build /out/seckill /usr/local/bin/seckill
# 压测工具一起打进来：验收脚本不用再准备 Go 环境
COPY --from=build /out/bench   /usr/local/bin/bench

# 不用 root 跑。这个进程只需要监听一个端口，没有任何理由拿 root
USER seckill
EXPOSE 8080

# start-period 给够：MySQL 冷启动时这边会先连不上
HEALTHCHECK --interval=5s --timeout=3s --start-period=15s --retries=12 \
  CMD wget -qO- http://127.0.0.1:8080/healthz >/dev/null 2>&1 || exit 1

ENTRYPOINT ["/usr/local/bin/seckill"]
