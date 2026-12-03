# 轻量级秒杀 / 限时抢购系统

库存扣减只发生在 Redis 的一段 Lua 脚本里，MySQL 永远不参与并发竞争，只做事实记录和对账基准。

## 快速开始

零依赖试跑（进程内 Redis 替身 + 内存订单库，没有 Docker 也能跑）：

```bash
make run-dev
```

另开一个终端跑压测（5000 并发抢 100 件）：

```bash
make bench        # 10000 并发抢 200 件 + 幂等验证 + 库存核对
```

运维接口（建活动、查库存、查死信）要带密钥。`make` 的目标已经注入了一个本地值：

```bash
curl -H "Authorization: Bearer dev-only-not-a-secret" \
     localhost:8080/api/v1/admin/deadletters?limit=50
```

带真实依赖跑（Redis + MySQL）：

```bash
make up && make run-mysql
```

把落库消息队列换成 Kafka（Redis 仍然负责库存扣减）：

```bash
make up-kafka && make run-kafka
make test-kafka        # 真 Kafka 集成测试，没有 broker 时自动 skip
```

Kafka 用的是 `bitnamilegacy/kafka:3.7`：2025 年 8 月 Bitnami 下架了免费目录，`bitnami/kafka:3.7` 已经拉不到，旧镜像搬进了归档仓库 `bitnamilegacy/`。归档仓库不再更新，长期维护应该换成官方 `apache/kafka`（环境变量名不一样，compose 里要一起改）。

跑测试：

```bash
make test        # 全部单测 + 端到端测试
make race        # 加竞态检测，跑两遍
```

### 整套跑在容器里

本机不装 Go 也能跑：镜像里同时打了 `seckill` 和 `bench` 两个二进制。

```bash
make docker-up          # 构建镜像 + 起 Redis / MySQL / 应用
make docker-bench       # 在应用容器里跑验收压测
make docker-logs
make docker-down        # 连数据卷一起删
```

换 Kafka 投递：

```bash
make docker-up-kafka
```

几个值得说明的地方：

- **容器里连 Kafka 走 `kafka:9094`，不是宿主机用的 `9092`。** broker 配了两个对外监听器：`EXTERNAL` 把自己通告成 `127.0.0.1:<宿主机端口>`，`INTERNAL` 通告成 `kafka:9094`。只配一个的话，容器里连 `kafka:9092` 会在元数据握手后被 broker 指引去连 `127.0.0.1:9092` —— 也就是容器自己，现象是"连上了但发不出去"，很难查。
- **宿主机端口都能挪开。** 开发机上 6379 / 3306 被别的项目常驻占着是常态，不该逼着人改仓库里的文件：

  ```bash
  SK_REDIS_PORT=16379 SK_MYSQL_PORT=13307 make docker-up
  ```

  可用的有 `SK_HTTP_PORT` / `SK_REDIS_PORT` / `SK_MYSQL_PORT` / `SK_KAFKA_PORT`，默认值就是原来那几个。`SK_KAFKA_PORT` 会同时改掉 `EXTERNAL` 通告的端口，否则宿主机上的客户端会被指到一个连不上的端口。如果你是用 `-f` 叠加 override 文件改端口，记住 compose 合并 `ports` 是**追加**不是替换，必须写 `ports: !override [...]`。
- **镜像不用 root 跑**，静态编译（`CGO_ENABLED=0`），`HEALTHCHECK` 打 `/healthz`，`start-period=15s` 是留给 MySQL 冷启动的。
- **故意没写 `restart` 策略**：这是本地开发用的 compose，不该在重启机器之后自己悄悄起来占端口。
- `SK_ADMIN_TOKEN` 不配不是"不鉴权"而是 `/api/v1/admin/*` 整组锁死，见下面「运维接口的鉴权」。compose 里的默认值只够本地用。

这套容器化路径两种队列后端都实测过一遍（10000 并发抢 200 件 + 50 次幂等重试 + 库存核对，全部 PASS）：Redis Stream 25401 req/s（p99 78.5ms），Kafka 17761 req/s（p99 296.5ms）。这个吞吐比下面「验收」里的宿主机数字高，是因为压测跑在应用容器内部走 loopback，少了一层宿主机网络栈 —— 不要拿它和宿主机那组数字直接比。

## 分层

| 层 | 职责 | 是否可信 |
|---|---|---|
| 网关 / CDN | 静态化、单用户令牌桶、并发闸门 | — |
| 本地库存桶（进程内） | 前置挡板，只在多实例部署下启用 | 不可信，允许少卖 |
| 本地售罄熔断（进程内） | 确认卖空后不再触碰多 key 的 Lua | 由 Redis 确认后才打开 |
| Redis Hash + Lua | **唯一的库存扣减决策点** | 准实时真相 |
| Redis Stream / Kafka | 下单消息队列，`SK_QUEUE` 切换；两边都只做至少一次投递 | — |
| Redis ZSET | 本地消息表 + 延迟取消登记，和扣减在同一个 Lua 里原子写入 | — |
| MySQL | 订单、库存流水；唯一索引是防超卖的最后一道物理防线 | 最终真相 |

## 核心设计

### 为什么不超卖

三道锁，层层收紧：

1. `internal/cache/script.go` 的 `DeductScript`：幂等判定、限购判定、库存判定、扣减、消息表占位、延迟取消登记**全部在一次 Lua 执行里完成**。Redis 单线程保证互斥，不需要分布式锁，也不存在"幂等键占了但库存没扣"的中间态。
2. 消费侧落库前的二次校验。
3. `orders` 表的 `UNIQUE(activity_id, user_id, seq)`：限购 N 件时，同一用户在同一活动内物理上最多只能有 N 行。

### 幂等

- 订单号在扣减**之前**生成（`internal/idgen`），所以同一个 `request_id` 的重试永远拿到同一个订单号。
- 幂等记录由 Lua 原子写入，并在三条路径上都被尊重：
  - 正常路径：Lua 第一行就查幂等记录；
  - 被单用户令牌桶拦下：先查一次幂等记录，命中就返回首次结果，不会把重试误判成"请求过于频繁"；
  - 售罄熔断已打开：同样先查一次幂等记录，不会因为活动卖完了就把已经抢到的人也回绝掉。
- 消息重复消费：靠订单表唯一索引，重复消费不产生第二张单。
- 重复支付回调：状态机 CAS，第二次回调幂等返回。

### 限流阈值的依据

| 层 | 阈值怎么来的 |
|---|---|
| 单用户令牌桶 | 按**人的点击速率**定（默认 1 req/s，突发 3），与系统容量无关 |
| 并发闸门 `MaxInflight` | = 压测得到的单实例安全并发（P99 < 100ms 时的并发数）× 实例数 × 安全系数 |
| 自适应保护 | 不设固定 QPS：并发 > 最大完成速率 × 最小 RT 时判定过载（Little's 定律 / BBR 思路），且有 `SK_ADAPTIVE_MIN_INFLIGHT` 下限兜底 |

自适应保护**默认关闭**（`SK_ADAPTIVE=1` 打开）。原因写在 `internal/config/config.go`：在 RT 只有几十微秒的链路上，`maxComplete × minRT` 算出来的"所需并发"不到 1，会把该放行的请求也刷掉，实测会导致少卖。打开前要先用压测确认 `SK_ADAPTIVE_MIN_INFLIGHT` 这个下限。

### 扣减成功但下单失败怎么办

本地消息表和库存扣减写在**同一个 Lua** 里，所以"扣了库存但没留下痕迹"不可能发生。之后：

- 投递消息失败 → 不回滚库存，对账任务（`internal/worker/reconcile_worker.go`）扫到未落库的占位会重投；
- 消费落库失败 → 不 ACK，留在 PEL 里由 `XAUTOCLAIM` 重投；
- 超过 `SK_PENDING_DEADLINE_SEC` 仍未落库 → 回补库存并作废，宁可少卖也不让库存被幽灵订单永久占住。

### 队列换成 Kafka：语义上少了什么

两个实现都挂在 `internal/queue/queue.go` 的 `Producer` / `Consumer` 接口上，但它们的可靠性模型不一样，不能当成等价替换：

| | Redis Stream | Kafka |
|---|---|---|
| 确认粒度 | **逐条 ACK**，PEL 精确记住哪条没确认 | 每分区**只有一个 offset 水位** |
| 单条重投 | `XAUTOCLAIM` 定点捞回那一条 | 没有这个能力，只能把水位倒回去重放 |
| 堵塞影响面 | 一条毒消息只卡自己 | 一条毒消息卡住它身后整个分区 |

所以 `internal/queue/kafka.go` 里加了一层 `offsetTracker`（`offset_tracker.go`），把"逐条 ACK"翻译成"连续水位"：

- 每条消息投出去时登记在 `inflight`，ACK 时记在 `acked`；
- 水位**只沿着连续已 ACK 的 offset 往前推，碰到第一个空洞就停**。中间那条落库失败没 ACK，它后面的全都不提交；
- 提交失败不清状态，下一轮重试，所以"提交成功"是幂等的、可重放的；
- `rebalance` 被收走分区前先做一次阻塞 flush（`OnPartitionsRevoked`），再 `forget` 掉本地状态，避免把别人的分区水位提交上去；
- 带上 leader epoch 一起提交，broker 发生截断时提交会被拒绝而不是写坏水位。

代价要说清楚：

- **重投会连带重放空洞之后已经 ACK 过的消息。** 这是 Kafka 的单水位模型决定的，不是实现的取巧。之所以安全，是因为落库本身幂等 —— `orders` 表的 `uk_order_no` + `uk_user_seq` 让重复消费变成一次 `INSERT IGNORE`，`worker.Land` 对已存在的订单直接返回成功。
- **一条永远失败的消息会把整个分区的水位永久卡住。** 落库 worker 每 10s 调一次 `Claim`，它用 `offsetTracker.stuck()` 找出水位停滞超过 `minIdle` 的分区，登记一次 seek 回退重投（对应 Redis Stream 的 `XAUTOCLAIM`）。重试 `SK_MAX_ATTEMPTS` 次仍不成功就转死信、ack 掉、放水位过去 —— 见下面"死信队列"。
- 生产者开了 `acks=all` + 幂等 producer，但单节点 broker 下 `acks=all` 退化成单副本，宕机即丢。compose 里的 Kafka 只用于本地跑通，生产至少 3 broker / RF=3 / `min.insync.replicas=2`。

两种模式下落库 worker 的代码完全不变 —— 它只知道"收到消息、落库、ACK"，不知道水位这件事。

### 死信队列

重投不能无限重投。一条怎么都落不了库的消息（字段非法、业务逻辑有 bug、依赖永久不可用），在 Kafka 下会把它身后整个分区卡死，在 Redis Stream 下会一直占着 PEL 的名额反复重投。所以两种后端都有同一个出口：**投满 `SK_MAX_ATTEMPTS` 次仍不成功，就转进死信队列，然后确认掉原消息。**

| | 投递次数记在哪 | 死信去哪 |
|---|---|---|
| Redis Stream | PEL 自带的 delivery count（`XPENDING`），Redis 维护 | `sk:stream:order:dlq` |
| Kafka | `offsetTracker` 的进程内计数 | `<topic>.dlq` |

四个要点：

1. **先转投，确认落盘，再确认原消息。** 顺序颠倒就是丢单：先 ack 再转投，万一转投失败，这条消息库存已扣、订单不存在、还没有任何痕迹。转投失败就什么都不做，让它继续卡在 PEL / 水位上 —— **卡住比丢单安全**。这条有专门的测试（把死信 key 占成 string 类型让 `XADD` 必然失败，断言消息仍在 PEL 里）。
2. **解不出来的消息不等次数耗尽，直接转死信。** 一条 JSON 解析失败的消息重试 5 次结果一样。这里原来的实现是"ack 掉算了"，那等于把一笔已扣库存的订单悄悄丢掉 —— 现在它进死信，带着原始 body。
3. **转死信只放过队列，不负责还库存。** 库存归对账任务：本地消息表里的占位还在，超过 `SK_PENDING_DEADLINE_SEC` 后 `drainPending` 回补库存并作废，留下 `revert_undelivered` 流水。`internal/worker/deadletter_test.go` 把这条链路整个串起来验证（扣库存 → 永远落不了库 → 转死信 → 对账回补 → 重复对账不多还）。
4. **告警用 ERROR 级别。** 死信里有东西就意味着有订单永久失败了，库存虽然能自动回补，但失败原因只能靠人看死信里的 `reason` / `attempts` / 溯源字段（Kafka 放在 record header，Redis 放在 stream field）。

#### 查死信

```
GET /api/v1/admin/deadletters?limit=50
```

```json
{"code":0,"msg":"ok","data":{
  "backend":"redis","name":"sk:stream:order:dlq","total":3,
  "items":[{"id":"1764742...-0","reason":"retry_exhausted","attempts":5,
            "origin":"1764741...-0","parked_at":"2026-12-03T10:21:44.1+08:00",
            "order_no":"SK20261203...","body":"{\"order_no\":...}"}]}}
```

两种后端走同一个 `queue.DeadLetterReader` 接口，返回体字段一致：Redis 读 `XREVRANGE`，Kafka 先用 `kadm` 拿每个分区的低/高水位算出要读的区间，再**另起一个短连接**用 `ConsumePartitions` 精确读那一段 —— `ConsumePartitions` 和消费组互斥，复用落库消费者的 client 会把它的位点搅乱。查完就关。

三个决定值得说清楚：

- **只给看，不给重投。** 一条消息进死信，意味着对账任务已经盯上它了：超过 `SK_PENDING_DEADLINE_SEC` 之后 `drainPending` 会回补库存、作废这笔订单。这时候把死信重新投回落库队列，就是拿一份"库存已经还回去了"的消息去建订单 —— **凭空多卖一件**。重放必须重新走一次下单链路（重新扣库存），不是把旧消息塞回队列中段。真要补单，拿 `order_no` 和 `body` 走人工补偿流程，这个决定不该由一个 HTTP 接口替人做。
- **`attempts` 的含义两种后端必须一致**：都是"真正投给业务几次"。`retry_exhausted` 等于 `SK_MAX_ATTEMPTS`，`decode_failed` 恒为 1。Kafka 侧一度记成 `MAX+1`（把那次已经决定不投的也算上了），运维拿着 `attempts=6` 对 `SK_MAX_ATTEMPTS=5` 会以为上限失效 —— 这个差一只有接上真 broker 跑集成用例才暴露出来，两种后端现在都有用例钉住它。
- **`total` 和 `limit` 分开。** `limit` 只限制返回条数，`total` 始终是死信里的总量 —— 看到 3 条里的 2 条可以，看到"一共就 2 条"就是被骗了。Redis 的 `total` 是 `XLEN`，精确（死信 stream 不设过期也不 trim，它是给人看的证据）；Kafka 的是各分区 `高水位 - 低水位` 之和，会被 retention 削掉，所以它是"现在还留着多少"，不是"历史上一共进过多少"。
- **后端读不动时返回 503，不返回空列表。** 假装死信是空的最危险 —— 运维会以为没出事。后端不支持查死信（`dlq` 为 nil）同样给 503 + 业务码 1010。

这个接口返回体里带着 `user_id`、`order_no` 和完整消息体，所以它和整个 `/admin` 一样挂在鉴权后面 —— 见下面"运维接口的鉴权"。

两个仍然存在的边界：

- **Kafka 的重试计数在 rebalance 或进程重启后归零**（Redis 走 PEL，不受影响）。Kafka 没有地方存这个计数，代价是极端情况下毒消息会被多投几轮，不会不转。
- **对账任务在 grace 期内会重投同一笔订单**，重投出来的是一条新消息、计数从头开始。所以真实的重试预算是 `SK_MAX_ATTEMPTS × 重投轮数`，直到 `SK_PENDING_DEADLINE_SEC` 截止；同一个订单号在死信里可能出现多条。这是故意的：宁可多试几次，也不要把一笔还有救的订单提前判死。

### 运维接口的鉴权

`/api/v1/admin/*` 全部要求 `Authorization: Bearer <SK_ADMIN_TOKEN>`，密钥用 `crypto/subtle` 定长比较。三个决定：

- **没配 `SK_ADMIN_TOKEN` 就全部锁死，不是全部放开。** 这和系统其他地方的降级原则是同一条 —— 降级只能往"少卖"偏，不能往"超卖"偏；安全上的对应物就是配置错了只能往"谁都进不去"偏。漏配环境变量是最常见的部署事故，而这几个接口能建活动、能看到 `user_id` 和完整下单消息体，fail-open 一次就是一次数据泄露，fail-closed 一次只是运维自己进不去。这种情况返回 **503 + 1010** 而不是 401：不是调用方送错了凭证，是这台服务缺配置，状态码得让人分清问题在哪一边。启动时也会 WARN 一行（只打印密钥长度，不打印内容 —— 启动日志最容易被整段贴进工单）。
- **鉴权包的是整个 `/admin` 子路由，不是每个 handler。** 以后新加的运维接口自动就是受保护的，不会因为谁忘了套一层而裸奔。外层那条路由不绑 method，所以未知路径和错误方法都是先 401 再 404/405 —— 否则不带凭证的人能靠 404 和 405 的差异把运维接口有哪些探出来。
- **密钥只认请求头，不认 `?token=`。** URL 会进 access log、进 Referer、进浏览器历史，等于把密钥抄送给链路上每一个中间环节。

刻意没做：多用户/多角色（这是运维面，一个共享密钥够用，真要分权该放网关）、鉴权失败限流（真要防爆破得在网关做，在这里补一个只会给人"已经防住了"的错觉）。共享密钥只是最低一道门 —— 密钥会泄露，网络边界不会，真实部署仍然该把 `/admin` 关在内网或网关后面。

### 支付回调丢失

不依赖回调。超时取消任务在取消之前**强制查一次支付网关**（`PaymentGateway` 接口，默认 `NopGateway`，接真实网关时替换），查到已支付就补单，避免把已付款的订单误取消。

### 对账

`ReconcileWorker` 比较 Redis 的 `sold` 和数据库的有效订单数：

- `redis.sold >= db` 是**安全方向**（缓存多扣 = 少卖），差值超阈值只告警；
- `redis.sold < db` 是**危险方向**（继续放行就会超卖），立刻以数据库为准重建缓存；
- 活动结束后强校准一次，释放在途占位造成的幽灵库存。

### 降级

| 依赖挂了 | 行为 | 数据退化成什么 |
|---|---|---|
| Redis | 返回"服务繁忙"（1010），**绝不退化到数据库扣库存** —— 那只是把雪崩从缓存转移到核心库 | 活动不可用，但零超卖、零数据损坏，已成功的订单不受影响 |
| 消息队列 | 库存已扣、消息表已占位，对账任务在队列恢复后补投 | 短时间内缓存显示的剩余库存偏少（偏安全） |
| 单条消息永久失败 | 投满上限后转死信，队列继续前进；库存由对账任务回补 | 这一笔少卖，并留下死信记录待人工处理 |
| MySQL | 下单仍可成功；订单查询降级为"处理中" | 恢复后批量落库 |
| 本地桶 / 活动缓存 | 桶未初始化时**一律放行**（一道还不知道库存是多少的闸门不能先把请求拦死） | 少卖，可接受 |

原则：**所有降级只允许向"少卖"方向偏移，绝不向"超卖"方向偏移。**

Redis 丢数据（主从切换、未开持久化）时不相信内存残值，用 `总库存 - 数据库有效订单数` 重建（`cache.Rebuild`）。

## 接口

```
POST /api/v1/seckill/orders              抢购下单 {activity_id,user_id,request_id}
GET  /api/v1/orders?user_id=1            我的订单
GET  /api/v1/orders/{orderNo}            订单详情
POST /api/v1/orders/{orderNo}/pay        模拟支付回调
POST /api/v1/admin/activities            运营：创建活动（自动预热库存）
GET  /api/v1/admin/activities/{id}/stock 运营：查剩余库存 + 数据库有效订单数
GET  /api/v1/admin/deadletters?limit=50  运维：查死信（最新的在前）
GET  /healthz
```

`/api/v1/admin/*` 全部需要 `Authorization: Bearer <SK_ADMIN_TOKEN>`；没配这个环境变量时整组接口返回 503。

业务失败一律返回 **HTTP 200 + 业务码**。只有三种情况用 HTTP 状态表达，因为它们都不是业务结果，而是"这个请求根本没进到业务里"：参数错误 400、运维鉴权失败 401、依赖不可用 503。不存在 500：

| 码 | 含义 |
|---|---|
| 1003 / 1004 | 活动未开始 / 已结束 |
| 1005 | 库存不足 |
| 1006 | 超过限购 |
| 1007 | 请求过于频繁（含本机配额打满的可重试背压） |
| 1098 | 订单号冲突（发号器撞车），需重试 |
| 1010 | 依赖不可用，已降级（含 `/admin` 未配密钥）|
| 1011 | 运维接口鉴权失败（HTTP 401）|

## 配置

全部走环境变量，见 `internal/config/config.go`。常用：

```
SK_ADMIN_TOKEN=<随机串>         /admin 接口密钥，留空 = 整组锁死（不是放开）
SK_STORE=mysql|memory          订单存储（memory 仅供 demo，重启丢数据）
SK_REDIS_EMBEDDED=1            进程内 Redis 替身，仅供本地试跑
SK_INSTANCES=4                 实例数，>1 才启用本地库存桶
SK_BUCKET_RATIO=0.8            本地桶占剩余库存的比例，其余留作共享缓冲
SK_PAY_TTL_SEC=900             多久未支付自动取消
SK_MAX_INFLIGHT=2000           单实例并发闸门
SK_ADAPTIVE=1                  打开自适应过载保护（默认关闭）
SK_QUEUE=redis|kafka           落库消息队列实现，默认 redis
SK_ORDER_WORKERS=2             并行落库消费者数量
SK_KAFKA_BROKERS=h1:9092,h2    kafka 模式必填，不填直接启动失败
SK_KAFKA_TOPIC=sk.order        topic 名
SK_KAFKA_GROUP=sk.order.lander 消费组
SK_KAFKA_PARTITIONS=12         建 topic 时的分区数（决定落库并发上限）
SK_KAFKA_COMMIT_MS=200         offset 水位提交间隔
SK_KAFKA_DLQ_TOPIC=sk.order.dlq 死信 topic，默认 <topic>.dlq
SK_MAX_ATTEMPTS=5              一条消息最多投给业务几次，超了转死信（两种后端共用）
```

## 验收

逐条对着一开始定的五条验收标准走了一遍（Apple Silicon 单机，Colima 上的 Redis 7 / Kafka 3.7 / MySQL 8.0 容器，服务和压测同机）。

**① N 个并发请求抢 M 件（N ≫ M），不超卖**

四种依赖组合各跑一遍 10000 并发抢 200 件，外加一次 50000 并发抢 500 件：

| 组合 | 吞吐 | p50 / p95 / p99 | 成功 / 售罄 | 结论 |
|---|---|---|---|---|
| 进程内 Redis 替身 + 内存订单库 | 10131 req/s | 44.2 / 72.0 / 164.5 ms | 200 / 9800 | PASS |
| 真 Redis + Redis Stream + 内存订单库 | 11726 req/s | 37.4 / 53.3 / 139.9 ms | 200 / 9800 | PASS |
| 真 Redis + 真 Kafka + 内存订单库 | 11513 req/s | 37.9 / 64.1 / 155.8 ms | 200 / 9800 | PASS |
| 真 Redis + Redis Stream + 真 MySQL | 10670 req/s | 41.3 / 59.0 / 145.4 ms | 200 / 9800 | PASS |
| 同上，50000 并发抢 500 件 | 11748 req/s | 79.6 / 111.9 / 204.5 ms | 500 / 49500 | PASS |

每一轮都满足：有效订单数**恰好等于**库存（不是"不超过"）、缓存已售 = 数据库有效订单、服务端零 ERROR 日志、压测后死信队列为空。
50000 那轮数据库里 501 行、501 个不同订单号，没有重号。

换成真实依赖后吞吐基本不变、p99 只多几十毫秒 —— 瓶颈在那段 Lua 的串行化上，不在网络往返。
并发从 500 提到 1000，吞吐封顶在 ~11.7k req/s、延迟线性翻倍，说明已经压到单实例的饱和点。
真 Kafka 下落库消费组 12 个分区 lag 全为 0，4 个消费者各持 3 个分区。
**单机单节点、同机压测，这些数字只能用来对比几种组合，不能当容量规划用。**

**② 同一用户重复请求只产生一个有效订单，且返回一致**

每一轮压测第二阶段都用同一个 `request_id` 连打 100 次（50000 那轮打 200 次）：全部返回首次的订单号、`repeated=true`，该用户有效订单数 = 1。

**③ 可预期的失败都是明确业务码，不是 500**

逐个场景打了一遍，HTTP 状态和业务码都对得上：

| 场景 | 业务码 | HTTP |
|---|---|---|
| 活动未开始 | 1003 | 200 |
| 活动已结束 | 1004 | 200 |
| 库存不足（第二个人） | 1005 | 200 |
| 超过限购（同人换 request_id） | 1006 | 200 |
| 单用户限流（连打 8 次，前 3 次通过） | 1007 | 200 |
| 活动不存在 | 1002 | 200 |
| 订单不存在 | 1008 | 200 |
| 参数错误（坏 JSON） | 1001 | 400 |

限流那条正好印证了阈值的依据：令牌桶容量 3、每秒补 1，所以前 3 次放行、之后全部 1007 —— 这是按"人点得多快"定的，和系统容量无关。全程没有出现任何 5xx。

**④ 并发扣减与幂等有单元测试**

```
TestConcurrentDeductNeverOversells   TestIdempotentSameRequestID
TestPlaceOrderNeverOversells         TestPlaceOrderIdempotentOnRetry
TestE2ENoOversellThroughHTTP         TestE2EIdempotentRetryThroughHTTP
TestPerUserLimit                     TestRevertIsIdempotent
TestPayIsIdempotentAndKeepsStock     TestCreateOrderUniqueUserSeqIsIdempotent
TestE2ESurvivesProcessRestart        TestLocalBucketLimitsPerInstance
```

连上真 broker 跑全量：**67 passed / 0 skipped**，`-race` 同样干净（queue 包带真 broker 单独跑过）。

**⑤ 重启后仍然正确，不依赖内存状态**

真 Redis + 真 MySQL，`kill -9` 掉进程（不给优雅退出的机会）再起一个新进程：

- 库存不重置：重启前下掉 2 件（库存 3），重启后第 3 单成功、第 4 单 1005 售罄
- 幂等记录跨进程有效：重放重启前的 `request_id`，拿回同一个订单号且 `repeated=true`
- MySQL 里不多不少 3 条

压测用的 `cmd/bench` 自己也会核对这三项，`结论：PASS` 是它算出来的，不是人看出来的。

测试覆盖：

- `internal/stock/stock_test.go` —— 并发扣减不超卖、并发同 request_id 只扣一次、限购、回补幂等、库存未预热、多实例本地桶
- `internal/seckill/service_test.go` —— 服务层不超卖、客户端重试幂等、活动窗口与库存不足的业务码、超时取消回补、支付幂等
- `internal/api/e2e_test.go` —— 走真实 HTTP + Redis Stream + 落库 worker 的端到端不超卖 / 幂等 / 进程重启后仍然正确
- `internal/idgen/idgen_test.go` —— 订单号唯一且单调、同毫秒内重启不撞号、不同 node 不撞号
- `internal/store/memory_test.go` —— 区分"重复消费"和"订单号撞车"
- `internal/queue/offset_tracker_test.go` —— Kafka 水位只沿连续 ACK 前进、碰空洞停住、空洞补齐后跳跃、提交失败可重试、重复 ACK 不回退、分区互不干扰、重试计数跨 seek 累计、重放的已 ACK 消息不计入重试
- `internal/queue/stream_test.go` —— 重试耗尽后转死信且次数卡准、上限内继续重投、解不出来的消息直接转死信、死信写不进去时消息留在 PEL
- `internal/worker/deadletter_test.go` —— 转死信的订单库存由对账任务回补并留下流水，重复对账不多还
- `internal/queue/deadletter_test.go` —— 死信查询：空队列返回空切片而不是 null、最新失败的排最前、`limit` 不改 `total`、解不出来的消息也查得到且 body 原样保留、`limit` 边界收敛
- `internal/api/deadletter_test.go` —— 死信接口的 HTTP 契约：`limit` 透传、字段不丢、后端不支持和后端报错都给 503 + 业务码 1010；另有一个用例把真实的 Redis Stream 队列接到真实路由上，让消息真的进死信再真的从接口读出来
- `internal/api/auth_test.go` —— 运维接口鉴权：三条 `/admin` 路由缺密钥/错密钥都 401 + 1011 且不带 data、正确密钥放行、scheme 大小写不敏感但密钥严格比对、**没配密钥时整组锁死（连空密钥也打不开）**、`?token=` 不算凭证、未知路径和错误方法先 401 再 404/405、`/healthz` 和下单接口不受影响、`adminTokenOK` 的边界（尾空格、多空格、前缀、裸 token）
- `internal/queue/kafka_test.go` —— 投递 ID 解析；真 Kafka 的收发往返、"未 ACK 消息换消费者后被重投"、重试耗尽转死信且水位放过毒消息、非法消息直接转死信、查死信能读到转投的记录且不搅乱消费组位点、死信里的 `attempts` 和 Redis 那边同义（需 `SK_KAFKA_BROKERS`，否则 skip）

`SK_KAFKA_BROKERS=127.0.0.1:9092 make test-kafka` 在真 broker（Kafka 3.7 KRaft 单节点）上跑过，5 个用例全过；连上 broker 跑全量是 **67 passed / 0 skipped**，`-race` 同样干净。

### 开发过程中测试抓到的三个真问题

1. **本地库存桶把"已抢完"误报成"请重试"**：桶的 quota 等于剩余库存，used 却按在途请求计数，于是它实际上是一个按库存数量定大小的并发闸门。单实例下已关掉它（`SK_INSTANCES=1`），削峰交给本地售罄熔断；多实例下保留，并在拒绝时用一次 probe 区分"重试 / 真售罄 / 忙"。
2. **同一毫秒内重启导致订单号撞车**：雪花序列号每新一毫秒就重置为 0，进程若在同一毫秒内重启，会原封不动地重发一遍重启前的订单号；而 `INSERT IGNORE` 把第二单静默吞掉 —— 库存扣了，订单凭空消失。现在发号器记住启动的那一毫秒，**等时钟跨过它才开始发号**（最多等 1ms），本进程的 ID 必然落在上一个进程之后的毫秒里，这是确定性的而不是靠概率；同时落库时回读校验，撞车直接报错让消息重投，而不是当成"已落库"。

3. **死信里的 `attempts` 在 Kafka 下比 Redis 多一**：Kafka 侧记的是"这将是第几次投递"，而那一次已经决定不投了，所以 `SK_MAX_ATTEMPTS=5` 的消息在死信里写着 `attempts=6`，运维照这个数去对配置会以为上限没生效（Redis 侧记的是真正投给业务的次数，5）。消息实际被投递的次数一直是对的，错的只有死信里那个数字 —— 所以单测和压测都看不出来。两边的用例当时都只断言了 `reason` 和 body，没断言这个字段。现在改成记 `attempt-1`，并且在两种后端的用例里都把它钉住（`retry_exhausted` = 上限值，`decode_failed` = 1）。

前两个是在反复跑测试（`go test -count=8`）时暴露的，第三个只有接上真 broker 才会暴露 —— 跑一遍全绿不代表没问题，全绿而且"没有依赖"更不代表。

## 参考来源

来自参考实现：

- 本地库存桶 + Redis Lua 两级扣减、本机配额 + 共享缓冲库存 —— [GuoZhaoran/spikeSystem](https://github.com/GuoZhaoran/spikeSystem)（经 DeepWiki 核对；其 README 内嵌的 Lua 与 `remoteSpike/remoteSpike.go` 不一致，以源码为准）
- 自适应限流不写死 QPS，用 `并发 > maxComplete × minRT` 判定 —— [alibaba/sentinel-golang](https://github.com/alibaba/sentinel-golang) 的 `core/system` BBR 策略
- Kafka 手动提交的约束（`DisableAutoCommit` + `BlockRebalanceOnPoll` + `AllowRebalance`、revoke 里必须同步提交、`SetOffsets` 只能在 poll 与 `AllowRebalance` 之间调用）—— [twmb/franz-go](https://github.com/twmb/franz-go) 的 `kgo` 文档与 `examples/manual_committing`
- `redis.NewScript` / `Script.Run` / `Cmd.Slice` 用法 —— [redis/go-redis](https://github.com/redis/go-redis) 官方 `example/lua-scripting`

自主设计（未检索到现成实现）：运维接口漏配密钥时锁死而不是放开（与"降级只允许偏向少卖"同源）、把逐条 ACK 翻译成"连续水位"的 `offsetTracker`（franz-go 只提供提交机制，不提供空洞语义）、幂等记录与订单号的生成顺序、把幂等/限购/扣减/消息表占位/延迟登记压进同一个 Lua、三条路径都要先查幂等记录、"降级只允许偏向少卖"这条约束、Redis 丢数据后按数据库重建、取消前强制查单、本地桶拒绝时用一次 probe 区分"重试/真售罄/忙"。

未检索到参考：缓存与数据库一致性方案（DeepWiki 对 go-zero 的 `cachedsql` 返回不可用），因此该部分为自主设计。
