package cache

import "github.com/redis/go-redis/v9"

// DeductScript 是整个系统唯一的库存扣减决策点。
// 幂等判定、限购判定、库存判定、扣减、本地消息表占位、延迟取消登记
// 全部在这一次 Lua 执行里完成：Redis 单线程保证互斥，不需要分布式锁，
// 也不存在"幂等键占了但库存没扣"之类的中间态。
//
// KEYS: 1 库存 hash  2 用户已买 hash  3 幂等 key  4 本地消息表 zset  5 消息体 hash  6 延迟取消 zset
// ARGV: 1 userID  2 orderNo  3 单用户限购  4 幂等TTL秒  5 now秒  6 应取消时间秒  7 消息体JSON
// 返回: {code, orderNo, seq}
//
//	code 0=成功 1=库存不足 2=超限购 3=重复请求(orderNo 为首次结果) 4=库存未预热
var DeductScript = redis.NewScript(`
local prev = redis.call('GET', KEYS[3])
if prev then
  return {3, prev, 0}
end
local total = tonumber(redis.call('HGET', KEYS[1], 'total'))
if total == nil then
  return {4, '', 0}
end
local sold = tonumber(redis.call('HGET', KEYS[1], 'sold')) or 0
local bought = tonumber(redis.call('HGET', KEYS[2], ARGV[1])) or 0
if bought >= tonumber(ARGV[3]) then
  return {2, '', 0}
end
if sold >= total then
  return {1, '', 0}
end
local seq = redis.call('HINCRBY', KEYS[2], ARGV[1], 1)
redis.call('HINCRBY', KEYS[1], 'sold', 1)
redis.call('SETEX', KEYS[3], tonumber(ARGV[4]), ARGV[2])
redis.call('ZADD', KEYS[4], tonumber(ARGV[5]), ARGV[2])
redis.call('HSET', KEYS[5], ARGV[2], ARGV[7])
redis.call('ZADD', KEYS[6], tonumber(ARGV[6]), ARGV[2])
return {0, ARGV[2], seq}
`)

// RevertScript 回补库存。靠一个 NX 守卫 key 保证同一订单只回补一次，
// 所以上层的超时取消任务、死信处理、对账任务可以放心重复调用。
//
// KEYS: 1 库存 hash  2 用户已买 hash  3 回补守卫 key  4 本地消息表 zset  5 消息体 hash  6 延迟取消 zset
// ARGV: 1 userID  2 orderNo  3 守卫TTL秒
// 返回: 1 本次真的回补了  0 之前已回补过
var RevertScript = redis.NewScript(`
if redis.call('SETNX', KEYS[3], '1') == 0 then
  return 0
end
redis.call('EXPIRE', KEYS[3], tonumber(ARGV[3]))
local sold = tonumber(redis.call('HGET', KEYS[1], 'sold')) or 0
if sold > 0 then
  redis.call('HINCRBY', KEYS[1], 'sold', -1)
end
local bought = tonumber(redis.call('HGET', KEYS[2], ARGV[1])) or 0
if bought > 0 then
  redis.call('HINCRBY', KEYS[2], ARGV[1], -1)
end
redis.call('ZREM', KEYS[4], ARGV[2])
redis.call('HDEL', KEYS[5], ARGV[2])
redis.call('ZREM', KEYS[6], ARGV[2])
return 1
`)

// ConfirmScript 订单已支付：清掉本地消息表占位和延迟取消登记，
// 但不动 sold —— 已支付的库存就该一直占着。
//
// KEYS: 1 本地消息表 zset  2 消息体 hash  3 延迟取消 zset
// ARGV: 1 orderNo
var ConfirmScript = redis.NewScript(`
redis.call('ZREM', KEYS[1], ARGV[1])
redis.call('HDEL', KEYS[2], ARGV[1])
redis.call('ZREM', KEYS[3], ARGV[1])
return 1
`)

// TokenBucketScript 单用户令牌桶。
// KEYS: 1 桶 key   ARGV: 1 容量 2 每秒填充 3 now毫秒 4 本次消耗
// 返回 1 放行 / 0 拒绝
var TokenBucketScript = redis.NewScript(`
local cap = tonumber(ARGV[1])
local rate = tonumber(ARGV[2])
local now = tonumber(ARGV[3])
local cost = tonumber(ARGV[4])
local d = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(d[1])
local ts = tonumber(d[2])
if tokens == nil or ts == nil then
  tokens = cap
  ts = now
end
tokens = math.min(cap, tokens + (now - ts) / 1000.0 * rate)
local allowed = 0
if tokens >= cost then
  tokens = tokens - cost
  allowed = 1
end
redis.call('HSET', KEYS[1], 'tokens', tokens, 'ts', now)
redis.call('PEXPIRE', KEYS[1], math.ceil(cap / rate * 1000) + 1000)
return allowed
`)

// LandedScript 订单已落库：清掉本地消息表占位，但保留延迟取消登记
// （订单还是待支付，仍然需要被超时取消）。
//
// KEYS: 1 本地消息表 zset  2 消息体 hash   ARGV: 1 orderNo
var LandedScript = redis.NewScript(`
redis.call('ZREM', KEYS[1], ARGV[1])
redis.call('HDEL', KEYS[2], ARGV[1])
return 1
`)

// ProbeScript 在本地库存桶拒绝一个请求之后，用一次往返同时问清两件事：
//  1. 这是不是一次客户端重试（幂等记录里有没有结果）；
//  2. Redis 里到底还有没有货。
//
// 这样本地桶的拒绝才能给出诚实的答案：有结果就返回原结果，
// 真没货才说售罄，还有货就说"忙，请重试"。
//
// KEYS: 1 幂等 key  2 库存 hash
// 返回: {orderNo 或 ”, remain}；remain = -1 表示库存还没预热
var ProbeScript = redis.NewScript(`
local prev = redis.call('GET', KEYS[1])
local total = tonumber(redis.call('HGET', KEYS[2], 'total'))
local remain = -1
if total ~= nil then
  local sold = tonumber(redis.call('HGET', KEYS[2], 'sold')) or 0
  remain = total - sold
end
if prev then
  return {prev, remain}
end
return {'', remain}
`)
