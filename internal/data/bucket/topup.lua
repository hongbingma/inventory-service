-- 锁单额度就地补充（top-up）：往现有桶里"加量"，不做覆盖写。
--
-- KEYS[1..N]   = 桶 key（顺序即桶序号）
-- KEYS[N+1]    = db 可卖量快照 key
-- ARGV[1..N]   = 每个桶要加的增量（由调用方按 splitEvenly 摊好，总和必须等于本次补的量）
-- ARGV[N+1]    = 补完之后新的 db 快照值（sq - lq）
-- ARGV[N+2]    = 桶键/快照的 TTL（秒）
--
-- 返回 {code, totalAfter}
--   code  0 = 成功，totalAfter 是补完后的桶余总量
--        -1 = 桶键缺失（过期 / 被删 / 从未建过）：调用方应改走 rebuild
--
-- 为什么是 INCRBY 而不是 SET 覆盖写（rebuild.lua 的写法）：
--   SET 覆盖会把"并发扣减刚刚扣掉的那部分"抹回去，所以它必须先把 gate 关上排空流量；
--   INCRBY 是原子增量，与并发扣减天然可叠加 —— 这正是 top-up 能在请求路径上直接做、
--   而 rebuild 不能的原因。代价只有一条：键不存在时 INCRBY 会造出一个"只有增量"的新键，
--   丢掉原有额度，所以脚本开头必须逐个 EXISTS 探一遍，缺一个就整体退回去重建。
--
-- db 快照必须跟着改：补量让 lq 变大，sq - lq 随之变小。快照留在旧值会让
-- Admit 返回的 DBSellable 高估，`桶余 + DBSellable` 的判断随之偏乐观（不超卖，但会误报）。
if redis.call('EXISTS', KEYS[#KEYS]) == 0 then
  return {-1, 0}
end

local n = #KEYS - 1
for i = 1, n do
  if redis.call('EXISTS', KEYS[i]) == 0 then
    return {-1, 0}
  end
end

local ttl = tonumber(ARGV[n + 2])
for i = 1, n do
  local add = tonumber(ARGV[i])
  if add and add > 0 then
    redis.call('INCRBY', KEYS[i], add)
    redis.call('EXPIRE', KEYS[i], ttl)
  end
end

redis.call('SET', KEYS[n + 1], ARGV[n + 1], 'EX', ttl)

local total = 0
for i = 1, n do
  total = total + tonumber(redis.call('GET', KEYS[i]))
end
return {0, total}
