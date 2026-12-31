-- 桶扣减：一次 request-no 要么整体成功，要么什么都不写。
--
-- KEYS[1]      = 幂等标记 key（同一锁单同一 slot）
-- KEYS[2..N+1] = 桶 key，顺序由客户端按 request-no 旋转得到（打散热点桶）
-- ARGV[1]      = 数量
-- ARGV[2]      = 标记 TTL（秒）
--
-- 返回 {code, totalAfter, bucketIndex}
--   code  0 = 成功，2 = 同键重放，-1 = 桶丢失，-2 = 总量不足
--
-- 三条设计要点：
--  1) 先算总量再写：跨桶扣减必须 all-or-nothing，否则会留下"扣了半个订单"的脏额度；
--  2) 幂等标记写在同一个脚本里、同一个 slot 里：GET-then-SET 两步会被并发撕开，
--     而 Redis 单线程 + 同 slot 保证了"查标记 → 扣桶 → 写标记"是原子的；
--  3) 标记里存的是扣完后的总量，所以重放能返回与首次**完全相同**的结果，
--     调用方不会因为重试看到两个不同的余量而怀疑自己扣了两次。

local marker = redis.call('GET', KEYS[1])
if marker then
  local b, total = string.match(marker, '^(%-?%d+)|(%-?%d+)$')
  if b then
    return {2, tonumber(total), tonumber(b)}
  end
  -- 标记损坏：当作没有，让这一次重新扣（最坏是多扣，收口回收会兜住）
end

local qty = tonumber(ARGV[1])
if qty == nil or qty <= 0 then
  return {-2, 0, 0}
end

local n = #KEYS - 1
local per = {}
local total = 0
for i = 1, n do
  local raw = redis.call('GET', KEYS[i + 1])
  if not raw then
    return {-1, 0, 0}
  end
  local v = tonumber(raw)
  if v == nil then
    return {-1, 0, 0}
  end
  per[i] = v
  total = total + v
end

if total < qty then
  return {-2, total, 0}
end

-- 从客户端给定的起点顺序取，取满为止
local need = qty
local last = 0
for i = 1, n do
  if need == 0 then
    break
  end
  local take = per[i]
  if take > need then
    take = need
  end
  if take > 0 then
    redis.call('SET', KEYS[i + 1], per[i] - take)
    need = need - take
    last = i - 1
  end
end

local after = total - qty
redis.call('SET', KEYS[1], tostring(last) .. '|' .. tostring(after), 'EX', ARGV[2])
return {0, after, last}
