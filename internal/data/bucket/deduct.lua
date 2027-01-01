-- 桶扣减：一次 request-no 要么整体成功，要么什么都不写。
--
-- KEYS[1]      = 幂等标记 key（同一锁单同一 slot）
-- KEYS[2..N+1] = 桶 key，顺序由客户端按 request-no 旋转得到（打散热点桶）
-- KEYS[N+2]    = db 可卖量快照 key（值 = 建桶时的 sq-lq）
-- KEYS[N+3]    = gate key（存在即"这个锁单正在被收口"，一律拒绝新扣减）
-- ARGV[1]      = 数量
-- ARGV[2]      = 标记 TTL（秒）：必须 ≥ 调用方最长重试窗口
-- ARGV[3]      = 桶键 TTL（秒）：每次成功扣减都续期，所以活跃锁单的键永不过期
--
-- 返回 {code, totalAfter, bucketIndex, dbSellable}
--   code  0 = 成功，2 = 同键重放，3 = db 快照缺失（需调用方回填），
--         4 = gate 已关（锁单正在被收口/编辑，稍后用同一个键重试）,
--         -1 = 桶丢失，-2 = 总量不足
--
-- 三条设计要点：
--  1) 先算总量再写：跨桶扣减必须 all-or-nothing，否则会留下"扣了半个订单"的脏额度；
--  2) 幂等标记写在同一个脚本里、同一个 slot 里：GET-then-SET 两步会被并发撕开，
--     而 Redis 单线程 + 同 slot 保证了"查标记 → 扣桶 → 写标记"是原子的；
--  3) 标记里存的是扣完后的总量与当时的 db 可卖量，所以重放能返回与首次**完全相同**的
--     结果，调用方不会因为重试看到两个不同的余量而怀疑自己扣了两次。
--
-- 为什么要有 db 快照（KEYS[N+2]）：对外"剩余可售"是**全局**口径（桶余 + DB 可卖），
-- 不是桶余。sq-lq 在锁单存续期内稳定（结算同时做 sq-=x / lq-=x，差额不变），所以建桶时
-- 存一份就够；任何改动 sq 或 lq 的管理动作负责刷新它。缺失时返回 code=3 让上层从 DB 回填，
-- 属于自愈路径，不会长期缺。

-- gate 必须最先判：它是"停止流入"的开关。
-- 编辑库存这类重操作会先把 gate 关上，让新请求立刻被挡回去（一次 EXISTS，不扣任何额度），
-- 之后 DB 侧才不会被源源不断的新明细插入拖住 —— 没有这一步，编辑要和压测抢同一个行锁，
-- 实测 30 并发下要 14 秒才拿到，直接把请求预算耗光。
if redis.call('EXISTS', KEYS[#KEYS]) == 1 then
  return {4, 0, 0, 0}
end

local marker = redis.call('GET', KEYS[1])
if marker then
  local b, total, db = string.match(marker, '^(%-?%d+)|(%-?%d+)|(%-?%d+)$')
  if b then
    return {2, tonumber(total), tonumber(b), tonumber(db)}
  end
  -- 旧格式（只有 bucket|total，没有 db）或标记损坏：无法给出全局口径，
  -- 让上层回填 db 快照后重来（扣减本身仍幂等，标记已存在就不会多扣）。
end

local dbraw = redis.call('GET', KEYS[#KEYS - 1])
if not dbraw then
  return {3, 0, 0, 0}
end
local dbv = tonumber(dbraw)
if dbv == nil then
  return {3, 0, 0, 0}
end

local keyTTL = tonumber(ARGV[3])
local qty = tonumber(ARGV[1])
if qty == nil or qty <= 0 then
  return {-2, 0, 0, dbv}
end

local n = #KEYS - 3
local per = {}
local total = 0
for i = 1, n do
  local raw = redis.call('GET', KEYS[i + 1])
  if not raw then
    return {-1, 0, 0, dbv}
  end
  local v = tonumber(raw)
  if v == nil then
    return {-1, 0, 0, dbv}
  end
  per[i] = v
  total = total + v
end

if total < qty then
  return {-2, total, 0, dbv}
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
    -- 滑动续期：扣一次续一次，所以"没人再动的锁单"才会在 key_ttl 后消失
    redis.call('SET', KEYS[i + 1], per[i] - take, 'EX', keyTTL)
    need = need - take
    last = i - 1
  end
end

local after = total - qty
redis.call('SET', KEYS[1],
  tostring(last) .. '|' .. tostring(after) .. '|' .. tostring(dbv),
  'EX', ARGV[2])
return {0, after, last, dbv}
