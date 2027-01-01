-- 桶初始化：为一次划拨建 N 个桶。
-- KEYS[1..N] = 桶 key（同一锁单在同一 slot，靠 hash tag {ld<id>}）
-- KEYS[N+1]  = db 可卖量快照 key
-- KEYS[N+2]  = gate key（建桶/重建意味着"重新开放"，要把它清掉）
-- ARGV[1..N] = 每个桶的容量
-- ARGV[N+1]  = db 可卖量（建桶那一刻的 sq-lq）
-- ARGV[N+2]  = 桶键 TTL（秒）—— 兜底寿命，不是"锁单寿命"：活跃锁单靠每次扣减续期
-- 返回：实际新建的桶数（已存在的不动，天然幂等）
--
-- 桶用 SETNX（重试不覆盖已经在跑的扣减），db 快照用 SET：它是"当前事实"的快照，
-- 重试时以最后一次写入为准。
local ttl = tonumber(ARGV[#ARGV])
local dbv = ARGV[#ARGV - 1]
local created = 0
local n = #KEYS - 2
for i = 1, n do
  local cap = ARGV[i]
  if redis.call('SET', KEYS[i], cap, 'NX', 'EX', ttl) then
    created = created + 1
  end
end
redis.call('SET', KEYS[#KEYS - 1], dbv, 'EX', ttl)
-- 建桶 = 重新开放：把上一轮收口留下的闸门清掉，否则新桶一个请求都进不来。
redis.call('DEL', KEYS[#KEYS])
return created
