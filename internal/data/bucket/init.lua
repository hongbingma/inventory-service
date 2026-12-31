-- 桶初始化：为一次划拨建 N 个桶。
-- KEYS[1..N] = 桶 key（同一锁单在同一 slot，靠 hash tag {ld<id>}）
-- KEYS[N+1]  = db 可卖量快照 key
-- ARGV[1..N] = 每个桶的容量
-- ARGV[N+1]  = db 可卖量（建桶那一刻的 sq-lq）
-- 返回：实际新建的桶数（已存在的不动，天然幂等）
--
-- 桶用 SETNX（重试不覆盖已经在跑的扣减），db 快照用 SET：它是"当前事实"的快照，
-- 重试时以最后一次写入为准。
local created = 0
local n = #KEYS - 1
for i = 1, n do
  local cap = ARGV[i]
  if redis.call('SET', KEYS[i], cap, 'NX') then
    created = created + 1
  end
end
redis.call('SET', KEYS[#KEYS], ARGV[#ARGV])
return created
