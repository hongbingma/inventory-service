-- 桶初始化：为一次划拨建 N 个桶。
-- KEYS[1..N] = 桶 key（同一锁单在同一 slot，靠 hash tag {<lock_order_id>}）
-- ARGV[1..N] = 每个桶的容量
-- 返回：实际新建的桶数（已存在的不动，天然幂等）
local created = 0
for i = 1, #KEYS do
  local cap = ARGV[i]
  if redis.call('SET', KEYS[i], cap, 'NX') then
    created = created + 1
  end
end
return created
