-- 桶重建：用给定容量覆盖写所有桶。
--
-- KEYS[1..N] = 桶 key
-- KEYS[N+1]  = db 可卖量快照 key
-- KEYS[N+2]  = gate key（重建后重新开放）
-- ARGV[1..N] = 每个桶的新容量
-- ARGV[N+1]  = db 可卖量（重建那一刻的 sq-lq）
-- ARGV[N+2]  = 桶键 TTL（秒）
-- 返回：写入的桶数
--
-- 与 init.lua 的 SETNX 相反，这里必须**覆盖**：重建的前提就是"Redis 里的值不可信"。
-- db 快照同样覆盖：重建是从 DB 事实重算的，快照必须以重算时读到的 sq-lq 为准。
--
-- 故意不碰 inv:{ldX}:r:* 幂等标记：重建后同键重放仍然不能重复扣额度。
-- 代价是标记里记的 totalAfter 是重建前的值，重放返回的 remaining 会偏旧 ——
-- 那是显示问题，不是正确性问题（真正的 remaining_after 已经固化在 DB 单据里）。
local ttl = tonumber(ARGV[#ARGV])
local dbv = ARGV[#ARGV - 1]
local n = 0
local m = #KEYS - 2
for i = 1, m do
  redis.call('SET', KEYS[i], ARGV[i], 'EX', ttl)
  n = n + 1
end
redis.call('SET', KEYS[#KEYS - 1], dbv, 'EX', ttl)
redis.call('DEL', KEYS[#KEYS])
return n
