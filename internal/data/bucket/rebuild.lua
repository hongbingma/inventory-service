-- 桶重建：用给定容量覆盖写所有桶。
--
-- KEYS[1..N] = 桶 key
-- ARGV[1..N] = 每个桶的新容量
-- 返回：写入的桶数
--
-- 与 init.lua 的 SETNX 相反，这里必须**覆盖**：重建的前提就是"Redis 里的值不可信"。
-- 故意不碰 inv:{ldX}:r:* 幂等标记：重建后同键重放仍然不能重复扣额度。
-- 代价是标记里记的 totalAfter 是重建前的值，重放返回的 remaining 会偏旧 ——
-- 那是显示问题，不是正确性问题（真正的 remaining_after 已经固化在 DB 单据里）。
local n = 0
for i = 1, #KEYS do
  redis.call('SET', KEYS[i], ARGV[i])
  n = n + 1
end
return n
