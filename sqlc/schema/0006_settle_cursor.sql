-- 阶段 7：结算扫描游标专用索引。
--
-- 为什么现在才需要：结算循环原来每轮都跑
--
--     where status = 1 order by lock_order_id limit 100
--
-- 这条语句沿主键顺序走、边走边丢掉 status <> 1 的行。而回收过的锁单永不删除，
-- 于是它的成本随**历史总量**线性增长：线上跑一年后，前 90% 的行都是终态，
-- 每轮为了凑够 100 个活跃行要白扫几十万个索引项 —— 结果可能只结算了 3 个锁单。
--
-- 游标（lock_order_id > $1）让绝大多数轮次只走一小段，但**回绕那一轮**仍要
-- 从表头走一遍，所以光靠游标不够。partial index 让整圈成本等于"活跃行数量"、
-- 与历史无关：索引里根本没有终态行可扫。
--
-- 与 0001 的 ix_lock_order_active 分工不同：那条是 (inventory_id) where status=1，
-- 服务"按库存找活跃锁单"（/merge 用）；这条是 (lock_order_id) where status=1，
-- 服务"按 id 顺序取下一批"（结算游标用）。两者不能互相顶替。
create index if not exists ix_lock_order_settle
    on lock_order (lock_order_id) where status = 1;

comment on index ix_lock_order_settle is '结算游标扫描专用：只索引 active 行，使一整圈的成本与历史累计的终态行数无关';
