-- 阶段 2：为增量结算补两列。
--
-- 结算不再需要 merge_batch 任务表：每个锁单自己记住"结算到哪了"，
-- delta = SUM(未结算明细)，写进去就把水位前移。幂等靠水位单调，不靠任务状态。

alter table lock_order
    add column if not exists settled_quantity  bigint not null default 0,
    add column if not exists settled_detail_id bigint not null default 0;

-- 水位必须能表达"全部结算完"，所以上限是 lock_quantity。
alter table lock_order drop constraint if exists ck_lock_order_settled;
alter table lock_order
    add constraint ck_lock_order_settled
    check (settled_quantity >= 0 and settled_quantity <= lock_quantity);

comment on column lock_order.settled_quantity is '已结算量（按明细 sum 累计，单调增）';
comment on column lock_order.settled_detail_id is '结算水位：detail_id <= 该值的明细都已结算';

-- 明细按 detail_id 增量扫描：detail_id 来自一个全局序列，单调递增，
-- 配合 FOR UPDATE 栅栏（结算时不可能有在途的明细插入）就不会漏行。
create index if not exists ix_detail_lock_detail
    on inventory_deduction_detail (lock_order_id, detail_id);
