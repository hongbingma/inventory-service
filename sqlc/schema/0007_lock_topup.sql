-- 锁单额度就地补充（top-up）。
--
-- 桶余不足一笔订单时，不再"关桶 → 排空 → 回收 → 走 DB"，而是把 DB 侧额度直接搬进
-- 现有锁单的每个桶里（见 docs/adr/0014）。搬运过程中 lock_quantity 会增长，所以必须
-- 单独记一个"补了多少"，否则两件事都说不清：
--
--   base = lock_quantity - topped_up_quantity  —— 建桶时的基准量（补量不改变它）
--
-- 为什么需要 base：自动补量按 base×(1-threshold_ratio) 补。若按"当前 lock_quantity"
-- 算，补一次量放大一次分母，下一轮补得更多，几次之后就是滚雪球；用 base 则每轮补的量恒定。
--
-- 为什么不复用 released_quantity / carried_quantity：那两个是**终态**才写的记账量，
-- 且都参与 ck_lock_order_accounting（settled + released + carried <= lock_quantity）。
-- 补量发生在 active 期间、且 lock_quantity 同步增长，混进去会让那条约束失去意义。
alter table lock_order
    add column if not exists topped_up_quantity bigint not null default 0;

-- base 必须 > 0，所以 topped_up 严格小于 lock_quantity。
-- 这条约束也是"搬运不会把基准吃掉"的落库保证：任一时刻都能反推出建桶量。
alter table lock_order drop constraint if exists ck_lock_order_topup;
alter table lock_order
    add constraint ck_lock_order_topup
    check (topped_up_quantity >= 0 and topped_up_quantity < lock_quantity);

comment on column lock_order.topped_up_quantity is
    '累计就地补充的额度。基准量 base = lock_quantity - topped_up_quantity，补量按 base 的比例算；终态回收时它不参与 settled/released/carried 三段账';
