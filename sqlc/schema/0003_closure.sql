-- 阶段 3：关桶与回收。
--
-- 回收的账要算准，先把这个实现里 sq 的语义钉死：
--
--   sq 是"**含**已划拨给分桶部分的总可售"。lq 是 sq 的子集。
--   所以：卖出 δ → settle 做 sq -= δ 且 lq -= δ（δ 既离开 sq 也离开 lq）；
--        回收未售出的 carry → 只做 lq -= carry，**sq 不动**（这部分本来就还在 sq 里）。
--
--   如果回收时也 sq += carry，就会凭空多出 carry 件可售 —— 这是本阶段最容易犯的账错。

-- status: 1 active / 0 closed（已关桶，静默期内仍可落账）/ 2 reclaimed（终态）
alter table lock_order drop constraint if exists ck_lock_order_status;
alter table lock_order
    add constraint ck_lock_order_status check (status in (0, 1, 2));

alter table lock_order
    add column if not exists reclaimed_at      timestamptz,
    add column if not exists released_quantity bigint not null default 0,
    add column if not exists carried_quantity  bigint not null default 0;

-- 终态后三个量必须能对上账：卖掉的 + 还回去的 + 交接出去的 = 划拨量
alter table lock_order drop constraint if exists ck_lock_order_accounting;
alter table lock_order
    add constraint ck_lock_order_accounting
    check (released_quantity >= 0 and carried_quantity >= 0
           and settled_quantity + released_quantity + carried_quantity <= lock_quantity);

comment on column lock_order.closed_at is '关桶时刻。静默期从这里开始算，早于静默期结束的回收会被拒';
comment on column lock_order.released_quantity is '回收时归还的未售出额度（只减 lq，不减 sq）';
comment on column lock_order.carried_quantity is '交接给新锁单的额度（lq 不变，只是换了持有人）';

-- 交接保留位：关桶时就声明"这单要交接，别自动回收"。
--
-- 没有它的话，自动回收 loop 会在静默期一过就把单子收掉，想交接的一方永远抢不到 ——
-- 这个竞态在冒烟里真实发生过（关桶 → 等 2s → handoff 已经 409）。
alter table lock_order
    add column if not exists hold_for_handoff boolean not null default false;

comment on column lock_order.hold_for_handoff is '关桶时声明要交接：自动回收会跳过它，只能由人工 handoff 或人工 reclaim 收口';

-- 回收扫描：只扫 status=0（已关桶、等静默期）且没被保留给交接的单子
create index if not exists ix_lock_order_closing
    on lock_order (closed_at) where status = 0;
