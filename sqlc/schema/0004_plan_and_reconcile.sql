-- 阶段 5：排期自动锁 + 对账。
--
-- 自动锁排期表故意不建 inventory 外键（inventory 是热点表，见 0001 的建模纪律 1）。
-- 它不参与扣减事务，只被后台 loop 扫，所以"扫得动"是唯一要求：
-- 部分索引 + FOR UPDATE SKIP LOCKED 让多个实例并行认领也不会重复执行。

create table if not exists auto_lock_plan (
    plan_id          bigint generated always as identity primary key,
    inventory_id     bigint      not null,
    lock_quantity    bigint      not null,
    bucket_size      bigint      not null default 0,
    interval_seconds integer     not null default 3600,
    next_run_at      timestamptz not null default now(),
    enabled          boolean     not null default true,
    last_run_at      timestamptz,
    last_lock_order_id bigint,
    last_error       text,
    created_at       timestamptz not null default now(),
    constraint ck_plan_qty check (lock_quantity > 0),
    -- 周期下限 60s：排期锁是给"每天/每小时划拨"用的，不是给毫秒级刷单留的口子
    constraint ck_plan_interval check (interval_seconds >= 60)
);

create index if not exists ix_plan_due on auto_lock_plan (next_run_at) where enabled;

comment on table auto_lock_plan is '排期自动划拨。认领用 FOR UPDATE SKIP LOCKED，幂等键由 plan_id + 计划时刻派生';
comment on column auto_lock_plan.next_run_at is '下一次应执行的时刻。被认领时立即前移，所以"同一时刻只会被执行一次"';
