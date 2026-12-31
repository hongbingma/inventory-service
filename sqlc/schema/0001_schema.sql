-- 阶段 1：DB 事实层。五张表 + 一份锁序说明。
--
-- 三条建模纪律（每条都有代价，写在这里免得后来人"优化"回去）：
--
--  1. inventory_id 一律**不建外键**。外键检查会在被引用行上取 FOR KEY SHARE，
--     而这个行正是热点：两个并发扣减都会持有共享锁，紧接着各自要 UPDATE（X 锁），
--     升级等待成环 —— 死锁不是偶发，是必然。热点表的引用完整性靠应用层保证。
--  2. lock_order_id 在明细上**建**外键。这不是为了引用完整性，而是为了栅栏：
--     插明细时 PG 自动取 FOR KEY SHARE，结算要 FOR UPDATE，两者互斥。
--     栅栏是"免费"拿到的事务级互斥，不需要 inflight 计数。
--  3. inventory 是唯一被高频 UPDATE 的表；sq/wq/oq/lq 的每一次迁移都写在同一行、
--     同一个事务里，靠行锁串行化，不靠乐观版本号重试（重试在热点上就是雪崩）。

create table if not exists inventory (
    inventory_id      bigint primary key,
    tenant_id         bigint      not null,
    sku_id            bigint      not null,
    warehouse_id      bigint      not null,
    -- sq 可售（含已划拨给分桶的部分）；wq 预扣（下单后从 sq 转移）；
    -- oq 占用（支付确认后从 wq 转移）；lq 预锁（划拨给分桶的信用额度，未售出）
    sq                bigint      not null default 0,
    wq                bigint      not null default 0,
    oq                bigint      not null default 0,
    lq                bigint      not null default 0,
    -- 阶段 2 用：已结算到 DB 的累计量（SUM(detail) 的高水位，用来算 delta）
    consumed_quantity bigint      not null default 0,
    version           bigint      not null default 1,
    created_at        timestamptz not null default now(),
    updated_at        timestamptz not null default now(),
    constraint ck_inventory_nonneg check (sq >= 0 and wq >= 0 and oq >= 0 and lq >= 0),
    -- 划拨额度不能超过可售总量，否则 sq-lq 会变负、DB 路径凭空多卖
    constraint ck_inventory_lq_le_sq check (lq <= sq)
);

create unique index if not exists uq_inventory_bizkey
    on inventory (tenant_id, sku_id, warehouse_id);

comment on table inventory is '库存主行。不变量：sq+wq+oq 恒定（除入库/初始化），0 <= lq <= sq';

-- 划拨单：一次"把 N 件额度交给分桶"的动作。
-- 阶段 2 的结算按 lock_order 逐单收口，阶段 3 的回收以 status=0 为界。
create table if not exists lock_order (
    lock_order_id bigint generated always as identity primary key,
    request_no    text        not null,
    inventory_id  bigint      not null,               -- 故意不建外键，见文件头
    lock_quantity bigint      not null,
    bucket_count  integer     not null default 0,
    bucket_size   bigint      not null default 0,
    status        smallint    not null default 1,     -- 1 active / 0 closed
    created_at    timestamptz not null default now(),
    closed_at     timestamptz,
    constraint ck_lock_order_qty check (lock_quantity > 0),
    constraint ck_lock_order_status check (status in (0, 1))
);

create unique index if not exists uq_lock_order_request on lock_order (request_no);
create index if not exists ix_lock_order_active on lock_order (inventory_id) where status = 1;

comment on table lock_order is '划拨单。status=0 表示已关桶，此后不再有新的明细写入';

-- 单据：一次扣减的幂等记录。request_no 是主键，三态分类全靠这一行的存在性。
create table if not exists inventory_deduction (
    request_no      text primary key,
    inventory_id    bigint      not null,             -- 不建外键
    order_no        text        not null,
    quantity        bigint      not null,
    state           smallint    not null,             -- 1 deducted / 2 confirmed / 3 rolledback
    path            smallint    not null,             -- 1 redis bucket / 2 db
    lock_order_id   bigint,                           -- 只有桶路径才有；不建外键
    -- 扣减当时算出的"剩余可售"，让同键重放返回**逐字节相同**的结果，
    -- 而不是重新读一次当前库存（后者会随流量漂移，破坏幂等语义）
    remaining_after bigint      not null,
    created_at      timestamptz not null default now(),
    updated_at      timestamptz not null default now(),
    constraint ck_deduction_qty check (quantity > 0),
    constraint ck_deduction_state check (state in (1, 2, 3)),
    constraint ck_deduction_path check (path in (1, 2))
);

create index if not exists ix_deduction_order on inventory_deduction (order_no);
create index if not exists ix_deduction_lock_order
    on inventory_deduction (lock_order_id) where lock_order_id is not null;

comment on table inventory_deduction is '单据/幂等记录。state: 1 已扣减 2 已确认 3 已回补';

-- 明细：桶路径每次扣减追加一行，是结算的唯一事实来源。
-- 按 created_at 分区（月），因为这张表只增不减，且结算永远只看"某个锁单未结算部分"。
create table if not exists inventory_deduction_detail (
    detail_id     bigint generated always as identity,
    request_no    text        not null,
    lock_order_id bigint      not null references lock_order (lock_order_id), -- 栅栏，见文件头
    inventory_id  bigint      not null,                                       -- 不建外键
    quantity      bigint      not null,
    created_at    timestamptz not null default now(),
    constraint ck_detail_qty check (quantity > 0)
) partition by range (created_at);

-- 分区表上的唯一索引必须含分区键，否则无法建；
-- 因此阶段 2 写明细时用 ON CONFLICT DO NOTHING（不带 arbiter），
-- 去重的真正权威是 inventory_deduction.request_no。
create unique index if not exists uq_detail_lock_req
    on inventory_deduction_detail (lock_order_id, request_no, created_at);

create table if not exists inventory_deduction_detail_2026_12
    partition of inventory_deduction_detail for values from ('2026-12-01') to ('2027-01-01');
create table if not exists inventory_deduction_detail_2027_01
    partition of inventory_deduction_detail for values from ('2027-01-01') to ('2027-02-01');
-- 兜底分区：新月份忘了建分区时数据不丢（但会阻止后续 attach，需按运维手册搬迁）
create table if not exists inventory_deduction_detail_default
    partition of inventory_deduction_detail default;

comment on table inventory_deduction_detail is '扣减明细（分区表）。lock_order_id 外键是结算栅栏的来源';

-- 桶游标：阶段 2/3 用它做按桶结算的高水位与重建依据，阶段 1 只建表。
create table if not exists inventory_bucket (
    lock_order_id bigint      not null references lock_order (lock_order_id),
    bucket_index  integer     not null,
    capacity      bigint      not null,
    consumed      bigint      not null default 0,
    updated_at    timestamptz not null default now(),
    primary key (lock_order_id, bucket_index),
    constraint ck_bucket_consumed check (consumed >= 0 and consumed <= capacity),
    constraint ck_bucket_capacity check (capacity >= 0)
);

comment on table inventory_bucket is '桶游标（阶段 2 起写入）。consumed 是按桶结算的高水位';
