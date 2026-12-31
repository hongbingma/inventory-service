-- 阶段 6：人工调整审计 + 库存主键序列。
--
-- 为什么现在才引入序列：阶段 1~5 的库存行都是"业务方先建好、我们再扣"，
-- 主键由外部给。阶段 6 加了"新建库存"接口，主键必须由库生成，否则并发建行
-- 只能靠 max(id)+1（必然撞）。序列的起点按现有最大 id 对齐，见文件末尾。

create sequence if not exists inventory_id_seq;

select setval('inventory_id_seq',
              coalesce((select max(inventory_id) from inventory), 0) + 1,
              false);

-- 人工调整：每一次改库存量的动作都必须留痕。
-- 这张表只增不改，所以不建外键（inventory 是热点表，见 0001 的建模纪律 1）。
create table if not exists inventory_adjust (
    adjust_id     bigint generated always as identity primary key,
    inventory_id  bigint      not null,
    operator      text        not null,
    reason        text        not null,
    -- 四个 delta 就是本次改动的全貌，before/after 让审计不必反推
    sq_delta      bigint      not null default 0,
    wq_delta      bigint      not null default 0,
    oq_delta      bigint      not null default 0,
    lq_delta      bigint      not null default 0,
    sq_before     bigint      not null,
    wq_before     bigint      not null,
    oq_before     bigint      not null,
    lq_before     bigint      not null,
    sq_after      bigint      not null,
    wq_after      bigint      not null,
    oq_after      bigint      not null,
    lq_after      bigint      not null,
    created_at    timestamptz not null default now(),
    constraint ck_adjust_reason check (length(reason) > 0),
    constraint ck_adjust_operator check (length(operator) > 0)
);

create index if not exists ix_adjust_inventory on inventory_adjust (inventory_id, created_at desc);

comment on table inventory_adjust is '人工调整审计。只增不改；对账发现差异时按这里的记录追责';
