-- name: CreateLockOrder :one
insert into lock_order (request_no, inventory_id, lock_quantity, bucket_count, bucket_size)
values ($1, $2, $3, $4, $5)
returning lock_order_id;

-- name: GetLockOrder :one
select lock_order_id, inventory_id, request_no, lock_quantity, bucket_count, bucket_size,
       status, settled_quantity, settled_detail_id,
       released_quantity, carried_quantity, hold_for_handoff
  from lock_order
 where lock_order_id = $1;

-- name: GetLockOrderByRequestNo :one
select lock_order_id, inventory_id, request_no, lock_quantity, bucket_count, bucket_size,
       status, settled_quantity, settled_detail_id,
       released_quantity, carried_quantity, hold_for_handoff
  from lock_order
 where request_no = $1;

-- name: GetActiveLockOrder :one
select lock_order_id, inventory_id, request_no, lock_quantity, bucket_count, bucket_size,
       status, settled_quantity, settled_detail_id,
       released_quantity, carried_quantity, hold_for_handoff
  from lock_order
 where inventory_id = $1 and status = 1
 order by lock_order_id desc
 limit 1;

-- name: ListActiveLockOrders :many
-- after_id 是结算游标：只取它之后的活跃锁单，到表尾回绕。
-- 不带游标时这条语句每轮返回同一批，第 limit+1 个活跃锁单起永远轮不到。
select lock_order_id
  from lock_order
 where status = 1
   and lock_order_id > sqlc.arg(after_id)
 order by lock_order_id
 limit sqlc.arg(batch);

-- name: ListActiveLockOrdersByInventory :many
select lock_order_id
  from lock_order
 where inventory_id = $1 and status = 1
 order by lock_order_id
 limit $2;

-- name: ListOpenLockOrdersByInventory :many
-- 未终态（active + closed）的锁单：编辑库存要把它们全部收口，只取 active 会漏掉"已关桶等在途"的单子。
select lock_order_id
  from lock_order
 where inventory_id = $1 and status in (0, 1)
 order by lock_order_id
 limit $2;

-- name: LockLockOrderForUpdate :one
select lock_order_id, inventory_id, request_no, lock_quantity, bucket_count, bucket_size,
       status, settled_quantity, settled_detail_id,
       released_quantity, carried_quantity, hold_for_handoff
  from lock_order
 where lock_order_id = $1
   for update;

-- name: CloseLockOrder :one
update lock_order
   set status = 0, closed_at = coalesce(closed_at, now()), hold_for_handoff = $2
 where lock_order_id = $1 and status = 1
returning lock_quantity, settled_quantity;

-- name: LockLockOrderForClosure :one
select lock_order_id, inventory_id, request_no, lock_quantity, bucket_count, bucket_size,
       status, settled_quantity, settled_detail_id,
       released_quantity, carried_quantity, hold_for_handoff,
       (closed_at is not null and now() - closed_at >= ($2::bigint * interval '1 millisecond')) as ready,
       -- 距"静默期结束"还有几秒（向上取整）：调用方要根据它决定退避多久，比一句"稍后重试"有用。
       -- 全部用数据库时间算，跨机房时钟偏差不影响结论；closed_at 为空（还没关单）时为 0。
       coalesce(ceil(extract(epoch from (closed_at + $2::bigint * interval '1 millisecond' - now()))), 0)::bigint as ready_in_seconds
  from lock_order
 where lock_order_id = $1
   for update;

-- name: AdvanceSettleWatermark :exec
update lock_order
   set settled_quantity = settled_quantity + $2,
       settled_detail_id = $3
 where lock_order_id = $1;

-- name: FinalizeReclaim :exec
update lock_order
   set status = 2, released_quantity = $2, settled_quantity = $3, reclaimed_at = now()
 where lock_order_id = $1;

-- name: FinalizeHandoff :exec
update lock_order
   set status = 2, carried_quantity = $2, settled_quantity = $3, reclaimed_at = now()
 where lock_order_id = $1;

-- name: ListReclaimableLockOrders :many
select lock_order_id
  from lock_order
 where status = 0
   and closed_at is not null
   and not hold_for_handoff
   and now() - closed_at >= ($1::bigint * interval '1 millisecond')
 order by closed_at
 limit $2;

-- name: ListInventoryIDsWithOpenLockOrders :many
select distinct inventory_id
  from lock_order
 where status in (0, 1)
 limit $1;

-- name: SumOpenLockCredit :one
select coalesce(sum(lock_quantity - settled_quantity), 0)::bigint as expected
  from lock_order
 where inventory_id = $1 and status in (0, 1);
