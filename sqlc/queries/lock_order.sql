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
select lock_order_id
  from lock_order
 where status = 1
 order by lock_order_id
 limit $1;

-- name: ListActiveLockOrdersByInventory :many
select lock_order_id
  from lock_order
 where inventory_id = $1 and status = 1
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
       (closed_at is not null and now() - closed_at >= ($2::bigint * interval '1 millisecond')) as ready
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
