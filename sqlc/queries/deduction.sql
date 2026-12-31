-- name: GetDeduction :one
select request_no, inventory_id, order_no, quantity, state, path,
       coalesce(lock_order_id, 0)::bigint as lock_order_id, remaining_after, created_at
  from inventory_deduction
 where request_no = $1;

-- name: LockDeductionForUpdate :one
select request_no, inventory_id, order_no, quantity, state, path,
       coalesce(lock_order_id, 0)::bigint as lock_order_id, remaining_after, created_at
  from inventory_deduction
 where request_no = $1
   for update;

-- name: InsertDeduction :exec
insert into inventory_deduction
    (request_no, inventory_id, order_no, quantity, state, path, lock_order_id, remaining_after)
values ($1, $2, $3, $4, 1, $5, $6, 0);

-- 桶路径：单据插入与状态栅栏合成一条。gate 为空（终态锁单）则不插任何行。
-- name: InsertDeductionGated :one
with gate as (
    select lock_order_id
      from lock_order
     where lock_order_id = $5 and status <> 2
     for share
)
insert into inventory_deduction
    (request_no, inventory_id, order_no, quantity, state, path, lock_order_id, remaining_after)
select $1, $2, $3, $4, 1, 1, $5, $6
  from gate
on conflict (request_no) do nothing
returning request_no;

-- name: SetDeductionRemaining :exec
update inventory_deduction
   set remaining_after = $2, updated_at = now()
 where request_no = $1;

-- name: SetDeductionConfirmed :exec
update inventory_deduction set state = 2, updated_at = now() where request_no = $1;

-- name: SetDeductionRolledBack :exec
update inventory_deduction set state = 3, updated_at = now() where request_no = $1;

-- name: InsertDeductionDetail :exec
insert into inventory_deduction_detail (request_no, lock_order_id, inventory_id, quantity)
values ($1, $2, $3, $4);

-- name: GetLockOrderStatusForShare :one
select status from lock_order where lock_order_id = $1 for share;

-- name: SumUnsettledDetails :one
select coalesce(sum(quantity), 0)::bigint as delta,
       coalesce(max(detail_id), 0)::bigint as max_detail_id
  from inventory_deduction_detail
 where lock_order_id = $1
   and detail_id > $2;

-- name: SumDetailsByLockOrder :one
select coalesce(sum(quantity), 0)::bigint as total
  from inventory_deduction_detail
 where lock_order_id = $1;

-- name: ReadDeductionsBatch :many
select request_no, inventory_id, order_no, quantity, state, path,
       coalesce(lock_order_id, 0)::bigint as lock_order_id, remaining_after, created_at
  from inventory_deduction
 where request_no = any($1::text[]);
