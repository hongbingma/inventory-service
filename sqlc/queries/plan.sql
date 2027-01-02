-- name: CreatePlan :one
insert into auto_lock_plan (inventory_id, lock_quantity, bucket_size, interval_seconds, enabled, next_run_at)
values ($1, $2, $3, $4, $5, now())
returning plan_id, inventory_id, lock_quantity, bucket_size, interval_seconds, enabled,
          next_run_at, last_run_at, last_lock_order_id, last_error;

-- (没有 --> statement-breakpoint 之类：sqlc v1.28 直接认)
-- name: ListPlans :many
select plan_id, inventory_id, lock_quantity, bucket_size, interval_seconds, enabled,
       next_run_at, last_run_at, last_lock_order_id, last_error
  from auto_lock_plan
 where plan_id > $1
 order by plan_id
 limit $2;

-- name: ClaimDuePlans :many
with due as (
    select plan_id, next_run_at
      from auto_lock_plan
     where enabled and next_run_at <= now()
     order by next_run_at
     limit $1
       for update skip locked
)
update auto_lock_plan p
   set next_run_at = now() + make_interval(secs => p.interval_seconds),
       last_run_at = now()
  from due
 where p.plan_id = due.plan_id
returning p.plan_id, p.inventory_id, p.lock_quantity, p.bucket_size, p.interval_seconds,
          p.enabled, p.next_run_at, p.last_run_at, p.last_lock_order_id, p.last_error,
          due.next_run_at as scheduled_at;

-- name: MarkPlanRun :exec
update auto_lock_plan
   set last_lock_order_id = $2,
       last_error = nullif($3, '')
 where plan_id = $1;
