-- name: CreateLockOrder :one
insert into lock_order (request_no, inventory_id, lock_quantity, bucket_count, bucket_size)
values ($1, $2, $3, $4, $5)
returning lock_order_id;

-- name: GetLockOrder :one
select lock_order_id, inventory_id, request_no, lock_quantity, bucket_count, bucket_size,
       status, settled_quantity, settled_detail_id,
       topped_up_quantity, released_quantity, carried_quantity, hold_for_handoff
  from lock_order
 where lock_order_id = $1;

-- name: GetLockOrderByRequestNo :one
select lock_order_id, inventory_id, request_no, lock_quantity, bucket_count, bucket_size,
       status, settled_quantity, settled_detail_id,
       topped_up_quantity, released_quantity, carried_quantity, hold_for_handoff
  from lock_order
 where request_no = $1;

-- name: GetActiveLockOrder :one
select lock_order_id, inventory_id, request_no, lock_quantity, bucket_count, bucket_size,
       status, settled_quantity, settled_detail_id,
       topped_up_quantity, released_quantity, carried_quantity, hold_for_handoff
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

-- name: AddLockQuantity :one
-- 就地补充额度：lock_quantity 与 topped_up_quantity 同增 delta，一行一次完成。
--
-- 两个条件都是必须的：
--   status = 1 —— 终态/已关桶的单子不能再长额度，否则补进去的量永远没人结算，成为永久悬空额度；
--   lock_quantity = expect_lock_quantity —— 这就是单飞：多个实例同时判定"桶余低了"时，
--   只有读到同一基准的那个能改成功，其余 0 行返回并放弃本轮，不需要任何分布式锁。
--
-- 调用方必须在**同一事务**里紧接着做 LockCredit（lq += delta）。反过来先加 lq 再改这里，
-- 一旦 CAS 失败，lq 就多出一块无主的额度（reconcile 会报 LQ_MISMATCH，且回收时也还不掉）。
update lock_order
   set lock_quantity = lock_quantity + sqlc.arg(delta),
       topped_up_quantity = topped_up_quantity + sqlc.arg(delta)
 where lock_order_id = sqlc.arg(lock_order_id)
   and status = 1
   and lock_quantity = sqlc.arg(expect_lock_quantity)
returning lock_quantity, topped_up_quantity;

-- name: LockLockOrderForUpdate :one
select lock_order_id, inventory_id, request_no, lock_quantity, bucket_count, bucket_size,
       status, settled_quantity, settled_detail_id,
       topped_up_quantity, released_quantity, carried_quantity, hold_for_handoff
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
       topped_up_quantity, released_quantity, carried_quantity, hold_for_handoff,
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
-- 只筛"已关桶、不交接"的单，**不再按静默期筛**（ADR-0015）。
-- 为什么：静默期是"等一个桶路径请求的最坏耗时"的猜测值，它既拖慢回收（默认 10s），
-- 又挡不住真正的在途（攒批写可能慢过它）。排空判据改成 Redis 在途计数之后，
-- 这个查询只负责"有哪些单子想收"，"现在能不能收"由 biz 看计数决定；
-- 收不动就下一轮再来，代价只是一次空转。
select lock_order_id
  from lock_order
 where status = 0
   and closed_at is not null
   and not hold_for_handoff
 order by closed_at
 limit $1;

-- name: ListInventoryIDsWithOpenLockOrders :many
select distinct inventory_id
  from lock_order
 where status in (0, 1)
 limit $1;

-- name: SumOpenLockCredit :one
select coalesce(sum(lock_quantity - settled_quantity), 0)::bigint as expected
  from lock_order
 where inventory_id = $1 and status in (0, 1);

-- name: TryLockOrderIntent :one
-- 跨副本的"意图锁"：表达"我这个实例正在动这个锁单"，不是用来保数据一致性的
-- （那是 for update 的事）。区别在失败语义：for update 会排队等，它立刻返回 false，
-- 于是第二个副本/第二次编辑不会攥着连接等几十毫秒，而是当场 409 让调用方稍后重试。
-- 事务级（xact）锁：事务结束自动释放，不需要 unlock，进程崩溃也不会留下永久锁。
select pg_try_advisory_xact_lock(sqlc.arg(lock_order_id)) as acquired;
