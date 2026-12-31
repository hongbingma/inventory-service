-- name: GetInventory :one
select inventory_id, sq, wq, oq, lq, version
  from inventory
 where inventory_id = $1;

-- name: GetInventoryIDByBizKey :one
select inventory_id
  from inventory
 where tenant_id = $1 and sku_id = $2 and warehouse_id = $3;

-- name: CreateInventory :one
insert into inventory (inventory_id, tenant_id, sku_id, warehouse_id, sq, wq)
values (nextval('inventory_id_seq'), $1, $2, $3, $4, 0)
on conflict (tenant_id, sku_id, warehouse_id) do nothing
returning inventory_id, sq, wq, oq, lq, version;

-- name: ListInventoryByIDs :many
select inventory_id, sq, wq, oq, lq, version
  from inventory
 where inventory_id = any($1::bigint[]);

-- name: LockInventoryForUpdate :one
select inventory_id, sq, wq, oq, lq, version
  from inventory
 where inventory_id = $1
   for update;

-- name: AddInventoryDeltas :one
update inventory
   set sq = sq + sqlc.arg(sq_delta), wq = wq + sqlc.arg(wq_delta),
       oq = oq + sqlc.arg(oq_delta), lq = lq + sqlc.arg(lq_delta),
       version = version + 1, updated_at = now()
 where inventory_id = sqlc.arg(inventory_id)
returning sq, wq, oq, lq;

-- name: DeductInventoryToWQ :one
update inventory
   set sq = sq - sqlc.arg(quantity), wq = wq + sqlc.arg(quantity),
       version = version + 1, updated_at = now()
 where inventory_id = sqlc.arg(inventory_id)
   and sq - lq >= sqlc.arg(quantity)
returning sq, lq;

-- name: ConfirmInventoryWQToOQ :one
update inventory
   set wq = wq - sqlc.arg(quantity), oq = oq + sqlc.arg(quantity),
       version = version + 1, updated_at = now()
 where inventory_id = sqlc.arg(inventory_id) and wq >= sqlc.arg(quantity)
returning wq, oq;

-- name: RollbackInventoryFromWQ :one
update inventory
   set sq = sq + sqlc.arg(quantity), wq = wq - sqlc.arg(quantity),
       version = version + 1, updated_at = now()
 where inventory_id = sqlc.arg(inventory_id) and wq >= sqlc.arg(quantity)
returning sq;

-- name: RollbackInventoryFromOQ :one
update inventory
   set sq = sq + sqlc.arg(quantity), oq = oq - sqlc.arg(quantity),
       version = version + 1, updated_at = now()
 where inventory_id = sqlc.arg(inventory_id) and oq >= sqlc.arg(quantity)
returning sq;

-- name: LockInventoryCredit :one
update inventory
   set lq = lq + sqlc.arg(quantity), version = version + 1, updated_at = now()
 where inventory_id = sqlc.arg(inventory_id)
   and sq - lq >= sqlc.arg(quantity)
returning sq, lq;

-- name: ReleaseInventoryCredit :execrows
update inventory
   set lq = lq - sqlc.arg(quantity), version = version + 1, updated_at = now()
 where inventory_id = sqlc.arg(inventory_id) and lq >= sqlc.arg(quantity);

-- name: SettleInventory :one
update inventory
   set sq = sq - sqlc.arg(delta), lq = lq - sqlc.arg(delta), wq = wq + sqlc.arg(delta),
       consumed_quantity = consumed_quantity + sqlc.arg(delta),
       version = version + 1, updated_at = now()
 where inventory_id = sqlc.arg(inventory_id)
   and lq >= sqlc.arg(delta) and sq >= sqlc.arg(delta)
returning lq;

-- name: GetInventoryCredit :one
select lq from inventory where inventory_id = $1;

-- name: SetInventorySqClearLq :one
-- 编辑库存的收尾语句：sq 设成绝对值、lq 归零。
-- 调用方必须已经把该库存下所有未终态锁单收口（结清明细 + 摘掉未售额度），
-- 否则 lq 归零就等于把还没结账的额度凭空抹掉。
update inventory
   set sq = sqlc.arg(target_sq), lq = 0, version = version + 1, updated_at = now()
 where inventory_id = sqlc.arg(inventory_id)
returning inventory_id, sq, wq, oq, lq, version;

-- name: SetInventorySq :one
update inventory
   set sq = sqlc.arg(target_sq), version = version + 1, updated_at = now()
 where inventory_id = sqlc.arg(inventory_id)
returning inventory_id, sq, wq, oq, lq, version;

-- name: SetInventorySqCAS :one
-- 带版本条件的加货：商家补货走这条，不需要行锁、不需要结算。
-- 版本对不上（别处改过了）返回 0 行，由上层翻译成 409 STALE_VERSION。
update inventory
   set sq = sqlc.arg(target_sq), version = version + 1, updated_at = now()
 where inventory_id = sqlc.arg(inventory_id)
   and version = sqlc.arg(expected_version)
returning inventory_id, sq, wq, oq, lq, version;

-- name: InsertAdjustAudit :exec
insert into inventory_adjust
    (inventory_id, operator, reason, sq_delta, wq_delta, oq_delta, lq_delta,
     sq_before, wq_before, oq_before, lq_before, sq_after, wq_after, oq_after, lq_after)
values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15);
