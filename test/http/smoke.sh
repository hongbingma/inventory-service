#!/usr/bin/env bash
# HTTP 契约冒烟：只用 curl 打真实接口，不碰内部实现。
#
# 为什么用 HTTP 而不是单元测试：这套服务最容易坏的地方是"协议边界"——
# 状态码、幂等键、字段名、参数校验。全都在 HTTP 这层能看出来。
#
# 用法：BASE=http://127.0.0.1:8000 ./test/http/smoke.sh
#       （服务需已启动，PG 已跑完 sqlc/schema 迁移，Redis 可选）
set -uo pipefail
BASE=${BASE:-http://127.0.0.1:8000}
CT='content-type: application/json'
PASS=0; FAIL=0

ok()   { PASS=$((PASS+1)); printf '  \033[32mPASS\033[0m %s\n' "$1"; }
bad()  { FAIL=$((FAIL+1)); printf '  \033[31mFAIL\033[0m %s\n     %s\n' "$1" "${2:-}"; }
# eq: 断言等于
eq()   { local name=$1 got=$2 want=$3; [ "$got" = "$want" ] && ok "$name" || bad "$name" "want=[$want] got=[$got]"; }
# has: 断言响应体包含子串
has()  { local name=$1 body=$2 sub=$3; [[ "$body" == *"$sub"* ]] && ok "$name" || bad "$name" "body 里没有 [$sub]: $body"; }
# jnum <body> <field>: 取一个数字字段（protojson 会把 int64 编成字符串，这里统一转成整数）
jnum() { printf '%s' "$1" | python3 -c 'import sys,json; v=json.load(sys.stdin).get(sys.argv[1]); print(int(v) if v is not None else "")' "$2" 2>/dev/null; }
# sum_eq <name> <body> <fieldA> <fieldB> <want>: 断言两个字段之和。
# 结算心跳（200ms）与冒烟请求天然竞争，所以"某一刻 lq 是多少"不是稳定断言；
# "已结 + 未结 = 划拨总量"才是守恒量，跑多快都成立。
sum_eq() { local name=$1 body=$2 a=$3 b=$4 want=$5; local va vb
  va=$(jnum "$body" "$a"); vb=$(jnum "$body" "$b")
  [ -n "$va" ] && [ -n "$vb" ] && [ "$((va + vb))" = "$want" ] && ok "$name" \
    || bad "$name" "$a=$va + $b=$vb != $want"; }
# one_of <name> <got> <want1> [want2 ...]: 断言取值落在允许集合里。
# 有些量依赖"200ms 结算心跳是否已经跑过"，只有两种合法取值，断言其中一种才算稳定。
one_of() { local name=$1 got=$2; shift 2; local w
  for w in "$@"; do [ "$got" = "$w" ] && { ok "$name"; return; }; done
  bad "$name" "want one of [$*] got=[$got]"; }
# no_has: 断言响应体**不含**子串（用来钉住"这些字段已经不在契约里"）
no_has() { local name=$1 body=$2 sub=$3; [[ "$body" != *"$sub"* ]] && ok "$name" || bad "$name" "body 里仍然有 [$sub]: $body"; }

# http <method> <path> <body> [header...] -> 打印 "STATUS|BODY"
http() {
  local m=$1 p=$2 b=${3:-} ; shift 3 2>/dev/null || shift 2
  local out
  if [ -n "$b" ]; then
    out=$(curl -s -w '|%{http_code}' -X "$m" "$BASE$p" -H "$CT" "$@" -d "$b")
  else
    out=$(curl -s -w '|%{http_code}' -X "$m" "$BASE$p" "$@")
  fi
  local status=${out##*|} body=${out%|*}
  printf '%s|%s' "$status" "$body"
}
status_of() { printf '%s' "${1%%|*}"; }
body_of()   { printf '%s' "${1#*|}"; }

# settle_now 显式触发一次立即结算，别指望后台 loop 在这 1 秒里跑过。
# ADR-0013 的空闲退避会把它压到 30s：低流量脚本里"sleep 1 再看 wq"必然翻车
# （v0.0.9 这次就是这样翻的，6 条断言全红）。merge 与后台 loop 走同一个 Settle，
# 区别只是"现在就要"。
settle_now() { http POST "/api/v1/inventory/$1/merge" '{}' >/dev/null 2>&1 || true; }

# wait_detail <lock_order_id> <want>: 轮询锁单明细数到预期值，最多 2s。
# 明细落库是 batcher 的攒批节奏（后台），固定 sleep 在低流量下偶发翻车；
# 这里要的是"明细到位"这个事实，不是"过了多久"。
wait_detail() {
	local lid=$1 want=$2 i body
	for i in $(seq 1 20); do
		body=$(body_of "$(http POST "/api/v1/inventory/lock/$lid/reconcile" '{}')")
		[ "$(jnum "$body" detail_quantity)" = "$want" ] && return 0
		sleep 0.1
	done
	return 1
}

# 每个用例都用唯一键，重复跑不会互相污染（幂等键撞上就是 400 duplicated）
RUN=$(date +%s)$RANDOM
TID=$((RUN % 100000))
SKU=900000$((RUN % 10000))

echo "== 0. 探活 / 文档"
r=$(http GET /healthz); eq "healthz=200" "$(status_of "$r")" 200
r=$(http GET /docs/openapi.json); eq "openapi=200" "$(status_of "$r")" 200
has "openapi 含 paths" "$(body_of "$r")" '"/api/v1/inventory'

echo "== 1. 缺幂等键必须被拒（写接口）"
r=$(http POST /api/v1/inventory "{\"tenantId\":$TID,\"skuId\":$SKU,\"warehouseId\":1,\"sq\":100}")
eq "无 x-request-no -> 400" "$(status_of "$r")" 400
has "错误码 REQUEST_NO_MISSING" "$(body_of "$r")" REQUEST_NO_MISSING
# 字段名在 metadata 里：机器读这里，不要去解析 message
has "metadata.field=x-request-no" "$(body_of "$r")" '"field":"x-request-no"' 

echo "== 2. 参数校验（字段级）"
r=$(http POST /api/v1/inventory '{"tenantId":1,"skuId":1,"warehouseId":1,"sq":-5}' -H "x-request-no: bad-$RUN-1")
eq "sq<0 -> 400" "$(status_of "$r")" 400
has "带字段名 sq" "$(body_of "$r")" sq
has "metadata.field=sq" "$(body_of "$r")" '"metadata":{"field":"sq"' 

echo "== 3. 添加库存 / 幂等重放"
r=$(http POST /api/v1/inventory "{\"tenantId\":$TID,\"skuId\":$SKU,\"warehouseId\":1,\"sq\":100}" -H "x-request-no: add-$RUN")
eq "add=200" "$(status_of "$r")" 200
has "created=true" "$(body_of "$r")" '"created":true'
IID=$(body_of "$r" | sed -n 's/.*"inventory_id":"\([0-9]*\)".*/\1/p')
[ -n "$IID" ] && ok "拿到 inventory_id=$IID" || bad "未拿到 inventory_id" "$(body_of "$r")"

r=$(http POST /api/v1/inventory "{\"tenantId\":$TID,\"skuId\":$SKU,\"warehouseId\":1,\"sq\":100}" -H "x-request-no: add-$RUN-2")
eq "重复 add=200（幂等）" "$(status_of "$r")" 200
has "created=false（已存在返回旧行）" "$(body_of "$r")" '"created":false'

echo "== 4. 查询 / 批量查询（缺失 id 要单列）"
r=$(http GET "/api/v1/inventory/$IID"); eq "get=200" "$(status_of "$r")" 200
has "sq=100" "$(body_of "$r")" '"sq":"100'
# 商户面只暴露一个数量：wq/oq/lq/db_sellable 都是内部记账量，出现在响应里就是契约泄漏。
for leak in wq oq lq db_sellable; do
	if body_of "$r" | grep -q "\"$leak\""; then
		bad "Get 响应泄漏内部字段 $leak" "$(body_of "$r")"
	else
		ok "Get 不含内部字段 $leak"
	fi
done
# 批量查询是只读幂等 → GET + 集合根上的 query（重复 key 形态，逗号形态会 400）。
r=$(http GET "/api/v1/inventory?inventory_ids=$IID&inventory_ids=999999999")
eq "batch-get=200" "$(status_of "$r")" 200
has "命中 1 条" "$(body_of "$r")" "\"inventory_id\":\"$IID\""
has "missing_ids 标缺失" "$(body_of "$r")" 'missing_ids'

echo "== 5. 预锁（bucket_size=5 => 4 桶）"
r=$(http POST /api/v1/inventory/lock "{\"inventoryId\":$IID,\"lockQuantity\":20,\"bucketSize\":5}" -H "x-request-no: lock-$RUN")
eq "lock=200" "$(status_of "$r")" 200
LID=$(body_of "$r" | sed -n 's/.*"lock_order_id":"\([0-9]*\)".*/\1/p')
[ -n "$LID" ] && ok "拿到 lock_order_id=$LID" || bad "未拿到 lock_order_id" "$(body_of "$r")"
r=$(http POST "/api/v1/inventory/$IID/reconcile" '{}')
eq "reconcile=200（运维面才看四个量）" "$(status_of "$r")" 200
has "lq=20（已划拨给桶）" "$(body_of "$r")" '"lq":"20'
has "可售变 80（sq-lq）" "$(body_of "$r")" '"db_sellable":"80'

echo "== 6. 扣减 -> 确认 -> 回滚（同一幂等键不可重复确认）"
r=$(http POST /api/v1/inventory/deduct "{\"tenantId\":$TID,\"skuId\":$SKU,\"warehouseId\":1,\"quantity\":5,\"orderNo\":\"SO-$RUN\"}" -H "x-request-no: ded-$RUN")
eq "deduct=200" "$(status_of "$r")" 200
# 成功就只回 request_no：remaining 是易变值（拿它做准入必被并发打败），
# path 是实现细节（钉进契约等于把内部结构焊死），quantity 请求里已经给过。
has "成功回包回显 request_no" "$(body_of "$r")" "\"request_no\":\"ded-$RUN\""
no_has "成功回包不含 remaining" "$(body_of "$r")" remaining
no_has "成功回包不含 path" "$(body_of "$r")" path
no_has "成功回包不含 quantity" "$(body_of "$r")" quantity
r=$(http POST /api/v1/inventory/deduct "{\"tenantId\":$TID,\"skuId\":$SKU,\"warehouseId\":1,\"quantity\":5,\"orderNo\":\"SO-$RUN\"}" -H "x-request-no: ded-$RUN")
eq "同键重放=200" "$(status_of "$r")" 200
has "重放回显同一个 request_no" "$(body_of "$r")" "\"request_no\":\"ded-$RUN\""
wait_detail "$LID" 5
r=$(http POST "/api/v1/inventory/lock/$LID/reconcile" '{}')
has "桶路径明细已落 5 件" "$(body_of "$r")" '"detail_quantity":"5"'
r=$(http POST /api/v1/inventory/confirm "{\"orderNo\":\"SO-$RUN\",\"deductionRequestNo\":\"ded-$RUN\"}" -H "x-request-no: cfm-$RUN")
eq "confirm=200" "$(status_of "$r")" 200
r=$(http POST /api/v1/inventory/rollback "{\"orderNo\":\"SO-$RUN\",\"deductionRequestNo\":\"ded-$RUN\"}" -H "x-request-no: rbk-$RUN")
eq "确认后回滚=200" "$(status_of "$r")" 200

echo "== 6b. 剩余只能从 Get / 运维面拿：扣减回包不再承载账目"
RD_SKU=$((SKU + 5000))
r=$(http POST /api/v1/inventory "{\"tenantId\":$TID,\"skuId\":$RD_SKU,\"warehouseId\":1,\"sq\":100}" -H "x-request-no: add-rd-$RUN")
eq "add(rd)=200" "$(status_of "$r")" 200
RD_ID=$(body_of "$r" | sed -n 's/.*"inventory_id":"\([0-9]*\)".*/\1/p')
r=$(http POST /api/v1/inventory/lock "{\"inventoryId\":$RD_ID,\"lockQuantity\":20,\"bucketSize\":5}" -H "x-request-no: lock-rd-$RUN")
eq "lock(rd)=200" "$(status_of "$r")" 200
r=$(http POST /api/v1/inventory/deduct "{\"tenantId\":$TID,\"skuId\":$RD_SKU,\"warehouseId\":1,\"quantity\":5,\"orderNo\":\"SO-RD-$RUN\"}" -H "x-request-no: ded-rd-$RUN")
eq "扣 5=200" "$(status_of "$r")" 200
no_has "扣减回包不含 remaining" "$(body_of "$r")" remaining
r=$(http GET "/api/v1/inventory/$RD_ID")
# sq 可能是 100（明细未结算）或 95（心跳已结过），两种都合法；稳定的是"Get 只回 sq"。
one_of "Get 只回 sq（100 或 95）" "$(jnum "$(body_of "$r")" sq)" 100 95
no_has "Get 不含 lq" "$(body_of "$r")" '"lq"'
no_has "Get 不含 wq" "$(body_of "$r")" '"wq"'
no_has "Get 不含 oq" "$(body_of "$r")" '"oq"'
r=$(http POST "/api/v1/inventory/$RD_ID/reconcile" '{}')
has "运维面 db_sellable=80（sq-lq）" "$(body_of "$r")" '"db_sellable":"80"'
r=$(http POST /api/v1/inventory/deduct "{\"tenantId\":$TID,\"skuId\":$RD_SKU,\"warehouseId\":1,\"quantity\":5,\"orderNo\":\"SO-RD-$RUN\"}" -H "x-request-no: ded-rd-$RUN")
eq "同键重放=200" "$(status_of "$r")" 200
r=$(http POST /api/v1/inventory/rollback "{\"orderNo\":\"SO-RD-$RUN\",\"deductionRequestNo\":\"ded-rd-$RUN\"}" -H "x-request-no: rbk-rd-$RUN")
eq "回滚(rd)=200" "$(status_of "$r")" 200
r=$(http POST "/api/v1/inventory/$RD_ID/reconcile" '{}')
has "回滚把 5 件补回 sq：db_sellable=85" "$(body_of "$r")" '"db_sellable":"85"'
r=$(http POST /api/v1/inventory/deduct "{\"tenantId\":$TID,\"skuId\":$RD_SKU,\"warehouseId\":1,\"quantity\":1,\"orderNo\":\"SO-RD2-$RUN\"}" -H "x-request-no: ded-rd2-$RUN")
eq "回滚后再扣 1=200" "$(status_of "$r")" 200

echo "== 7. 库存不足（412）"
r=$(http POST /api/v1/inventory/deduct "{\"tenantId\":$TID,\"skuId\":$SKU,\"warehouseId\":1,\"quantity\":10000,\"orderNo\":\"SO-BIG-$RUN\"}" -H "x-request-no: ded-big-$RUN")
eq "超量 -> 412" "$(status_of "$r")" 412
has "INSUFFICIENT_STOCK" "$(body_of "$r")" INSUFFICIENT_STOCK

echo "== 8. 运营两件套：set quantity（绝对值 + 版本 CAS，见 ADR-0007）/ merge / recycle"
r=$(http GET "/api/v1/inventory/$IID")
VER=$(body_of "$r" | sed -n 's/.*"version":"\([0-9]*\)".*/\1/p')
[ -n "$VER" ] && ok "拿到 version=$VER" || bad "未拿到 version" "$(body_of "$r")"
# 版本对不上必须 409：盲目覆盖会抹掉别人刚做的修改。
r=$(http PUT "/api/v1/inventory/$IID/quantity" "{\"targetSq\":110,\"expectedVersion\":$((VER+999)),\"operator\":\"smoke\",\"reason\":\"盘盈\"}" -H "x-request-no: set-$RUN-stale")
eq "版本过期 -> 409" "$(status_of "$r")" 409
has "STALE_VERSION" "$(body_of "$r")" STALE_VERSION
r=$(http PUT "/api/v1/inventory/$IID/quantity" "{\"targetSq\":110,\"expectedVersion\":$VER,\"operator\":\"smoke\",\"reason\":\"盘盈\"}" -H "x-request-no: set-$RUN")
eq "set quantity=200" "$(status_of "$r")" 200
has "sq 变 110" "$(body_of "$r")" '"sq":"110"'
no_has "回包不回 sq_delta（绝对值语义，差值不是对外语义）" "$(body_of "$r")" sq_delta
r=$(http POST "/api/v1/inventory/$IID/merge" '{}')
eq "merge=200" "$(status_of "$r")" 200
has "有 lock_orders 字段" "$(body_of "$r")" lock_orders
r=$(http POST "/api/v1/inventory/$IID/recycle" "{\"inventoryId\":$IID}")
eq "recycle=200" "$(status_of "$r")" 200

echo "== 8b. 编辑库存：先把预锁收干净，再把 sq 设成绝对值"
# 独立库存：sq=100 → lock 20（4 桶×5）→ 扣 3（桶余 17、明细未结算）
E_SKU=$((SKU + 1))
r=$(http POST /api/v1/inventory "{\"tenantId\":$TID,\"skuId\":$E_SKU,\"warehouseId\":1,\"sq\":100}" -H "x-request-no: e-add-$RUN")
eq "edit 备料 add=200" "$(status_of "$r")" 200
EID=$(body_of "$r" | sed -n 's/.*"inventory_id":"\([0-9]*\)".*/\1/p')
r=$(http POST /api/v1/inventory/lock "{\"inventoryId\":$EID,\"lockQuantity\":20,\"bucketSize\":5}" -H "x-request-no: e-lock-$RUN")
eq "edit 备料 lock=200" "$(status_of "$r")" 200
ELID=$(body_of "$r" | sed -n 's/.*"lock_order_id":"\([0-9]*\)".*/\1/p')
r=$(http POST /api/v1/inventory/deduct "{\"tenantId\":$TID,\"skuId\":$E_SKU,\"warehouseId\":1,\"quantity\":3,\"orderNo\":\"E-$RUN\"}" -H "x-request-no: e-ded-$RUN")
eq "edit 备料 deduct=200" "$(status_of "$r")" 200
no_has "edit 备料回包不含 path" "$(body_of "$r")" path
r=$(http POST "/api/v1/inventory/$EID/reconcile" '{}')
# 3 件明细可能已被心跳结算（lq 20/17、wq 0/3 两种状态都合法），守恒式只有一种。
sum_eq "编辑前 lq+wq=20（划拨总量）" "$(body_of "$r")" lq wq 20

# 编辑成 0：桶余 17 要放回、明细 3 要结清、锁单要收口、lq 归零
r=$(http PUT "/api/v1/inventory/$EID/quantity" '{"targetSq":0,"operator":"smoke","reason":"下架清零"}' -H "x-request-no: e-edit-$RUN")
eq "edit=200" "$(status_of "$r")" 200
has "sq 归 0" "$(body_of "$r")" '"sq":"0"'
has "收口 1 个锁单" "$(body_of "$r")" '"released_lock_orders":1'
# 两种时序都合法：这次编辑自己结掉 3 件（结算 3 / 放回 17），或心跳已经结过（结算 0 / 放回 17）。
# "3 件确实进了 wq、lq 确实归零"由下面编辑后的对账断言钉住。
one_of "结清在途（0 或 3 件）" "$(jnum "$(body_of "$r")" settled_quantity)" 0 3
one_of "放回未售（17 件）" "$(jnum "$(body_of "$r")" released_quantity)" 17 20
r=$(http POST "/api/v1/inventory/$EID/reconcile" '{}')
has "编辑后 lq=0（预锁清干净）" "$(body_of "$r")" '"lq":"0'
has "编辑后 wq=3（明细已结账）" "$(body_of "$r")" '"wq":"3"'
has "编辑后 sq=0" "$(body_of "$r")" '"sq":"0'

# 清空之后扣减：不是"跑到桶里再失败"，也不该是 412（那是"这单要太多"）。
# 一件都没有 = 售完，409 SOLD_OUT，调用方据此把商品置灰。
r=$(http POST /api/v1/inventory/deduct "{\"tenantId\":$TID,\"skuId\":$E_SKU,\"warehouseId\":1,\"quantity\":1,\"orderNo\":\"E2-$RUN\"}" -H "x-request-no: e-ded2-$RUN")
eq "清空后扣减 -> 409" "$(status_of "$r")" 409
has "reason=SOLD_OUT" "$(body_of "$r")" SOLD_OUT
EQ_V=$(http GET "/api/v1/inventory/$EID" | sed -n 's/.*"version":"\([0-9]*\)".*/\1/p')

# 再编辑回 50：这次也用版本 CAS，过期版本必须 409
r=$(http PUT "/api/v1/inventory/$EID/quantity" "{\"targetSq\":50,\"operator\":\"smoke\",\"reason\":\"重新上架\",\"expectedVersion\":$((EQ_V+7))}" -H "x-request-no: e-edit-stale-$RUN")
eq "编辑版本过期 -> 409" "$(status_of "$r")" 409
has "STALE_VERSION" "$(body_of "$r")" STALE_VERSION
r=$(http PUT "/api/v1/inventory/$EID/quantity" "{\"targetSq\":50,\"operator\":\"smoke\",\"reason\":\"重新上架\",\"expectedVersion\":$EQ_V}" -H "x-request-no: e-edit2-$RUN")
eq "编辑回 50 -> 200" "$(status_of "$r")" 200
has "没有锁单可收（已是终态）" "$(body_of "$r")" '"released_lock_orders":0'
r=$(http POST /api/v1/inventory/deduct "{\"tenantId\":$TID,\"skuId\":$E_SKU,\"warehouseId\":1,\"quantity\":1,\"orderNo\":\"E3-$RUN\"}" -H "x-request-no: e-ded3-$RUN")
eq "重新上架后扣 1 = 200" "$(status_of "$r")" 200
r=$(http POST "/api/v1/inventory/$EID/reconcile" '{}')
has "桶已删所以直接走 DB：db_sellable 只剩 49" "$(body_of "$r")" '"db_sellable":"49"'

echo "== 8c. 临界：桶 1 件 + DB 1 件，下单 2 件照样卖得出去（就地补量，不关桶）"
C_SKU=$((SKU + 2))
r=$(http POST /api/v1/inventory "{\"tenantId\":$TID,\"skuId\":$C_SKU,\"warehouseId\":1,\"sq\":2}" -H "x-request-no: c-add-$RUN")
eq "临界(1+1) 备料 add=200" "$(status_of "$r")" 200
CID=$(body_of "$r" | sed -n 's/.*"inventory_id":"\([0-9]*\)".*/\1/p')
r=$(http POST /api/v1/inventory/lock "{\"inventoryId\":$CID,\"lockQuantity\":1,\"bucketSize\":1}" -H "x-request-no: c-lock-$RUN")
eq "临界(1+1) 备料 lock=200" "$(status_of "$r")" 200
CLID=$(body_of "$r" | sed -n 's/.*"lock_order_id":"\([0-9]*\)".*/\1/p')
r=$(http POST /api/v1/inventory/deduct "{\"tenantId\":$TID,\"skuId\":$C_SKU,\"warehouseId\":1,\"quantity\":2,\"orderNo\":\"C-$RUN\"}" -H "x-request-no: c-ded-$RUN")
eq "临界（1+1 下单 2）=200" "$(status_of "$r")" 200
has "成功只回 request_no" "$(body_of "$r")" "\"request_no\":\"c-ded-$RUN\""
no_has "回包不含 path（实现细节不进契约）" "$(body_of "$r")" path
settle_now "$CID"
r=$(http POST "/api/v1/inventory/$CID/reconcile" '{}')
has "结算后两件都进 wq" "$(body_of "$r")" '"wq":"2"'
has "结算后 sq=0" "$(body_of "$r")" '"sq":"0"'
has "结算后 lq=0（补的 1 件随结算一起退掉）" "$(body_of "$r")" '"lq":"0"'
r=$(http POST "/api/v1/inventory/lock/$CLID/reconcile" '{}')
has "桶已清空（bucket_remaining=0）" "$(body_of "$r")" '"bucket_remaining":"0"'
has "锁单仍 active（就地补量不换锁单、不关桶）" "$(body_of "$r")" '"status":1'
has "划拨量被补到 2" "$(body_of "$r")" '"lock_quantity":"2"'
has "累计补量 1（基准量仍是 1）" "$(body_of "$r")" '"topped_up_quantity":"1"'

echo "== 8d. 全局售完短路：桶空 + DB 空 -> 409 SOLD_OUT，不再开事务"
S_SKU=$((SKU + 3))
r=$(http POST /api/v1/inventory "{\"tenantId\":$TID,\"skuId\":$S_SKU,\"warehouseId\":1,\"sq\":1}" -H "x-request-no: s-add-$RUN")
eq "soldout 备料 add=200" "$(status_of "$r")" 200
SID=$(body_of "$r" | sed -n 's/.*"inventory_id":"\([0-9]*\)".*/\1/p')
r=$(http POST /api/v1/inventory/lock "{\"inventoryId\":$SID,\"lockQuantity\":1,\"bucketSize\":1}" -H "x-request-no: s-lock-$RUN")
eq "soldout 备料 lock=200" "$(status_of "$r")" 200
SLID=$(body_of "$r" | sed -n 's/.*"lock_order_id":"\([0-9]*\)".*/\1/p')
r=$(http POST /api/v1/inventory/deduct "{\"tenantId\":$TID,\"skuId\":$S_SKU,\"warehouseId\":1,\"quantity\":1,\"orderNo\":\"S1-$RUN\"}" -H "x-request-no: s-ded1-$RUN")
eq "卖掉最后一件=200" "$(status_of "$r")" 200
# 桶路径扣减不动 sq（结算才动），所以"卖空"要看锁单：桶余 0、明细 1
wait_detail "$SLID" 1
r=$(http POST "/api/v1/inventory/lock/$SLID/reconcile" '{}')
has "桶已空（bucket_remaining=0，桶路径扣减不动 sq）" "$(body_of "$r")" '"bucket_remaining":"0"'
r=$(http POST /api/v1/inventory/deduct "{\"tenantId\":$TID,\"skuId\":$S_SKU,\"warehouseId\":1,\"quantity\":1,\"orderNo\":\"S2-$RUN\"}" -H "x-request-no: s-ded2-$RUN")
eq "售完 -> 409" "$(status_of "$r")" 409
has "reason=SOLD_OUT" "$(body_of "$r")" SOLD_OUT
# 售完标记（进程内，TTL 1s）不能粘住加货：商家回填后必须立刻能卖，
# 否则"上架了还在报售完"，比没有标记更糟。
# 编辑前必须显式结算：编辑给的是"可售量绝对值 sq=max(0,target-本轮结算量)"，
# 若那件还压在 lq 里没结算，编辑后再结算会把 sq 再减一次 —— 商家看到"设 10 卖 1 剩 8"。
# 这不是实现 bug，是必须按"先结清、再设值"的时序调用；换成等待结算也一样要在编排里做。
settle_now "$SID"
wait_detail "$SLID" 1
r=$(http PUT "/api/v1/inventory/$SID/quantity" '{"targetSq":10,"operator":"smoke","reason":"重新上架"}' -H "x-request-no: s-edit-$RUN")
eq "回填 10 件=200" "$(status_of "$r")" 200
r=$(http POST /api/v1/inventory/deduct "{\"tenantId\":$TID,\"skuId\":$S_SKU,\"warehouseId\":1,\"quantity\":1,\"orderNo\":\"S3-$RUN\"}" -H "x-request-no: s-ded3-$RUN")
eq "回填后立刻能卖=200" "$(status_of "$r")" 200
r=$(http GET "/api/v1/inventory/$SID")
has "回填 10 卖 1 剩 9" "$(body_of "$r")" '"sq":"9"'

echo "== 8e. 临界：DB 剩 10 + 桶剩 10，扣 15 必须成功（把 DB 额度搬进桶）"
# 两个口袋单看都不够（桶 10、sq-lq 10），加起来 20 >= 15。
# 新实现把 DB 侧那 10 件全部搬进桶（lq 10→20、lock_quantity 10→20、桶 10→20），
# 然后在桶里扣 15 —— 锁单 id 不变、桶没有一刻停服务，走 DB 的路径完全不涉及。
T_SKU=$((SKU + 4))
r=$(http POST /api/v1/inventory "{\"tenantId\":$TID,\"skuId\":$T_SKU,\"warehouseId\":1,\"sq\":20}" -H "x-request-no: t-add-$RUN")
eq "临界(15) 备料 add=200" "$(status_of "$r")" 200
TID2=$(body_of "$r" | sed -n 's/.*"inventory_id":"\([0-9]*\)".*/\1/p')
r=$(http POST /api/v1/inventory/lock "{\"inventoryId\":$TID2,\"lockQuantity\":10,\"bucketSize\":10}" -H "x-request-no: t-lock-$RUN")
eq "临界(15) 备料 lock=200" "$(status_of "$r")" 200
TLID=$(body_of "$r" | sed -n 's/.*"lock_order_id":"\([0-9]*\)".*/\1/p')
r=$(http POST "/api/v1/inventory/$TID2/reconcile" '{}')
has "备料后 db 可卖 10" "$(body_of "$r")" '"db_sellable":"10"'
r=$(http POST /api/v1/inventory/deduct "{\"tenantId\":$TID,\"skuId\":$T_SKU,\"warehouseId\":1,\"quantity\":15,\"orderNo\":\"T-$RUN\"}" -H "x-request-no: t-ded-$RUN")
eq "15 件（10 桶 + 10 DB）=200" "$(status_of "$r")" 200
r=$(http POST "/api/v1/inventory/lock/$TLID/reconcile" '{}')
has "补量后桶里剩 5（补 10 扣 15）" "$(body_of "$r")" '"bucket_remaining":"5"'
settle_now "$TID2"
r=$(http POST "/api/v1/inventory/$TID2/reconcile" '{}')
has "结算后 sq=5" "$(body_of "$r")" '"sq":"5"'
has "结算后 lq=5（补的 10 件里 15 件已结，剩 5 待结算）" "$(body_of "$r")" '"lq":"5"'
has "15 件都进 wq" "$(body_of "$r")" '"wq":"15"'
has "db 可卖 0（额度已全搬进桶，剩量都在桶里）" "$(body_of "$r")" '"db_sellable":"0"'
r=$(http POST /api/v1/inventory/deduct "{\"tenantId\":$TID,\"skuId\":$T_SKU,\"warehouseId\":1,\"quantity\":6,\"orderNo\":\"T2-$RUN\"}" -H "x-request-no: t-ded2-$RUN")
eq "再扣 6（只剩 5）-> 412" "$(status_of "$r")" 412

echo "== 8f. 商家加货：版本没变就直接改 sq（不动预锁、不关闸）"
G_SKU=$((SKU + 5))
r=$(http POST /api/v1/inventory "{\"tenantId\":$TID,\"skuId\":$G_SKU,\"warehouseId\":1,\"sq\":10}" -H "x-request-no: g-add-$RUN")
eq "加货 备料 add=200" "$(status_of "$r")" 200
GID=$(body_of "$r" | sed -n 's/.*"inventory_id":"\([0-9]*\)".*/\1/p')
GV=$(http GET "/api/v1/inventory/$GID" | sed -n 's/.*"version":"\([0-9]*\)".*/\1/p')
r=$(http PUT "/api/v1/inventory/$GID/quantity" "{\"targetSq\":50,\"expectedVersion\":$GV,\"operator\":\"smoke\",\"reason\":\"补货\"}" -H "x-request-no: g-edit-$RUN")
eq "10 -> 50 =200" "$(status_of "$r")" 200
has "走直改（不碰预锁）" "$(body_of "$r")" SET_QUANTITY_MODE_DIRECT
has "没有锁单可收" "$(body_of "$r")" '"released_lock_orders":0'
has "sq=50" "$(body_of "$r")" '"sq":"50"'
# 同一目标 + 旧版本：库里已经是 50 了，判为幂等重放（客户端超时重试最常见的结果），
# 不能拿 409 逼调用方"读到成功还要当失败处理"
r=$(http PUT "/api/v1/inventory/$GID/quantity" "{\"targetSq\":50,\"expectedVersion\":$GV,\"operator\":\"smoke\",\"reason\":\"补货\"}" -H "x-request-no: g-edit-again-$RUN")
eq "同目标 + 旧版本 -> 200（幂等重放）" "$(status_of "$r")" 200
has "sq 仍是 50" "$(body_of "$r")" '"sq":"50"'
# 旧版本 + 不同目标：这才是真冲突，必须 409，绝不能默默把别人的改动盖掉
r=$(http PUT "/api/v1/inventory/$GID/quantity" "{\"targetSq\":60,\"expectedVersion\":$GV,\"operator\":\"smoke\",\"reason\":\"补货\"}" -H "x-request-no: g-edit-stale-$RUN")
eq "旧版本 + 不同目标 -> 409" "$(status_of "$r")" 409
has "STALE_VERSION" "$(body_of "$r")" STALE_VERSION
# 50 -> 7：此时一张锁单都没有（lq=0），所以仍然是直改。
# 判据是 target >= lq（改 sq 不动锁单、不动桶余），而不是"只有加货才直改"。
# 真正的"必须收口"是 target < lq —— 由 8b 的 targetSq=0 那个场景覆盖。
GV=$(http GET "/api/v1/inventory/$GID" | sed -n 's/.*"version":"\([0-9]*\)".*/\1/p')
r=$(http PUT "/api/v1/inventory/$GID/quantity" "{\"targetSq\":7,\"expectedVersion\":$GV,\"operator\":\"smoke\",\"reason\":\"盘点改小\"}" -H "x-request-no: g-edit-small-$RUN")
eq "50 -> 7 =200" "$(status_of "$r")" 200
has "没有锁单时改小也是直改（判据 target>=lq）" "$(body_of "$r")" SET_QUANTITY_MODE_DIRECT
has "sq=7" "$(body_of "$r")" '"sq":"7"'
# 有 active 锁单时加货也不收单：lq 一分不动，桶照卖
r=$(http POST /api/v1/inventory/lock "{\"inventoryId\":$GID,\"lockQuantity\":5,\"bucketSize\":5}" -H "x-request-no: g-lock-$RUN")
eq "加货前先划 5 件给桶=200" "$(status_of "$r")" 200
GV=$(http GET "/api/v1/inventory/$GID" | sed -n 's/.*"version":"\([0-9]*\)".*/\1/p')
r=$(http PUT "/api/v1/inventory/$GID/quantity" "{\"targetSq\":30,\"expectedVersion\":$GV,\"operator\":\"smoke\",\"reason\":\"再加货\"}" -H "x-request-no: g-edit-plus-$RUN")
eq "7 -> 30（带锁单）=200" "$(status_of "$r")" 200
has "仍然是直改" "$(body_of "$r")" SET_QUANTITY_MODE_DIRECT
r=$(http POST "/api/v1/inventory/$GID/reconcile" '{}')
has "锁单额度 lq 没被动（还是 5）" "$(body_of "$r")" '"lq":"5"'
has "加货后 db 可卖 = 30-5 = 25" "$(body_of "$r")" '"db_sellable":"25"'
r=$(http POST /api/v1/inventory/deduct "{\"tenantId\":$TID,\"skuId\":$G_SKU,\"warehouseId\":1,\"quantity\":5,\"orderNo\":\"G-$RUN\"}" -H "x-request-no: g-ded-$RUN")
eq "加货后桶照卖 5 件=200" "$(status_of "$r")" 200

echo "== 9. 关桶 / 回收 / 交接"
# 关桶时声明"要交接"：这台单子就不进自动回收队列了（后台 loop 只收 hold_for_handoff=false 的）。
# 注意"能不能收"已经不看静默期了 —— 判据是在途计数，见下面的断言。
r=$(http POST "/api/v1/inventory/lock/$LID/close" '{"holdForHandoff":true}'); eq "close=200" "$(status_of "$r")" 200
# 关桶后立刻回收**必须成功**（ADR-0015）：判据是 Redis 在途计数，不是静默时间。
# 这一条是这次改动最直观的验收：老实现要白等 quiet_period，所以这里断言 200 而不是 409。
r=$(http POST "/api/v1/inventory/lock/$LID/reclaim" '{}')
eq "关桶后立刻 reclaim -> 200（不再等静默期）" "$(status_of "$r")" 200
# 归还量可能是 0（这张单的额度前面已经卖完），所以只断言字段形状不依赖具体值：
# 真正的"归还多少"由 8b 的 released_quantity 与 e2e 用例钉住。
has "回包带 lock_order_id（幂等键回显）" "$(body_of "$r")" '"lock_order_id"'

# 同一笔再 reclaim = 幂等重放：200、且不再动账（额度已经还过了）。
# handoff 走的是同一套排空判据（同样由 e2e 用例钉住），这里不重复造第二套场景。
r=$(http POST "/api/v1/inventory/lock/$LID/reclaim" '{}')
eq "重复 reclaim=200（幂等重放）" "$(status_of "$r")" 200
has "重放也回 lock_order_id" "$(body_of "$r")" '"lock_order_id"'
r=$(http POST "/api/v1/inventory/lock/$LID/close" '{}')
eq "重复 close=200（自身状态幂等）" "$(status_of "$r")" 200

echo "== 10. 桶重建 / 对账 / 排期"
r=$(http POST "/api/v1/inventory/lock/$LID/buckets/rebuild" '{}')
has "rebuild 有返回" "$(body_of "$r")" '"'
r=$(http POST "/api/v1/inventory/lock/$LID/reconcile" '{}')
eq "lock reconcile=200（只读）" "$(status_of "$r")" 200
r=$(http POST "/api/v1/inventory/$IID/reconcile" '{}')
eq "inventory reconcile=200" "$(status_of "$r")" 200
r=$(http POST /api/v1/auto-lock-plans "{\"inventoryId\":$IID,\"lockQuantity\":30,\"bucketSize\":5,\"intervalSeconds\":60}" -H "x-request-no: plan-$RUN")
has "create plan 有返回" "$(body_of "$r")" '"'
r=$(http GET "/api/v1/auto-lock-plans"); eq "list plans=200" "$(status_of "$r")" 200

# 旧路径已下线：POST /inventory/plans 现在会掉进 POST /inventory/{inventory_id} 之外的 404（不留别名）。
r=$(http POST /api/v1/inventory/plans "{\"inventoryId\":$EID,\"lockQuantity\":5,\"bucketSize\":5,\"intervalSeconds\":60}" -H "x-request-no: plan-old-$RUN")
eq "旧路径 POST /inventory/plans 已下线 -> 404" "$(status_of "$r")" 404
# 补两条计划凑够两页
r=$(http POST /api/v1/auto-lock-plans "{\"inventoryId\":$EID,\"lockQuantity\":5,\"bucketSize\":5,\"intervalSeconds\":60}" -H "x-request-no: plan2-$RUN")
eq "create plan (2nd)=200" "$(status_of "$r")" 200
r=$(http POST /api/v1/auto-lock-plans "{\"inventoryId\":$SID,\"lockQuantity\":5,\"bucketSize\":5,\"intervalSeconds\":60}" -H "x-request-no: plan3-$RUN")
eq "create plan (3rd)=200" "$(status_of "$r")" 200

# keyset 分页：page_size=1 拿 token -> 第二页的 plan_id 必须严格大于第一页的（游标推进，不重不漏）
r=$(http GET "/api/v1/auto-lock-plans?page_size=1")
eq "page_size=1 -> 200" "$(status_of "$r")" 200
P1_ID=$(body_of "$r" | sed -n 's/.*"plans":\[{"plan_id":"\([0-9]*\)".*/\1/p')
P1_TOKEN=$(body_of "$r" | sed -n 's/.*"next_page_token":"\([0-9]*\)".*/\1/p')
[ -n "$P1_ID" ] && ok "第一页 plan_id=$P1_ID" || bad "第一页没有 plan_id" "$(body_of "$r")"
[ -n "$P1_TOKEN" ] && ok "第一页给了 next_page_token=$P1_TOKEN" || bad "第一页没给 token（计划应 ≥2 条）" "$(body_of "$r")"
r=$(http GET "/api/v1/auto-lock-plans?page_size=1&page_token=$P1_TOKEN")
eq "第二页 -> 200" "$(status_of "$r")" 200
P2_ID=$(body_of "$r" | sed -n 's/.*"plans":\[{"plan_id":"\([0-9]*\)".*/\1/p')
[ -n "$P2_ID" ] && [ "$P2_ID" -gt "$P1_ID" ] && ok "第二页 plan_id=$P2_ID 严格大于第一页" \
  || bad "第二页没有前进（P1=$P1_ID P2=$P2_ID）" "$(body_of "$r")"
# 页大小上限 500 归 proto（越界是 VALIDATOR，不是 INVALID_ARGUMENT）
r=$(http GET "/api/v1/auto-lock-plans?page_size=501")
eq "page_size=501 -> 400" "$(status_of "$r")" 400
has "page_size=501 是 VALIDATOR" "$(body_of "$r")" '"reason":"VALIDATOR"'
has "metadata.field=page_size" "$(body_of "$r")" '"field":"page_size"'
# token 语法（正整数、≤19 位）归 proto 注解 -> VALIDATOR
r=$(http GET "/api/v1/auto-lock-plans?page_token=abc")
eq "page_token=abc -> 400" "$(status_of "$r")" 400
has "page_token 形状非法是 VALIDATOR" "$(body_of "$r")" '"reason":"VALIDATOR"'
has "metadata.field=page_token" "$(body_of "$r")" '"field":"page_token"'
# 19 位但超 int64：形状合法、语义越界 -> 业务兜底 INVALID_ARGUMENT（两种 reason 不混）
r=$(http GET "/api/v1/auto-lock-plans?page_token=9999999999999999999")
eq "page_token 溢出 -> 400" "$(status_of "$r")" 400
has "溢出 token 是 INVALID_ARGUMENT" "$(body_of "$r")" INVALID_ARGUMENT

echo "== 11. 404 / 非法路径参数"
r=$(http GET /api/v1/inventory/999999999); eq "不存在 -> 404" "$(status_of "$r")" 404
has "NOT_FOUND" "$(body_of "$r")" NOT_FOUND

echo "== 12. 参数校验（VALIDATOR 独立成一项 reason）"
# 形状不对 -> VALIDATOR(400)，字段与"错在哪类"放 metadata；与 INVALID_ARGUMENT 分开，
# 这样调用方违约可以单独计数（不计进我方可用性 SLI）。
r=$(http POST /api/v1/inventory/deduct "{\"tenantId\":$TID,\"skuId\":$SKU,\"warehouseId\":1,\"quantity\":1000001,\"orderNo\":\"V-1\"}" -H "x-request-no: v-qty-$RUN")
eq "quantity 超单次上限 -> 400" "$(status_of "$r")" 400
has "reason=VALIDATOR" "$(body_of "$r")" VALIDATOR
has "metadata.field=quantity" "$(body_of "$r")" '"field":"quantity"'
has "metadata.hint=int64.gte_lte" "$(body_of "$r")" '"hint":"int64.gte_lte"'

LONG=$(printf 'A%.0s' $(seq 1 65))
r=$(http POST /api/v1/inventory/deduct "{\"tenantId\":$TID,\"skuId\":$SKU,\"warehouseId\":1,\"quantity\":1,\"orderNo\":\"$LONG\"}" -H "x-request-no: v-long-$RUN")
eq "order_no 65 字符 -> 400" "$(status_of "$r")" 400
has "metadata.field=order_no" "$(body_of "$r")" '"field":"order_no"'
has "metadata.hint=string.max_len" "$(body_of "$r")" '"hint":"string.max_len"'

# 嵌套路径必须指到具体下标：repeated.items 的规则
r=$(http GET "/api/v1/inventory?inventory_ids=1&inventory_ids=0&inventory_ids=3")
eq "批量查询含非法 id -> 400" "$(status_of "$r")" 400
has "嵌套 field=inventory_ids[1]" "$(body_of "$r")" '"field":"inventory_ids[1]"'
has "metadata.hint=int64.gt" "$(body_of "$r")" '"hint":"int64.gt"'

BIG=$(python3 -c 'print("{\"items\":[" + ",".join(["{\"tenantId\":1,\"skuId\":1,\"warehouseId\":1,\"sq\":1}"]*201) + "]}")')
r=$(http POST /api/v1/inventory/batch "$BIG" -H "x-request-no: v-batch-$RUN")
eq "批量 201 条 -> 400" "$(status_of "$r")" 400
has "metadata.field=items" "$(body_of "$r")" '"field":"items"'
has "metadata.hint=repeated.max_items" "$(body_of "$r")" '"hint":"repeated.max_items"'

r=$(http POST "/api/v1/inventory/-1/recycle" '{"inventoryId":-1}' -H "x-request-no: v-recycle-$RUN")
eq "recycle inventory_id<0 -> 400" "$(status_of "$r")" 400
has "metadata.field=inventory_id" "$(body_of "$r")" '"field":"inventory_id"'
has "metadata.hint=int64.gte" "$(body_of "$r")" '"hint":"int64.gte"'

# 编辑库存/调整这两条的形状规则从 biz 挪到了 proto（v0.0.10 删掉 biz 那 23 处重复校验），
# 这里钉住"挪走之后仍然挡得住"，而且挡下来的 reason 只有一种。
r=$(http PUT "/api/v1/inventory/$EID/quantity" '{"targetSq":-1,"operator":"smoke","reason":"负数"}' -H "x-request-no: v-sq-$RUN")
eq "set quantity 负数 -> 400" "$(status_of "$r")" 400
has "reason=VALIDATOR（不是 INVALID_ARGUMENT）" "$(body_of "$r")" VALIDATOR
has "metadata.field=target_sq" "$(body_of "$r")" '"field":"target_sq"'
# 旧方法已下线：同路径的 POST 是 **404**，不是 405。
# 实测结论（v0.0.18 真跑出来的）：kratos v3 的 router 没有 MethodNotAllowedHandler，
# 路径存在但方法不对时一律 404 —— 别按 RFC 7231 的 405 写断言（写过，跑起来就红）。
r=$(http POST "/api/v1/inventory/$EID/quantity" '{"targetSq":-1,"operator":"smoke","reason":"负数"}' -H "x-request-no: v-sq-old-$RUN")
eq "旧方法 POST /quantity -> 404（本栈不给 405）" "$(status_of "$r")" 404 '"field":"target_sq"'
no_has "没有第二种 reason 冒出来" "$(body_of "$r")" INVALID_ARGUMENT

r=$(http PUT "/api/v1/inventory/$EID/quantity" '{"targetSq":1,"operator":"","reason":"空操作人"}' -H "x-request-no: v-op-$RUN")
eq "set quantity 空 operator -> 400" "$(status_of "$r")" 400
has "metadata.field=operator" "$(body_of "$r")" '"field":"operator"'
has "metadata.hint=string.min_len" "$(body_of "$r")" '"hint":"string.min_len"'

r=$(http PUT "/api/v1/inventory/$EID/quantity" '{"targetSq":-1,"operator":"smoke","reason":"负数"}' -H "x-request-no: v-neg-$RUN")
eq "set quantity 负数 -> 400" "$(status_of "$r")" 400
has "reason=VALIDATOR" "$(body_of "$r")" VALIDATOR
has "metadata.field=target_sq" "$(body_of "$r")" '"field":"target_sq"'

r=$(http POST /api/v1/inventory/lock "{\"inventoryId\":$EID,\"lockQuantity\":0,\"bucketSize\":5}" -H "x-request-no: v-lock-$RUN")
eq "lock 划拨 0 件 -> 400" "$(status_of "$r")" 400
has "metadata.field=lock_quantity" "$(body_of "$r")" '"field":"lock_quantity"'

r=$(http POST "/api/v1/inventory/0/reconcile" '{}')
eq "reconcile 库存 0 -> 400" "$(status_of "$r")" 400
has "metadata.field=inventory_id" "$(body_of "$r")" '"field":"inventory_id"'

# 不能错杀：边界内的合法请求照旧放行（这一条比上面几条更重要）
r=$(http POST /api/v1/inventory "{\"tenantId\":$TID,\"skuId\":$((SKU+1)),\"warehouseId\":1,\"sq\":0}" -H "x-request-no: v-ok-$RUN")
eq "sq=0 是合法值（下架）-> 200" "$(status_of "$r")" 200


echo
printf '合计：\033[32m%d passed\033[0m, \033[31m%d failed\033[0m\n' "$PASS" "$FAIL"
[ "$FAIL" -eq 0 ] || exit 1
