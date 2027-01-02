package biz

import "context"

// Transaction 是"把一段业务编排放进一个数据库事务"的唯一入口。
//
// 它由 biz 声明、data 实现（internal/data/tx.go）。Repo 方法从 ctx 里取事务，
// 取不到就报错 —— 所以"忘了包事务"不会静默成功，而是当场失败。
type Transaction interface {
	InTx(ctx context.Context, fn func(ctx context.Context) error) error
	// InSavepoint 在**已开启的事务内**做一次可单独回滚的嵌套操作。
	//
	// 为什么需要它：PostgreSQL 里任意一条语句报错都会把整个事务标成 aborted，
	// 之后每条语句都只返回 "current transaction is aborted"，直到整事务回滚。
	// 所以"逐条给结论、单条失败不连坐"这种语义，只能靠 SAVEPOINT 实现 ——
	// 它把"一条语句失败"限制在自己的范围内，外层事务继续可用。
	//
	// 契约：fn 返回 error 时内部会 rollback to savepoint 并把该 error 原样返回，
	// 外层事务**仍然可用**；只有在事务外调用才会返回错误。
	InSavepoint(ctx context.Context, fn func(ctx context.Context) error) error
}

// InventoryDelta 是四个量的增量（人工调整与入库用）。
type InventoryDelta struct {
	Sq int64
	Wq int64
	Oq int64
	Lq int64
}

// InventoryRepo 只提供单语句级别的原子操作。
//
// 每条方法内部最多一条 SQL（sqlc 生成的查询）；"先扣哪个、后扣哪个"的组合
// 一律不在这里做 —— 那是 biz 的事。这样锁序只需要在一个文件里读得出来。
type InventoryRepo interface {
	GetInventory(ctx context.Context, inventoryID int64) (Inventory, error)
	GetIDByBizKey(ctx context.Context, tenantID, skuID, warehouseID int64) (int64, error)
	// Create 单条插入；业务键已存在时返回现有行且 created=false（不是错误）。
	CreateInventory(ctx context.Context, in NewInventory) (Inventory, bool, error)
	// ListByIDs 批量读，第二个返回值是缺失的 id 列表。
	ListInventoryByIDs(ctx context.Context, ids []int64) ([]Inventory, []int64, error)
	LockInventoryForUpdate(ctx context.Context, inventoryID int64) (Inventory, error)
	// SetSq 把 sq 设成绝对值。"不能小于 lq"与版本 CAS 由 biz 在行锁内判断。
	SetSq(ctx context.Context, inventoryID, targetSq int64) (Inventory, error)
	// SetSqCAS 是"加货"专用：一条带版本条件的 UPDATE，不需要行锁、不碰 lq/wq/oq。
	// 版本对不上（别处改过了）返回 ErrStaleVersion。
	// 为什么能这么省：只增加 sq 时 lq <= sq 恒成立，在途明细也不用动，
	// 所以它和普通写一样轻 —— 前提是版本没变，即"没人同时在改这一行"。
	SetSqCAS(ctx context.Context, inventoryID, targetSq, expectedVersion int64) (Inventory, error)
	// SetSqClearLq 把 sq 设成绝对值、lq 归零。只给"编辑库存"用：调用方必须已经
	// 把该库存下所有未终态锁单收口（结清明细 + 摘掉未售额度），否则归零就是抹账。
	SetSqClearLq(ctx context.Context, inventoryID, targetSq int64) (Inventory, error)
	// DeductToWQ：sq -> wq，条件 sq-lq >= qty。0 行时返回 ErrInsufficientStock 或 ErrNotFound。
	// 返回扣减后的 (sq, lq)。
	DeductToWQ(ctx context.Context, inventoryID, quantity int64) (sq, lq int64, err error)
	ConfirmWQToOQ(ctx context.Context, inventoryID, quantity int64) error
	RollbackFromWQ(ctx context.Context, inventoryID, quantity int64) error
	RollbackFromOQ(ctx context.Context, inventoryID, quantity int64) error
	// LockCredit：lq += qty（条件同上），返回划拨后的 (sq, lq)。
	LockCredit(ctx context.Context, inventoryID, quantity int64) (sq, lq int64, err error)
	ReleaseCredit(ctx context.Context, inventoryID, quantity int64) error
	// Settle：sq -= delta, lq -= delta, wq += delta，返回剩余 lq。
	SettleInventory(ctx context.Context, inventoryID, delta int64) (int64, error)
	// Credit 读当前 lq。
	InventoryCredit(ctx context.Context, inventoryID int64) (int64, error)
	// InsertAdjustAudit 写一条审计（只增不改，对账发现差异时按这里追责）。
	InsertAdjustAudit(ctx context.Context, a AdjustAudit) error
}

// DeductionRepo 是单据与明细的原子操作。
type DeductionRepo interface {
	GetDeduction(ctx context.Context, requestNo string) (Deduction, bool, error)
	// Insert 裸插入：撞幂等键时返回 ErrDuplicateKey，由 biz 换连接做三态分类。
	InsertDeduction(ctx context.Context, d Deduction) error
	// InsertGated 把"状态栅栏 + 插入"合成一条；返回 false 表示 gate 拦住了或键已存在。
	InsertGated(ctx context.Context, d Deduction) (bool, error)
	SetDeductionRemaining(ctx context.Context, requestNo string, remaining int64) error
	LockDeductionForUpdate(ctx context.Context, requestNo string) (Deduction, error)
	SetDeductionConfirmed(ctx context.Context, requestNo string) error
	SetDeductionRolledBack(ctx context.Context, requestNo string) error
	InsertDetail(ctx context.Context, requestNo string, lockOrderID, inventoryID, quantity int64) error
	SumUnsettled(ctx context.Context, lockOrderID, afterDetailID int64) (delta, maxDetailID int64, err error)
	SumDetailsByLockOrder(ctx context.Context, lockOrderID int64) (int64, error)
	LockOrderStatusForShare(ctx context.Context, lockOrderID int64) (Status, error)

	// -- 批量落账：sqlc 解析不了多列 unnest，这三条是手写 SQL（见 docs/ADR-0002）。
	InsertDeductionBatch(ctx context.Context, cmds []BatchDeductCmd) (inserted []string, err error)
	InsertDetailBatch(ctx context.Context, cmds []BatchDeductCmd) error
	ReadDeductions(ctx context.Context, requestNos []string) ([]Deduction, error)
}

// LockOrderRepo 是划拨单的原子操作。
type LockOrderRepo interface {
	CreateLockOrder(ctx context.Context, requestNo string, inventoryID, quantity int64, bucketCount int32, bucketSize int64) (int64, error)
	GetLockOrder(ctx context.Context, lockOrderID int64) (LockOrder, bool, error)
	GetLockOrderByRequestNo(ctx context.Context, requestNo string) (LockOrder, bool, error)
	GetActiveLockOrder(ctx context.Context, inventoryID int64) (LockOrder, bool, error)
	// ListActiveLockOrders 取 afterID 之后的一批活跃锁单（按 id 升序）。
	// afterID 是结算循环的进程内游标，0 表示从表头开始 —— 没有它的话每轮
	// 取回的都是同一批，第 limit+1 个活跃锁单永远轮不到。
	ListActiveLockOrders(ctx context.Context, afterID int64, limit int32) ([]int64, error)
	ListActiveLockOrdersByInventory(ctx context.Context, inventoryID int64, limit int32) ([]int64, error)
	// ListOpenLockOrdersByInventory 取未终态（active + closed）的锁单：编辑库存要全部收口，
	// 只取 active 会漏掉"已关桶、等在途"的单子。
	ListOpenLockOrdersByInventory(ctx context.Context, inventoryID int64, limit int32) ([]int64, error)
	LockLockOrderForUpdate(ctx context.Context, lockOrderID int64) (LockOrder, error)
	// TryIntentLock 取"我这个实例要动这个锁单"的事务级意图锁（pg_try_advisory_xact_lock）。
	// 拿不到返回 false，调用方应当**立刻**放弃本轮（409 + retry_after），而不是排队去抢行锁：
	// 多副本下两个实例同时收同一张单，排队只会把两边的超时预算一起烧掉。
	TryIntentLock(ctx context.Context, lockOrderID int64) (bool, error)
	// AddLockQuantity 就地补充额度：lock_quantity 与 topped_up_quantity 同增 delta。
	// CAS 条件是 (status=1 and lock_quantity=expect)，ok=false 表示没改成（终态了，或别人先补了）。
	// 调用方必须**在同一事务内**紧接着 LockCredit，顺序不能反（见 sqlc/queries/lock_order.sql）。
	AddLockQuantity(ctx context.Context, lockOrderID, delta, expectLockQuantity int64) (lockQuantity, toppedUp int64, ok bool, err error)
	// LockForClosure 锁行 并 用数据库时间算出 ready（静默期是否已过）。
	LockLockOrderForClosure(ctx context.Context, lockOrderID, quietMillis int64) (LockOrder, error)
	// Close 1 -> 0；返回当前状态，第二个返回值表示"本来就是关的"（重放）。
	CloseLockOrder(ctx context.Context, lockOrderID int64, holdForHandoff bool) (LockOrder, bool, error)
	AdvanceWatermark(ctx context.Context, lockOrderID, delta, maxDetailID int64) error
	FinalizeReclaim(ctx context.Context, lockOrderID, released, settled int64) error
	FinalizeHandoff(ctx context.Context, lockOrderID, carried, settled int64) error
	ListReclaimable(ctx context.Context, limit int32) ([]int64, error)
	ListInventoryIDsWithOpenLockOrders(ctx context.Context, limit int32) ([]int64, error)
	SumOpenCredit(ctx context.Context, inventoryID int64) (int64, error)
}

// PlanRepo 是排期划拨的原子操作。
type PlanRepo interface {
	CreatePlan(ctx context.Context, inventoryID, quantity, bucketSize int64, intervalSeconds int32) (LockPlan, error)
	// ListPlans 按 plan_id 升序取一页：after=0 表示首页，返回条数 ≤ limit。
	// 用 plan_id 而不是 next_run_at 做游标：后者在认领时会立即前移（翻页期间行会动、
	// 且不唯一），拿它做 keyset 会跳行/重复。
	ListPlans(ctx context.Context, after int64, limit int32) ([]LockPlan, error)
	// ClaimDue 一条语句里"选到点的 + 立即前移 next_run_at"，多实例靠 skip locked 并行。
	ClaimDuePlans(ctx context.Context, limit int32) ([]DuePlan, error)
	MarkPlanRun(ctx context.Context, planID, lockOrderID int64, errText string) error
}

// BucketStore 是 Redis 分桶（热点准入）的抽象。
type BucketStore interface {
	// Admit 原子扣减（跨桶 all-or-nothing），返回码见 BucketCode*。
	Admit(ctx context.Context, req BucketRequest) (BucketResult, error)
	Init(ctx context.Context, lockOrderID int64, caps []int64, dbSellable int64) (int, error)
	Rebuild(ctx context.Context, lockOrderID int64, caps []int64, dbSellable int64) (int, error)
	// AddCredit 就地给现有桶加量（原子增量），返回补完后的桶余总量。
	// 与 Rebuild 的区别：它不覆盖写、不需要闸门，能和并发扣减叠加，所以可以放在请求路径上。
	// 桶键缺失时返回 ErrBucketLost（确定什么都没写），Redis 结局未知时返回 ErrBucketUnavailable
	// （可能已经写了，调用方不得重试）。
	AddCredit(ctx context.Context, lockOrderID int64, caps []int64, dbSellable int64) (int, error)
	Remaining(ctx context.Context, lockOrderID int64, bucketCount int32) (int64, error)
	// RemainingDetail 和 Remaining 同源，但多报一个"缺了几把键"。
	// 收口时必须区分"桶里确实是 0"和"键压根不在了"：前者一件都不能多还，
	// 后者（key_ttl 到期、这段时间没人卖过）可以按账面归还。结论完全相反。
	RemainingDetail(ctx context.Context, lockOrderID int64, bucketCount int32) (remaining int64, missing int, err error)
	// SetDBSellable 刷新"DB 可卖量"快照（sq-lq），用于把桶余折成对外全局剩余。
	SetDBSellable(ctx context.Context, lockOrderID int64, dbSellable int64) error
	// SetGate 关上这个锁单的闸门：新扣减立刻被拒（不扣额度、不落明细）。
	// 编辑库存/强制收口前必须关：否则 DB 侧要和源源不断的新插入抢行锁。
	// 建桶与重建会自动清掉闸门（那意味着"重新开放"）。
	SetGate(ctx context.Context, lockOrderID int64) error
	// OpenGate 重新开闸（收口失败时的回滚动作）。闸门不能长留：留着的效果是
	// 这个锁单永久 503，比"编辑失败"严重得多。
	OpenGate(ctx context.Context, lockOrderID int64) error
	Drop(ctx context.Context, lockOrderID int64) error

	// Inflight 读"已从桶里扣掉、还没落账"的笔数。键不存在（没有在途，或漂移已被 TTL
	// 清掉）时返回 0。收口方靠它判断"排空了没有"，替代按时间猜的静默期。
	Inflight(ctx context.Context, lockOrderID int64) (int64, error)
	// AckInflight 把 n 笔在途减掉：这批扣减已经落完账（或确定不会再落账）。
	// 必须等写入结束后才算，不能按"请求返回"计 —— 请求可能先走人，而它的批还会写。
	AckInflight(ctx context.Context, lockOrderID, n int64) error
}

// BucketRequest / BucketResult 是 Admit 的入参与回执。
type BucketRequest struct {
	LockOrderID int64
	BucketCount int32
	RequestNo   string
	Quantity    int64
}

// BucketResult.Remaining 是**桶余量**，DBSellable 是同期的 DB 可卖量（sq-lq）。
// 对外剩余 = Remaining + DBSellable，由 biz 拼装 —— 单看桶余会把库存报少。
type BucketResult struct {
	Code       int
	Remaining  int64
	DBSellable int64
}

// Lua 脚本的返回码约定（与 internal/data/bucket/deduct.lua 一一对应）。
const (
	BucketOK             = 0
	BucketReplayed       = 2
	BucketDBSnapshotLost = 3
	BucketGated          = 4
	BucketLost           = -1
	BucketInsufficient   = -2
)
