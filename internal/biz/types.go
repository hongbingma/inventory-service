// Package biz 是业务层：领域类型、仓储接口与用例编排。
//
// 与 v1（internal/usecase + internal/store 事务脚本）最大的区别：
// 事务里"先做哪一步、再做哪一步"的脚本从 data 搬到了这里，data 只提供
// 单条语句级别的原子操作（每条都是一个 sqlc 生成的查询）。
package biz

import "time"

// Path 是一次扣减实际走的链路，落库为 smallint（1 分桶 / 2 DB），不要重排数值。
type Path int16

const (
	PathRedisBucket Path = 1
	PathDB          Path = 2
)

// State 是单据状态机（inventory_deduction.state），落库，不要重排。
type State int16

const (
	StateDeducted   State = 1
	StateConfirmed  State = 2
	StateRolledBack State = 3
)

// Status 是锁单状态（lock_order.status），落库，不要重排。
type Status int16

const (
	StatusClosed    Status = 0 // 已关桶：不再接新请求，但仍允许在途落账
	StatusActive    Status = 1 // 生效中
	StatusReclaimed Status = 2 // 终态：已回收或已交接
)

// Inventory 的四个数量字段：
//
//	sq 可售（含已划拨给分桶的部分） wq 预扣（下单后从 sq 转入）
//	oq 占用（支付确认后从 wq 转入） lq 预锁（划拨给 Redis 分桶的信用额度，不代表已售）
//
// 不变量：sq >= lq >= 0；DB 路径真正能卖的是 sq - lq。
type Inventory struct {
	ID      int64
	Sq      int64
	Wq      int64
	Oq      int64
	Lq      int64
	Version int64
}

// Sellable 是 DB 路径可售量（未划拨给分桶的那部分）。**只用于内部**：
// 商户看到的"剩余可售"是 Available。
func (i Inventory) Sellable() int64 { return i.Sq - i.Lq }

// Available 是对外唯一的"剩余可售"：sq 本身。
//
// 为什么不用 sq-wq：SettleInventory 入库时已经做过 sq -= x，wq 同步 += x，
// 也就是说 wq 是"已经从 sq 里扣掉的已入账量"，再减一次就是重复扣。
// 守恒式 sq + wq + oq = T 也说明这一点。
func (i Inventory) Available() int64 { return i.Sq }

// NewInventory 是建库存行的入参。wq 固定从 0 起 —— 建库存不该带"已扣未确认"。
type NewInventory struct {
	TenantID    int64
	SKUID       int64
	WarehouseID int64
	Sq          int64
}

// Deduction 是一张扣减单据。
type Deduction struct {
	RequestNo      string
	InventoryID    int64
	OrderNo        string
	Quantity       int64
	State          State
	Path           Path
	LockOrderID    int64
	RemainingAfter int64
	CreatedAt      time.Time
}

// LockOrder 是一张额度划拨单。
type LockOrder struct {
	ID               int64
	InventoryID      int64
	RequestNo        string
	LockQuantity     int64
	BucketCount      int32
	BucketSize       int64
	Status           Status
	SettledQuantity  int64
	SettledDetailID  int64
	ReleasedQuantity int64
	CarriedQuantity  int64
	// ToppedUpQuantity 是"累计就地补充的额度"（见 docs/adr/0014）。
	// 它让 BaseQuantity 在补量之后仍然等于建桶时的量 —— 补量按基准的比例算，不按当前总量算，
	// 否则每补一次分母就变大一次，越补越多。
	ToppedUpQuantity int64
	HoldForHandoff   bool
	// Ready 表示"已关桶且静默期已过"，由数据库时间算出来（不用 Go 时间，避免时钟偏差）。
	Ready bool
	// ReadyIn 是距静默期结束还剩多久（已就绪或还没关单时为 0）。
	// 它存在的唯一理由：把"稍后重试"变成"退避 3 秒再重试"——后者调用方能自己写进重试策略。
	ReadyIn time.Duration
	// ConsumedQuantity 是该锁单全部明细之和（重建桶时的事实依据，不落库）。
	ConsumedQuantity int64
}

// OpenCredit 是"尚未售出的划拨额度"。
func (l LockOrder) OpenCredit() int64 { return l.LockQuantity - l.SettledQuantity }

// BaseQuantity 是建桶时划拨的基准量：补量之后 lock_quantity 会长，但它不变。
//
// 补量额度按它算（base × (1-threshold_ratio)），而不是按当前 lock_quantity 算 ——
// 后者的分母随每次补量增长，同样的阈值会越补越勤，最后变成"一直在搬额度"。
func (l LockOrder) BaseQuantity() int64 { return l.LockQuantity - l.ToppedUpQuantity }

// LockPlan 是一条排期划拨计划。
type LockPlan struct {
	PlanID          int64
	InventoryID     int64
	LockQuantity    int64
	BucketSize      int64
	IntervalSeconds int32
	Enabled         bool
	NextRunAt       time.Time
	LastRunAt       time.Time
	LastLockOrderID int64
	LastError       string
}

// DuePlan 是被本轮认领到的计划，带"计划时刻"（用于派生幂等键）。
type DuePlan struct {
	LockPlan
	ScheduledAt time.Time
}

// PlanRequestNo 是排期派生的幂等键：同一张计划、同一计划时刻只会划拨一次。
func PlanRequestNo(planID int64, scheduledAt time.Time) string {
	return "plan-" + itoa(planID) + "-" + scheduledAt.UTC().Format("20060102150405.000000000")
}

func itoa(v int64) string {
	if v == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	neg := v < 0
	if neg {
		v = -v
	}
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}

// BatchDeductCmd 是批量落账的一条（Redis 已经扣过额度，这里只记账）。
type BatchDeductCmd struct {
	RequestNo      string
	InventoryID    int64
	OrderNo        string
	Quantity       int64
	LockOrderID    int64
	RemainingAfter int64
}

// BatchDeductOutcome 是批量落账里某一条的结论。
type BatchDeductOutcome struct {
	RequestNo string
	Quantity  int64
	Remaining int64
	Path      Path
	State     State
	Replayed  bool
	Err       error
}

// BatchAddOutcome 是批量建库存里某一条的结论。
type BatchAddOutcome struct {
	InventoryID int64
	Created     bool
	Err         error
}

// AdjustCmd 是人工调整的入参：把 sq **设成** TargetSq（绝对值），不是加一个增量。
//
// 只允许改 sq：wq/oq/lq 是记账量，改它们等于伪造"已扣未确认"与"已预锁"，
// 会直接破坏 sq+wq+oq=T。要修正记账量走 Reconcile / Recycle。
type AdjustCmd struct {
	InventoryID     int64
	Operator        string
	Reason          string
	TargetSq        int64
	ExpectedVersion int64 // 0 = 不做 CAS（人工应急）
}

// AdjustResult 是调整前后的快照（审计与回执共用）。
type AdjustResult struct {
	InventoryID   int64
	Before, After Inventory
}

// AdjustAudit 是一次调整要落审计的内容。Delta 由服务端算，取调用方传的值没有意义。
type AdjustAudit struct {
	InventoryID int64
	Operator    string
	Reason      string
	Delta       InventoryDelta
	Before      Inventory
	After       Inventory
}

// SettleResult 是一次结算的结论。
type SettleResult struct {
	LockOrderID int64
	Settled     int64
	Delta       int64
	RemainingLq int64
}

// CloseResult / ReclaimResult / HandoffResult 是运营动作的回执。
type CloseResult struct {
	LockOrderID     int64
	Status          Status
	LockQuantity    int64
	SettledQuantity int64
	HoldForHandoff  bool
	Replayed        bool
}

type ReclaimResult struct {
	LockOrderID int64
	Settled     int64
	Released    int64
	RemainingLq int64
	Replayed    bool
}

type HandoffResult struct {
	FromLockOrderID int64
	ToLockOrderID   int64
	Carried         int64
	BucketCount     int32
	BucketSize      int64
	Replayed        bool
}

// Finding / ReconcileReport 是对账输出。
type Finding struct {
	Code     string
	Detail   string
	Expected int64
	Actual   int64
}

type ReconcileReport struct {
	Scope  string
	ID     int64
	OK     bool
	Status int16
	// Inv 是该库存的记账快照（只在 Scope=="inventory" 时有值）。
	// 它是**运维面**的东西：商户接口只给 Available，对账要看得见四个量。
	Inv              Inventory
	LockQuantity     int64
	SettledQuantity  int64
	DetailQuantity   int64
	ReleasedQuantity int64
	CarriedQuantity  int64
	// ToppedUpQuantity 是这张锁单累计就地补充的额度（运维面：判断补量是否在正常工作）。
	ToppedUpQuantity int64
	BucketRemaining  int64
	Expected         int64
	Actual           int64
	Findings         []Finding
	CheckedAt        time.Time
}
