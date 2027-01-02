package biz

import (
	"errors"
	"time"
)

// 哨兵错误：策略（重试/降级/放弃）在 biz 决定，语义到传输码的映射在 service 完成。
var (
	ErrInsufficientStock = errors.New("insufficient stock")
	// ErrSoldOut 是"全局售完"（桶余和 DB 可卖都为 0）：和"这单要太多"区分开，
	// 前者重试无意义，后者换小单可能成功。
	ErrSoldOut           = errors.New("sold out")
	ErrBucketClosed      = errors.New("bucket closed, please retry with same request-no")
	ErrLockNotReady      = errors.New("lock order not ready for closure yet")
	ErrDuplicateConflict = errors.New("duplicate request-no with different payload")
	ErrUnknownOutcome    = errors.New("outcome unknown, please retry with same request-no")
	ErrNotFound          = errors.New("inventory not found")
	ErrInvalidArgument   = errors.New("invalid argument")
	ErrInvalidState      = errors.New("invalid state transition")
	// ErrBusy：行锁被别人按住，本轮拿不到。可重试，但**不是**"结局未知"。
	ErrBusy = errors.New("inventory row is locked, retry later")
	// ErrStaleVersion：编辑库存时带的版本号已经不是当前版本。
	// 与 ErrBusy 的区别：Busy 是"等会儿再来"，StaleVersion 是"你看到的数据过期了，
	// 得先重新读一次再决定改什么" —— 盲目重试会把别人的修改覆盖掉。
	ErrStaleVersion = errors.New("stale version, re-read before adjusting")

	// 以下是 data 层专用（不直接暴露给传输层），只在 biz↔data 之间流转。
	ErrRetryable     = errors.New("retryable storage error")
	ErrDuplicateKey  = errors.New("duplicate key")
	ErrCommitUnknown = errors.New("commit outcome unknown")
	ErrInvariant     = errors.New("accounting invariant violated")
)

// FieldError 是"哪个字段不合法"的带字段错误。
// 它 Is(ErrInvalidArgument)，所以错误映射表一行都不用改，只是 message 里带上字段名。
type FieldError struct {
	Field string
	Why   string
}

func (e *FieldError) Error() string { return e.Field + ": " + e.Why }

func (e *FieldError) Is(target error) bool { return target == ErrInvalidArgument }

// NotReadyError 表示"状态没错，只是还不到时候"，并带上"还差多久"。
//
// 和裸哨兵的区别就在这个时长：调用方要把退避秒数写进重试策略，
// 而 message 里塞一句"稍后重试"机器读不出来。
type NotReadyError struct{ RetryAfter time.Duration }

func (e *NotReadyError) Error() string {
	return "lock order not ready, retry after " + e.RetryAfter.Round(time.Millisecond).String()
}

// Is 让 errors.Is(err, ErrLockNotReady) 仍然成立：老的判定路径不用改。
func (e *NotReadyError) Is(target error) bool { return target == ErrLockNotReady }

// Invalid 构造一个字段错误。
//
// 适用边界（ADR-0010）：只用于 proto 注解表达不了的两类规则 ——
//   - 要读库才知道的：如 target_sq 不能低于已划拨未结算的 lq；
//   - 跨字段/跨单据一致性：如 order_no 与扣减单据不一致、Handoff 的 id 与 request-no 成对。
//
// 不要用它重做形状校验（必填、范围、长度）。那些规则在 proto 注解里，由 validate 中间件
// 在 handler 之前拒绝，reason 是 VALIDATOR 并带 metadata.hint。两处都写会让同一个字段
// 非法出现两种 reason，而 VALIDATOR 的存在意义正是"能统计出调用方违约的比例"。
func Invalid(field, why string) error { return &FieldError{Field: field, Why: why} }

// 分桶（Redis）专用哨兵：只在 data↔biz 之间流转。
var (
	// ErrBucketLost：桶 key 丢了（被驱逐 / Redis 丢数据 / 未初始化）。
	ErrBucketLost = errors.New("bucket lost")
	// ErrBucketUnavailable：Redis 超时或断连，结局未知。
	ErrBucketUnavailable = errors.New("bucket store unavailable")
	// ErrSlotMigrating：集群正在搬迁这个 slot（TRYAGAIN/MOVED/ASK/CLUSTERDOWN/READONLY），
	// 请求在脚本执行之前就被挡回来了 —— **确定一个字节都没写**。
	//
	// 它必须和 ErrBucketUnavailable 分开：前者只需要"重发"，后者要靠幂等标记收敛；
	// 而对外报"结局未知"还会让运维把一次 reshard 当成随机故障去查（ADR-0018）。
	ErrSlotMigrating = errors.New("slot migrating")
)
