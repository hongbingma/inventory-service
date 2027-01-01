package service

import "time"

// 请求"形状"（id/数量/上限/字符串长度/批量条数）已经全部搬到 proto 注解里，
// 由 internal/pkg/validate 的中间件在 handler 之前挡掉 —— 这里的规则表已经删掉，
// 不要再往这个文件里加 requireX 之类的东西：
//
//	VALIDATOR(400)        形状不对、不读库           -> proto 的 (buf.validate.field)
//	INVALID_ARGUMENT(400) 读到业务状态/容量后才发现不允许 -> biz.Invalid（handler/usecase）
//
// 留在 Go 里的只有这两类常量：业务语义的时间预算、以及"容量判断"的阈值
// （例如 maxBucketsPerLock —— 参数合法但会把 Redis 打死，属于容量而非形状）。
const (
	// 编辑库存（收口预锁 + 结明确细）的重操作预算。
	editBudget = 15 * time.Second
)
