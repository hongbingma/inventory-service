package service

import (
	"strings"
	"time"
	"unicode/utf8"

	"github.com/hongbingma/inventory-service/internal/biz"
)

// 参数校验集中在这里，不在 handler 里各写各的。
//
// 三条纪律：
//  1. 所有 id/数量/金额都在边界上收口（>0、<= 上限），不指望下游 SQL 报错；
//  2. 字符串一律限长（含 UTF-8 字符数），避免有人用 1MB 的 reason 把审计表打爆；
//  3. 批量接口有 batch 上限 —— 没有上限的批量接口等于一个"DDoS 自己"的入口。
const (
	maxOrderNoLen    = 64
	maxOperatorLen   = 64
	maxReasonLen     = 200
	maxBatchSize     = 200
	maxBatchGetIDs   = 200
	maxBatchGetCount = 200
	// 调整库存时的目标值上限：再大就不是"修账"而是"改业务"了，必须走人工流程。
	maxInventorySq = 1_000_000_000
	// 编辑库存（收口预锁 + 结明确细）的重操作预算。
	editBudget = 15 * time.Second
	// 版本号只用来做 CAS，超过这个值一定是传错了。
	maxVersion = 1 << 40
)

func requireID(v int64, field string) error {
	if v <= 0 {
		return biz.Invalid(field, "必须为正整数")
	}
	return nil
}

func requirePositive(v int64, field string) error {
	if v <= 0 {
		return biz.Invalid(field, "必须大于 0")
	}
	return nil
}

func requireNonNegative(v int64, field string) error {
	if v < 0 {
		return biz.Invalid(field, "不能为负数")
	}
	return nil
}

func requireText(s, field string, max int) error {
	t := strings.TrimSpace(s)
	if t == "" {
		return biz.Invalid(field, "不能为空")
	}
	if utf8.RuneCountInString(t) > max {
		return biz.Invalid(field, "超长（上限按字符数计）")
	}
	return nil
}

func optionalText(s, field string, max int) error {
	if s == "" {
		return nil
	}
	if utf8.RuneCountInString(s) > max {
		return biz.Invalid(field, "超长（上限按字符数计）")
	}
	return nil
}

func requireBatch(n, max int, field string) error {
	if n <= 0 {
		return biz.Invalid(field, "批量请求不能为空")
	}
	if n > max {
		return biz.Invalid(field, "批量条目过多")
	}
	return nil
}

func requireRange(v, lo, hi int64, field string) error {
	if v < lo || v > hi {
		return biz.Invalid(field, "超出允许范围")
	}
	return nil
}
