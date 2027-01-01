package biz

import "testing"

// TestBaseQuantitySurvivesTopUp 钉住一条关键性质：补量之后 base 不变。
//
// 补量的额度按 base × (1 - threshold_ratio) 算。如果误用 lock_quantity 当分母，
// 分母会随每次补量增长，同样的阈值会越补越勤 —— 最后表现成"一直在搬额度"，
// 而不是"补一次撑一阵"。
func TestBaseQuantitySurvivesTopUp(t *testing.T) {
	lo := LockOrder{LockQuantity: 1000}
	if got := lo.BaseQuantity(); got != 1000 {
		t.Fatalf("建桶时 base 应为 1000，得到 %d", got)
	}
	// 补了 400 之后：lock_quantity 长到 1400，topped_up 记 400，base 仍然是 1000。
	lo.LockQuantity, lo.ToppedUpQuantity = 1400, 400
	if got := lo.BaseQuantity(); got != 1000 {
		t.Fatalf("补量后 base 必须不变，得到 %d", got)
	}
}

// TestTopupPlan 覆盖三条规则和三条边界。
func TestTopupPlan(t *testing.T) {
	u := &Usecase{topupRatio: 0.5, topupMin: 100, topupMax: 300}
	lo := LockOrder{LockQuantity: 1000} // base = 1000

	cases := []struct {
		name     string
		sellable int64
		trigger  TopUpTrigger
		want     int64
	}{
		{"按基准量补一半，但被 max 截断", 800, TopUpAuto, 300},
		{"被 DB 侧可卖截断", 200, TopUpAuto, 200},
		{"正好等于 max", 300, TopUpAuto, 300},
		{"DB 侧只剩一点：全部搬（尾部收口）", 50, TopUpAuto, 50},
		{"边界：正好等于 min_lock_quantity 也全搬", 100, TopUpAuto, 100},
		{"一上来就比 min 大，走比例", 101, TopUpAuto, 101},
		{"没得补", 0, TopUpAuto, 0},
		{"大单兜底：全部搬，不受 max 截断", 120, TopUpBigOrder, 120},
		{"大单兜底：量再大也全搬", 900, TopUpBigOrder, 900},
	}
	for _, c := range cases {
		if got := u.topupPlan(lo, c.sellable, c.trigger); got != c.want {
			t.Errorf("%s: plan 期望 %d，得到 %d", c.name, c.want, got)
		}
	}
}

// TestTopupPlanDegenerate 覆盖会让"比例"退化成 0 的量级，以及基准为 0（历史数据）的情况。
func TestTopupPlanDegenerate(t *testing.T) {
	u := &Usecase{topupRatio: 0.5, topupMin: 0, topupMax: 0}

	// base=1 时 0.5 向下取整是 0 —— 必须兜到 1，否则小锁单永远补不动。
	if got := u.topupPlan(LockOrder{LockQuantity: 1}, 10, TopUpAuto); got != 1 {
		t.Fatalf("base=1 时应至少补 1 件，得到 %d", got)
	}
	// base=0 只可能出现在脏数据上：退化成"能搬多少搬多少"，不要返回 0 卡死。
	if got := u.topupPlan(LockOrder{LockQuantity: 0}, 7, TopUpAuto); got != 7 {
		t.Fatalf("base=0 时应退化为全搬，得到 %d", got)
	}
}

// TestReachedThreshold 用水位判定，分母同样是 base。
func TestReachedThreshold(t *testing.T) {
	u := &Usecase{topupRatio: 0.5}
	lo := LockOrder{LockQuantity: 1000, ToppedUpQuantity: 600} // base 仍是 400

	if !u.reachedThreshold(lo, 200) {
		t.Error("桶余 200 = base×0.5，应触发")
	}
	if u.reachedThreshold(lo, 201) {
		t.Error("桶余 201 > base×0.5，不该触发")
	}
	if !u.reachedThreshold(LockOrder{LockQuantity: 0}, 0) {
		t.Error("base 为 0 时应直接判为需要补")
	}
}

// TestInflightSet 保证同一锁单不会有第二个补量并发进来（goroutine 风暴的唯一防线）。
func TestInflightSet(t *testing.T) {
	s := newInflightSet()
	if !s.tryEnter(7) {
		t.Fatal("第一次进入应该成功")
	}
	if s.tryEnter(7) {
		t.Fatal("同一锁单第二次进入必须失败")
	}
	if !s.tryEnter(8) {
		t.Fatal("不同锁单互不影响")
	}
	s.leave(7)
	if !s.tryEnter(7) {
		t.Fatal("退出后应该能重新进入")
	}
}
