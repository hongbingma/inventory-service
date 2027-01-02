package biz

import (
	"context"
	"testing"
)

// fakePlanRepo 只实现分页要用到的那一条：按 after 游标取一页。
// 其它三个方法（创建/认领/回写）与本用例无关，返回零值即可 ——
// 不伪造整个 PlanRepo 的行为，只钉住 ListPlans 的契约。
type fakePlanRepo struct {
	ids      []int64 // 库里的 plan_id，升序
	gotAfter []int64 // 每次被调用的 after，用来断言"翻页确实靠游标前进"
	gotLimit []int32
}

func (f *fakePlanRepo) ListPlans(_ context.Context, after int64, limit int32) ([]LockPlan, error) {
	f.gotAfter = append(f.gotAfter, after)
	f.gotLimit = append(f.gotLimit, limit)
	out := make([]LockPlan, 0, limit)
	for _, id := range f.ids {
		if id <= after {
			continue
		}
		out = append(out, LockPlan{PlanID: id})
		if int32(len(out)) == limit {
			break
		}
	}
	return out, nil
}

func (f *fakePlanRepo) CreatePlan(context.Context, int64, int64, int64, int32) (LockPlan, error) {
	return LockPlan{}, nil
}
func (f *fakePlanRepo) ClaimDuePlans(context.Context, int32) ([]DuePlan, error) { return nil, nil }
func (f *fakePlanRepo) MarkPlanRun(context.Context, int64, int64, string) error { return nil }

// TestListPlansPageCursor 钉住分页的三条性质：
//  1. 页大小不够时给 nextPlanID，够时给 0（"多取一条探测"不能把多余那条吐出去）
//  2. 下一页从上一页最后一条之后继续（游标就是 plan_id，不是 offset）
//  3. 翻到底之后再来一次是空页 + 0，不报错
func TestListPlansPageCursor(t *testing.T) {
	repo := &fakePlanRepo{ids: []int64{1, 2, 3}}
	u := &Usecase{plans: repo}
	ctx := context.Background()

	first, next, err := u.ListPlans(ctx, 0, 2)
	if err != nil {
		t.Fatalf("首页出错：%v", err)
	}
	if len(first) != 2 || first[0].PlanID != 1 || first[1].PlanID != 2 {
		t.Fatalf("首页应该是 [1 2]，得到 %v", ids(first))
	}
	if next != 2 {
		t.Fatalf("首页有下一页，next 应为 2，得到 %d", next)
	}
	// 探测用的多取一条：向仓储要的是 pageSize+1，但吐给调用方的只有 pageSize 条。
	if repo.gotLimit[0] != 3 {
		t.Fatalf("应多取一条探测，实际 limit=%d", repo.gotLimit[0])
	}

	second, next2, err := u.ListPlans(ctx, next, 2)
	if err != nil {
		t.Fatalf("第二页出错：%v", err)
	}
	if len(second) != 1 || second[0].PlanID != 3 {
		t.Fatalf("第二页应该是 [3]，得到 %v", ids(second))
	}
	if next2 != 0 {
		t.Fatalf("到底了 next 应为 0，得到 %d", next2)
	}

	third, next3, err := u.ListPlans(ctx, 3, 2)
	if err != nil {
		t.Fatalf("越界页不该报错：%v", err)
	}
	if len(third) != 0 || next3 != 0 {
		t.Fatalf("空页应为 [] 且 next=0，得到 %v/%d", ids(third), next3)
	}
}

// TestListPlansDefaultPageSize 钉住 page_size=0 → 默认 100：
// 有 101 条时首页给 100 条 + next=100（若默认值写错成别的数，这里立刻炸）。
func TestListPlansDefaultPageSize(t *testing.T) {
	ids := make([]int64, 0, 101)
	for i := int64(1); i <= 101; i++ {
		ids = append(ids, i)
	}
	repo := &fakePlanRepo{ids: ids}
	u := &Usecase{plans: repo}

	got, next, err := u.ListPlans(context.Background(), 0, 0)
	if err != nil {
		t.Fatalf("出错：%v", err)
	}
	if len(got) != 100 {
		t.Fatalf("默认页大小应为 100，得到 %d", len(got))
	}
	if next != 100 {
		t.Fatalf("next 应为 100，得到 %d", next)
	}
}

func ids(ps []LockPlan) []int64 {
	out := make([]int64, 0, len(ps))
	for _, p := range ps {
		out = append(out, p.PlanID)
	}
	return out
}
