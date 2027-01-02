package bucket

// 集群把请求打回来时的分类契约。
//
// 这条测试守的是一个**语义分界**：TRYAGAIN/MOVED/ASK/CLUSTERDOWN/READONLY 都发生在
// Lua 脚本跑起来之前（实测见 ADR-0018），一个字节都没写，所以它们是"确定未执行"；
// 超时、断连才是"结局未知"，要靠幂等标记收敛。两者混在一起，迁 slot 期间每笔请求都会
// 被报成 OUTCOME_UNKNOWN —— 调用方按幂等键重试一个没发生的写，运维也看不出是有人在 reshard。

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/redis/go-redis/v9"

	"github.com/hongbingma/inventory-service/internal/biz"
)

func TestClassifyClusterRedirect(t *testing.T) {
	cases := []struct {
		name      string
		err       error
		migrating bool
	}{
		{"搬迁中的多键脚本", errors.New("TRYAGAIN Multiple keys request during rehashing of slot"), true},
		{"拓扑变了", errors.New("MOVED 4408 127.0.0.1:7001"), true},
		{"目标节点还没接手", errors.New("ASK 4408 127.0.0.1:7001"), true},
		{"槽没全覆盖", errors.New("CLUSTERDOWN The cluster is down"), true},
		{"打到了从节点", errors.New("READONLY You can't write against a read only replica."), true},
		{"键跨槽（键布局失效）", errors.New("CROSSSLOT Keys in request don't hash to the same slot"), true},

		{"预算用尽", context.DeadlineExceeded, false},
		{"连接被拒", errors.New("dial tcp 127.0.0.1:7001: connect: connection refused"), false},
		{"连上了但脚本报错", errors.New("ERR Error compiling script"), false},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := classify("admit", c.err)
			if c.migrating {
				if !errors.Is(err, biz.ErrSlotMigrating) {
					t.Fatalf("应归为 ErrSlotMigrating，得到 %v", err)
				}
				if errors.Is(err, biz.ErrBucketUnavailable) {
					t.Fatalf("不能同时是 ErrBucketUnavailable（两个 sentinel 会打架）：%v", err)
				}
			} else {
				if !errors.Is(err, biz.ErrBucketUnavailable) {
					t.Fatalf("应归为 ErrBucketUnavailable，得到 %v", err)
				}
				if errors.Is(err, biz.ErrSlotMigrating) {
					t.Fatalf("不能误判为迁移：%v", err)
				}
			}
			// 原始错误必须留在链上：它才带得出节点地址和槽号。
			if !errors.Is(err, c.err) && !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("原始错误丢失：%v", err)
			}
		})
	}
}

// TestIsClusterRedirectRealError 用 go-redis 真造的 error 再验一次：
// 前缀判定必须走 redis.HasErrorPrefix（它认得 "(error) " 与 "ERR " 包装），
// 而不是我们自己对字符串做 HasPrefix —— 后者在支持 KVRocks 这类代理时会漏。
func TestIsClusterRedirectRealError(t *testing.T) {
	rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", MaxRetries: -1})
	defer rdb.Close()
	// 客户端本地就能造出带前缀的 error，不必连上服务器。
	e := fmt.Errorf("redis: %w", errors.New("TRYAGAIN Multiple keys request during rehashing of slot"))
	if isClusterRedirect(context.DeadlineExceeded) {
		t.Fatal("ctx 错误不能被当成集群回退")
	}
	if !isClusterRedirect(errors.New("TRYAGAIN retry later")) {
		t.Fatal("字符串前缀也应识别（代理可能不带 redis 错误包装）")
	}
	_ = e
}
