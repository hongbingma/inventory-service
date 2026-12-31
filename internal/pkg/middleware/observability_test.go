package middleware

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/go-kratos/kratos/v3/errors"
	"github.com/go-kratos/kratos/v3/middleware"
)

func newBufLogger() (*slog.Logger, *bytes.Buffer) {
	var buf bytes.Buffer
	return slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})), &buf
}

// TestAccessLogSurvivesPanic 是这条中间件存在的意义所在：
// handler 崩了，recovery 会给调用方一个 500，指标里也有这次请求 —— 如果日志里
// 一行都没有，出事时只剩"指标有个 500"这种无从下手的证据。
// 顺序执行版本的中间件在这里会失败（buf 为空串）。
func TestAccessLogSurvivesPanic(t *testing.T) {
	logger, buf := newBufLogger()
	h := AccessLog(logger, time.Second, true)(func(context.Context, any) (any, error) {
		panic("boom")
	})

	func() {
		defer func() {
			if p := recover(); p == nil {
				t.Fatal("accesslog 必须把 panic 继续上抛给 recovery，而不是自己吞掉")
			}
		}()
		_, _ = h(context.Background(), &struct{ A int }{A: 1})
	}()

	out := buf.String()
	if out == "" {
		t.Fatal("panic 时没有任何日志：defer 记录没生效")
	}
	var rec map[string]any
	if err := json.Unmarshal([]byte(strings.TrimSpace(strings.Split(out, "\n")[0])), &rec); err != nil {
		t.Fatalf("日志不是合法 JSON: %v (%s)", err, out)
	}
	if rec["msg"] != "handler panicked" {
		t.Fatalf("msg = %v，期望 handler panicked", rec["msg"])
	}
	if rec["level"] != "ERROR" {
		t.Fatalf("level = %v，panic 必须是 ERROR", rec["level"])
	}
	if rec["code"] != float64(500) || rec["reason"] != "PANIC" {
		t.Fatalf("code/reason = %v/%v，期望 500/PANIC", rec["code"], rec["reason"])
	}
	if !strings.Contains(out, "boom") {
		t.Fatalf("日志里没有 panic 值，排查时等于没说：%s", out)
	}
	// 参数快照也要在：panic 往往就是某个参数触发的。
	if !strings.Contains(out, `"req"`) {
		t.Fatalf("panic 日志里没有请求参数快照：%s", out)
	}
}

// TestAccessLogSkipsFastSuccess 保证"成功且不慢的请求一条日志都不打"这条口径没被 defer 改写破坏。
func TestAccessLogSkipsFastSuccess(t *testing.T) {
	logger, buf := newBufLogger()
	h := AccessLog(logger, time.Second, true)(func(context.Context, any) (any, error) {
		return "ok", nil
	})
	if _, err := h(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	if buf.Len() != 0 {
		t.Fatalf("成功且不慢却打了日志：%s", buf.String())
	}
}

// TestAccessLogSlowRequest 慢请求要打 WARN，且带上耗时。
func TestAccessLogSlowRequest(t *testing.T) {
	logger, buf := newBufLogger()
	h := AccessLog(logger, time.Nanosecond, true)(func(context.Context, any) (any, error) {
		time.Sleep(time.Millisecond)
		return "ok", nil
	})
	if _, err := h(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	if !strings.Contains(out, "slow request") || !strings.Contains(out, "latency_ms") {
		t.Fatalf("慢请求没打出预期日志：%s", out)
	}
}

// TestAccessLogErrorLevels 4xx 走 WARN、5xx 走 ERROR：4xx 是业务正常分支，
// 全打成 ERROR 会让告警天天响（限流、库存不足都属于这一类）。
func TestAccessLogErrorLevels(t *testing.T) {
	cases := []struct {
		err   error
		level string
	}{
		{errors.New(429, "RATE_LIMITED", "too many"), "WARN"},
		{errors.New(500, "INTERNAL", "boom"), "ERROR"},
	}
	for _, c := range cases {
		logger, buf := newBufLogger()
		err := c.err
		h := AccessLog(logger, time.Second, true)(func(context.Context, any) (any, error) { return nil, err })
		if _, got := h(context.Background(), nil); got == nil {
			t.Fatal("错误必须原样返回")
		}
		if !strings.Contains(buf.String(), `"level":"`+c.level+`"`) {
			t.Fatalf("%v 的日志级别不是 %s：%s", c.err, c.level, buf.String())
		}
	}
}

var _ middleware.Middleware = AccessLog(slog.Default(), time.Second, true)
