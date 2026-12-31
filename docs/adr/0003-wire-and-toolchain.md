# ADR-0003 装配方式与工具链

状态：已采纳（2026-12 修订：从 wire 改为显式装配）

## 决定

- 依赖装配手写，唯一入口是
  `internal/app.New(*conf.Server, *conf.Data, *conf.App, *conf.Observability, *slog.Logger, *observability.Provider, version string)` ——
  配置、日志、可观测性、版本号全部显式传入，没有隐式全局，也没有"从容器里要"这一步。
- 工程内不引入任何 DI 容器或代码生成器（wire / fx / dig / do 都不用）。
- 构建/测试固定带 `-tags http2legacy`。
- 配置用 `conf.proto` + `configs/config.yaml`，容器另给 `config.docker.yaml`。

## 为什么放弃 wire

两条独立原因叠加：

1. **上游已归档**：google/wire 于 2025-08-07 归档、仓库只读，README 明写
   "This project is no longer maintained"。它从 v0.3.0 起就自称 beta / feature complete，
   归档后连 bug 修复也没有了。
2. **实际不可用**：Go 1.27 下执行 `wire ./cmd/inventory-service` 必定 panic
   （`go/types.(*StdSizes).Sizeof`，wire 给 `types.Config` 传了 nil `Sizes`）。
   于是生成物只能手工维护，Wire 退化成"一份需要人肉同步的注释"。

对比之下，手写装配的代价几乎为零：依赖顺序 8 步、清理顺序逆序，
全部是 60 行可读源码（`internal/app/app.go`）。kratos v3 自身也 zero-depend on
google/wire，官方并不要求它。

## 替代 wire.Bind 的机制

wire 的 `wire.Bind` 表达"*Data 能当 biz.InventoryRepo 用"，现在改为编译期断言：

```go
var (
    _ biz.Transaction   = (*Data)(nil)
    _ biz.InventoryRepo = (*Data)(nil)
    _ biz.DeductionRepo = (*Data)(nil)
    _ biz.LockOrderRepo = (*Data)(nil)
    _ biz.PlanRepo      = (*Data)(nil)
)
```

语义完全等价：少实现一个方法就 `go build` 失败。区别只是报错从"跑 wire 时"提前到
"编译时"，这正是想要的方向。

## 妥协：http2legacy tag

Go 1.27 下 `golang.org/x/net@v0.54.0/http2` 的实现文件带
`//go:build !(go1.27 && !http2legacy)`，默认被排除，导致 grpc 引用
`http2.TrailerPrefix` 失败。降级 x/net 会连带把 kratos 移除、grpc 掉到 dev 版本，
代价更大。所以统一加 tag，并在 Makefile / Dockerfile / 测试命令三处固定。

## 配置注入的边界

kratos 的 `env.NewSource("INVENTORY_")` 产出的是**平铺 key**，只能覆盖顶层字段；
`data.database.source` 这类嵌套字段覆盖不进去。因此容器里换整份
`config.docker.yaml`，而不是堆一串环境变量。

另一个坑：file source 走 protojson，Duration 只认"秒 + 小数"（`0.003s`），
写 `3ms` 会启动即 panic。
