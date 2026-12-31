GO ?= go
# Go 1.27 x grpc 的既定冲突：x/net 的 http2 实现被 build tag 排除，
# 缺了它 http2.TrailerPrefix 就不存在 —— 所有 build/test 必须带这个 tag。
TAGS ?= http2legacy
BIN := bin/inventory-service
PKG := ./...
# 版本号只在编译期决定：tag 一发，二进制里的 kratos.Version / build_info / 链路 resource
# 自动跟着变，不需要改代码（改代码意味着发版还得多一个 commit，且容易忘）。
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS := -X main.version=$(VERSION)

.PHONY: help build run run-bench test test-integration test-http load load-http load-csv soak sqlc proto errors errors-check openapi-check check fmt vet tidy migrate up down reset ps logs clean zip

help:
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | sed 's/:.*##/\t/' | column -t -s "$$(printf '\t')"

build: ## 编译二进制（带 http2legacy，版本号由 ldflags 注入）
	$(GO) build -tags $(TAGS) -ldflags '$(LDFLAGS)' -o $(BIN) ./cmd/inventory-service

run: ## 本地起服务（读 configs/config.yaml）
	$(GO) run -tags $(TAGS) -ldflags '$(LDFLAGS)' ./cmd/inventory-service -conf configs/config.yaml

# 注意：-conf 指向**文件**而不是目录。kratos 的 file source 遇到目录会把目录下所有文件都读进来
# 再按文件名顺序合并，configs/ 里同时有 config.yaml / config.docker.yaml / config.bench.yaml 时，
# 合并结果取决于文件名排序——这种"配置互相盖"的问题极难排查。
run-bench: ## 用压测配置起服务（rate_limit 100000、超时 1s）
	$(GO) run -tags $(TAGS) ./cmd/inventory-service -conf configs/config.bench.yaml

test: ## 单元测试（无需外部依赖的部分）
	$(GO) test -tags $(TAGS) -count=1 ./internal/...

# 分区 janitor 需要真库（它做 DDL）。缺 DSN 时集成用例自动 skip，所以 CI 的单元层不受影响。
DSN ?=
test-integration: ## 需要真库的集成测试（分区 janitor + 事务 savepoint）：make test-integration DSN=postgresql://postgres@/inventory_test?host=/tmp/invpg
	INVENTORY_TEST_DSN="$(DSN)" $(GO) test -tags $(TAGS) -count=1 -v ./internal/maintenance/ ./internal/data/

test-http: ## HTTP 契约冒烟（需要 PG + Redis + 已启动的服务）
	./test/http/smoke.sh

# 并发量、时长、限速都是参数：make load CONCURRENCY=200 DURATION=30s QPS=0
CONCURRENCY ?= 50
DURATION ?= 15s
QPS ?= 0
PROTO ?= grpc
SOAK_DURATION ?= 30m
SOAK_INTERVAL ?= 30s

load: ## 短时压测：make load CONCURRENCY=200 DURATION=30s
	$(GO) run -tags $(TAGS) ./cmd/loadtest load --proto $(PROTO) \
		--concurrency $(CONCURRENCY) --duration $(DURATION) --qps $(QPS)

load-http: ## HTTP 短时压测：make load-http CONCURRENCY=64 QPS=3000
	$(GO) run -tags $(TAGS) ./cmd/loadtest load --proto http \
		--concurrency $(CONCURRENCY) --duration $(DURATION) --qps $(QPS)

load-csv: ## 短时压测 + 每秒时序 bin/load.csv
	$(GO) run -tags $(TAGS) ./cmd/loadtest load --proto $(PROTO) \
		--concurrency $(CONCURRENCY) --duration $(DURATION) --qps $(QPS) --csv bin/load.csv

soak: ## 长稳压测：make soak CONCURRENCY=100 SOAK_DURATION=30m
	$(GO) run -tags $(TAGS) ./cmd/loadtest soak --proto $(PROTO) \
		--concurrency $(CONCURRENCY) --duration $(SOAK_DURATION) --qps $(QPS) --interval $(SOAK_INTERVAL)

sqlc: ## 由 sqlc/queries + sqlc/schema 重新生成 internal/data/db
	sqlc generate

proto: ## 重生成 api（pb / grpc / http）
	@test -n "$(KRATOS)" || (echo "需要 KRATOS=<kratos v3 module dir>" && exit 1)
	protoc -I api -I "$(KRATOS)/third_party" \
		--go_out=paths=source_relative:api \
		--go-grpc_out=paths=source_relative:api \
		--go-grpc_opt=require_unimplemented_servers=false \
		--go-http_out=paths=source_relative:api \
		api/inventory/v1/inventory.proto
	# 错误目录单独生成（它没有 RPC，不需要 grpc/http 产物）
	protoc -I api --go_out=paths=source_relative:api api/inventory/v1/errors.proto

errors: ## 由 errors.proto 重新生成 docs/errors.md 并注入 openapi.json
	python3 scripts/gen_error_doc.py

errors-check: ## 校验生成物是否与 proto 一致（CI 用）
	@cp docs/errors.md /tmp/.ec.md && cp docs/openapi.json /tmp/.ec.json
	@python3 scripts/gen_error_doc.py >/dev/null
	@if diff -q /tmp/.ec.md docs/errors.md >/dev/null && diff -q /tmp/.ec.json docs/openapi.json >/dev/null; then \
		echo "✓ 文档与 errors.proto 一致"; \
	else echo "✗ docs/errors.md 或 openapi.json 与 errors.proto 不一致，请先 make errors 并提交"; exit 1; fi

openapi-check: ## 校验 docs/openapi.json 与 proto 是否漂移（CI 用）
	@python3 scripts/check_openapi.py

check: ## CI 全量静态校验：文档与 proto 一致性 + gofmt + vet
	@$(MAKE) errors-check
	@$(MAKE) openapi-check
	@test -z "$$(gofmt -l ./cmd ./internal ./scripts 2>/dev/null)" || (echo "✗ 有文件未 gofmt，跑 make fmt" && exit 1)
	@$(GO) vet -tags $(TAGS) ./...

migrate: ## 把 sqlc/schema 的迁移应用到 $(DSN)
	@test -n "$(DSN)" || (echo "需要 DSN=postgresql://..." && exit 1)
	@for f in sqlc/schema/*.sql; do echo "== $$f"; psql "$(DSN)" -q -v ON_ERROR_STOP=1 -f $$f; done

fmt:
	gofmt -l -w .

vet:
	$(GO) vet -tags $(TAGS) $(PKG)

tidy:
	$(GO) mod tidy

up: ## 一键本地起：PG + Redis + 服务（等全部 healthy 才返回）
	docker compose up -d --build --wait
	@echo "服务   HTTP http://127.0.0.1:8000    gRPC 127.0.0.1:9000    诊断 http://127.0.0.1:6060/metrics"
	@echo "观测   Grafana http://127.0.0.1:3000  Prometheus http://127.0.0.1:9090  OTLP 127.0.0.1:4317"

down: ## 停掉但保留数据卷（再 up 数据还在）
	docker compose down

reset: ## 连数据卷一起删，重建一个干净的库
	docker compose down -v
	docker compose up -d --build --wait

ps: ## 看容器与健康状态
	docker compose ps

logs:
	docker compose logs -f inventory

clean:
	rm -rf bin

zip: ## 打交付包
	@zip -qr /tmp/inventory-kratos.zip . -x 'bin/*' && echo /tmp/inventory-kratos.zip
