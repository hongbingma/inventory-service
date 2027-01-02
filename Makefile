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
# proto 生成需要两个 include 根：kratos 的 third_party（google/api）与 grpc-gateway
# （spike 对照目标里 gnostic / 官方 openapiv3 插件要用的 options）。用 go list -m 现取，避免把机器路径写死。
KRATOS ?= $(shell $(GO) list -m -f '{{.Dir}}' github.com/go-kratos/kratos/v3 2>/dev/null)
GATEWAY ?= $(shell $(GO) list -m -f '{{.Dir}}' github.com/grpc-ecosystem/grpc-gateway/v2 2>/dev/null)
# openapi.v3 注解（(openapi.v3.document)/(operation)）的 proto 定义来自 gnostic，
# 与 pb.go 里 import 的 Go 类型是同一个模块、同一个版本 —— 不 vendor，就不会出现
# "vendor 的 proto 与 go.mod 里的包版本不一致"这种漂移。
GNOSTIC ?= $(shell $(GO) list -m -f '{{.Dir}}' github.com/google/gnostic 2>/dev/null)
# third_party/buf/validate：protovalidate(v1.3.0) 的注解定义，随仓库走。
# 只为生成期需要；运行期读注解的是 buf.build/go/protovalidate + BSR 生成的 Go 包。
# (openapi.v3.*) 注解的 proto 定义从 gnostic 模块目录取（go.mod 已 pin v0.7.1）：
# proto 与 pb.go 里 import 的 Go 类型同源同版本。
#
# 出 OpenAPI 3.1 用的是 connect-openapi（选型见 docs/spike-openapi-v3.md 与 ADR-0005 修订节）：
#   with-proto-names          —— 字段与 path 参数保持 proto 原名，路由是 {inventory_id} 就写 {inventory_id}
#   without-default-tags      —— 不要自动加服务名 tag，tag 全由注解给
#   disable-default-response  —— 不要自动补 default 响应，错误响应一律走 components.responses
#   features=google.api.http  —— 只按 HTTP 注解出路由（将来真接 Connect 服务时不会意外多出 /service/method）
#   path=openapi.json         —— 注意：这个路径相对 --*_out 目录，写绝对路径会嵌套出多层目录
OPENAPI3_OPTS := path=openapi.json,format=json,with-proto-names,without-default-tags,disable-default-response,features=google.api.http
CONNECT_OPENAPI_VERSION := v0.31.0

.PHONY: help build run run-bench test test-integration test-http load load-http load-csv soak sqlc proto errors errors-check openapi-check openapi3-parity dashboards dashboards-check errors-check check fmt vet tidy migrate up down reset ps logs clean zip openapi3-spike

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
REDIS ?=
test-integration: ## 需要真依赖的集成测试（分区 janitor / 事务 savepoint / Redis 键 TTL 与孤儿巡检 / 锁单补量端到端）：make test-integration DSN=postgresql://... REDIS=127.0.0.1:6379
	INVENTORY_TEST_DSN="$(DSN)" INVENTORY_TEST_REDIS="$(REDIS)" $(GO) test -tags $(TAGS) -count=1 -v ./internal/maintenance/ ./internal/data/... ./internal/biz/

test-cluster: ## 真 Redis Cluster 下的 slot 搬迁演练（需要一个 3 主集群）：make test-cluster CLUSTER=127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003
	INVENTORY_TEST_CLUSTER="$(CLUSTER)" $(GO) test -tags $(TAGS) -count=1 -v ./internal/data/bucket/ -run ClusterSlotMigration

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

bench-gate: ## 容量回归门槛：判比值不判绝对值（攒批还生效吗），见 scripts/bench-gate.sh
	scripts/bench-gate.sh

soak: ## 长稳压测：make soak CONCURRENCY=100 SOAK_DURATION=30m
	$(GO) run -tags $(TAGS) ./cmd/loadtest soak --proto $(PROTO) \
		--concurrency $(CONCURRENCY) --duration $(SOAK_DURATION) --qps $(QPS) --interval $(SOAK_INTERVAL)

sqlc: ## 由 sqlc/queries + sqlc/schema 重新生成 internal/data/db
	sqlc generate

proto: ## 重生成 api（pb / grpc / http）与 docs/openapi.json
	@test -n "$(KRATOS)" || (echo "需要 KRATOS=<kratos v3 module dir>" && exit 1)
	@test -n "$(GATEWAY)" || (echo "需要 GATEWAY=<grpc-gateway v2 module dir>（spike 对照目标用）" && exit 1)
	@test -n "$(GNOSTIC)" || (echo "需要 GNOSTIC=<gnostic module dir>：go get github.com/google/gnostic@v0.7.1" && exit 1)
	@command -v protoc-gen-connect-openapi >/dev/null || \
		(echo "缺 protoc-gen-connect-openapi：go install connectrpc.com/protoc-gen-connect-openapi@$(CONNECT_OPENAPI_VERSION)" && exit 1)
	protoc -I api -I third_party -I "$(KRATOS)/third_party" -I "$(GNOSTIC)" \
		--go_out=paths=source_relative:api \
		--go-grpc_out=paths=source_relative:api \
		--go-grpc_opt=require_unimplemented_servers=false \
		--go-http_out=paths=source_relative:api \
		api/inventory/v1/inventory.proto
	# 错误目录单独生成（它没有 RPC，不需要 grpc/http 产物）
	protoc -I api -I third_party -I "$(KRATOS)/third_party" --go_out=paths=source_relative:api api/inventory/v1/errors.proto
	# OpenAPI 3.1 也是生成物：接口语义、header 契约、错误响应全在 proto 注解里。
	# 两个 proto 一起喂进去，Error / ErrorReason 才会落进 components.schemas。
	protoc -I api -I third_party -I "$(KRATOS)/third_party" -I "$(GNOSTIC)" \
		--connect-openapi_out=docs \
		--connect-openapi_opt=$(OPENAPI3_OPTS) \
		api/inventory/v1/inventory.proto api/inventory/v1/errors.proto
	@echo "✓ 生成 api/inventory/v1/*.pb.go 与 docs/openapi.json"

# OpenAPI 3 的 spike：**不参与 make check**，产物写到 /tmp，随时可以删。
# 目的只有一个：换生成器之前，先用一张统一的检查单量一下"我们这份契约能不能被它完整表达"。
# 详见 docs/spike-openapi-v3.md。三个生成器要各自 go install（见该文档"复现步骤"）。
OAS3 := /tmp/oas3
openapi3-spike: ## 用三个 v3 生成器各出一份文档互相打分（选型留档，不参与 make check）
	@mkdir -p $(OAS3)/gnostic $(OAS3)/connect $(OAS3)/official
	@protoc -I api -I third_party -I "$(KRATOS)/third_party" -I "$(GATEWAY)" \
		--openapi_out="naming=proto:$(OAS3)/gnostic" \
		api/inventory/v1/inventory.proto api/inventory/v1/errors.proto
	@protoc -I api -I third_party -I "$(KRATOS)/third_party" -I "$(GATEWAY)" \
		--connect-openapi_out=$(OAS3)/connect \
		--connect-openapi_opt=path=openapi.json,format=json,with-proto-names,without-default-tags,disable-default-response \
		api/inventory/v1/inventory.proto api/inventory/v1/errors.proto
	@protoc -I api -I third_party -I "$(KRATOS)/third_party" -I "$(GATEWAY)" \
		--openapiv3_out=$(OAS3)/official \
		api/inventory/v1/inventory.proto api/inventory/v1/errors.proto
	@python3 scripts/openapi3_parity.py --matrix \
		"gnostic=$(OAS3)/gnostic/openapi.yaml" \
		"connect=$(OAS3)/connect/openapi.json" \
		"official=$$(find $(OAS3)/official -name '*.json' | head -1)"

# 常驻守卫：docs/openapi.json 必须是 3.1、必须真的照注解长（路径数、snake_case、int64、Error 可复用、
# 幂等头、4xx 走 $ref），且 info.version 必须等于 VERSION 文件。任何一条 FAIL 直接退出 1。
openapi3-parity: ## 对 docs/openapi.json 跑 3.1 契约打分（strict，CI 用）
	@python3 scripts/openapi3_parity.py docs/openapi.json --strict

dashboards: ## 重新生成三张专项看板（扣减链路 / 锁单与结算 / 存储与依赖）
	@python3 scripts/gen_dashboards.py

dashboards-check: ## 校验看板：结构 + 指标名对账 + 与生成器一致（CI 用；加 URL=... 可对活体再核一遍）
	@python3 scripts/gen_dashboards.py --check $(if $(URL),--url $(URL))

errors: ## 由 errors.proto 生成 docs/errors.md（并给 openapi.json 补错误码段落）
	python3 scripts/gen_error_doc.py

errors-check: ## 校验 docs/errors.md 是否与 errors.proto 一致（CI 用）
	@cp docs/errors.md /tmp/.ec.md && cp docs/openapi.json /tmp/.ec.json
	@python3 scripts/gen_error_doc.py >/dev/null
	@if diff -q /tmp/.ec.md docs/errors.md >/dev/null; then \
		echo "✓ errors.md 与 errors.proto 一致"; \
	else echo "✗ docs/errors.md 与 errors.proto 不一致，请先 make errors 并提交"; exit 1; fi

openapi-check: ## 重新生成 openapi.json 并比对：生成器保证不漂，漂了就是没提交生成物（CI 用）
	@cp docs/openapi.json /tmp/.oc.json
	@$(MAKE) --no-print-directory proto >/dev/null || (echo "✗ 生成失败（检查 KRATOS / GATEWAY）" && exit 1)
	@python3 scripts/gen_error_doc.py >/dev/null
	@if diff -q /tmp/.oc.json docs/openapi.json >/dev/null; then \
		echo "✓ docs/openapi.json 与 proto 注解一致"; \
	else \
		echo "✗ docs/openapi.json 与 proto 注解不一致，请先 make proto && make errors 并提交生成物"; \
		diff -u /tmp/.oc.json docs/openapi.json | head -40; exit 1; \
	fi

check: ## CI 全量静态校验：文档与 proto 一致性 + gofmt + vet
	@$(MAKE) errors-check
	@$(MAKE) openapi-check
	@$(MAKE) openapi3-parity
	@$(MAKE) dashboards-check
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
