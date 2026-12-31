# 多阶段构建：builder 出静态可执行，最终镜像只留二进制 + 配置。
FROM golang:1.27-alpine AS builder

# 国内网络默认走 goproxy.cn；有代理/私有 registry 时 build 传 --build-arg 覆盖。
ARG GOPROXY=https://goproxy.cn,direct
# 版本号进二进制（见 cmd/inventory-service/main.go 的 var version）：
#   docker build --build-arg VERSION=$(git describe --tags --always --dirty) .
ARG VERSION=dev
ENV GOFLAGS=-mod=mod GOPROXY=${GOPROXY} GOSUMDB=off CGO_ENABLED=0

WORKDIR /src
# 依赖层单独缓存：只要 go.mod/go.sum 不变，改代码不会重下模块。
# 这一层是 build 里最慢的，所以必须放在 COPY . . 之前。
COPY go.mod go.sum ./
RUN go mod download

COPY . .
# -tags http2legacy 是必须的：Go 1.27 下 x/net 的 http2 实现被 build tag 排除，
# 不带上它 grpc 会因 http2.TrailerPrefix 未定义而编译失败。
RUN go build -tags http2legacy -trimpath -ldflags="-s -w -X main.version=${VERSION}" \
    -o /out/inventory-service ./cmd/inventory-service

FROM alpine:3.20
RUN apk add --no-cache ca-certificates tzdata && adduser -D -u 10001 app
WORKDIR /app
COPY --from=builder /out/inventory-service /app/inventory-service
# 只带容器配置这一份进镜像：多带 config.yaml 的话，一旦有人用 `-conf /app/configs`（目录）
# 就会把宿主那份（unix socket /tmp/invpg）一起读进来，症状是容器连不上库但配置"看起来没错"。
COPY configs/config.docker.yaml /app/configs/config.docker.yaml
USER app
ENV TZ=Asia/Shanghai
EXPOSE 8000 9000 6060
# 诊断端口也要 EXPOSE，compose 里已经 publish 到宿主 127.0.0.1:6060。
ENTRYPOINT ["/app/inventory-service"]
CMD ["-conf", "/app/configs/config.docker.yaml"]
