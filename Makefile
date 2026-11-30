# 构建入口。
#
# 本机没有 Go 环境时统一用 Docker 编译，不污染主机；有 Go 时直接 make 也行
# （GO_IMAGE 只在 docker 目标里使用）。

GO_IMAGE ?= golang:1.25-alpine
GOPROXY  ?= https://goproxy.cn,direct
ROOT     := $(shell pwd)

# 依赖缓存卷：第二次构建起直接命中，不再重下 go-mysql 与驱动。
GOMODCACHE_VOL ?= gocdc-modcache
CACHE_MOUNT := -v $(GOMODCACHE_VOL):/go/pkg/mod

.PHONY: all build tidy test race vet fmt clean check-secrets hook help

all: build

## build: 编译所有工具到 bin/
build:
	docker run --rm -v $(ROOT):/src -w /src $(CACHE_MOUNT) \
	  -e GOPROXY=$(GOPROXY) \
	  $(GO_IMAGE) \
	  sh -c "mkdir -p bin && \
	         go build -o bin/cdc-sync ./cmd/cdcsync && \
	         go build -o bin/cdc-recon ./cmd/cdcrecon && \
	         go build -o bin/cdcctl ./cmd/cdcctl && \
	         go build -o bin/cdc-web ./cmd/cdcweb && \
	         go build -o bin/loadgen ./loadgen && \
	         go build -o bin/loadgen-multi ./cmd/loadgen-multi && \
	         echo '构建完成：bin/cdc-sync bin/cdc-recon bin/cdcctl bin/cdc-web bin/loadgen bin/loadgen-multi'"

## tidy: 整理依赖并重新生成 go.sum（改 import 后要跑）
tidy:
	docker run --rm -v $(ROOT):/src -w /src $(CACHE_MOUNT) \
	  -e GOPROXY=$(GOPROXY) \
	  $(GO_IMAGE) \
	  sh -c "go mod tidy && echo 'go.sum 已更新，记得提交'"

## vet: 静态检查
vet:
	docker run --rm -v $(ROOT):/src -w /src $(CACHE_MOUNT) \
	  -e GOPROXY=$(GOPROXY) \
	  $(GO_IMAGE) \
	  sh -c "go vet ./..."

## test: 跑单元测试 + go vet
test:
	docker run --rm -v $(ROOT):/src -w /src $(CACHE_MOUNT) \
	  -e GOPROXY=$(GOPROXY) \
	  $(GO_IMAGE) \
	  sh -c "go vet ./... && go test ./... 2>&1"

## race: 跑竞态检测（需要 cgo，首次较慢）
race:
	docker run --rm -v $(ROOT):/src -w /src $(CACHE_MOUNT) \
	  -e GOPROXY=$(GOPROXY) -e CGO_ENABLED=1 \
	  $(GO_IMAGE) \
	  sh -c "apk add --no-cache gcc musl-dev >/dev/null 2>&1; go test -race ./source ./applier ./common ./recon 2>&1"

## fmt: 格式化
fmt:
	docker run --rm -v $(ROOT):/src -w /src \
	  $(GO_IMAGE) \
	  sh -c "gofmt -l -w ."

## clean: 清掉编译产物
clean:
	rm -rf bin

## check-secrets: 扫描全部已跟踪文件中的密码、令牌和私钥
check-secrets:
	./scripts/check-secrets.sh --all

## hook: 安装本地提交前检查
hook:
	git config core.hooksPath .githooks

## help: 列出可用目标
help:
	@grep -E '^## ' $(MAKEFILE_LIST) | sed 's/## /  /'
