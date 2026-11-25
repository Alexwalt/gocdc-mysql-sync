#!/bin/sh
# CI 入口：静态检查 + 单元测试 + 覆盖率下限 + 竞态检测。
#
# 用 sh 而不是 bash：CI 容器（alpine）默认没有 bash。
#
# 这个脚本是「唯一真相」：CI 平台调用它，开发者本地也跑同一个脚本，
# 避免「本地过了 CI 过不了」。
#
# 用法：
#   ./deploy/ci/ci.sh            # 全套：gofmt + vet + build + test + 覆盖率 + race
#   ./deploy/ci/ci.sh --fast     # 跳过 race（race 需要 cgo，首次编译慢）
#
# 前置条件：Go 1.25+。宿主机没有 Go 时用 Makefile 的 docker 目标。
set -eu

FAST=0
[ "${1:-}" = "--fast" ] && FAST=1

# 普通构建关闭 cgo：二进制静态，不依赖 libc。race 检测单独开。
export CGO_ENABLED=0

echo "==> go version"
go version

echo
echo "==> gofmt 检查（有未格式化文件则失败）"
UNFMT=$(gofmt -l . 2>/dev/null | grep -v '^deploy/' || true)
if [ -n "$UNFMT" ]; then
    echo "以下文件未格式化，请执行 gofmt -w："
    echo "$UNFMT"
    exit 1
fi
echo "OK"

echo
echo "==> go vet"
go vet ./...
echo "OK"

echo
echo "==> go build"
go build ./...
echo "OK"

echo
echo "==> go test"
go test ./... 2>&1 | grep -v 'no test files'
echo "OK"

# 覆盖率下限：拦「整个包零测试」，拦不住「测了但没断言到关键分支」。
# 阈值按当前实际值往下留 5 个百分点，作为「不许倒退」的底线。
# 不要为凑数字写没有断言的空测试；要提就针对具体函数写有意义的测试。
COV_MIN_SOURCE=${COV_MIN_SOURCE:-45}
COV_MIN_APPLIER=${COV_MIN_APPLIER:-40}
COV_MIN_COMMON=${COV_MIN_COMMON:-55}
COV_MIN_RECON=${COV_MIN_RECON:-42}

echo
echo "==> 覆盖率下限检查"
check_cov() {
    pkg=$1
    min=$2
    out=$(go test -cover "$pkg" 2>&1 | grep -oE 'coverage: [0-9.]+' | head -1 | awk '{print $2}')
    if [ -z "$out" ]; then
        out=0
    fi
    if awk "BEGIN{exit !($out < $min)}"; then
        echo "  FAIL $pkg 覆盖率 ${out}% < 下限 ${min}%"
        return 1
    fi
    echo "  ok   $pkg ${out}% (下限 ${min}%)"
    return 0
}

COV_FAIL=0
check_cov ./source  "$COV_MIN_SOURCE"  || COV_FAIL=1
check_cov ./applier "$COV_MIN_APPLIER" || COV_FAIL=1
check_cov ./common  "$COV_MIN_COMMON"  || COV_FAIL=1
check_cov ./recon   "$COV_MIN_RECON"   || COV_FAIL=1

if [ "$COV_FAIL" = "1" ]; then
    echo
    echo "覆盖率低于下限。优先给新增/修改的代码补测试；"
    echo "确实不该测的（纯装配代码、压测工具），在 PR 说明里写清理由。"
    exit 1
fi
echo "OK"

if [ "$FAST" = "1" ]; then
    echo
    echo "==> 跳过 race 检测（--fast）"
    exit 0
fi

echo
echo "==> go test -race（需要 cgo）"
export CGO_ENABLED=1
go test -race ./source ./applier ./common ./recon
echo "OK"

echo
echo "全部通过"