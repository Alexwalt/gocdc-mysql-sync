package main

// cdc-recon 命令行入口的测试。只测能脱离数据库与 HTTP 的纯逻辑部分，
// 真正跑对账属集成测试范畴（见 deployments 验收清单）。
// 版本自证（-version）是构建期断言的关键路径：Dockerfile 用 -version 的输出
// 断言镜像版本，若缺 --tables 时也走参数校验退出 2，整个镜像构建就会失败。

import (
	"flag"
	"os/exec"
	"strings"
	"testing"
)

// TestVersionFlagExists -version 必须是已注册的参数。
func TestVersionFlagExists(t *testing.T) {
	if f := flag.Lookup("version"); f == nil {
		t.Fatal("未注册 -version 参数")
	}
}

// TestVersionValueIsSemver appVersion 不能是空的或占位值。
// -ldflags 注入静默失败（如变量改回 const）时版本号仍是默认值，断言能拦住。
func TestVersionValueIsSemver(t *testing.T) {
	if appVersion == "" {
		t.Fatal("appVersion 为空")
	}
	if appVersion == "dev" {
		t.Errorf("appVersion 仍是占位值 %q，检查 -ldflags 注入路径", appVersion)
	}
	parts := strings.Split(appVersion, ".")
	if len(parts) < 2 {
		t.Errorf("appVersion %q 不像版本号（应形如 1.2.0）", appVersion)
	}
}

// TestVersionPrintsAndExitsZero 端到端验证：-version 输出且退出码 0。
// Dockerfile 断言的等价验证；用 go run 保证测的是当前源码。
func TestVersionPrintsAndExitsZero(t *testing.T) {
	cmd := exec.Command("go", "run", ".", "-version")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("cdc-recon -version 失败：%v\n输出：%s", err, out)
	}
	got := strings.TrimSpace(string(out))
	if got != appVersion {
		t.Errorf("-version 输出 %q，期望 %q", got, appVersion)
	}
}

// TestNoArgsFailsWithoutVersionFlag 不带参数时应报错，
// 但错误信息里要提示可以用 -version，否则运维不知道有这功能。
func TestNoArgsFailsWithoutVersionFlag(t *testing.T) {
	cmd := exec.Command("go", "run", ".")
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatal("不带参数应返回非 0 退出码")
	}
	s := string(out)
	if !strings.Contains(s, "tables") {
		t.Errorf("错误信息应提到 --tables，实际：%s", s)
	}
	if !strings.Contains(s, "-version") {
		t.Errorf("错误信息应提示 -version，实际：%s", s)
	}
}
