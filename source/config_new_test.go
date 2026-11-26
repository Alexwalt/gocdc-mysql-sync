package source

// 配置解析测试：新增的缓存与告警配置项。
//
// 这组测试的价值在于「默认值」和「边界」——配置读错不会报错，
// 只会静默用上错误的默认值，很久以后才在被忽略的行为上暴露。

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// clearEnv 清掉测试涉及的变量，避免受外部环境影响。

// loadCfg 测试用的 LoadConfig 包装。
//
// LoadConfig 会校验必填项（源库密码等），测试只关心缓存/告警配置，
// 所以先把必填项填上最小合法值。
func loadCfg(t *testing.T) *Config {
	t.Helper()
	t.Setenv("SRC_PASSWORD", "x")
	t.Setenv("CDC_CRYPT_KEY", "0000000000000000000000000000000000000000000000000000000000000000")
	t.Setenv("CDC_HMAC_KEY", "k")
	t.Setenv("SRC_HOST", "127.0.0.1")
	t.Setenv("SRC_USER", "u")

	c, err := LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig 失败：%v", err)
	}
	return c
}

func clearEnv(t *testing.T) {
	t.Helper()
	for _, k := range []string{
		"CDC_SPOOL_DIR", "CDC_SPOOL_KEEP_HOURS", "CDC_SPOOL_MAX_MB",
		"CDC_ALERT_DINGTALK", "CDC_ALERT_DINGTALK_SECRET",
		"CDC_ALERT_AFTER_MIN", "CDC_ALERT_MIN_INTERVAL", "CDC_ALERT_TIMEOUT",
		"CDC_OUT_DIR", "CDC_SCHEMAS",
	} {
		t.Setenv(k, "")
		os.Unsetenv(k)
	}
}

// TestConfigSpoolDefaults 缓存默认启用，目录落在 OutDir 下。
//
// 默认必须开：源库 binlog 只留 4 份，不开就有丢数据风险。
func TestConfigSpoolDefaults(t *testing.T) {
	clearEnv(t)
	t.Setenv("CDC_OUT_DIR", "/opt/cdc")

	c := loadCfg(t)

	if c.SpoolDir != filepath.Join("/opt/cdc", "spool") {
		t.Errorf("SpoolDir 默认应为 <OutDir>/spool，实际 %q", c.SpoolDir)
	}
	if c.SpoolKeep != 24*time.Hour {
		t.Errorf("SpoolKeep 默认应 24h，实际 %v", c.SpoolKeep)
	}
	if c.SpoolMaxMB != 5120 {
		t.Errorf("SpoolMaxMB 默认应 5120，实际 %d", c.SpoolMaxMB)
	}
}

// TestConfigSpoolDisabledRejected 显式写 off 时拒绝启动：读/落解耦依赖缓存。
func TestConfigSpoolDisabledRejected(t *testing.T) {
	for _, v := range []string{"off", "OFF", "none", "NONE"} {
		clearEnv(t)
		t.Setenv("CDC_SPOOL_DIR", v)
		t.Setenv("SRC_PASSWORD", "x")
		if _, err := LoadConfig(); err == nil || !strings.Contains(err.Error(), "不能关闭") {
			t.Errorf("CDC_SPOOL_DIR=%q 应被拒绝，实际 err=%v", v, err)
		}
	}
}

// TestConfigSpoolCustom 自定义缓存参数。
func TestConfigSpoolCustom(t *testing.T) {
	clearEnv(t)
	t.Setenv("CDC_SPOOL_DIR", "/data/cdc/spool")
	t.Setenv("CDC_SPOOL_KEEP_HOURS", "6")
	t.Setenv("CDC_SPOOL_MAX_MB", "1024")

	c := loadCfg(t)

	if c.SpoolDir != "/data/cdc/spool" {
		t.Errorf("SpoolDir=%q", c.SpoolDir)
	}
	if c.SpoolKeep != 6*time.Hour {
		t.Errorf("SpoolKeep 应 6h，实际 %v", c.SpoolKeep)
	}
	if c.SpoolMaxMB != 1024 {
		t.Errorf("SpoolMaxMB 应 1024，实际 %d", c.SpoolMaxMB)
	}
}

// TestConfigAlertDisabledByDefault 告警默认关闭。
//
// 需求明确要求「可配置开启和关闭」，默认关闭是安全的选择：
// 没配 webhook 却尝试发送只会刷错误日志。
func TestConfigAlertDisabledByDefault(t *testing.T) {
	clearEnv(t)

	c := loadCfg(t)

	if c.AlertWebhook != "" {
		t.Errorf("告警默认应关闭，实际 webhook=%q", c.AlertWebhook)
	}
	// 阈值即使没配也要有合理的默认值（配了 webhook 后直接用）
	if c.AlertAfter != 30*time.Minute {
		t.Errorf("AlertAfter 默认应 30min，实际 %v", c.AlertAfter)
	}
	if c.AlertMinInterval != 30*time.Minute {
		t.Errorf("AlertMinInterval 默认应 30min，实际 %v", c.AlertMinInterval)
	}
	if c.AlertTimeout != 5*time.Second {
		t.Errorf("AlertTimeout 默认应 5s，实际 %v", c.AlertTimeout)
	}
}

// TestConfigAlertEnabled 配了 webhook 就启用。
func TestConfigAlertEnabled(t *testing.T) {
	clearEnv(t)
	t.Setenv("CDC_ALERT_DINGTALK", "https://oapi.dingtalk.com/robot/send?access_token=x")
	t.Setenv("CDC_ALERT_DINGTALK_SECRET", "SECabc")
	t.Setenv("CDC_ALERT_AFTER_MIN", "10")
	t.Setenv("CDC_ALERT_MIN_INTERVAL", "600")
	t.Setenv("CDC_ALERT_TIMEOUT", "3")

	c := loadCfg(t)

	if c.AlertWebhook == "" {
		t.Fatal("配了 webhook 应启用告警")
	}
	if c.AlertSecret != "SECabc" {
		t.Errorf("AlertSecret=%q", c.AlertSecret)
	}
	if c.AlertAfter != 10*time.Minute {
		t.Errorf("AlertAfter 应 10min，实际 %v", c.AlertAfter)
	}
	if c.AlertMinInterval != 600*time.Second {
		t.Errorf("AlertMinInterval 应 600s，实际 %v", c.AlertMinInterval)
	}
	if c.AlertTimeout != 3*time.Second {
		t.Errorf("AlertTimeout 应 3s，实际 %v", c.AlertTimeout)
	}
}

// TestConfigAlertZeroThresholdFallsBack 阈值配 0 时用默认值，不是「立刻告警」。
//
// 配成 0 会变成「第一次失败就告警」，网络抖一下就响，很快没人看了。
func TestConfigAlertZeroThresholdFallsBack(t *testing.T) {
	clearEnv(t)
	t.Setenv("CDC_ALERT_DINGTALK", "http://example.com/hook")
	t.Setenv("CDC_ALERT_AFTER_MIN", "0")

	a := newAlertState(loadCfg(t))
	if !a.enabled() {
		t.Fatal("应启用")
	}
	if a.alertAfter != 30*time.Minute {
		t.Errorf("阈值为 0 时应回落到 30 分钟，实际 %v", a.alertAfter)
	}
}

// TestConfigAlertNegativeThreshold 负数也要回落到默认。
func TestConfigAlertNegativeThreshold(t *testing.T) {
	clearEnv(t)
	t.Setenv("CDC_ALERT_DINGTALK", "http://example.com/hook")
	t.Setenv("CDC_ALERT_AFTER_MIN", "-5")

	a := newAlertState(loadCfg(t))
	if a.alertAfter != 30*time.Minute {
		t.Errorf("阈值为负时应回落到 30 分钟，实际 %v", a.alertAfter)
	}
}

// TestNewSpoolFromConfig 配置到 Spool 的装配正确。
func TestNewSpoolFromConfig(t *testing.T) {
	clearEnv(t)
	dir := filepath.Join(t.TempDir(), "spool")
	t.Setenv("CDC_SPOOL_DIR", dir)
	t.Setenv("CDC_SPOOL_KEEP_HOURS", "12")
	t.Setenv("CDC_SPOOL_MAX_MB", "256")

	c := loadCfg(t)
	sp := NewSpool(c.SpoolDir, c.SpoolKeep, c.SpoolMaxMB*1024*1024)

	if !sp.Enabled() {
		t.Fatal("应启用")
	}
	if sp.keepDur != 12*time.Hour {
		t.Errorf("keepDur 应 12h，实际 %v", sp.keepDur)
	}
	if want := int64(256 * 1024 * 1024); sp.maxBytes != want {
		t.Errorf("maxBytes 应 %d，实际 %d", want, sp.maxBytes)
	}
}
