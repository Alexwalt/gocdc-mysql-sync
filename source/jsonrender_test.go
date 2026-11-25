package source

// JSON 列渲染方式的回归测试。go-mysql v1.9.1 默认把 JSONB 解成 Go 值再
// json.Marshal 回文本，对 DOUBLE 有损（10.0 → "10"，JSON_TYPE 退化成 INTEGER）；
// v1.16.0 的 RenderJSONAsMySQLText 按原始类型标签渲染，DOUBLE 1.0 保持 "1.0"。
// 这组测试锁住「配置里必须开这个开关」，有人删掉时单测靠这里才能发现。

import (
	"testing"

	"github.com/go-mysql-org/go-mysql/replication"
)

// TestSyncerConfigEnablesMySQLJSONText syncer 配置必须开启 JSON 文本模式。
// 不开则 JSON 里 10.0 变 10；不报错不拒批、数据悄悄变——最难发现的一类。
func TestSyncerConfigEnablesMySQLJSONText(t *testing.T) {
	s := &Subscriber{cfg: &Config{}}
	cfg := s.binlogSyncerConfig()

	if !cfg.RenderJSONAsMySQLText {
		t.Fatal("binlogSyncerConfig 必须设置 RenderJSONAsMySQLText=true。" +
			"关闭会让 JSON 里的 DOUBLE 丢掉小数（10.0 → 10），生产实测会改变数据类型")
	}
}

// TestSyncerConfigOtherKnobs 其它关键配置项也要在，且改位点重建时一致。
// 配置漂移导致行为突变（早先重建时漏了心跳周期，空闲时永久阻塞读不到停止信号）。
func TestSyncerConfigOtherKnobs(t *testing.T) {
	s := &Subscriber{cfg: &Config{
		ServerID:    13410,
		SRCHost:     "127.0.0.1",
		SRCPort:     3306,
		SRCUser:     "cdc_repl",
		SRCPassword: "x",
		SRCCharset:  "utf8mb4",
		Heartbeat:   5,
	}}
	cfg := s.binlogSyncerConfig()

	if cfg.ServerID != 13410 {
		t.Errorf("ServerID=%d，期望 13410", cfg.ServerID)
	}
	if cfg.Flavor != "mysql" {
		t.Errorf("Flavor=%q，期望 mysql", cfg.Flavor)
	}
	if cfg.Host != "127.0.0.1" {
		t.Errorf("Host=%q", cfg.Host)
	}
	if cfg.Port != 3306 {
		t.Errorf("Port=%d，期望 3306", cfg.Port)
	}
	if cfg.Charset != "utf8mb4" {
		t.Errorf("Charset=%q，期望 utf8mb4", cfg.Charset)
	}
	if cfg.HeartbeatPeriod == 0 {
		t.Error("HeartbeatPeriod 不能为 0，否则空闲时收不到停止信号")
	}
}

// TestSyncerConfigStable 两次调用产出的配置必须一致。
// 首次启动与改位点重建共用这个函数，漂移会让两者行为不同。
func TestSyncerConfigStable(t *testing.T) {
	s := &Subscriber{cfg: &Config{
		ServerID: 1, SRCHost: "h", SRCPort: 1, SRCUser: "u",
		SRCPassword: "p", SRCCharset: "utf8mb4", Heartbeat: 5,
	}}
	a := s.binlogSyncerConfig()
	b := s.binlogSyncerConfig()

	if a.RenderJSONAsMySQLText != b.RenderJSONAsMySQLText {
		t.Error("两次调用的 RenderJSONAsMySQLText 不一致")
	}
	if a.ServerID != b.ServerID || a.HeartbeatPeriod != b.HeartbeatPeriod {
		t.Error("两次调用的配置不一致")
	}
}

// TestRenderFlagExists 确认依赖版本提供该字段（编译期检查）。
// go-mysql 退回 v1.15 或更早时本文件编译失败——比运行时静默降级好。
func TestRenderFlagExists(t *testing.T) {
	var cfg replication.BinlogSyncerConfig
	cfg.RenderJSONAsMySQLText = true
	if !cfg.RenderJSONAsMySQLText {
		t.Error("RenderJSONAsMySQLText 字段赋值后读回为 false")
	}
}
