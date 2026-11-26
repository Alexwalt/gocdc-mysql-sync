package bootstrap

// 初始化（全量）配置。与同步共用 SRC_*/DST_*，行为开关全部走 CDC_BOOTSTRAP_*。

import (
	"os"
	"strconv"
	"strings"
)

// Config 初始化配置。
type Config struct {
	Enabled    bool // CDC_BOOTSTRAP
	Force      bool // CDC_BOOTSTRAP_FORCE：目标表已存在时 DROP 重建
	Verify     bool // CDC_BOOTSTRAP_VERIFY：逐表比对行数
	BatchRows  int  // 单条多值 INSERT 的行数
	BatchBytes int  // 单条多值 INSERT 的字节上限
}

// LoadConfig 从环境变量读取。
func LoadConfig() *Config {
	c := &Config{
		Enabled:    envBool("CDC_BOOTSTRAP", false),
		Force:      envBool("CDC_BOOTSTRAP_FORCE", false),
		Verify:     envBool("CDC_BOOTSTRAP_VERIFY", true),
		BatchRows:  envInt("CDC_BOOTSTRAP_BATCH_ROWS", 1000),
		BatchBytes: envInt("CDC_BOOTSTRAP_BATCH_BYTES", 4*1024*1024),
	}
	if c.BatchRows <= 0 {
		c.BatchRows = 1000
	}
	if c.BatchBytes <= 0 {
		c.BatchBytes = 4 * 1024 * 1024
	}
	return c
}

func env(name, def string) string {
	if v, ok := os.LookupEnv(name); ok && strings.TrimSpace(v) != "" {
		return strings.TrimSpace(v)
	}
	return def
}

func envInt(name string, def int) int {
	if v, ok := os.LookupEnv(name); ok {
		if n, err := strconv.Atoi(strings.TrimSpace(v)); err == nil {
			return n
		}
	}
	return def
}

func envBool(name string, def bool) bool {
	if v, ok := os.LookupEnv(name); ok {
		switch strings.ToLower(strings.TrimSpace(v)) {
		case "1", "true", "yes", "on":
			return true
		case "0", "false", "no", "off":
			return false
		}
	}
	return def
}
