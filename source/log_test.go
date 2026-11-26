package source

import (
	"strings"
	"testing"
)

// TestLogLineHasLevel 每行日志都必须带 [级别]，且级别固定为 INFO/WARN/ERROR。
func TestLogLineHasLevel(t *testing.T) {
	for _, level := range []string{"INFO", "WARN", "ERROR"} {
		line := logLine(level, "hello")
		if !strings.Contains(line, "["+level+"]") {
			t.Errorf("缺少 [%s]：%s", level, line)
		}
		if !strings.Contains(line, "["+AppName+"]") {
			t.Errorf("缺少组件名：%s", line)
		}
		if !strings.HasSuffix(line, " hello") {
			t.Errorf("消息应在最后：%s", line)
		}
	}
}
