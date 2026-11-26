package applier

import (
	"strings"
	"testing"
)

// TestLogLineHasLevel 每行日志都必须带 [组件][级别]，与 source 侧格式一致。
func TestLogLineHasLevel(t *testing.T) {
	for _, level := range []string{"INFO", "WARN", "ERROR"} {
		line := logLine(level, "hello")
		if !strings.Contains(line, "["+AppName+"]["+level+"]") {
			t.Errorf("缺少 [%s][%s]：%s", AppName, level, line)
		}
		if !strings.HasSuffix(line, " hello") {
			t.Errorf("消息应在最后：%s", line)
		}
	}
}

// TestLogLinesMultiline 多行消息逐行带级别。
func TestLogLinesMultiline(t *testing.T) {
	lines := logLines("ERROR", "第一行\n第二行\n")
	if len(lines) != 2 {
		t.Fatalf("应拆成 2 行，实际 %d：%v", len(lines), lines)
	}
	for i, line := range lines {
		if !strings.Contains(line, "["+AppName+"][ERROR]") {
			t.Errorf("第 %d 行缺级别：%s", i+1, line)
		}
	}
}
