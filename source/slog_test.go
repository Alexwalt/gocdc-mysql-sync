package source

import (
	"log/slog"
	"strings"
	"testing"
)

// TestSlogAttrFormat 普通属性拼到消息尾部；config 必须丢弃（含源库密码）。
func TestSlogAttrFormat(t *testing.T) {
	var b strings.Builder
	appendAttr(&b, slog.String("error", "boom"))
	if b.String() != " error=boom" {
		t.Fatalf("属性格式不对：%q", b.String())
	}

	b.Reset()
	appendAttr(&b, slog.Any("config", struct{ Password string }{"secret"}))
	if b.String() != "" {
		t.Fatalf("config 属性不应进日志：%q", b.String())
	}
}

// TestSlogHandlerEnabled 级别过滤：低于 Info 的调试日志不输出。
func TestSlogHandlerEnabled(t *testing.T) {
	h := &slogHandler{level: slog.LevelInfo}
	if h.Enabled(nil, slog.LevelDebug) {
		t.Error("Debug 应被过滤")
	}
	if !h.Enabled(nil, slog.LevelInfo) || !h.Enabled(nil, slog.LevelError) {
		t.Error("Info/Error 应放行")
	}
}
