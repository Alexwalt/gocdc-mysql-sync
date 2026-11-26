package source

// go-mysql 的日志接口是标准库 log/slog。默认输出是 `2026/11/25 14:02:48 INFO ...`
// （UTC、无 [组件] 前缀），与业务日志混在一起时格式和时区都不一致。这里注入一个
// Handler，把它接到本包的 logLine：同一时区、同一 [cdc-sync][级别] 前缀。

import (
	"context"
	"log/slog"
	"strings"
)

// slogHandler 把 slog 记录转成本包日志格式。
type slogHandler struct {
	level slog.Level
	attrs []slog.Attr
}

// NewSlogLogger 构造给 go-mysql 用的 logger。
func NewSlogLogger(level slog.Level) *slog.Logger {
	return slog.New(&slogHandler{level: level})
}

func (h *slogHandler) Enabled(_ context.Context, l slog.Level) bool { return l >= h.level }

func (h *slogHandler) WithAttrs(as []slog.Attr) slog.Handler {
	cp := &slogHandler{level: h.level}
	cp.attrs = append(append([]slog.Attr{}, h.attrs...), as...)
	return cp
}

func (h *slogHandler) WithGroup(string) slog.Handler { return h }

func (h *slogHandler) Handle(_ context.Context, r slog.Record) error {
	var b strings.Builder
	b.WriteString(r.Message)
	for _, a := range h.attrs {
		appendAttr(&b, a)
	}
	r.Attrs(func(a slog.Attr) bool {
		appendAttr(&b, a)
		return true
	})
	msg := b.String()

	switch {
	case r.Level >= slog.LevelError:
		LogErr("%s", msg)
	case r.Level >= slog.LevelWarn:
		LogWarn("%s", msg)
	default:
		Log("%s", msg)
	}
	return nil
}

// appendAttr 追加键值。config 属性整体丢弃：那是 BinlogSyncerConfig，
// 里面有源库密码，不能进日志。
func appendAttr(b *strings.Builder, a slog.Attr) {
	if a.Key == "" || a.Key == "config" {
		return
	}
	v := a.Value.Resolve()
	b.WriteString(" ")
	b.WriteString(a.Key)
	b.WriteString("=")
	b.WriteString(v.String())
}
