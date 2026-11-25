package applier

// 直连落地实现的纯逻辑测试：记录类型转换、错误分类、退避序列。

import (
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/alexwalt/gocdc-mysql-sync/source"
)

// Local 必须满足订阅器的落地接口。
var _ source.BatchApplier = (*Local)(nil)

// TestToOpsKeepsNumberTypes 记录经 JSON 往返后数字仍是 json.Number，
// 与报文解码路径一致——BindValue 的分支依赖这个类型。
func TestToOpsKeepsNumberTypes(t *testing.T) {
	recs := []source.Rec{{
		"op":     "u",
		"schema": "app_db",
		"table":  "t_order",
		"pos":    "f:1",
		"row": map[string]any{
			"id":     uint64(9007199254740993), // 2^53+1
			"amount": "4369.43",
		},
	}}
	ops, err := toOps(recs)
	if err != nil {
		t.Fatalf("转换失败：%v", err)
	}
	if len(ops) != 1 || ops[0]["op"] != "u" || ops[0]["schema"] != "app_db" {
		t.Fatalf("字段丢失：%+v", ops)
	}
	row, ok := ops[0]["row"].(map[string]any)
	if !ok {
		t.Fatalf("row 应是 map，实际 %T", ops[0]["row"])
	}
	num, ok := row["id"].(json.Number)
	if !ok {
		t.Fatalf("大整型应是 json.Number，实际 %T", row["id"])
	}
	if num.String() != "9007199254740993" {
		t.Fatalf("大整型被截断：%s", num.String())
	}
}

// TestFatalFrom 4xx 业务错误是确定性失败，5xx 与普通错误可重试。
func TestFatalFrom(t *testing.T) {
	cases := []struct {
		err   error
		fatal bool
	}{
		{NewApplyError(400, "bad_op", "x"), true},
		{NewApplyError(409, "no_pk", "x"), true},
		{NewApplyError(500, "apply_failed", "x"), false},
		{errors.New("connection refused"), false},
		{fmt.Errorf("包装：%w", NewApplyError(409, "bad_data", "x")), true},
		{nil, false},
	}
	for _, c := range cases {
		got := fatalFrom(c.err)
		if (got != nil) != c.fatal {
			t.Errorf("fatalFrom(%v) = %v，期望 fatal=%v", c.err, got, c.fatal)
		}
	}
}

// TestRetryDelaySequence 退避 1,2,4,8,16,32,60,60...，且不溢出。
func TestRetryDelaySequence(t *testing.T) {
	want := []time.Duration{
		1 * time.Second, 2 * time.Second, 4 * time.Second,
		8 * time.Second, 16 * time.Second, 32 * time.Second,
		60 * time.Second, 60 * time.Second,
	}
	for i, w := range want {
		if got := retryDelay(int64(i + 1)); got != w {
			t.Errorf("第 %d 次退避应为 %v，实际 %v", i+1, w, got)
		}
	}
	for _, attempt := range []int64{100, 1000} {
		if d := retryDelay(attempt); d != 60*time.Second {
			t.Errorf("attempt=%d 应封顶 60s，实际 %v", attempt, d)
		}
	}
	if d := retryDelay(0); d <= 0 {
		t.Errorf("attempt=0 应返回正数，实际 %v", d)
	}
}

// TestCountResultDuplicate 幂等命中要计入 duplicate，否则面板永远显示 0。
func TestCountResultDuplicate(t *testing.T) {
	CurrentStats = &Stats{}
	l := &Local{}
	l.countResult(&ApplyResult{Status: "duplicate"})
	l.countResult(&ApplyResult{Status: "applied"})
	l.countResult(nil)
	if got := CurrentStats.Snapshot().Duplicate; got != 1 {
		t.Errorf("duplicate 应计 1，实际 %d", got)
	}
}
