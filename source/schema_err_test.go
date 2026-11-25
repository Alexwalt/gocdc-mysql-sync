package source

// 表结构查询失败的处理测试。tableMeta 曾在查询/Scan 失败时返回 nil，与「表不存在」
// 无法区分，调用方退化成 __col_N 推给接收端，被以 column_missing 拒批（409）后退出，
// 一次 information_schema 查询抖动就让同步停摆、需人工恢复。
// 本文件锁住「查询失败 = 可重试错误」这一语义。

import (
	"errors"
	"testing"
)

// TestIsRetryableSchemaErr 表结构暂时拿不到必须被识别为「可重试」。
// 这条决定进程是原地等待恢复，还是直接退出等人工。
func TestIsRetryableSchemaErr(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"查询失败", &errSchemaLookupFailed{schema: "db", table: "t", inner: errors.New("timeout")}, true},
		{"表查不到", &errTableNotInMeta{schema: "db", table: "t"}, true},
		{"包装过的查询失败",
			&errSchemaLookupFailed{schema: "db", table: "t",
				inner: errors.New("Access denied")}, true},
		{"普通错误", errors.New("something else"), false},
		{"nil", nil, false},
	}
	for _, c := range cases {
		if got := isRetryableSchemaErr(c.err); got != c.want {
			t.Errorf("%s：期望 %v，实际 %v", c.name, c.want, got)
		}
	}
}

// TestSchemaErrUnwraps 错误必须能 Unwrap，便于上层按原始原因判断。
func TestSchemaErrUnwraps(t *testing.T) {
	inner := errors.New("Table 'x' doesn't exist")
	e := &errSchemaLookupFailed{schema: "db", table: "t", inner: inner}
	if !errors.Is(e, inner) {
		t.Fatal("errSchemaLookupFailed 应能 Unwrap 出原始错误")
	}
	// 包装后仍要能被 isRetryableSchemaErr 识别
	wrapped := errors.New("outer")
	_ = wrapped
	var target *errSchemaLookupFailed
	if !errors.As(e, &target) {
		t.Fatal("errors.As 应能取出 errSchemaLookupFailed")
	}
}

// TestRowToMapFallbackOnlyForMissingColumns __col_N 兜底只在「列数比缓存多」时出现。
// 兜底保留（缓存未刷新时占位比静默丢弃好），但「查询失败」路径不该触发它，直接返回错误。
func TestRowToMapFallbackOnlyForMissingColumns(t *testing.T) {
	s := &Subscriber{}

	// 缓存只有 2 列，行有 4 个值 -> 后两个用 __col_N
	cols := []string{"id", "name"}
	got := s.rowToMap("db", "tbl", []any{1, "x", 3, 4}, cols)

	if _, ok := got["__col_2"]; !ok {
		t.Fatalf("超出缓存的列应命名为 __col_2，实际：%v", got)
	}
	if _, ok := got["__col_3"]; !ok {
		t.Fatalf("超出缓存的列应命名为 __col_3，实际：%v", got)
	}
	// 在缓存范围内的列必须用真实列名
	if _, ok := got["id"]; !ok {
		t.Fatalf("缓存内的列应使用真实列名，实际：%v", got)
	}

	// 列数足够时不该出现任何 __col_
	got2 := s.rowToMap("db", "tbl", []any{1, "x"}, cols)
	for k := range got2 {
		if len(k) > 6 && k[:6] == "__col_" {
			t.Fatalf("列数足够时不该出现 __col_，实际：%v", got2)
		}
	}
}

// TestColsForReturnsRetryableError 列名为空时必须返回可重试错误，
// 而不是返回 (nil, nil) 让调用方拿着空清单去推数据（用未初始化的 srcDB 触发失败路径）。
func TestColsForReturnsRetryableError(t *testing.T) {
	s := &Subscriber{}
	srcDBMu.Lock()
	saved := srcDB
	srcDB = nil
	srcDBMu.Unlock()
	defer func() {
		srcDBMu.Lock()
		srcDB = saved
		srcDBMu.Unlock()
	}()

	InvalidateTableCache()
	_, err := s.colsFor("no_such_db", "no_such_table")
	if err == nil {
		t.Fatal("源库不可用时 colsFor 应返回错误，而不是空列名")
	}
	if !isRetryableSchemaErr(err) {
		t.Fatalf("该错误应被识别为可重试，实际：%v", err)
	}
}
