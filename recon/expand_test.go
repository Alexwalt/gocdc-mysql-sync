package recon

// 表名通配符展开的测试。
//
// 展开逻辑有几个容易错的点，都在这里锁住：
//   - `库.*` 匹配全部，`库.前缀*` 只匹配前缀
//   - 一条都没匹配上时**必须报错**，不能静默返回空（否则对账"成功"但什么都没查）
//   - 去重：`库.*` 与 `库.表` 同时给时不能对同一张表跑两次
//   - 精确匹配不查库（保持原有行为，表不存在时由 ReconTable 报错）

import (
	"errors"
	"strings"
	"testing"

	core "github.com/alexwalt/gocdc-mysql-sync/common"
)

// fakeSide 只实现 ListTables，其余方法用不到。
type fakeSide struct {
	tables map[string][]TableInfo // 库名 → 表清单
	err    error
	called []string // 记录被查过的库，验证「精确匹配不查库」
}

func (f *fakeSide) Label() string { return "fake" }
func (f *fakeSide) Close()        {}
func (f *fakeSide) TableMeta(db, table string) ([]core.Column, []string, error) {
	return nil, nil, errors.New("not used")
}
func (f *fakeSide) Schema(db, table string) ([]ColumnDef, error) {
	return nil, errors.New("not used")
}
func (f *fakeSide) MinMaxPK(db, table, pk string) (*int64, *int64, int64, error) {
	return nil, nil, 0, errors.New("not used")
}
func (f *fakeSide) Fingerprint(db, table, pk string, b []core.Bucket) ([]BucketFP, error) {
	return nil, errors.New("not used")
}
func (f *fakeSide) Rows(db, table, pk string, lo, hi int64, limit int) (map[string]int64, error) {
	return nil, errors.New("not used")
}
func (f *fakeSide) ListTables(db string) ([]TableInfo, error) {
	f.called = append(f.called, db)
	if f.err != nil {
		return nil, f.err
	}
	return f.tables[db], nil
}

func newFake() *fakeSide {
	return &fakeSide{tables: map[string][]TableInfo{
		"app_db": {
			{Table: "t_user", PK: "id", PKType: "bigint", Rows: 47603},
			{Table: "t_order", PK: "id", PKType: "bigint", Rows: 1200},
			{Table: "t_order_item", PK: "id", PKType: "bigint", Rows: 3400},
			{Table: "t_sys_config", PK: "cfg_id", PKType: "int", Rows: 50},
		},
		"other_db": {
			{Table: "t_card", PK: "id", PKType: "bigint", Rows: 900},
		},
	}}
}

// TestExpandStarMatchesAll `库.*` 展开成该库全部可对账的表。
func TestExpandStarMatchesAll(t *testing.T) {
	s := newFake()
	got, err := ExpandTableSpec([]string{"app_db.*"}, s)
	if err != nil {
		t.Fatalf("展开失败：%v", err)
	}
	if len(got) != 4 {
		t.Fatalf("期望 4 张表，实际 %d：%v", len(got), SortedTableNames(got))
	}
	names := SortedTableNames(got)
	want := []string{"app_db.t_order", "app_db.t_order_item", "app_db.t_sys_config", "app_db.t_user"}
	for i := range want {
		if names[i] != want[i] {
			t.Errorf("第 %d 张：期望 %s，实际 %s", i, want[i], names[i])
		}
	}
	// 主键名要带回（t_sys_config 的主键是 cfg_id 不是 id）
	for _, sp := range got {
		if sp.Table == "t_sys_config" && sp.PK != "cfg_id" {
			t.Errorf("t_sys_config 的主键应为 cfg_id，实际 %q", sp.PK)
		}
		if !sp.Expanded {
			t.Errorf("%s.Expanded 应为 true", sp.Table)
		}
	}
}

// TestExpandPrefixWildcard `库.前缀*` 只匹配前缀。
func TestExpandPrefixWildcard(t *testing.T) {
	s := newFake()
	got, err := ExpandTableSpec([]string{"app_db.t_order*"}, s)
	if err != nil {
		t.Fatalf("展开失败：%v", err)
	}
	// t_order 和 t_order_item 都匹配，t_user / t_sys_config 不匹配
	if len(got) != 2 {
		t.Fatalf("期望 2 张表，实际 %d：%v", len(got), SortedTableNames(got))
	}
	names := SortedTableNames(got)
	if names[0] != "app_db.t_order" || names[1] != "app_db.t_order_item" {
		t.Errorf("匹配结果不对：%v", names)
	}
}

// TestExpandExactNoQuery 精确匹配不查库。
//
// 这是保留原有行为的关键：精确匹配时如果表不存在，应该由
// ReconTable 报出「表不存在」的具体错误，而不是在展开阶段
// 静默丢掉。而且几十张精确表没必要为此多查一次库。
func TestExpandExactNoQuery(t *testing.T) {
	s := newFake()
	got, err := ExpandTableSpec([]string{"app_db.t_user", "app_db.not_exist"}, s)
	if err != nil {
		t.Fatalf("展开失败：%v", err)
	}
	if len(got) != 2 {
		t.Fatalf("期望 2 张表（不校验存在性），实际 %d", len(got))
	}
	if len(s.called) != 0 {
		t.Errorf("精确匹配不该查库，实际查了：%v", s.called)
	}
	for _, sp := range got {
		if sp.Expanded {
			t.Errorf("精确匹配的 Expanded 应为 false")
		}
		if sp.PK != "" {
			t.Errorf("精确匹配不该预设主键（用命令行 --pk），实际 %q", sp.PK)
		}
	}
}

// TestExpandNoMatchIsError 一条都没匹配上必须报错。
//
// 静默返回空清单是最危险的：对账会「成功」退出、报告里没有任何表，
// 而实际上什么都没检查。用户以为数据对，其实压根没对。
func TestExpandNoMatchIsError(t *testing.T) {
	s := newFake()
	_, err := ExpandTableSpec([]string{"app_db.no_such_prefix*"}, s)
	if err == nil {
		t.Fatal("零匹配时应报错，而不是返回空清单")
	}
	if !strings.Contains(err.Error(), "没有匹配到") {
		t.Errorf("错误信息应说明零匹配，实际：%v", err)
	}
	// 错误里要带库里有几张可对账表，便于判断是库名错还是确实没表
	if !strings.Contains(err.Error(), "4") {
		t.Errorf("错误信息应说明该库有几张可对账表，实际：%v", err)
	}
}

// TestExpandEmptyDBIsError 库里一张可对账的表都没有时也要报错。
func TestExpandEmptyDBIsError(t *testing.T) {
	s := &fakeSide{tables: map[string][]TableInfo{"empty_db": {}}}
	_, err := ExpandTableSpec([]string{"empty_db.*"}, s)
	if err == nil {
		t.Fatal("空库展开应报错")
	}
}

// TestExpandDedup 通配符与精确写法重叠时去重。
func TestExpandDedup(t *testing.T) {
	s := newFake()
	got, err := ExpandTableSpec([]string{"app_db.t_user", "app_db.*"}, s)
	if err != nil {
		t.Fatalf("展开失败：%v", err)
	}
	// t_user 只出现一次，加另外 3 张 = 4
	if len(got) != 4 {
		t.Fatalf("期望去重后 4 张，实际 %d：%v", len(got), SortedTableNames(got))
	}
	cnt := 0
	for _, sp := range got {
		if sp.Table == "t_user" {
			cnt++
		}
	}
	if cnt != 1 {
		t.Errorf("t_user 出现了 %d 次，应去重成 1 次", cnt)
	}
}

// TestExpandMultiDB 多个不同库的通配符。
func TestExpandMultiDB(t *testing.T) {
	s := newFake()
	got, err := ExpandTableSpec([]string{"app_db.t_user", "other_db.*"}, s)
	if err != nil {
		t.Fatalf("展开失败：%v", err)
	}
	if len(got) != 2 {
		t.Fatalf("期望 2 张表，实际 %d：%v", len(got), SortedTableNames(got))
	}
	// 只有 other_db 被查过（app_db 是精确匹配）
	if len(s.called) != 1 || s.called[0] != "other_db" {
		t.Errorf("应只查 other_db，实际查了：%v", s.called)
	}
}

// TestExpandCachesPerDB 同一个库的多个通配符只查一次。
func TestExpandCachesPerDB(t *testing.T) {
	s := newFake()
	_, err := ExpandTableSpec([]string{"app_db.t_o*", "app_db.t_u*"}, s)
	if err != nil {
		t.Fatalf("展开失败：%v", err)
	}
	if len(s.called) != 1 {
		t.Errorf("同一个库应只查一次，实际查了 %d 次：%v", len(s.called), s.called)
	}
}

// TestExpandListTablesError 查表清单失败要向上传递。
func TestExpandListTablesError(t *testing.T) {
	s := newFake()
	s.err = errors.New("连接超时")
	_, err := ExpandTableSpec([]string{"app_db.*"}, s)
	if err == nil {
		t.Fatal("查表清单失败时应报错")
	}
	if !strings.Contains(err.Error(), "连接超时") {
		t.Errorf("错误应包含底层原因，实际：%v", err)
	}
}

// TestExpandBadSpec 格式错误要报错。
func TestExpandBadSpec(t *testing.T) {
	s := newFake()
	bad := []string{"no_dot", ".t_user", "app_db.", "*"}
	for _, b := range bad {
		if _, err := ExpandTableSpec([]string{b}, s); err == nil {
			t.Errorf("%q 应报错", b)
		}
	}
}

// TestExpandSkipsEmpty 空串跳过（逗号分隔常见 "a,,b"）。
func TestExpandSkipsEmpty(t *testing.T) {
	s := newFake()
	got, err := ExpandTableSpec([]string{"", "  ", "app_db.t_user", ""}, s)
	if err != nil {
		t.Fatalf("展开失败：%v", err)
	}
	if len(got) != 1 {
		t.Errorf("期望 1 张表，实际 %d", len(got))
	}
}

// TestHasWildcard 通配符判定。
func TestHasWildcard(t *testing.T) {
	cases := map[string]bool{
		"app_db.*":         true,
		"app_db.t_order*":  true,
		"app_db.t_user":    false,
		"app_db.t_user_id": false,
	}
	for spec, want := range cases {
		if got := HasWildcard(spec); got != want {
			t.Errorf("HasWildcard(%q) = %v，期望 %v", spec, got, want)
		}
	}
}

// TestSplitSpecUsesFirstDot 用第一个点分割，不是最后一个。
//
// 表名里出现点虽然罕见，但用最后一个点会在 "db.a.b" 时把库名解析成
// "db.a"，导致查不到库。
func TestSplitSpecUsesFirstDot(t *testing.T) {
	db, table, ok := splitSpec("app_db.t_user")
	if !ok || db != "app_db" || table != "t_user" {
		t.Errorf("splitSpec 结果不对：db=%q table=%q ok=%v", db, table, ok)
	}
	db, table, ok = splitSpec("app_db.a.b")
	if !ok || db != "app_db" || table != "a.b" {
		t.Errorf("带点的表名解析不对：db=%q table=%q", db, table)
	}
}

// TestSortedTableNames 结果排序稳定（报告里顺序不能每次不同）。
func TestSortedTableNames(t *testing.T) {
	specs := []TableSpec{
		{DB: "b", Table: "z"}, {DB: "a", Table: "y"}, {DB: "a", Table: "x"},
	}
	got := SortedTableNames(specs)
	want := []string{"a.x", "a.y", "b.z"}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("排序不对：%v", got)
			break
		}
	}
}
