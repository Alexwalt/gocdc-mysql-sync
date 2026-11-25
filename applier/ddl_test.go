package applier

// DDL 执行测试：拆分、幂等容错、错误分类。
//
// # 需求（2026-11-17）
//
// sink 从「只记录 DDL」改为「在目标库执行 DDL」。这里测的是执行层：
//   - 多语句拆分（跳过引号/反引号内的分号）
//   - 幂等：目标已是期望状态时视为成功（重放不卡死）
//   - 真错误上抛（让链路停下等人工）

import (
	"testing"

	"github.com/go-sql-driver/mysql"
)

// TestSplitDDLStatements 单条与多条。
func TestSplitDDLStatements(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want []string
	}{
		{
			name: "单条无分号",
			in:   "CREATE TABLE t (id INT)",
			want: []string{"CREATE TABLE t (id INT)"},
		},
		{
			name: "单条带分号",
			in:   "CREATE TABLE t (id INT);",
			want: []string{"CREATE TABLE t (id INT)"},
		},
		{
			name: "两条",
			in:   "CREATE TABLE a (id INT); CREATE TABLE b (id INT)",
			want: []string{"CREATE TABLE a (id INT)", "CREATE TABLE b (id INT)"},
		},
		{
			name: "空串",
			in:   "   ",
			want: nil,
		},
		{
			name: "只有分号",
			in:   ";;;",
			want: nil,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := splitDDLStatements(c.in)
			if len(got) != len(c.want) {
				t.Fatalf("拆出 %d 条，期望 %d：%v", len(got), len(c.want), got)
			}
			for i := range c.want {
				if got[i] != c.want[i] {
					t.Errorf("第 %d 条 %q，期望 %q", i, got[i], c.want[i])
				}
			}
		})
	}
}

// TestSplitDDLStatementsQuoted 引号/反引号内的分号不能当分隔符。
//
// 这是最容易写错的地方：DEFAULT ';' 或注释里的分号会把语句拆坏。
func TestSplitDDLStatementsQuoted(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want int
	}{
		{"单引号内分号", "CREATE TABLE t (c VARCHAR(10) DEFAULT ';')", 1},
		{"双引号内分号", `CREATE TABLE t (c VARCHAR(10) DEFAULT ";")`, 1},
		{"反引号内含分号", "CREATE TABLE `a;b` (id INT)", 1},
		{"两条中间有引号分号",
			"CREATE TABLE a (c VARCHAR(5) DEFAULT ';'); CREATE TABLE b (id INT)", 2},
		{"转义引号",
			`ALTER TABLE t COMMENT 'it\'s ok; really'`, 1},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := splitDDLStatements(c.in)
			if len(got) != c.want {
				t.Errorf("拆出 %d 条，期望 %d：%v", len(got), c.want, got)
			}
		})
	}
}

// TestSplitDDLStatementsKeepsContent 拆分不改内容。
func TestSplitDDLStatementsKeepsContent(t *testing.T) {
	in := "CREATE TABLE t (\n  id INT,\n  name VARCHAR(20)\n) ENGINE=InnoDB"
	got := splitDDLStatements(in)
	if len(got) != 1 {
		t.Fatalf("应 1 条，实际 %d", len(got))
	}
	if got[0] != in {
		t.Errorf("内容变了：\n原: %q\n新: %q", in, got[0])
	}
}

// TestIsBenignDDLError 幂等错误识别。
//
// 重放（重启、网络重试）会让同一条 DDL 到达多次。若「表已存在」
// 这类错误也上抛，链路会卡死在一条已经生效的 DDL 上。
func TestIsBenignDDLError(t *testing.T) {
	benign := []uint16{
		1050, // Table already exists
		1007, // Database already exists
		1061, // Duplicate key name
		1060, // Duplicate column name
		1091, // Can't DROP; check that column/key exists
	}
	for _, code := range benign {
		err := &mysql.MySQLError{Number: code, Message: "x"}
		if !isBenignDDLError(err, "x") {
			t.Errorf("错误码 %d 应视为可忽略（幂等）", code)
		}
	}

	// 真错误不能被当成可忽略
	fatal := []uint16{
		1064, // 语法错误
		1142, // 权限不足
		1215, // 外键约束失败
		1062, // 唯一键冲突（数据问题，不是 DDL 幂等）
		1054, // 列不存在
	}
	for _, code := range fatal {
		err := &mysql.MySQLError{Number: code, Message: "x"}
		if isBenignDDLError(err, "x") {
			t.Errorf("错误码 %d 是真实错误，不该被忽略", code)
		}
	}

	// 非 MySQL 错误
	if isBenignDDLError(errString("some error"), "x") {
		t.Error("普通错误不该被忽略")
	}
	if isBenignDDLError(nil, "x") {
		t.Error("nil 不该被忽略（调用方应判空）")
	}
}

// TestClipSQLText 日志截断。
func TestClipSQLText(t *testing.T) {
	short := "CREATE TABLE t (id INT)"
	if got := clipSQLText(short, 100); got != short {
		t.Errorf("短 SQL 不该截断，实际 %q", got)
	}

	long := "CREATE TABLE `very_long_table_name` (\n  id BIGINT,\n  " +
		"name VARCHAR(255) DEFAULT NULL\n) ENGINE=InnoDB"
	got := clipSQLText(long, 30)
	if len(got) > 34 {
		t.Errorf("应截断到 30 左右，实际长度 %d：%q", len(got), got)
	}
	// 换行应被替换成空格，避免日志被多行撑破
	for _, c := range got {
		if c == '\n' {
			t.Errorf("截断后不该有换行：%q", got)
			break
		}
	}
}

// TestIsDDLInBatch 判断批次里是否含 DDL。
func TestIsDDLInBatch(t *testing.T) {
	pure := []Op{
		{"op": "c", "schema": "s", "table": "t", "row": map[string]any{"id": 1}},
		{"op": "u", "schema": "s", "table": "t", "row": map[string]any{"id": 1}},
	}
	if IsDDLInBatch(pure) {
		t.Error("纯数据批次不该判为含 DDL")
	}

	withDDL := append(pure, Op{"op": "ddl", "sql": "ALTER TABLE t ADD c INT"})
	if !IsDDLInBatch(withDDL) {
		t.Error("含 ddl 的批次应判为含 DDL")
	}

	onlyDDL := []Op{{"op": "ddl", "sql": "CREATE TABLE t (id INT)"}}
	if !IsDDLInBatch(onlyDDL) {
		t.Error("只有 DDL 的批次应判为含 DDL")
	}

	if IsDDLInBatch(nil) {
		t.Error("空批次不该判为含 DDL")
	}
}

// errString 测试用的简单错误类型。
type errString string

func (e errString) Error() string { return string(e) }
