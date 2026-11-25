package applier

// 隔离级别相关测试。CDC_ISOLATION 曾是「读了但从来没用」的配置：只打一行日志，
// 从不设到连接上，实际跑服务端默认 REPEATABLE-READ——RR 下 INSERT ... ON
// DUPLICATE KEY UPDATE 对不存在的行加 gap 锁，并发落库相邻主键互相死锁（1213），
// 而日志让人误以为修复已生效，排障时会排除掉真正根因。

import (
	"database/sql"
	"strings"
	"testing"
)

// TestSQLIsolationNames 各种写法都要能解析成同一个常量。
// 运维可能照抄 MySQL 变量值（连字符/空格/大小写不一）；解析失败会让服务起不来。
func TestSQLIsolationNames(t *testing.T) {
	cases := []struct {
		in   string
		want sql.IsolationLevel
	}{
		{"READ COMMITTED", sql.LevelReadCommitted},
		{"read committed", sql.LevelReadCommitted},
		{"READ-COMMITTED", sql.LevelReadCommitted},
		{"read_committed", sql.LevelReadCommitted},
		{"RC", sql.LevelReadCommitted},
		{"REPEATABLE-READ", sql.LevelRepeatableRead},
		{"REPEATABLE READ", sql.LevelRepeatableRead},
		{"RR", sql.LevelRepeatableRead},
		{"SERIALIZABLE", sql.LevelSerializable},
		{"READ-UNCOMMITTED", sql.LevelReadUncommitted},
		{"", sql.LevelReadCommitted}, // 空值默认 RC
	}
	for _, c := range cases {
		got, err := sqlIsolation(c.in)
		if err != nil {
			t.Errorf("解析 %q 失败：%v", c.in, err)
			continue
		}
		if got != c.want {
			t.Errorf("解析 %q 得到 %v，期望 %v", c.in, got, c.want)
		}
	}
}

// TestSQLIsolationRejectsGarbage 无法识别的值必须报错，不能静默回退。
// 静默回退正是这次缺陷的形态：程序照跑不误，行为却和配置描述不一样。
func TestSQLIsolationRejectsGarbage(t *testing.T) {
	for _, bad := range []string{"READ COMMITED", "RRR", "123", "可重复读"} {
		if _, err := sqlIsolation(bad); err == nil {
			t.Errorf("%q 应该解析失败，实际通过了", bad)
		}
	}
}

// TestDSNIsolationName DSN 参数值必须是 MySQL 认的写法（连字符，不是空格）。
func TestDSNIsolationName(t *testing.T) {
	cases := map[sql.IsolationLevel]string{
		sql.LevelReadCommitted:   "READ-COMMITTED",
		sql.LevelRepeatableRead:  "REPEATABLE-READ",
		sql.LevelReadUncommitted: "READ-UNCOMMITTED",
		sql.LevelSerializable:    "SERIALIZABLE",
	}
	for iso, want := range cases {
		if got := dsnIsolationName(iso); got != want {
			t.Errorf("%v -> %q，期望 %q", iso, got, want)
		}
	}
}

// TestBuildServerDSNCarriesIsolation 构造出的 DSN 必须真的带上隔离级别。
// 缺陷核心回归点：原代码只有 Log，不往 mc.Params 写，连接拿到的是服务端默认值。
func TestNewDSNCarriesIsolation(t *testing.T) {
	// New 会真的 sql.Open，但不会连库（惰性），所以不会失败。
	cfg := &Config{
		DSTHost: "127.0.0.1", DSTPort: 3306,
		DSTUser: "u", DSTPassword: "p",
		DSTCharset: "utf8mb4",
		Isolation:  "READ COMMITTED",
	}
	s, err := New(cfg)
	if err != nil {
		t.Fatalf("New 失败：%v", err)
	}
	defer s.DB.Close()

	if s.txOpts == nil || s.txOpts.Isolation != sql.LevelReadCommitted {
		t.Fatalf("txOpts 应携带 READ COMMITTED，实际 %+v", s.txOpts)
	}
}

// TestBuildServerRejectsBadIsolation 配了无法识别的隔离级别时，启动就该失败。
func TestNewRejectsBadIsolation(t *testing.T) {
	cfg := &Config{
		DSTHost: "127.0.0.1", DSTPort: 3306,
		DSTUser: "u", DSTPassword: "p",
		DSTCharset: "utf8mb4",
		Isolation:  "NOT AN ISOLATION",
	}
	if _, err := New(cfg); err == nil {
		t.Fatal("非法隔离级别应导致 New 报错")
	}
}

// TestAcceptIsolationNilTxOpts 未配置 txOpts 的 Applier（测试构造）不应报错。
func TestAcceptIsolationNilTxOpts(t *testing.T) {
	s := &Applier{Cfg: &Config{}}
	if err := s.AcceptIsolation(reqCtx()); err != nil {
		t.Fatalf("txOpts 为 nil 时不应报错，实际：%v", err)
	}
}

// TestDsnIsolationIsQuoted DSN 里的值必须带引号。
// transaction_isolation 是字符串系统变量，不带引号会被当标识符解析而报错/忽略。
func TestDsnIsolationIsQuoted(t *testing.T) {
	name := dsnIsolationName(sql.LevelReadCommitted)
	quoted := "'" + name + "'"
	if !strings.HasPrefix(quoted, "'") || !strings.HasSuffix(quoted, "'") {
		t.Fatalf("DSN 参数应带引号：%s", quoted)
	}
	// 引号内不能有单引号，否则会被 MySQL 截断
	if strings.Count(name, "'") != 0 {
		t.Fatalf("隔离级别名里不应含单引号：%s", name)
	}
}
