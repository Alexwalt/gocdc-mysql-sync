package applier

// 错误分类与表结构缓存测试。
//
// # 错误分类为什么值得单独测
//
// 分类错了的后果不是「报错」而是「报错的方式错了」，两种都很糟：
//
//   确定性失败被分成 5xx → 采集端无限重试同一个必然失败的语句，位点不推进，
//                          整条链路停摆，而且日志里只有一遍遍同样的失败
//   临时性失败被分成 4xx → 采集端直接退出，等人工介入，而实际只要重试一次
//                          就能过
//
// 这两种都不报「分类错了」，只表现为运维看到的现象与真实原因不一致。

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

// TestClassifyUnknownColumn 列不存在属于结构类，409 且清缓存。
//
// 清缓存是必须的：不清的话后续批次在 TTL 内仍用旧列清单，
// 运维补完 DDL 也看不到效果。
func TestClassifyUnknownColumn(t *testing.T) {
	s := newTestServer()
	// 先塞一条缓存，验证确实被清掉
	putMetaCache("db", "t", metaWithPK("id"))
	if _, ok := getMetaCache("db", "t", 3600, 3600); !ok {
		t.Fatal("前置条件：缓存应已写入")
	}

	err := s.classifyExecError(
		errors.New("Error 1054: Unknown column 'new_col' in 'field list'"),
		"db", "t", Op{})

	se, ok := err.(*ApplyError)
	if !ok {
		t.Fatalf("应返回 ApplyError，实际 %T", err)
	}
	if se.Code != 409 {
		t.Errorf("列不存在应为 409，实际 %d", se.Code)
	}
	if se.Reason != "ddl_mismatch" {
		t.Errorf("reason 应为 ddl_mismatch，实际 %s", se.Reason)
	}
	if _, ok := getMetaCache("db", "t", 3600, 3600); ok {
		t.Error("结构类错误必须清表结构缓存")
	}
}

// TestClassifyTableNotExist 表不存在也归结构类。
func TestClassifyTableNotExist(t *testing.T) {
	s := newTestServer()
	err := s.classifyExecError(
		errors.New("Error 1146: Table 'db.t' doesn't exist"), "db", "t", Op{})
	se := err.(*ApplyError)
	if se.Code != 409 || se.Reason != "ddl_mismatch" {
		t.Errorf("表不存在应为 409/ddl_mismatch，实际 %d/%s", se.Code, se.Reason)
	}
}

// TestClassifyDataErrors 各类数据错误都必须是 4xx（重试无用）。
//
// 这一组是「重试必然再失败」的典型：同样的数据再写一遍，结果不会变。
// 归成 5xx 会让采集端卡死在原地。
func TestClassifyDataErrors(t *testing.T) {
	s := newTestServer()
	cases := []string{
		"Error 1264: Out of range value for column 'uid'",
		"Error 1406: Data too long for column 'note'",
		"Error 1366: Incorrect decimal value: 'abc' for column 'amount'",
		"Error 1048: Column 'uid' cannot be null",
		"Error 1062: Duplicate entry '1' for key 'PRIMARY'",
		"Error 1292: Data truncated for column 'status'",
		"Error 3819: Check constraint 'c1' is violated",
	}
	for _, msg := range cases {
		err := s.classifyExecError(errors.New(msg), "db", "t", Op{})
		se, ok := err.(*ApplyError)
		if !ok {
			t.Errorf("%s：应返回 ApplyError", msg)
			continue
		}
		if se.Code != 409 {
			t.Errorf("%s：应为 409（重试无用），实际 %d", msg, se.Code)
		}
		if se.Reason != "bad_data" {
			t.Errorf("%s：reason 应为 bad_data，实际 %s", msg, se.Reason)
		}
	}
}

// TestClassifyDeadlock 死锁是临时性的，必须 5xx 让采集端重试。
//
// 归成 4xx 会让采集端直接退出等人工，而实际重试一次就过——
// 并发落库时死锁是正常现象，不是故障。
func TestClassifyDeadlock(t *testing.T) {
	s := newTestServer()
	err := s.classifyExecError(
		&fakeMySQLError{num: 1213, msg: "Deadlock found when trying to get lock"},
		"db", "t", Op{})
	se := err.(*ApplyError)
	if se.Code != 500 {
		t.Errorf("死锁应为 500（可重试），实际 %d", se.Code)
	}
	if se.Reason != "apply_failed" {
		t.Errorf("reason 应为 apply_failed，实际 %s", se.Reason)
	}
}

// TestClassifyLockWaitTimeout 锁等待超时同样是临时性。
func TestClassifyLockWaitTimeout(t *testing.T) {
	s := newTestServer()
	err := s.classifyExecError(
		errors.New("Error 1205: Lock wait timeout exceeded"), "db", "t", Op{})
	se := err.(*ApplyError)
	if se.Code != 500 {
		t.Errorf("锁等待超时应为 500（可重试），实际 %d", se.Code)
	}
}

// TestClassifyUnknownError 认不出的错误默认 500（宁可重试）。
//
// 默认值的选择有讲究：认不出时按可重试处理，因为「卡住」比「丢数据」好——
// 卡住有人会发现，丢数据不会。
func TestClassifyUnknownError(t *testing.T) {
	s := newTestServer()
	err := s.classifyExecError(errors.New("some weird driver error"), "db", "t", Op{})
	se := err.(*ApplyError)
	if se.Code != 500 {
		t.Errorf("未知错误应为 500，实际 %d", se.Code)
	}
}

// ---------------------------------------------------------------------------
// 表结构缓存 TTL
// ---------------------------------------------------------------------------

// TestMetaCacheHit 缓存命中时不重查。
func TestMetaCacheHit(t *testing.T) {
	InvalidateMeta()
	putMetaCache("db", "hit", metaWithPK("id"))

	m, ok := getMetaCache("db", "hit", 3600, 3600)
	if !ok {
		t.Fatal("应命中缓存")
	}
	if len(m.PK) != 1 || m.PK[0] != "id" {
		t.Errorf("缓存内容不对：%v", m.PK)
	}
}

// TestMetaCacheExpire 超过 TTL 后失效。
func TestMetaCacheExpire(t *testing.T) {
	InvalidateMeta()
	putMetaCache("db", "exp", metaWithPK("id"))

	// TTL 为 0 表示立即过期
	if _, ok := getMetaCache("db", "exp", 0, 0); ok {
		t.Error("TTL 为 0 时应立即过期")
	}
}

// TestMetaSuspiciousUsesShortTTL 可疑表用短 TTL，这是「补完 DDL 自愈」的关键。
//
// 原实现的问题：sink 收到源端 DDL 时清缓存，但那一刻目标库还没加列，
// 重读到的仍是旧结构并缓存 60 秒；运维随后执行 DDL，没有机制通知 sink
// 再清一次。表现为「目标库改好了、重启 tap 仍报缺列」。
//
// 短 TTL 让这件事自愈：最多 2 秒后自动重读。
func TestMetaSuspiciousUsesShortTTL(t *testing.T) {
	InvalidateMeta()
	putMetaCache("db", "susp", metaWithPK("id"))
	MarkMetaSuspicious("db", "susp")

	// 正常 TTL 3600 秒、问题 TTL 0 秒：可疑表应该立即过期
	if _, ok := getMetaCache("db", "susp", 3600, 0); ok {
		t.Error("可疑表应走短 TTL（0 秒即过期），实际命中长 TTL")
	}

	// 非可疑表仍走长 TTL
	putMetaCache("db", "normal", metaWithPK("id"))
	if _, ok := getMetaCache("db", "normal", 3600, 0); !ok {
		t.Error("正常表应走长 TTL")
	}
}

// TestMetaClearSuspicious 结构恢复正常后回到长 TTL。
//
// 不清的话会一直用短 TTL 反复打 information_schema，
// 一张高频表每秒几次，白白增加源库负担。
func TestMetaClearSuspicious(t *testing.T) {
	InvalidateMeta()
	putMetaCache("db", "c", metaWithPK("id"))
	MarkMetaSuspicious("db", "c")
	ClearMetaSuspicious("db", "c")

	// 短 TTL 0 秒已过期，但长 TTL 3600 秒应该命中
	if _, ok := getMetaCache("db", "c", 3600, 0); !ok {
		t.Error("清除可疑标记后应回到长 TTL")
	}
}

// TestPutMetaCachePreservesSuspicious 重读结构不能把可疑标记清掉。
//
// 重读本身不代表问题已解决——缺列与否要由使用方判定。
// 这里若重置为 false，短 TTL 就只生效一次，等于没修。
func TestPutMetaCachePreservesSuspicious(t *testing.T) {
	InvalidateMeta()
	putMetaCache("db", "p", metaWithPK("id"))
	MarkMetaSuspicious("db", "p")

	// 模拟一次重读后写回
	putMetaCache("db", "p", metaWithPK("id", "extra"))

	// 标记必须还在
	if _, ok := getMetaCache("db", "p", 3600, 0); ok {
		t.Error("重读后可疑标记不该丢失（应仍走短 TTL）")
	}
}

// TestInvalidateMeta 清空后所有表都不命中。
func TestInvalidateMeta(t *testing.T) {
	putMetaCache("db", "a", metaWithPK("id"))
	putMetaCache("db", "b", metaWithPK("id"))
	InvalidateMeta()

	for _, tbl := range []string{"a", "b"} {
		if _, ok := getMetaCache("db", tbl, 3600, 3600); ok {
			t.Errorf("%s 应已被清除", tbl)
		}
	}
}

// TestMetaCacheConcurrent 并发读写缓存不能 panic（map 并发写会直接崩）。
func TestMetaCacheConcurrent(t *testing.T) {
	InvalidateMeta()
	done := make(chan struct{})
	for i := 0; i < 8; i++ {
		go func(n int) {
			defer func() { done <- struct{}{} }()
			for j := 0; j < 200; j++ {
				putMetaCache("db", "con", metaWithPK("id"))
				getMetaCache("db", "con", 3600, 3600)
				MarkMetaSuspicious("db", "con")
				ClearMetaSuspicious("db", "con")
			}
		}(i)
	}
	for i := 0; i < 8; i++ {
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatal("并发访问缓存超时（可能死锁）")
		}
	}
}

// TestTableMetaHelpers 表结构辅助方法。
func TestTableMetaHelpers(t *testing.T) {
	m := &TableMeta{
		Columns: []ColumnMeta{
			{Name: "id", DataType: "bigint"},
			{Name: "v", DataType: "varchar"},
		},
		ColType:   map[string]string{"id": "bigint", "v": "varchar"},
		PK:        []string{"id"},
		Generated: map[string]bool{"v": true},
	}
	if !m.HasPK() {
		t.Error("有主键时应返回 true")
	}
	if !m.HasColumn("id") || m.HasColumn("nope") {
		t.Error("HasColumn 判断不对")
	}
	if !m.IsGenerated("v") || m.IsGenerated("id") {
		t.Error("IsGenerated 判断不对")
	}

	empty := &TableMeta{ColType: map[string]string{}, Generated: map[string]bool{}}
	if empty.HasPK() {
		t.Error("无主键时应返回 false")
	}
}

// ---------------------------------------------------------------------------
// 按错误码分类（主判据）
// ---------------------------------------------------------------------------

// TestClassifyByErrorCode 错误码是主判据，不依赖消息文本。
//
// 这一组用「消息里完全没有特征词」的错误来验证：只有错误码能认出来。
// 之前靠字符串匹配时，1048（cannot be null 小写）与 3819（is violated）
// 都漏了，确定性失败被归成 5xx，采集端会无限重试。
func TestClassifyByErrorCode(t *testing.T) {
	s := newTestServer()
	cases := []struct {
		num    uint16
		code   int
		reason string
		desc   string
	}{
		{1054, 409, "ddl_mismatch", "列不存在"},
		{1146, 409, "ddl_mismatch", "表不存在"},
		{1049, 409, "ddl_mismatch", "库不存在"},
		{1364, 409, "ddl_mismatch", "列无默认值"},
		{1264, 409, "bad_data", "数值越界"},
		{1406, 409, "bad_data", "数据超长"},
		{1366, 409, "bad_data", "非法值"},
		{1292, 409, "bad_data", "数据截断"},
		{1048, 409, "bad_data", "不能为 NULL"},
		{1062, 409, "bad_data", "唯一键冲突"},
		{1452, 409, "bad_data", "外键失败"},
		{3819, 409, "bad_data", "Check 约束"},
	}
	for _, c := range cases {
		// 消息刻意不含任何特征词，只能靠错误码判
		err := s.classifyExecError(&fakeMySQLError{num: c.num, msg: "opaque"},
			"db", "t", Op{})
		se, ok := err.(*ApplyError)
		if !ok {
			t.Errorf("%s(%d)：应返回 ApplyError", c.desc, c.num)
			continue
		}
		if se.Code != c.code {
			t.Errorf("%s(%d)：应为 %d，实际 %d", c.desc, c.num, c.code, se.Code)
		}
		if se.Reason != c.reason {
			t.Errorf("%s(%d)：reason 应为 %s，实际 %s", c.desc, c.num, c.reason, se.Reason)
		}
	}
}

// TestClassifyTransientByCode 临时性错误按错误码归 5xx。
func TestClassifyTransientByCode(t *testing.T) {
	s := newTestServer()
	for _, num := range []uint16{1213, 1205} {
		err := s.classifyExecError(&fakeMySQLError{num: num, msg: "opaque"},
			"db", "t", Op{})
		se := err.(*ApplyError)
		if se.Code != 500 {
			t.Errorf("错误码 %d 应为 500（可重试），实际 %d", num, se.Code)
		}
	}
}

// TestClassifyUnknownCodeFallsBack 未知错误码退回字符串匹配。
//
// 云数据库的网关、连接池中间件会把原始错误包一层，错误码丢失但消息保留。
// 这条路径必须仍然有效。
func TestClassifyUnknownCodeFallsBack(t *testing.T) {
	s := newTestServer()
	// 错误码 0（不是 MySQL 错误）+ 消息含特征词
	err := s.classifyExecError(errors.New("Error 1048: Column 'uid' cannot be null"),
		"db", "t", Op{})
	se := err.(*ApplyError)
	if se.Code != 409 || se.Reason != "bad_data" {
		t.Errorf("兜底路径应识别出 cannot be null，实际 %d/%s", se.Code, se.Reason)
	}
}

// TestClassifyCaseInsensitive 消息匹配不区分大小写。
//
// MySQL 的报错大小写不统一：Out of range 大写 O、cannot be null 小写 c。
// 用原文匹配漏过 1048。
func TestClassifyCaseInsensitive(t *testing.T) {
	s := newTestServer()
	cases := []string{
		"column 'x' CANNOT BE NULL",
		"COLUMN 'x' cannot be null",
		"Column 'x' Cannot Be Null",
		"out of RANGE value",
		"OUT OF RANGE VALUE",
	}
	for _, msg := range cases {
		err := s.classifyExecError(errors.New(msg), "db", "t", Op{})
		se := err.(*ApplyError)
		if se.Code != 409 {
			t.Errorf("%q 应被识别成 409，实际 %d", msg, se.Code)
		}
	}
}

// TestClassifyMySQL8Constraint MySQL 8 的 Check 约束报错是 "is violated"。
//
// 老写法 "constraint fails" 匹配不到，会归成 5xx 无限重试。
func TestClassifyMySQL8Constraint(t *testing.T) {
	s := newTestServer()
	err := s.classifyExecError(
		errors.New("Check constraint 't_chk_1' is violated."), "db", "t", Op{})
	se := err.(*ApplyError)
	if se.Code != 409 {
		t.Errorf("Check 约束应归 409，实际 %d", se.Code)
	}
}

// ---------------------------------------------------------------------------
// 外键冲突键
// ---------------------------------------------------------------------------

// TestFKValueMatchesParentKey 外键算出的父行键必须与父表自身的键格式一致。
//
// 这是隔离能否生效的命门：两边只要差一个字符（比如分隔符不同、列顺序不同），
// 键就拼不到一起，父子事务照样并行，加这个逻辑等于白做。
func TestFKValueMatchesParentKey(t *testing.T) {
	fk := ForeignKey{
		Name: "fk_item_order", Columns: []string{"order_id"},
		RefTable: "t_order", RefCols: []string{"id"},
	}
	row := map[string]any{"id": int64(1001), "order_id": int64(555)}

	childKey, ok := fkValue(row, fk)
	if !ok {
		t.Fatal("应能取到外键值")
	}

	// 父表自己算键的方式：按主键列顺序、\x00 连接
	parentKey := strings.Join([]string{fmt.Sprintf("%v", int64(555))}, "\x00")

	if childKey != parentKey {
		t.Fatalf("键格式不一致：子表算出 %q，父表是 %q", childKey, parentKey)
	}
}

// TestFKValueMissingColumn 外键列缺失时必须返回 false（调用方退回独占）。
func TestFKValueMissingColumn(t *testing.T) {
	fk := ForeignKey{Columns: []string{"order_id"}, RefTable: "t_order"}
	if _, ok := fkValue(map[string]any{"id": int64(1)}, fk); ok {
		t.Fatal("列缺失时应返回 false")
	}
	if _, ok := fkValue(map[string]any{"order_id": nil}, fk); ok {
		t.Fatal("值为 NULL 时应返回 false")
	}
}

// TestFKValueComposite 复合外键按列顺序拼接。
func TestFKValueComposite(t *testing.T) {
	fk := ForeignKey{
		Columns: []string{"a", "b"}, RefTable: "parent",
		RefCols: []string{"x", "y"},
	}
	got, ok := fkValue(map[string]any{"a": int64(1), "b": int64(2)}, fk)
	if !ok {
		t.Fatal("应能取到复合外键")
	}
	if got != "1\x002" {
		t.Fatalf("复合键拼接不对：%q", got)
	}
}
