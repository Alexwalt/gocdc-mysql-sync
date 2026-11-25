package applier

// MySQL 错误码提取与分类的测试。
//
// 背景：mysqlErr 用直接类型断言取错误码，只能命中**未包装**的
// *mysql.MySQLError。而实际链路里错误常被包装（云网关、连接池、
// fmt.Errorf %w），此时取不到错误码 → 分类全部落到字符串匹配 →
// 确定性失败被误归成 5xx → 采集端无限重试必然失败的语句 → 链路停摆，
// 日志里只有一遍遍同样的失败。
//
// 同仓库的 cmd/loadgen-multi 早就踩过并修过这个坑，sink 这边没跟进。
// 这组测试同时锁住「直接错误」和「被包装的错误」两种形态。

import (
	"errors"
	"fmt"
	"testing"

	"github.com/go-sql-driver/mysql"
)

// TestMySQLErrDirect 未包装的 *mysql.MySQLError 必须能取到错误码。
func TestMySQLErrDirect(t *testing.T) {
	cases := []uint16{1054, 1146, 1062, 1213, 1205, 1366, 1048, 1452}
	for _, code := range cases {
		err := &mysql.MySQLError{Number: code, Message: "boom"}
		got, _ := mysqlErr(err)
		if got != code {
			t.Errorf("错误码 %d 应被取出，实际 %d", code, got)
		}
	}
}

// TestMySQLErrWrapped 被 fmt.Errorf %w 包装的必须仍能取到错误码。
//
// 这正是 P1 缺陷的回归点：修复前这里会返回 0。
func TestMySQLErrWrapped(t *testing.T) {
	cases := []uint16{1054, 1146, 1062, 1213, 1366}
	for _, code := range cases {
		base := &mysql.MySQLError{Number: code, Message: "boom"}

		// 一层包装
		w1 := fmt.Errorf("apply batch: %w", base)
		if got, _ := mysqlErr(w1); got != code {
			t.Errorf("一层包装后应取到 %d，实际 %d", code, got)
		}

		// 两层包装（网关 + 连接池都包了一层）
		w2 := fmt.Errorf("gateway: %w", w1)
		if got, _ := mysqlErr(w2); got != code {
			t.Errorf("两层包装后应取到 %d，实际 %d", code, got)
		}
	}
}

// TestMySQLErrNil nil 错误不能 panic。
func TestMySQLErrNil(t *testing.T) {
	code, msg := mysqlErr(nil)
	if code != 0 || msg != "" {
		t.Errorf("nil 应返回 (0, \"\")，实际 (%d, %q)", code, msg)
	}
}

// TestClassifyWrappedDeterministic 被包装的确定性失败必须归成 4xx。
//
// 这是整条故障策略的关键：4xx → 采集端停下等人（正确），
// 5xx → 无限重试同一句必然失败的 SQL（错误，导致停摆）。
func TestClassifyWrappedDeterministic(t *testing.T) {
	s := newTestServer()

	cases := []struct {
		code   uint16
		expect int    // 期望的 HTTP 码
		reason string // 期望的 reason
	}{
		{1054, 409, "ddl_mismatch"}, // Unknown column
		{1146, 409, "ddl_mismatch"}, // Table doesn't exist
		{1366, 409, "bad_data"},     // Incorrect value
		{1406, 409, "bad_data"},     // Data too long
		{1048, 409, "bad_data"},     // Cannot be null
		{1452, 409, "bad_data"},     // FK constraint fails
	}

	for _, c := range cases {
		// 用包装后的错误，模拟云网关 / 连接池包装
		wrapped := fmt.Errorf("cloud gateway: %w",
			&mysql.MySQLError{Number: c.code, Message: "opaque"})
		se := s.classifyExecError(wrapped, "db", "t", Op{}).(*ApplyError)
		if se.Code != c.expect {
			t.Errorf("错误码 %d 包装后应归成 %d，实际 %d（reason=%s）",
				c.code, c.expect, se.Code, se.Reason)
		}
		if se.Reason != c.reason {
			t.Errorf("错误码 %d 的 reason 应为 %s，实际 %s", c.code, c.reason, se.Reason)
		}
	}
}

// TestClassifyWrappedTransient 被包装的死锁/锁等待必须归成 5xx（可重试）。
//
// 反过来也要锁：并发落库时死锁是正常现象，重试一次就过。
// 归成 4xx 会让采集端直接退出等人工。
func TestClassifyWrappedTransient(t *testing.T) {
	s := newTestServer()
	for _, code := range []uint16{1213, 1205} {
		wrapped := fmt.Errorf("pool: %w",
			&mysql.MySQLError{Number: code, Message: "opaque"})
		se := s.classifyExecError(wrapped, "db", "t", Op{}).(*ApplyError)
		if se.Code != 500 {
			t.Errorf("错误码 %d 包装后应归成 500（可重试），实际 %d", code, se.Code)
		}
	}
}

// TestClassifyUnwrappedSameAsWrapped 包装与否不能改变分类结果。
//
// 这是「包装透明性」的总断言：同一个错误码，裸的错误和包装过的错误
// 必须得到完全相同的判定。
func TestClassifyUnwrappedSameAsWrapped(t *testing.T) {
	s := newTestServer()
	for _, code := range []uint16{1054, 1146, 1062, 1213, 1205, 1366, 1406, 1048, 1452, 9999} {
		bare := &mysql.MySQLError{Number: code, Message: "opaque"}
		wrapped := fmt.Errorf("x: %w", bare)

		a := s.classifyExecError(bare, "db", "t", Op{}).(*ApplyError)
		b := s.classifyExecError(wrapped, "db", "t", Op{}).(*ApplyError)
		if a.Code != b.Code {
			t.Errorf("错误码 %d：裸的判为 %d，包装后判为 %d，不该不一致", code, a.Code, b.Code)
		}
	}
}

// TestClassifyUnknownDefaults500 认不出的错误默认 5xx。
//
// 取舍：默认重试而不是停下。卡住有人会发现，丢数据不会。
func TestClassifyUnknownDefaults500(t *testing.T) {
	s := newTestServer()
	err := errors.New("some totally unknown failure from a proxy")
	se := s.classifyExecError(err, "db", "t", Op{}).(*ApplyError)
	if se.Code != 500 {
		t.Errorf("未知错误应默认 500，实际 %d", se.Code)
	}
}

// TestIsDeadlockWrapped 被包装的死锁也要能识别。
func TestIsDeadlockWrapped(t *testing.T) {
	wrapped := fmt.Errorf("tx: %w",
		&mysql.MySQLError{Number: 1213, Message: "Deadlock found when trying to get lock"})
	if !isDeadlock(wrapped) {
		t.Error("包装后的 1213 应被识别为死锁")
	}
	if isDeadlock(errors.New("all good")) {
		t.Error("普通错误不该被判成死锁")
	}
}

// TestIsDuplicateKeyWrapped 被包装的 1062 也要能识别。
func TestIsDuplicateKeyWrapped(t *testing.T) {
	wrapped := fmt.Errorf("insert: %w",
		&mysql.MySQLError{Number: 1062, Message: "Duplicate entry 'x' for key 'PRIMARY'"})
	if !isDuplicateKey(wrapped) {
		t.Error("包装后的 1062 应被识别为唯一冲突")
	}
}

// TestMySQLErrCustomNumbered 只实现 Number() 的自定义错误（测试替身形态）。
func TestMySQLErrCustomNumbered(t *testing.T) {
	err := &fakeMySQLError{num: 1146, msg: "Table doesn't exist"}
	if code, _ := mysqlErr(err); code != 1146 {
		t.Errorf("自定义错误应取到 1146，实际 %d", code)
	}
	// 包装后同样要能取到
	wrapped := fmt.Errorf("z: %w", err)
	if code, _ := mysqlErr(wrapped); code != 1146 {
		t.Errorf("包装后的自定义错误应取到 1146，实际 %d", code)
	}
}
