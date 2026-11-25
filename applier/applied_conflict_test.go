package applier

// 幂等占位（_cdc_applied）的冲突来源判定测试（P0-2 回归）。
// 若这张表上还有别的唯一索引（运维手工加过、历史版本残留），两个不同
// batch_id 撞上同样返回 1062——但整批业务 SQL 一条没执行却被当成「已处理」，
// 位点随即前进，主库这批数据静默丢失且无任何告警。比 P0-1 更隐蔽：P0-1 至少
// 数据还落在备库（只是值旧了），P0-2 是整批直接消失。

import (
	"errors"
	"fmt"
	"testing"
)

// mysqlDupErr 构造一个 MySQL 1062 错误，消息格式与真实驱动一致。
func mysqlDupErr(key string, value string) error {
	return fmt.Errorf("Error 1062 (23000): Duplicate entry '%s' for key '%s'", value, key)
}

// TestIsExpectedBatchConflictPrimaryKey 撞在主键上 = 真正的幂等命中。
func TestIsExpectedBatchConflictPrimaryKey(t *testing.T) {
	cases := []string{
		"_cdc_applied.PRIMARY",
		"PRIMARY",
		"`_cdc_applied`.`PRIMARY`",
	}
	for _, key := range cases {
		err := mysqlDupErr(key, "gym:mysql-bin.000003:100")
		if !isExpectedBatchConflict(err) {
			t.Errorf("键名 %q 应被识别为主键冲突", key)
		}
	}
}

// TestIsExpectedBatchConflictOtherIndex 撞在其它唯一索引上 = 不能当幂等命中。
// P0-2 的核心断言：认出来就必须拒绝，让整批报错而不是静默跳过。
func TestIsExpectedBatchConflictOtherIndex(t *testing.T) {
	cases := []string{
		"_cdc_applied.uk_unexpected",
		"uk_commit_pos",
		"_cdc_applied.idx_batch_hash",
	}
	for _, key := range cases {
		err := mysqlDupErr(key, "12345")
		if isExpectedBatchConflict(err) {
			t.Errorf("键名 %q 是其它唯一索引，不应被当成幂等命中", key)
		}
	}
}

// TestIsExpectedBatchConflictUnknownKey 拿不到键名时必须保守地判为「不是主键」。
// 中间件包装错误可能丢掉 "for key ..."；猜成幂等命中的代价是整批数据静默丢失。
func TestIsExpectedBatchConflictUnknownKey(t *testing.T) {
	cases := []error{
		errors.New("Duplicate entry '12345'"),
		errors.New("Error 1062 (23000): Duplicate entry 'x'"),
		errors.New("some proxy wrapped: Duplicate entry 'y'"),
	}
	for _, err := range cases {
		if isExpectedBatchConflict(err) {
			t.Errorf("拿不到键名时不应判为幂等命中：%v", err)
		}
	}
}

// TestIsExpectedBatchConflictNotDuplicate 非 1062 错误一律不算幂等命中。
func TestIsExpectedBatchConflictNotDuplicate(t *testing.T) {
	cases := []error{
		errors.New("Error 1213 (40001): Deadlock found"),
		errors.New("Error 1146 (42S02): Table 'cdc_meta._cdc_applied' doesn't exist"),
		nil,
	}
	for _, err := range cases {
		if err != nil && isExpectedBatchConflict(err) {
			t.Errorf("非 1062 错误不应判为幂等命中：%v", err)
		}
	}
}

// TestIsDuplicateKeyStillBroad isDuplicateKey 要保持宽（任何 1062 都算，错误分类用），
// 幂等判断必须用严的 isExpectedBatchConflict；用反（宽的判幂等）= 静默丢数据（P0-2）。
func TestIsDuplicateKeyStillBroad(t *testing.T) {
	for _, key := range []string{"PRIMARY", "uk_unexpected", "anything"} {
		if !isDuplicateKey(mysqlDupErr(key, "v")) {
			t.Errorf("isDuplicateKey 应对任何 1062 返回 true（键名 %q）", key)
		}
	}
}

// TestDuplicateErrKeyParsing 键名解析要能吃下 MySQL 的各种写法。
func TestDuplicateErrKeyParsing(t *testing.T) {
	// 真实 MySQL 8 的两种格式
	cases := []struct {
		msg  string
		want bool
	}{
		// 主键
		{"Error 1062 (23000): Duplicate entry 'gym:x' for key '_cdc_applied.PRIMARY'", true},
		{"Error 1062 (23000): Duplicate entry 'gym:x' for key 'PRIMARY'", true},
		// 其它索引
		{"Error 1062 (23000): Duplicate entry '1' for key '_cdc_applied.uk_x'", false},
		// 带后缀且非主键：不能被 "PRIMARY" 子串误判
		{"Error 1062 (23000): Duplicate entry '1' for key 'idx_primary_like'", false},
	}
	for _, tc := range cases {
		got := isExpectedBatchConflict(errors.New(tc.msg))
		if got != tc.want {
			t.Errorf("msg=%q 期望 %v，实际 %v", tc.msg, tc.want, got)
		}
	}
}

// TestErrTableMissingReason 表不存在的错误分类不能走幂等分支。
// 若 1146 被错判成幂等命中，元数据表被误删后会「看起来一切正常、位点还在前进」。
func TestErrTableMissingReason(t *testing.T) {
	e := ErrTableMissing("app_db", "t_user")
	if e.Code != 409 {
		t.Errorf("表不存在应为 409，实际 %d", e.Code)
	}
	if e.Reason != "table_missing" {
		t.Errorf("reason 应为 table_missing，实际 %s", e.Reason)
	}
}
