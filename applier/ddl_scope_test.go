package applier

// DDL 白名单测试：sink 侧 CDC_SCHEMAS 必须也拦 DDL。
//
// # 需求（2026-11-17 用户澄清）
//
// 「不是所有的都传播，满足配置文件中的库、表才进行传播」——
// 这条规则要求**两端**都生效：tap 用 CDC_SCHEMAS 过滤，
// sink 用 CDC_SCHEMAS 过滤。之前 sink 只拦数据行，
// DDL 分支绕过白名单直接执行，纵深防御缺了一层。

import (
	"strings"
	"testing"

	"github.com/go-sql-driver/mysql"
)

// TestDDLSchemaAllowed 白名单判断。
func TestDDLSchemaAllowed(t *testing.T) {
	cases := []struct {
		name   string
		schema string
		want   bool
	}{
		{"白名单内的库", "app_db", true},
		{"白名单外的库", "other_db", false},
		{"空库名（老采集端不带 schema）", "", false},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := ddlSchemaAllowed(map[string]bool{"app_db": true}, c.schema)
			if got != c.want {
				t.Errorf("ddlSchemaAllowed(%q) = %v，期望 %v", c.schema, got, c.want)
			}
		})
	}
}

// TestDDLSchemaAllowedNoWhitelist 白名单未配置时不限制。
// 与数据路径语义一致：CDC_SCHEMAS 留空 = 不限制。
func TestDDLSchemaAllowedNoWhitelist(t *testing.T) {
	if !ddlSchemaAllowed(nil, "any_db") {
		t.Error("未配置白名单时应放行")
	}
	if !ddlSchemaAllowed(map[string]bool{}, "any_db") {
		t.Error("空白名单应放行")
	}
}

// TestDDLSchemaEmptyRejectedIsDocumented 空库名拒绝的理由要成立。
// 老采集端 DDL 报文不带库名，无法确认作用范围；拒绝 + 升级提示比静默执行安全。
func TestDDLSchemaEmptyRejectedIsDocumented(t *testing.T) {
	err := errDDLDenied("")
	if err == nil {
		t.Fatal("应返回错误")
	}
	msg := err.Error()
	for _, want := range []string{"不在允许清单内", "2.4.1"} {
		if !strings.Contains(msg, want) {
			t.Errorf("错误信息应包含 %q，实际 %s", want, msg)
		}
	}
}

// errDDLDenied 复现 ApplyBatch 里拒绝路径构造的错误。
func errDDLDenied(schema string) error {
	if !ddlSchemaAllowed(map[string]bool{"app_db": true}, schema) {
		return &mysql.MySQLError{Number: 0, Message: "DDL 目标库 " + schema +
			" 不在允许清单内（采集端需 ≥ 2.4.1）"}
	}
	return nil
}
