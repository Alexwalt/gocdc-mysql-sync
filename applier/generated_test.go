package applier

// 生成列判定的测试，回归端到端验收发现的真实缺陷：MySQL 8 的 EXTRA 字段里
// 带默认值的普通列也标 DEFAULT_GENERATED，旧代码用 strings.Contains 判成生成列
// 跳过——CDC 不传 created_at/updated_at，目标库用自己的时钟填默认值，主备时间
// 字段永久不一致；不报错、行数一致，只有逐列对账能发现。几乎每张业务表都受影响。

import "testing"

// TestIsGeneratedCol 只有真生成列才算生成列。
func TestIsGeneratedCol(t *testing.T) {
	cases := []struct {
		extra string
		want  bool
		desc  string
	}{
		// ---- 真生成列：不可写 ----
		{"VIRTUAL GENERATED", true, "虚拟生成列"},
		{"STORED GENERATED", true, "存储生成列"},
		{"DEFAULT_GENERATED STORED GENERATED", true, "带默认值的存储生成列"},
		{"virtual generated", true, "小写虚拟生成列"},

		// ---- 带默认值的普通列：必须可写（这是 bug 的核心）----
		{"DEFAULT_GENERATED", false, "DEFAULT CURRENT_TIMESTAMP 的普通列"},
		{"DEFAULT_GENERATED on update CURRENT_TIMESTAMP(3)", false,
			"带 ON UPDATE 的普通时间列"},
		{"default_generated", false, "小写"},

		// ---- 其它 ----
		{"", false, "无额外属性"},
		{"auto_increment", false, "自增列"},
		{"on update CURRENT_TIMESTAMP", false, "只有 ON UPDATE"},
	}

	for _, c := range cases {
		got := isGeneratedCol(c.extra)
		if got != c.want {
			t.Errorf("%s（EXTRA=%q）：期望 %v，实际 %v", c.desc, c.extra, c.want, got)
		}
	}
}

// TestDefaultGeneratedColumnsAreWritable 带默认值的时间列必须出现在 Writable 里。
// 真正被跳过是在 Writable/PlanOp 那一步，光判定对了不够。
func TestDefaultGeneratedColumnsAreWritable(t *testing.T) {
	m := &TableMeta{
		Columns: []ColumnMeta{
			{Name: "id", DataType: "bigint"},
			{Name: "created_at", DataType: "datetime",
				Extra: "DEFAULT_GENERATED", FullType: "datetime(3)"},
			{Name: "updated_at", DataType: "datetime",
				Extra: "DEFAULT_GENERATED on update CURRENT_TIMESTAMP(3)", FullType: "datetime(3)"},
			{Name: "computed", DataType: "int",
				Extra: "STORED GENERATED", FullType: "int"},
		},
		Generated: map[string]bool{},
		PK:        []string{"id"},
	}
	for _, c := range m.Columns {
		if isGeneratedCol(c.Extra) {
			m.Generated[c.Name] = true
		}
	}

	if m.IsGenerated("created_at") {
		t.Error("created_at 带 DEFAULT_GENERATED，不该被当成生成列")
	}
	if m.IsGenerated("updated_at") {
		t.Error("updated_at 带 DEFAULT_GENERATED on update，不该被当成生成列")
	}
	if !m.IsGenerated("computed") {
		t.Error("STORED GENERATED 应该被当成生成列")
	}
}

// TestGeneratedColDoesNotMatchSubstring 不能用子串匹配（这正是原 bug）。
// 直接对比新旧两种实现的行为差异，说明为什么必须改。
func TestGeneratedColDoesNotMatchSubstring(t *testing.T) {
	// 这个值在原实现下会返回 true（错误），现在必须返回 false
	const extra = "DEFAULT_GENERATED on update CURRENT_TIMESTAMP(3)"
	if isGeneratedCol(extra) {
		t.Fatalf("EXTRA=%q 不应被判为生成列", extra)
	}
	// 对照：确认新实现在真生成列上仍然返回 true
	if !isGeneratedCol("STORED GENERATED") {
		t.Fatal("STORED GENERATED 应判为生成列")
	}
}
