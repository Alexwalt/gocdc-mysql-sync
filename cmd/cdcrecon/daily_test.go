package main

// 定时任务配置的测试。
//
// 用 robfig/cron 负责调度本身（跨天、跨月、时区都是库的职责），
// 这里只测「把用户输入转成 cron 表达式」这层——凡是自己写的转换逻辑
// 就要有测试，否则错了的表现是「不跑」或「跑错时间」。

import (
	"testing"

	"github.com/robfig/cron/v3"
)

// TestBuildCronSpec HH:MM 应转成正确的 cron 表达式。
func TestBuildCronSpec(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"09:00", "0 9 * * *"},
		{"9:00", "0 9 * * *"},
		{"09:05", "5 9 * * *"},
		{"00:00", "0 0 * * *"},
		{"23:59", "59 23 * * *"},
		{" 09:00 ", "0 9 * * *"}, // 允许空格
		// 完整 cron 表达式原样传递
		{"0 9 * * 1-5", "0 9 * * 1-5"},
		{"*/30 * * * *", "*/30 * * * *"},
		{"@daily", "@daily"},
		{"@every 1h", "@every 1h"},
	}

	for _, c := range cases {
		got, err := buildCronSpec(c.in)
		if err != nil {
			t.Errorf("buildCronSpec(%q) 报错：%v", c.in, err)
			continue
		}
		if got != c.want {
			t.Errorf("buildCronSpec(%q) = %q，期望 %q", c.in, got, c.want)
		}
	}
}

// TestBuildCronSpecInvalid 非法输入必须报错。
func TestBuildCronSpecInvalid(t *testing.T) {
	bad := []string{"", "25:00", "09:60", "-1:00", "abc", "9:00:00"}
	for _, s := range bad {
		if _, err := buildCronSpec(s); err == nil {
			t.Errorf("buildCronSpec(%q) 应报错", s)
		}
	}
}

// TestCronSpecAcceptedByLibrary 生成的表达式必须能被 cron 库接受。
//
// 这条是真正的端到端校验：转出来的字符串如果库不认，
// AddFunc 会报错，但那个错误要等进程启动才暴露。
func TestCronSpecAcceptedByLibrary(t *testing.T) {
	inputs := []string{"09:00", "00:00", "23:59", "0 9 * * 1-5", "@daily"}
	parser := cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor)

	for _, in := range inputs {
		spec, err := buildCronSpec(in)
		if err != nil {
			t.Errorf("buildCronSpec(%q) 报错：%v", in, err)
			continue
		}
		if _, err := parser.Parse(spec); err != nil {
			t.Errorf("%q → %q 不被 cron 库接受：%v", in, spec, err)
		}
	}
}

// TestParseHHMM 时间格式解析。
func TestParseHHMM(t *testing.T) {
	ok := []struct {
		in     string
		hh, mm int
	}{
		{"09:00", 9, 0},
		{"00:00", 0, 0},
		{"23:59", 23, 59},
		{" 9:05 ", 9, 5},
	}
	for _, c := range ok {
		hh, mm, err := parseHHMM(c.in)
		if err != nil {
			t.Errorf("parseHHMM(%q) 不该报错：%v", c.in, err)
			continue
		}
		if hh != c.hh || mm != c.mm {
			t.Errorf("parseHHMM(%q) = %d:%d，期望 %d:%d", c.in, hh, mm, c.hh, c.mm)
		}
	}

	bad := []string{"", "9", "09", "24:00", "09:60", "-1:00", "9:00:00", "abc"}
	for _, s := range bad {
		if _, _, err := parseHHMM(s); err == nil {
			t.Errorf("parseHHMM(%q) 应报错", s)
		}
	}
}
