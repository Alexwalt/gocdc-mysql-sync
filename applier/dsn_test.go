package applier

// DSN 构造测试。
//
// 锁的是一个实测踩过的坑：手工用 fmt.Sprintf 拼 DSN，密码含特殊字符时
// 连不上，而报错信息完全不指向密码。

import (
	"fmt"
	"strconv"
	"testing"

	"github.com/go-sql-driver/mysql"
)

// buildDSN 与 New 里的构造方式保持一致。
func buildDSN(user, pwd, host string, port int, charset string) string {
	mc := mysql.NewConfig()
	mc.User = user
	mc.Passwd = pwd
	mc.Net = "tcp"
	mc.Addr = host + ":" + strconv.Itoa(port)
	mc.ParseTime = false
	mc.InterpolateParams = false
	mc.Params = map[string]string{"charset": charset}
	return mc.FormatDSN()
}

// TestDSNSpecialChars 密码含各类特殊字符都必须能正确往返。
//
// 覆盖的字符分三类，各有各的破坏方式：
//   - %：被 fmt.Sprintf 当格式化动词，拼出的串变成 %!s(MISSING)
//   - @：被驱动当用户名密码段与主机段的分隔符
//   - / ? =：被当成 DSN 的参数分隔符
func TestDSNSpecialChars(t *testing.T) {
	cases := []string{
		"P@ss#w0rd$2026!",
		"app@db#2026",
		"a/b?c=d",
		"x:y@z",
		"P@ss#w0rd$2026!",
		"100%secret",
		"pa%ss%s%w0rd",
		"back\\slash",
		"sp ace pass",
		"引号\"内'容",
	}
	for _, pwd := range cases {
		dsn := buildDSN("root", pwd, "127.0.0.1", 3306, "utf8mb4")
		cfg, err := mysql.ParseDSN(dsn)
		if err != nil {
			t.Errorf("密码 %q 构造的 DSN 解析失败：%v", pwd, err)
			continue
		}
		if cfg.Passwd != pwd {
			t.Errorf("密码 %q 往返后变成 %q", pwd, cfg.Passwd)
		}
		if cfg.Addr != "127.0.0.1:3306" {
			t.Errorf("密码 %q：主机段被破坏，解出 %q", pwd, cfg.Addr)
		}
	}
}

// TestDSNUsernameSpecialChars 用户名含特殊字符同样要能往返。
//
// 线上常见的是业务账号带域名后缀（app@prod）或含特殊符号。
func TestDSNUsernameSpecialChars(t *testing.T) {
	cases := []string{"root", "sp@ci#al$1", "app@prod", "user_name-01"}
	for _, user := range cases {
		dsn := buildDSN(user, "pwd", "127.0.0.1", 3306, "utf8mb4")
		cfg, err := mysql.ParseDSN(dsn)
		if err != nil {
			t.Errorf("用户名 %q 构造的 DSN 解析失败：%v", user, err)
			continue
		}
		if cfg.User != user {
			t.Errorf("用户名 %q 往返后变成 %q", user, cfg.User)
		}
	}
}

// TestDSNNoDatabase DSN 里不能带库名。
//
// 带库名时若该库还没建，连接阶段就报 Error 1049 Unknown database，
// 而建库语句本身需要先连上才能执行，于是首启永远失败。
func TestDSNNoDatabase(t *testing.T) {
	cfg, err := mysql.ParseDSN(buildDSN("root", "pwd", "127.0.0.1", 3306, "utf8mb4"))
	if err != nil {
		t.Fatalf("解析失败：%v", err)
	}
	if cfg.DBName != "" {
		t.Errorf("DSN 不该带库名，实际 %q", cfg.DBName)
	}
}

// TestManualDSNBreaksByPercent 证明手工拼接在密码含 % 时确实会坏。
//
// 这不是测我们的代码，而是把「为什么必须用 Config」固化成可执行的证据：
// 把密码当格式串传给 Sprintf 时，其中的 % 会被当格式化动词，
// 拼出来的串含 %!s(MISSING)，拿去连接会报一个与密码毫无关系的错误。
func TestManualDSNBreaksByPercent(t *testing.T) {
	pwd := "pa%ss"

	// 错误做法：把密码当格式串
	broken := fmt.Sprintf("root:"+pwd+"@tcp(127.0.0.1:3306)/", "x")
	if broken == "root:pa%ss@tcp(127.0.0.1:3306)/" {
		t.Skip("该 Go 版本对未知动词的处理不同，跳过")
	}
	// 正确做法：用 Config
	good := buildDSN("root", pwd, "127.0.0.1", 3306, "utf8mb4")
	cfg, err := mysql.ParseDSN(good)
	if err != nil {
		t.Fatalf("Config 构造的 DSN 解析失败：%v", err)
	}
	if cfg.Passwd != pwd {
		t.Fatalf("Config 构造的密码不对：%q", cfg.Passwd)
	}
	t.Logf("手工拼接得到 %q，Config 构造得到正确的 %q", broken, cfg.Passwd)
}

// TestDSNPortIntact 端口必须出现在主机段里。
//
// 手工拼接时若密码含 @，驱动的解析器会按最后一个 @ 分段，
// 导致主机段被截成密码的尾部，端口也随之丢失。
func TestDSNPortIntact(t *testing.T) {
	cfg, err := mysql.ParseDSN(buildDSN("root", "x@y", "192.0.2.5", 3307, "utf8mb4"))
	if err != nil {
		t.Fatalf("解析失败：%v", err)
	}
	if cfg.Addr != "192.0.2.5:3307" {
		t.Errorf("主机段被破坏：%q", cfg.Addr)
	}
}
