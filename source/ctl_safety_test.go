package source

// 运行时控制接口（ctl）的安全与语义测试。锁住四条「注释说做了、代码没做」
// 的历史遗留：CTL_PORT=0 关不掉、默认无鉴权、setpos 无二次确认、可绑非回环地址。
// 这些属误操作/越权，功能表面都正常，单测不写就永远发现不了。

import (
	"testing"
)

// TestCtlAddrZeroMeansDisabled 端口 <= 0 必须表示「不启动」，不能回退到默认端口。
// 早先 CtlAddr(0) 返回 9102 而 main 无条件启动，CDC_CTL_PORT=0 不但没关掉反而悄悄占端口。
func TestCtlAddrZeroMeansDisabled(t *testing.T) {
	for _, port := range []int{0, -1, -9102} {
		if got := CtlAddr(port); got != "" {
			t.Errorf("CtlAddr(%d) 应返回空串（表示关闭），实际 %q", port, got)
		}
	}
	// 正常端口仍应返回回环地址
	if got := CtlAddr(9102); got != "127.0.0.1:9102" {
		t.Errorf("CtlAddr(9102) = %q，期望 127.0.0.1:9102", got)
	}
}

// TestCtlTokenRequired 默认强制 token，无 token 时不允许启动控制接口。
// ctl 能做 setpos/stop/pause，误操作代价都很高；回环端口挡得住外部，容器内任何进程都能连。
func TestCtlTokenRequired(t *testing.T) {
	// 配了 token：允许
	if ok, _ := CtlTokenRequired("s3cret", false); !ok {
		t.Error("配了 token 时应允许启动")
	}
	// 没配 token、也没显式放行：拒绝
	ok, why := CtlTokenRequired("", false)
	if ok {
		t.Error("没配 token 时应拒绝启动控制接口")
	}
	if why == "" {
		t.Error("拒绝时应给出原因，便于运维知道怎么处理")
	}
	// 没配 token 但显式放行（本地开发）：允许
	if ok, _ := CtlTokenRequired("", true); !ok {
		t.Error("显式 CDC_CTL_ALLOW_NO_TOKEN=1 时应允许")
	}
}

// TestCtlServeRejectsEmptyAddr 空地址必须报错，而不是静默成功。
func TestCtlServeRejectsEmptyAddr(t *testing.T) {
	s := NewCtlServer(NewCtl(), func() map[string]any { return nil }, "t")
	if err := s.Serve(""); err == nil {
		t.Fatal("Serve(\"\") 应返回错误")
	}
}

// TestCtlServeRejectsNonLoopback 控制接口只允许绑定回环。
// 配成 0.0.0.0 等于把改位点、停进程暴露给整个网络，而它没有 TLS，必须硬拦。
func TestCtlServeRejectsNonLoopback(t *testing.T) {
	s := NewCtlServer(NewCtl(), func() map[string]any { return nil }, "t")
	for _, addr := range []string{"0.0.0.0:9102", "192.0.2.10:9102", ":9102"} {
		if err := s.Serve(addr); err == nil {
			t.Errorf("Serve(%q) 应拒绝非回环地址", addr)
		}
	}
}

// TestRequestSetPosNeedsConfirm setpos 必须二次确认。
// 不可逆操作：往前跳的数据不会回头补，往回退会重放几小时；早先 pos>=4 就生效。
func TestRequestSetPosNeedsConfirm(t *testing.T) {
	c := NewCtl()

	// 没有 confirm：拒绝
	if err := c.RequestSetPos("mysql-bin.000001", 1000, ""); err == nil {
		t.Fatal("没有 confirm 时应拒绝改位点")
	}
	// confirm 不匹配：拒绝
	if err := c.RequestSetPos("mysql-bin.000001", 1000, "mysql-bin.000001:999"); err == nil {
		t.Fatal("confirm 不匹配时应拒绝")
	}
	// 前后有空格：也拒绝（要求原样回传）
	if err := c.RequestSetPos("mysql-bin.000001", 1000, " mysql-bin.000001:1000"); err == nil {
		t.Fatal("confirm 带多余空格时应拒绝")
	}
	// 正确匹配：接受
	if err := c.RequestSetPos("mysql-bin.000001", 1000, "mysql-bin.000001:1000"); err != nil {
		t.Fatalf("confirm 正确时应接受，实际：%v", err)
	}
	req := c.TakeSetPos()
	if req == nil || req.Pos != 1000 || req.File != "mysql-bin.000001" {
		t.Fatalf("位点请求不对：%+v", req)
	}
}

// TestRequestSetPosRejectsInvalidPos 非法位点仍然要被拦（回归保护）。
func TestRequestSetPosRejectsInvalidPos(t *testing.T) {
	c := NewCtl()
	// 位点 4 是 binlog 文件头后第一个事件的位置，更小的读不出东西
	for _, pos := range []int64{0, 1, 3, -100} {
		confirm := "mysql-bin.000001:0"
		if err := c.RequestSetPos("mysql-bin.000001", pos, confirm); err == nil {
			t.Errorf("位点 %d 应被拒绝", pos)
		}
	}
	// 文件名为空
	if err := c.RequestSetPos("", 100, ":100"); err == nil {
		t.Error("空文件名应被拒绝")
	}
}
