package source

// 持续失败告警的状态机测试。
//
// 需求：推送重试超过 30 分钟仍失败就发钉钉，可配置开关。
//
// 状态机的关键行为（每条都是过来人的痛点）：
//   - 未达阈值不发（网络抖一下不该叫人）
//   - 到阈值发一次，之后按间隔节流（不是每轮重试都发，会把群刷爆）
//   - 恢复后发「已恢复」（只有开始没有结束，人不知道该不该继续盯）
//   - 短抖动不算恢复通知（避免来回报）
//   - 未配置 webhook 时整体关闭

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeDing 假钉钉服务端，记录收到的报文。
//
// bodies 会被 HTTP 处理协程写、测试主协程读，必须加锁——否则
// `go test -race` 会报 DATA RACE（实测就是这样被发现的）。
type fakeDing struct {
	mu     sync.Mutex
	count  int32
	bodies []string
	srv    *httptest.Server
}

func newFakeDing(t *testing.T) *fakeDing {
	t.Helper()
	f := &fakeDing{}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		buf := make([]byte, 16384)
		n, _ := r.Body.Read(buf)
		f.mu.Lock()
		f.bodies = append(f.bodies, string(buf[:n]))
		f.mu.Unlock()
		atomic.AddInt32(&f.count, 1)
		w.Write([]byte(`{"errcode":0}`))
	}))
	return f
}

func (f *fakeDing) close()   { f.srv.Close() }
func (f *fakeDing) n() int32 { return atomic.LoadInt32(&f.count) }

// body 取第 i 条收到的报文（越界返回空串）。
func (f *fakeDing) body(i int) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if i < 0 || i >= len(f.bodies) {
		return ""
	}
	return f.bodies[i]
}

// TestAlertDisabledByDefault 未配 webhook 时整体关闭。
func TestAlertDisabledByDefault(t *testing.T) {
	a := newAlertState(&Config{})
	if a.enabled() {
		t.Error("未配置 webhook 应关闭告警")
	}

	// 所有方法必须安全（nil 状态下的调用不应该 panic）
	a.onFailure("boom", "f", 1, 1)
	a.onSuccess()
	if d := a.FailedFor(); d != 0 {
		t.Errorf("关闭时 FailedFor 应为 0，实际 %v", d)
	}
}

// TestAlertBelowThreshold 未达阈值不发。
func TestAlertBelowThreshold(t *testing.T) {
	f := newFakeDing(t)
	defer f.close()

	a := newAlertState(&Config{
		AlertWebhook:     f.srv.URL,
		AlertAfter:       time.Hour,
		AlertMinInterval: time.Hour,
	})

	for i := 0; i < 100; i++ {
		a.onFailure("网络不可达", "mysql-bin.000001", 100, 5)
	}
	time.Sleep(150 * time.Millisecond) // 等可能的异步发送

	if n := f.n(); n != 0 {
		t.Errorf("未达阈值不该发，实际 %d 次", n)
	}
}

// TestAlertAfterThreshold 达到阈值后发一次。
func TestAlertAfterThreshold(t *testing.T) {
	f := newFakeDing(t)
	defer f.close()

	a := newAlertState(&Config{
		AlertWebhook:     f.srv.URL,
		AlertAfter:       30 * time.Millisecond,
		AlertMinInterval: time.Hour,
	})

	a.onFailure("网络不可达", "mysql-bin.000001", 100, 5) // 开始计时
	time.Sleep(60 * time.Millisecond)                // 超过阈值
	a.onFailure("网络不可达", "mysql-bin.000001", 100, 5) // 应触发

	time.Sleep(200 * time.Millisecond)
	if n := f.n(); n != 1 {
		t.Errorf("达到阈值应发 1 次，实际 %d", n)
	}
}

// TestAlertThrottled 阈值后的重复失败按间隔节流，不刷屏。
//
// 这条最关键：断网时推送每秒重试，若无节流就是每秒一条告警。
func TestAlertThrottled(t *testing.T) {
	f := newFakeDing(t)
	defer f.close()

	a := newAlertState(&Config{
		AlertWebhook:     f.srv.URL,
		AlertAfter:       20 * time.Millisecond,
		AlertMinInterval: time.Hour, // 窗口很长
	})

	a.onFailure("网络不可达", "f", 100, 1)
	time.Sleep(40 * time.Millisecond)
	a.onFailure("网络不可达", "f", 100, 1) // 第 1 次

	// 再失败 50 次，全在节流窗口内
	for i := 0; i < 50; i++ {
		a.onFailure("网络不可达", "f", 100, 1)
	}
	time.Sleep(200 * time.Millisecond)

	if n := f.n(); n != 1 {
		t.Errorf("节流窗口内应只发 1 次，实际 %d", n)
	}
}

// TestAlertRepeatAfterInterval 超过重复间隔会再发（提醒「还没恢复」）。
func TestAlertRepeatAfterInterval(t *testing.T) {
	f := newFakeDing(t)
	defer f.close()

	a := newAlertState(&Config{
		AlertWebhook:     f.srv.URL,
		AlertAfter:       20 * time.Millisecond,
		AlertMinInterval: 80 * time.Millisecond,
	})

	a.onFailure("网络不可达", "f", 100, 1)
	time.Sleep(40 * time.Millisecond)
	a.onFailure("网络不可达", "f", 100, 1) // 第 1 次
	time.Sleep(200 * time.Millisecond)
	a.onFailure("网络不可达", "f", 100, 1) // 超过间隔，第 2 次
	time.Sleep(200 * time.Millisecond)

	if n := f.n(); n != 2 {
		t.Errorf("超过重复间隔应再发，实际 %d 次", n)
	}
}

// TestAlertRecoverySent 失败够久后恢复要发恢复通知。
func TestAlertRecoverySent(t *testing.T) {
	f := newFakeDing(t)
	defer f.close()

	a := newAlertState(&Config{
		AlertWebhook:     f.srv.URL,
		AlertAfter:       20 * time.Millisecond,
		AlertMinInterval: time.Hour,
	})

	a.onFailure("网络不可达", "f", 100, 1)
	time.Sleep(40 * time.Millisecond)
	a.onFailure("网络不可达", "f", 100, 1) // 告警
	time.Sleep(100 * time.Millisecond)
	a.onSuccess() // 恢复
	time.Sleep(200 * time.Millisecond)

	if n := f.n(); n != 2 {
		t.Fatalf("应有告警 + 恢复共 2 条，实际 %d", n)
	}
	if !strings.Contains(f.body(1), "已恢复") {
		t.Errorf("第二条应是恢复通知，实际 %s", f.body(1))
	}
}

// TestAlertShortBlipNoRecovery 短暂抖动（未达阈值）不发恢复通知。
//
// 否则每分钟都「告警-恢复」来回，比不告警更吵。
func TestAlertShortBlipNoRecovery(t *testing.T) {
	f := newFakeDing(t)
	defer f.close()

	a := newAlertState(&Config{
		AlertWebhook:     f.srv.URL,
		AlertAfter:       time.Hour, // 阈值很长
		AlertMinInterval: time.Hour,
	})

	a.onFailure("网络抖动", "f", 100, 1) // 未达阈值
	a.onSuccess()                    // 立刻恢复
	time.Sleep(200 * time.Millisecond)

	if n := f.n(); n != 0 {
		t.Errorf("短抖动不该发任何通知，实际 %d 条", n)
	}
}

// TestAlertRecoveryResetsState 恢复后状态归零，再次失败重新计时。
func TestAlertRecoveryResetsState(t *testing.T) {
	f := newFakeDing(t)
	defer f.close()

	a := newAlertState(&Config{
		AlertWebhook:     f.srv.URL,
		AlertAfter:       30 * time.Millisecond,
		AlertMinInterval: time.Hour,
	})

	a.onFailure("第一次断网", "f", 100, 1)
	time.Sleep(60 * time.Millisecond)
	if d := a.FailedFor(); d < 30*time.Millisecond {
		t.Errorf("FailedFor 应记录失败时长，实际 %v", d)
	}

	a.onSuccess()
	if d := a.FailedFor(); d != 0 {
		t.Errorf("恢复后 FailedFor 应归零，实际 %v", d)
	}
}

// TestAlertContent 告警内容要包含排障必需的信息。
func TestAlertContent(t *testing.T) {
	f := newFakeDing(t)
	defer f.close()

	a := newAlertState(&Config{
		AlertWebhook:     f.srv.URL,
		AlertAfter:       20 * time.Millisecond,
		AlertMinInterval: time.Hour,
	})

	a.onFailure("dial tcp: connection refused", "mysql-bin.000042", 9876543, 17)
	time.Sleep(40 * time.Millisecond)
	a.onFailure("dial tcp: connection refused", "mysql-bin.000042", 9876543, 17)
	time.Sleep(200 * time.Millisecond)

	if f.n() == 0 {
		t.Fatal("应发出告警")
	}
	body := f.body(0)

	// 位点：运维第一件事是确认「卡在哪」
	if !strings.Contains(body, "mysql-bin.000042") || !strings.Contains(body, "9876543") {
		t.Errorf("告警应包含位点，实际 %s", body)
	}
	// 失败原因
	if !strings.Contains(body, "connection refused") {
		t.Errorf("告警应包含失败原因，实际 %s", body)
	}
	// 待发事务数：判断会积压多少
	if !strings.Contains(body, "17") {
		t.Errorf("告警应包含待发事务数，实际 %s", body)
	}
}

// TestAlertDefaults 阈值配成 0 时用默认 30 分钟，不是「立刻告警」。
func TestAlertDefaults(t *testing.T) {
	a := newAlertState(&Config{
		AlertWebhook: "http://example.com",
		AlertAfter:   0, // 未配置
	})
	if a.alertAfter != 30*time.Minute {
		t.Errorf("未配置时阈值应默认 30 分钟，实际 %v", a.alertAfter)
	}
	if a.minInterval != 30*time.Minute {
		t.Errorf("未配置时间隔应默认 30 分钟，实际 %v", a.minInterval)
	}
}

// TestDurText 时长文本化，便于人读。
func TestDurText(t *testing.T) {
	cases := []struct {
		d    time.Duration
		want string
	}{
		{30 * time.Second, "30 秒"},
		{5 * time.Minute, "5.0 分钟"},
		{90 * time.Minute, "1 小时 30 分钟"},
		{2 * time.Hour, "2 小时"},
	}
	for _, c := range cases {
		if got := durText(c.d); got != c.want {
			t.Errorf("durText(%v)=%q，期望 %q", c.d, got, c.want)
		}
	}
}

// TestTruncate 超长内容截断，避免告警塞进一整段堆栈。
func TestTruncate(t *testing.T) {
	if got := truncate("abc", 10); got != "abc" {
		t.Errorf("短串不该截断，实际 %q", got)
	}
	long := strings.Repeat("x", 100)
	got := truncate(long, 20)
	if len(got) > 30 {
		t.Errorf("超长串应截断，实际长度 %d", len(got))
	}
	if !strings.HasSuffix(got, "…") {
		t.Errorf("截断后应有省略号，实际 %q", got)
	}
}
