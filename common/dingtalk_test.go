package core

// 钉钉客户端测试。
//
// 加签与错误判定是历史踩坑最多的两处，重点覆盖：
//   - 时间戳必须是毫秒（秒会被拒）
//   - 业务失败返回 HTTP 200，要看 errcode 而不是状态码
//   - 去重窗口

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// TestDingTalkDisabled webhook 为空时不启用，所有方法安全返回。
func TestDingTalkDisabled(t *testing.T) {
	d := NewDingTalk(DingTalkConfig{})
	if d.Enabled() {
		t.Error("空 webhook 应不启用")
	}
	if err := d.SendMarkdown("t", "x", ""); err != nil {
		t.Errorf("未启用时发送应返回 nil，实际 %v", err)
	}

	var nilD *DingTalk
	if nilD.Enabled() {
		t.Error("nil 应不启用")
	}
	if err := nilD.SendMarkdown("t", "x", ""); err != nil {
		t.Errorf("nil 发送应返回 nil，实际 %v", err)
	}
}

// TestDingTalkSignedURL 加签算法必须与钉钉文档一致。
//
// 算法：HMAC-SHA256(key=secret, msg="毫秒时间戳\n" + secret) → Base64 → urlencode
func TestDingTalkSignedURL(t *testing.T) {
	const secret = "SECtest123456"
	d := NewDingTalk(DingTalkConfig{
		Webhook: "https://oapi.dingtalk.com/robot/send?access_token=abc",
		Secret:  secret,
	})

	now := time.Unix(1700000000, 123456789) // 固定时间便于断言
	u := d.SignedURL(now)

	parsed, err := url.Parse(u)
	if err != nil {
		t.Fatalf("拼出的 URL 无法解析：%v", err)
	}
	q := parsed.Query()

	// 时间戳必须是毫秒
	wantTs := "1700000000123"
	if got := q.Get("timestamp"); got != wantTs {
		t.Errorf("timestamp=%q，期望 %q（必须是毫秒）", got, wantTs)
	}

	// 手工算一遍签名单
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(wantTs + "\n" + secret))
	wantSign := base64.StdEncoding.EncodeToString(mac.Sum(nil))
	if got := q.Get("sign"); got != wantSign {
		t.Errorf("sign=%q，期望 %q", got, wantSign)
	}

	// 原有 access_token 必须保留
	if got := q.Get("access_token"); got != "abc" {
		t.Errorf("access_token 丢了：%q", got)
	}
}

// TestDingTalkNoSecret 不配密钥时不加签，只返回原地址。
func TestDingTalkNoSecret(t *testing.T) {
	const hook = "https://oapi.dingtalk.com/robot/send?access_token=abc"
	d := NewDingTalk(DingTalkConfig{Webhook: hook})
	if got := d.SignedURL(time.Now()); got != hook {
		t.Errorf("无密钥时地址不该变，实际 %q", got)
	}
}

// TestDingTalkSendSuccess 正常发送。
func TestDingTalkSendSuccess(t *testing.T) {
	var gotBody string
	var gotQuery string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotQuery = r.URL.RawQuery
		buf := make([]byte, 4096)
		n, _ := r.Body.Read(buf)
		gotBody = string(buf[:n])
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"errcode":0,"errmsg":"ok"}`))
	}))
	defer srv.Close()

	d := NewDingTalk(DingTalkConfig{Webhook: srv.URL})
	if err := d.SendMarkdown("测试标题", "正文", ""); err != nil {
		t.Fatalf("发送失败：%v", err)
	}

	if !strings.Contains(gotBody, "测试标题") {
		t.Errorf("报文里应有标题，实际 %s", gotBody)
	}
	if !strings.Contains(gotBody, "markdown") {
		t.Errorf("报文里应有 markdown 类型，实际 %s", gotBody)
	}
	if gotQuery != "" {
		t.Logf("无密钥时不该有加签参数，实际 %q", gotQuery)
	}
}

// TestDingTalkErrCode HTTP 200 但 errcode 非 0 必须当失败。
//
// 这是钉钉的坑：签名错误、关键词不匹配、被限流全都返回 200，
// 错误在响应体里。只看状态码会把失败当成功。
func TestDingTalkErrCode(t *testing.T) {
	cases := []struct {
		name string
		body string
	}{
		{"签名错误", `{"errcode":310000,"errmsg":"sign not match"}`},
		{"关键词不匹配", `{"errcode":310000,"errmsg":"keywords not in content"}`},
		{"被限流", `{"errcode":130101,"errmsg":"send too fast"}`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Write([]byte(c.body))
			}))
			defer srv.Close()

			d := NewDingTalk(DingTalkConfig{Webhook: srv.URL})
			err := d.SendMarkdown("t", "x", "")
			if err == nil {
				t.Fatal("errcode 非 0 时必须返回错误")
			}
			if !strings.Contains(err.Error(), "errcode") {
				t.Errorf("错误信息应说明是钉钉业务错误，实际 %v", err)
			}
		})
	}
}

// TestDingTalkHTTPError 非 200 返回错误。
func TestDingTalkHTTPError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(500)
		w.Write([]byte("boom"))
	}))
	defer srv.Close()

	d := NewDingTalk(DingTalkConfig{Webhook: srv.URL})
	if err := d.SendMarkdown("t", "x", ""); err == nil {
		t.Error("HTTP 500 必须返回错误")
	}
}

// TestDingTalkDedup 同一 dedupKey 在窗口内只发一次。
func TestDingTalkDedup(t *testing.T) {
	var count int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&count, 1)
		w.Write([]byte(`{"errcode":0}`))
	}))
	defer srv.Close()

	d := NewDingTalk(DingTalkConfig{
		Webhook:     srv.URL,
		MinInterval: time.Hour, // 窗口长到测试期间不会过期
	})

	for i := 0; i < 5; i++ {
		if err := d.SendMarkdown("t", "x", "same-key"); err != nil {
			t.Fatalf("发送失败：%v", err)
		}
	}
	if n := atomic.LoadInt32(&count); n != 1 {
		t.Errorf("去重后应只发 1 次，实际 %d", n)
	}

	// 不同 key 不受影响
	if err := d.SendMarkdown("t", "x", "other-key"); err != nil {
		t.Fatalf("发送失败：%v", err)
	}
	if n := atomic.LoadInt32(&count); n != 2 {
		t.Errorf("不同 key 应能发，实际 %d", n)
	}
}

// TestDingTalkNoDedupKey 不传 key 时每次都发。
func TestDingTalkNoDedupKey(t *testing.T) {
	var count int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&count, 1)
		w.Write([]byte(`{"errcode":0}`))
	}))
	defer srv.Close()

	d := NewDingTalk(DingTalkConfig{Webhook: srv.URL, MinInterval: time.Hour})
	for i := 0; i < 3; i++ {
		d.SendMarkdown("t", "x", "") // key 为空
	}
	if n := atomic.LoadInt32(&count); n != 3 {
		t.Errorf("无 key 时应每次都发，实际 %d", n)
	}
}

// TestDingTalkSuppressedCount 被抑制的次数要带回告警内容里。
//
// 让人知道「这 30 分钟里其实报了几百次」，而不是以为只发生了一次。
func TestDingTalkSuppressedCount(t *testing.T) {
	var bodies []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		buf := make([]byte, 8192)
		n, _ := r.Body.Read(buf)
		bodies = append(bodies, string(buf[:n]))
		w.Write([]byte(`{"errcode":0}`))
	}))
	defer srv.Close()

	d := NewDingTalk(DingTalkConfig{Webhook: srv.URL, MinInterval: 50 * time.Millisecond})

	d.SendMarkdown("t", "第一次", "k")   // 发出
	d.SendMarkdown("t", "被抑制1", "k")  // 抑制
	d.SendMarkdown("t", "被抑制2", "k")  // 抑制
	time.Sleep(80 * time.Millisecond) // 过窗口
	d.SendMarkdown("t", "第二次", "k")   // 发出，带抑制计数

	if len(bodies) != 2 {
		t.Fatalf("应发 2 次，实际 %d", len(bodies))
	}
	if !strings.Contains(bodies[1], "抑制 2 次") {
		t.Errorf("第二次应带抑制计数，实际 %s", bodies[1])
	}
}

// TestDingTalkDefaults 不传超时与间隔时用默认值。
func TestDingTalkDefaults(t *testing.T) {
	d := NewDingTalk(DingTalkConfig{Webhook: "http://example.com"})
	if d.cfg.Timeout != 5*time.Second {
		t.Errorf("默认超时应 5s，实际 %v", d.cfg.Timeout)
	}
	if d.cfg.MinInterval != 5*time.Minute {
		t.Errorf("默认间隔应 5min，实际 %v", d.cfg.MinInterval)
	}
}
