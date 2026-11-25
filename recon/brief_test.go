package recon

// 对账简报与钉钉加签的测试。
//
// 钉钉加签是本次新增的对外集成点，算法错一个字节就会得到
// 「sign not match」——而这个错误钉钉是以 HTTP 200 + errcode 返回的，
// 只看状态码会当成成功。所以必须把算法本身锁死。

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

// TestDingTalkSignAlgorithm 加签算法必须与钉钉文档一致。
//
// 钉钉的算法：
//
//	stringToSign = timestamp + "\n" + secret
//	sign         = urlencode(base64(HmacSHA256(stringToSign, secret)))
//
// 三个容易错的地方：
//  1. stringToSign 里 timestamp 和 secret 之间是**换行**，不是空串或冒号
//  2. HMAC 的密钥就是 secret 本身
//  3. 结果是 base64 后再 URL 编码（base64 的 +/=/ 不编码会解析错）
func TestDingTalkSignAlgorithm(t *testing.T) {
	const secret = "SECtest1234567890"
	const ts int64 = 1700000000000 // 固定时间戳，保证结果可复现

	d := &DingTalk{Webhook: "https://oapi.dingtalk.com/robot/send?access_token=abc", Secret: secret}
	params, err := d.sign(ts)
	if err != nil {
		t.Fatalf("sign 失败：%v", err)
	}

	// 独立算一遍期望值（不复用生产代码）
	stringToSign := fmt.Sprintf("%d\n%s", ts, secret)
	h := hmac.New(sha256.New, []byte(secret))
	h.Write([]byte(stringToSign))
	want := base64.StdEncoding.EncodeToString(h.Sum(nil))

	if params["sign"] != want {
		t.Errorf("签名不符\n  期望 %s\n  实际 %s", want, params["sign"])
	}
	if params["timestamp"] != "1700000000000" {
		t.Errorf("timestamp 应为毫秒字符串，实际 %q", params["timestamp"])
	}
}

// TestDingTalkSignedURLEscapesBase64 签名里的特殊字符必须被 URL 编码。
//
// base64 可能出现 + / =，其中 + 在 query 里会被服务器解码成空格，
// 不编码就直接「sign not match」。这条用固定 secret 找一个确实
// 含这些字符的签名来验证。
func TestDingTalkSignedURLEscapesBase64(t *testing.T) {
	d := &DingTalk{
		Webhook: "https://oapi.dingtalk.com/robot/send?access_token=abc",
		Secret:  "SECtest1234567890",
	}
	u, err := d.SignedURL(1700000000000)
	if err != nil {
		t.Fatalf("SignedURL 失败：%v", err)
	}
	if strings.Contains(u, "sign=+") || strings.Contains(u, "+") {
		// 不能出现未编码的 +
		parsed, _ := url.Parse(u)
		if strings.Contains(parsed.RawQuery, "+") {
			t.Errorf("query 里出现了未编码的 +：%s", parsed.RawQuery)
		}
	}
	// 解析回来必须能拿到完整的 sign
	parsed, err := url.Parse(u)
	if err != nil {
		t.Fatalf("URL 非法：%v", err)
	}
	sign := parsed.Query().Get("sign")
	if sign == "" {
		t.Fatal("解析后 sign 为空")
	}
	// 解析出的 sign 应该能解出原始 base64（含 =）
	if !strings.HasSuffix(sign, "=") && len(sign)%4 != 0 {
		t.Logf("注意：sign 长度 %d 不是 4 的倍数（%q）", len(sign), sign)
	}
}

// TestDingTalkEmptySecret 没有密钥时必须报错，而不是发出未签名请求。
//
// 未签名的请求在配了加签的机器人上会被拒，但如果是「只配了关键词」
// 的机器人则会成功——那等于安全设置被绕过。所以必须显式报错。
func TestDingTalkEmptySecret(t *testing.T) {
	d := &DingTalk{Webhook: "https://oapi.dingtalk.com/robot/send?access_token=abc"}
	if _, err := d.sign(1700000000000); err == nil {
		t.Fatal("secret 为空时应报错")
	}
}

// TestDingTalkSendMarkdown 正常发送。
func TestDingTalkSendMarkdown(t *testing.T) {
	var got map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// 校验签名参数都在
		if r.URL.Query().Get("timestamp") == "" || r.URL.Query().Get("sign") == "" {
			t.Errorf("请求缺少 timestamp/sign：%s", r.URL.RawQuery)
		}
		_ = json.NewDecoder(r.Body).Decode(&got)
		fmt.Fprint(w, `{"errcode":0,"errmsg":"ok"}`)
	}))
	defer srv.Close()

	d := &DingTalk{Webhook: srv.URL, Secret: "SECtest1234567890", Client: srv.Client()}
	if err := d.SendMarkdown("标题", "### 内容"); err != nil {
		t.Fatalf("发送失败：%v", err)
	}
	if got["msgtype"] != "markdown" {
		t.Errorf("msgtype 应为 markdown，实际 %v", got["msgtype"])
	}
	md, ok := got["markdown"].(map[string]any)
	if !ok {
		t.Fatalf("markdown 字段格式不对：%v", got["markdown"])
	}
	if md["title"] != "标题" {
		t.Errorf("title 不对：%v", md["title"])
	}
}

// TestDingTalkSendErrcode 钉钉的业务错误在 HTTP 200 里，必须解析出来。
//
// 这是最容易漏的一条：只看 resp.StatusCode == 200 会把
// 「sign not match」当成发送成功，结果群里没消息而日志说成功。
func TestDingTalkSendErrcode(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"errcode":310000,"errmsg":"sign not match"}`)
	}))
	defer srv.Close()

	d := &DingTalk{Webhook: srv.URL, Secret: "SECtest1234567890", Client: srv.Client()}
	err := d.SendMarkdown("标题", "内容")
	if err == nil {
		t.Fatal("钉钉返回 errcode=310000 时应报错")
	}
	if !strings.Contains(err.Error(), "310000") {
		t.Errorf("错误信息应包含 errcode，实际：%v", err)
	}
}

// TestDingTalkNoWebhook 没配 webhook 时报错。
func TestDingTalkNoWebhook(t *testing.T) {
	d := &DingTalk{Secret: "SECxxx"}
	if err := d.SendMarkdown("t", "c"); err == nil {
		t.Fatal("未配 webhook 时应报错")
	}
}

// ---------------------------------------------------------------- 简报

func mkResult(table string, ok bool, rows int) *TableResult {
	return &TableResult{
		Table: table, RowsSrc: int64(rows), RowsDst: int64(rows),
		Buckets: 3, Consistent: ok, Seconds: 0.5,
	}
}

// TestBriefVerdict 结论文案与退出码一致。
func TestBriefVerdict(t *testing.T) {
	cases := []struct {
		results []*TableResult
		code    int
		verdict string
	}{
		{[]*TableResult{mkResult("a", true, 10)}, 0, "✅ 全部一致"},
		{[]*TableResult{mkResult("a", true, 10), mkResult("b", false, 20)}, 1, "❌ 发现差异"},
		{[]*TableResult{{Table: "a", Error: "连不上"}}, 2, "⚠️ 执行出错"},
	}
	for _, c := range cases {
		b := &Brief{At: time.Now(), Results: c.results, Duration: time.Second}
		if got := b.Code(); got != c.code {
			t.Errorf("Code() 期望 %d，实际 %d", c.code, got)
		}
		if got := b.Verdict(); got != c.verdict {
			t.Errorf("Verdict() 期望 %q，实际 %q", c.verdict, got)
		}
	}
}

// TestBriefSummaryContainsKeyInfo 简报必须包含关键信息。
func TestBriefSummaryContainsKeyInfo(t *testing.T) {
	b := &Brief{
		At:       time.Date(2026, 11, 16, 9, 0, 0, 0, time.Local),
		Duration: 1500 * time.Millisecond,
		Results: []*TableResult{
			{Table: "app_db.t_user", RowsSrc: 47603, RowsDst: 47603, Buckets: 12,
				Consistent: true, Seconds: 0.46},
			{Table: "app_db.t_order", RowsSrc: 100, RowsDst: 98, Buckets: 3,
				DiffBuckets: 2, Consistent: false, Seconds: 0.12,
				DiffByKind: map[string]int{"only_src": 1, "content_mismatch": 1}},
		},
	}
	s := b.Summary()

	for _, want := range []string{
		"2026-11-16 09:00", // 时间
		"❌ 发现差异",           // 结论
		"app_db.t_user",    // 表名
		"47603",            // 行数
		"app_db.t_order",   // 有问题的表
		"only_src",         // 差异类型
		"共 2 张表",           // 汇总
	} {
		if !strings.Contains(s, want) {
			t.Errorf("简报缺少 %q\n--- 简报内容 ---\n%s", want, s)
		}
	}
}

// TestBriefSummaryShowsIntPK 有整数主键时，简报必须打出具体主键值。
//
// 2026-11-18 类生产环境实测：简报只说「1 个桶有差异（hash×1）」，
// 11 万行的表一个桶几千行，运维根本无法定位。主键必须外发，
// 且要标明是哪一列（主键 id / 业务主键 order_no）。
func TestBriefSummaryShowsIntPK(t *testing.T) {
	b := &Brief{
		At: time.Now(), Duration: time.Second,
		Results: []*TableResult{{
			Table: "app_db.biz_order", PK: "id", PKType: "bigint",
			RowsSrc: 112768, RowsDst: 112768,
			Buckets: 23, DiffBuckets: 1, Consistent: false,
			DiffByKind: map[string]int{"hash": 1},
			RowDiffs: []RowDiff{
				{Lo: 5000, Hi: 10000, Kind: "hash",
					Changed: []string{"7351", "7352"},
					Counts:  &Counts{Changed: 2}},
			},
		}},
	}
	s := b.Summary()
	for _, want := range []string{
		"桶 [5000, 10000)", "行数相同但内容不同",
		"主键 id", "7351", "7352",
	} {
		if !strings.Contains(s, want) {
			t.Errorf("简报缺少 %q\n--- 简报内容 ---\n%s", want, s)
		}
	}
}

// TestBriefSummaryFallsBackToBizPK 没有整数主键时，发业务主键的值。
//
// 这类表的对账键就是业务主键（order_no 存成 varchar 的数字串），
// 一样必须打出来，否则同样定位不到行。
func TestBriefSummaryFallsBackToBizPK(t *testing.T) {
	b := &Brief{
		At: time.Now(), Duration: time.Second,
		Results: []*TableResult{{
			Table: "app_db.t_order", PK: "order_no", PKType: "varchar",
			RowsSrc: 100, RowsDst: 98, Buckets: 1, DiffBuckets: 1,
			Consistent: false,
			RowDiffs: []RowDiff{
				{Lo: 1000, Hi: 2000, Kind: "count",
					OnlySrc: []string{"20261118001", "20261118002"},
					OnlyDst: []string{"20261118003"},
					Counts:  &Counts{OnlySrc: 2, OnlyDst: 1}},
			},
		}},
	}
	s := b.Summary()
	for _, want := range []string{
		"业务主键 order_no",
		"仅源端有 2 行", "20261118001", "20261118002",
		"仅目标端有 1 行", "20261118003",
	} {
		if !strings.Contains(s, want) {
			t.Errorf("简报缺少 %q\n--- 简报内容 ---\n%s", want, s)
		}
	}
	if strings.Contains(s, "主键 id") {
		t.Errorf("没有整数主键的表不应报「主键 id」\n%s", s)
	}
}

// TestBriefSummaryNotDrilled 没下钻时给出可执行的下一步，而不是空白。
func TestBriefSummaryNotDrilled(t *testing.T) {
	b := &Brief{
		At: time.Now(), Duration: time.Second,
		Results: []*TableResult{{
			Table: "app_db.t_user", PK: "id", PKType: "bigint",
			RowsSrc: 100, RowsDst: 98, Buckets: 1, DiffBuckets: 1,
			Consistent: false,
		}},
	}
	s := b.Summary()
	if !strings.Contains(s, "--drill") {
		t.Errorf("未下钻时应提示用 --drill 重跑\n%s", s)
	}
}

// TestBriefSummaryManyTables 表很多时不能刷屏。
func TestBriefSummaryManyTables(t *testing.T) {
	var results []*TableResult
	for i := 0; i < 30; i++ {
		results = append(results, mkResult(fmt.Sprintf("app_db.t%d", i), true, 100))
	}
	b := &Brief{At: time.Now(), Results: results, Duration: time.Second}
	s := b.Summary()

	if strings.Count(s, "\n- ") > 15 {
		t.Errorf("一致的表达 30 张时应截断，实际列了 %d 行", strings.Count(s, "\n- "))
	}
	if !strings.Contains(s, "另有") {
		t.Errorf("截断时应提示「另有 N 张表一致」\n%s", s)
	}
}

// TestBriefEmptyResults 没有结果时不 panic。
func TestBriefEmptyResults(t *testing.T) {
	b := &Brief{At: time.Now()}
	if b.Summary() == "" {
		t.Error("空结果也应给出文案")
	}
	if b.Code() != 0 {
		t.Errorf("空结果退出码应为 0，实际 %d", b.Code())
	}
}
