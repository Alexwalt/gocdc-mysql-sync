package recon

// 对账简报与钉钉推送：把 TableResult 压成适合手机上看的文字，让人一眼看出
// 今天对不对、哪张表有问题。外发只发主键列的值（有整数主键发整数主键值，
// 否则发业务主键值），只报「1 个桶有差异」没法人工定位，主键必须打出来；
// 完整差异清单仍在报告 JSON 里。

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"
)

// Brief 一次对账的简报。
type Brief struct {
	At       time.Time
	Duration time.Duration
	Results  []*TableResult
}

// NewBrief 构造简报。
func NewBrief(results []*TableResult, elapsed time.Duration) *Brief {
	return &Brief{At: time.Now(), Duration: elapsed, Results: results}
}

// Code 整体退出码：0 一致 / 1 有差异 / 2 有错误（与 cdc-recon 进程退出码口径一致）。
func (b *Brief) Code() int {
	code := 0
	for _, r := range b.Results {
		if r.Error != "" {
			return 2
		}
		if !r.Consistent {
			code = 1
		}
	}
	return code
}

// Verdict 一句话结论。
func (b *Brief) Verdict() string {
	switch b.Code() {
	case 0:
		return "✅ 全部一致"
	case 1:
		return "❌ 发现差异"
	default:
		return "⚠️ 执行出错"
	}
}

// Summary 生成纯文本简报（钉钉 markdown 用）；刻意简短，手机一屏能看完，表多时只列有问题的 + 前 10 张。
func (b *Brief) Summary() string {
	var sb strings.Builder

	sb.WriteString(fmt.Sprintf("### CDC 对账简报  %s\n\n", b.At.Format("2006-01-02 15:04")))
	sb.WriteString(fmt.Sprintf("**%s**\n\n", b.Verdict()))

	if len(b.Results) == 0 {
		sb.WriteString("（没有配置对账表）\n")
		return sb.String()
	}

	var bad, ok []*TableResult
	for _, r := range b.Results {
		if r.Consistent && r.Error == "" {
			ok = append(ok, r)
		} else {
			bad = append(bad, r)
		}
	}

	if len(bad) > 0 {
		sb.WriteString("**有问题的表**\n\n")
		for _, r := range bad {
			sb.WriteString(tableLine(r, true))
			// 下钻结果：把具体差异主键打出来，只报桶数没法人工定位。
			sb.WriteString(rowsDetail(r))
		}
		sb.WriteString("\n")
	}

	if len(ok) > 0 {
		sb.WriteString("**一致的表**\n\n")
		max := 10
		for i, r := range ok {
			if i >= max {
				sb.WriteString(fmt.Sprintf("- ...另有 %d 张表一致\n", len(ok)-max))
				break
			}
			sb.WriteString(tableLine(r, false))
		}
		sb.WriteString("\n")
	}

	sb.WriteString(fmt.Sprintf("耗时 %.1fs · 共 %d 张表\n", b.Duration.Seconds(), len(b.Results)))
	return sb.String()
}

// tableLine 单表的一行。
func tableLine(r *TableResult, detail bool) string {
	if r.Error != "" {
		return fmt.Sprintf("- %s **出错**：%s\n", r.Table, truncate(r.Error, 120))
	}
	if r.Consistent {
		return fmt.Sprintf("- %s：%d 行 / %d 桶 / %.2fs\n",
			r.Table, r.RowsSrc, r.Buckets, r.Seconds)
	}
	// 有差异：带差异桶数和类型分布
	line := fmt.Sprintf("- %s **不一致**：源 %d 行 / 目标 %d 行，%d 个桶有差异",
		r.Table, r.RowsSrc, r.RowsDst, r.DiffBuckets)
	if detail && len(r.DiffByKind) > 0 {
		kinds := make([]string, 0, len(r.DiffByKind))
		for k, v := range r.DiffByKind {
			kinds = append(kinds, fmt.Sprintf("%s×%d", k, v))
		}
		sort.Strings(kinds)
		line += "（" + strings.Join(kinds, "，") + "）"
	}
	if len(r.SchemaDiff) > 0 {
		line += "  \n  ⚠️ 列结构差异：" + truncate(strings.Join(r.SchemaDiff, "；"), 100)
	}
	return line + "\n"
}

func truncate(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n]) + "…"
}

// rowsDetail 把下钻出的具体差异主键渲染成简报片段。只报「1 个桶有差异」无法定位
// （一个桶可能有几千行），主键必须打出来。每条差异桶按「仅源端有/仅目标端有/内容不同」分行，每行最多 10 个主键；列表已截到 200 个，完整数据见报告 JSON。
func rowsDetail(r *TableResult) string {
	if len(r.RowDiffs) == 0 {
		// 没下钻：给出明确的下一步指令，而不是让人猜
		if r.DiffBuckets > 0 {
			return "  ⚠️ 未下钻到行，用 `--drill` 重跑可定位具体" + keyLabel(r) + "\n"
		}
		return ""
	}

	const maxDiff = 5 // 最多展开几条差异桶
	const maxPK = 10  // 每行最多列几个主键

	var sb strings.Builder
	n := len(r.RowDiffs)
	if n > maxDiff {
		n = maxDiff
	}
	for i := 0; i < n; i++ {
		d := r.RowDiffs[i]
		// 区间：[lo, hi) 形式，与桶定义一致
		sb.WriteString(fmt.Sprintf("  - 桶 [%d, %d) %s", d.Lo, d.Hi, diffKindText(d.Kind)))
		if d.Note != "" {
			sb.WriteString("（" + d.Note + "）")
		}
		sb.WriteString("\n")

		for _, g := range diffGroups(d) {
			shown := g.pks
			if len(shown) > maxPK {
				shown = shown[:maxPK]
			}
			sb.WriteString(fmt.Sprintf("    %s %d 行，%s：%s",
				g.label, g.total, keyLabel(r), strings.Join(shown, ", ")))
			if g.total > len(shown) {
				sb.WriteString(fmt.Sprintf(" …（共 %d 个）", g.total))
			}
			sb.WriteString("\n")
		}
	}
	if len(r.RowDiffs) > maxDiff {
		sb.WriteString(fmt.Sprintf("  - ...另有 %d 个差异桶，完整清单见报告 JSON\n",
			len(r.RowDiffs)-maxDiff))
	}
	return sb.String()
}

// keyLabel 说明主键值是哪一列、算整数主键还是业务主键，便于运维对照表结构。
func keyLabel(r *TableResult) string {
	col := r.PK
	if col == "" {
		return "主键"
	}
	if isIntType(r.PKType) {
		return "主键 " + col
	}
	return "业务主键 " + col
}

// diffGroup 一类差异行（仅源端有 / 仅目标端有 / 内容不同）；total 是真实行数，
// 可能大于 len(pks)——列表被截断到 200 个。
type diffGroup struct {
	label string
	pks   []string
	total int
}

// diffGroups 把一条 RowDiff 拆成「缺了/多了/内容不同」三类，分行输出（一行太长手机读不了，三类处置动作不同）。
func diffGroups(d RowDiff) []diffGroup {
	add := func(label string, pks []string, total int) diffGroup {
		if total < len(pks) {
			total = len(pks)
		}
		return diffGroup{label: label, pks: pks, total: total}
	}

	var out []diffGroup
	if d.Counts != nil {
		if g := add("仅源端有", d.OnlySrc, d.Counts.OnlySrc); len(g.pks) > 0 {
			out = append(out, g)
		}
		if g := add("仅目标端有", d.OnlyDst, d.Counts.OnlyDst); len(g.pks) > 0 {
			out = append(out, g)
		}
		if g := add("内容不同", d.Changed, d.Counts.Changed); len(g.pks) > 0 {
			out = append(out, g)
		}
		return out
	}
	// 没有 Counts（老报告或构造出来的数据）：以列表长度为准
	if g := add("仅源端有", d.OnlySrc, len(d.OnlySrc)); len(g.pks) > 0 {
		out = append(out, g)
	}
	if g := add("仅目标端有", d.OnlyDst, len(d.OnlyDst)); len(g.pks) > 0 {
		out = append(out, g)
	}
	if g := add("内容不同", d.Changed, len(d.Changed)); len(g.pks) > 0 {
		out = append(out, g)
	}
	return out
}

// diffKindText 差异类型的中文说明。
func diffKindText(kind string) string {
	switch kind {
	case "missing":
		return "目标端整桶为空"
	case "extra":
		return "目标端多出整桶"
	case "count":
		return "行数不同"
	case "hash":
		return "行数相同但内容不同"
	case "unstable":
		return "比对期间数据在变"
	default:
		return kind
	}
}

// ---------------------------------------------------------------- 钉钉

// DingTalk 钉钉机器人客户端（加签模式）。加签算法：
//
//	stringToSign = timestamp + "\n" + secret
//	sign         = urlencode(base64(HmacSHA256(stringToSign, secret)))
//
// 易错点：secret 就是后台给的那串（SEC 开头），不做额外处理；timestamp 是毫秒、
// 与钉钉服务器时差不能超 1 小时；签名要 base64 后再 urlencode。
type DingTalk struct {
	Webhook string // https://oapi.dingtalk.com/robot/send?access_token=xxx
	Secret  string // 加签密钥，形如 SEC...
	Client  *http.Client
}

// sign 计算加签参数。
//
// 返回的 map 含 timestamp 与 sign，拼到 webhook 的 query 上。
func (d *DingTalk) sign(tsMillis int64) (map[string]string, error) {
	if d.Secret == "" {
		return nil, fmt.Errorf("钉钉加签密钥为空")
	}
	stringToSign := fmt.Sprintf("%d\n%s", tsMillis, d.Secret)

	h := hmac.New(sha256.New, []byte(d.Secret))
	h.Write([]byte(stringToSign))
	sign := base64.StdEncoding.EncodeToString(h.Sum(nil))

	return map[string]string{
		"timestamp": fmt.Sprintf("%d", tsMillis),
		// sign 本身不做 URL 编码：base64 里的 + / = 由 SignedURL 的
		// q.Encode() 统一转义，不编码会被服务端解析错。
		"sign": sign,
	}, nil
}

// SignedURL 生成带签名的完整 URL。
func (d *DingTalk) SignedURL(tsMillis int64) (string, error) {
	params, err := d.sign(tsMillis)
	if err != nil {
		return "", err
	}
	u, err := url.Parse(d.Webhook)
	if err != nil {
		return "", fmt.Errorf("webhook 地址非法：%w", err)
	}
	q := u.Query()
	q.Set("timestamp", params["timestamp"])
	q.Set("sign", params["sign"])
	u.RawQuery = q.Encode()
	return u.String(), nil
}

// SendMarkdown 发送 markdown 消息。
//
// 返回 error 表示网络失败或钉钉返回 errcode != 0。
// 钉钉的业务错误（errcode）在 HTTP 200 里返回，必须解析 body 才知道，
// 只看状态码会把「签名错误」当成成功。
func (d *DingTalk) SendMarkdown(title, text string) error {
	if d.Webhook == "" {
		return fmt.Errorf("钉钉 webhook 未配置")
	}
	ts := time.Now().UnixMilli()
	signed, err := d.SignedURL(ts)
	if err != nil {
		return err
	}

	body := map[string]any{
		"msgtype": "markdown",
		"markdown": map[string]string{
			"title": title,
			"text":  text,
		},
	}
	buf, err := json.Marshal(body)
	if err != nil {
		return err
	}

	client := d.Client
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	resp, err := client.Post(signed, "application/json", strings.NewReader(string(buf)))
	if err != nil {
		return fmt.Errorf("请求钉钉失败：%w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("钉钉响应异常（HTTP %d）", resp.StatusCode)
	}
	var out struct {
		ErrCode *int   `json:"errcode"`
		ErrMsg  string `json:"errmsg"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 65536)).Decode(&out); err != nil {
		return fmt.Errorf("解析钉钉响应失败（HTTP %d）：%w", resp.StatusCode, err)
	}
	if out.ErrCode == nil {
		return fmt.Errorf("钉钉响应缺少 errcode")
	}
	if *out.ErrCode != 0 {
		// 常见：310000 sign not match（加签错）、310000 keywords not in content
		return fmt.Errorf("钉钉返回错误：code=%d msg=%s", *out.ErrCode, out.ErrMsg)
	}
	return nil
}
