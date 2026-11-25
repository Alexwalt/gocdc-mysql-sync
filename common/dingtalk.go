package core

// 钉钉机器人客户端：加签、发送、去重闸门。从 sink/alert.go 抽出共用，
// 两份实现会在加签算法、errcode 判定、去重窗口上漂移。
// 钉钉的两个坑：时间戳必须毫秒（用秒报 310000 invalid timestamp）；
// 业务失败也返回 HTTP 200，错误在响应体 errcode 里——只看状态码会把
// 签名错误、关键词不匹配全当成发送成功。

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// DingTalkConfig 钉钉告警配置。
type DingTalkConfig struct {
	Webhook     string // 完整 webhook 地址（含 access_token）
	Secret      string // 加签密钥（SEC 开头）；为空表示不加密（仅限测试）
	Timeout     time.Duration
	MinInterval time.Duration // 同一 dedupKey 的最小发送间隔
}

// Enabled 是否配置了 webhook。
func (c *DingTalkConfig) Enabled() bool {
	return c != nil && strings.TrimSpace(c.Webhook) != ""
}

// DingTalk 钉钉客户端。
type DingTalk struct {
	cfg DingTalkConfig

	mu   sync.Mutex
	seen map[string]*dingEntry
}

type dingEntry struct {
	last time.Time
	held int
}

// 去重表键上限：键正常只有十几个，设上限只为防御异常输入撑大内存。
const dingSeenMax = 500

// NewDingTalk 创建客户端。webhook 为空时返回 nil（所有方法安全）。
func NewDingTalk(cfg DingTalkConfig) *DingTalk {
	if !cfg.Enabled() {
		return nil
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 5 * time.Second
	}
	if cfg.MinInterval <= 0 {
		cfg.MinInterval = 5 * time.Minute
	}
	return &DingTalk{cfg: cfg, seen: map[string]*dingEntry{}}
}

// Enabled 是否可用。
func (d *DingTalk) Enabled() bool { return d != nil && d.cfg.Enabled() }

// SignedURL 拼出带加签参数的完整地址。算法：「毫秒时间戳\n密钥」做
// HMAC-SHA256，Base64 后 urlencode，附在 timestamp 与 sign 两个查询参数上。
func (d *DingTalk) SignedURL(now time.Time) string {
	base := d.cfg.Webhook
	if d.cfg.Secret == "" {
		return base
	}
	ts := fmt.Sprintf("%d", now.UnixMilli())
	mac := hmac.New(sha256.New, []byte(d.cfg.Secret))
	mac.Write([]byte(ts + "\n" + d.cfg.Secret))
	sign := url.QueryEscape(base64.StdEncoding.EncodeToString(mac.Sum(nil)))

	sep := "?"
	if strings.Contains(base, "?") {
		sep = "&"
	}
	return base + sep + "timestamp=" + ts + "&sign=" + sign
}

// gate 去重闸门，返回 (是否放行, 期间被抑制的次数)。防「同一故障每秒报一次」
// 刷爆群：窗口内只累计不发送，窗口外放行一次并带上抑制次数让人知道量级。
func (d *DingTalk) gate(key string) (bool, int) {
	now := time.Now()
	d.mu.Lock()
	defer d.mu.Unlock()

	if len(d.seen) > dingSeenMax {
		d.seen = map[string]*dingEntry{}
	}
	if e, ok := d.seen[key]; ok {
		if now.Sub(e.last) < d.cfg.MinInterval {
			e.held++
			return false, e.held
		}
		held := e.held
		d.seen[key] = &dingEntry{last: now}
		return true, held
	}
	d.seen[key] = &dingEntry{last: now}
	return true, 0
}

// SendMarkdown 发一条 markdown 消息；dedupKey 非空时按 MinInterval 去重，为空每次都发。
func (d *DingTalk) SendMarkdown(title, text, dedupKey string) error {
	if !d.Enabled() {
		return nil
	}

	if dedupKey != "" {
		ok, held := d.gate(dedupKey)
		if !ok {
			return nil
		}
		if held > 0 {
			text += fmt.Sprintf("\n\n（期间同类告警被抑制 %d 次）", held)
		}
	}

	payload := map[string]any{
		"msgtype": "markdown",
		"markdown": map[string]string{
			"title": title,
			"text":  "### " + title + "\n\n" + text,
		},
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("构造告警报文失败：%w", err)
	}

	client := &http.Client{Timeout: d.cfg.Timeout}
	resp, err := client.Post(d.SignedURL(time.Now()), "application/json", bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("推送告警失败：%w", err)
	}
	defer resp.Body.Close()

	// 业务失败也是 200，必须看 errcode（文件头说明）
	rb, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if resp.StatusCode != 200 {
		return fmt.Errorf("推送告警失败：HTTP %d %s", resp.StatusCode, string(rb))
	}
	var r struct {
		ErrCode int    `json:"errcode"`
		ErrMsg  string `json:"errmsg"`
	}
	if err := json.Unmarshal(rb, &r); err == nil && r.ErrCode != 0 {
		return fmt.Errorf("钉钉返回错误：errcode=%d errmsg=%s", r.ErrCode, r.ErrMsg)
	}
	return nil
}
