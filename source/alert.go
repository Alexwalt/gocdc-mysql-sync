package source

// 推送持续失败告警。
//
// 网络中断时采集端会无限重试（正确行为），但期间只有一串 WARN，进程看着
// 活着、目标库却一行新数据都没有——静默停摆比崩溃更难发现。设计：连续
// 失败满 AlertAfter（默认 30 分钟）发第一条，之后按 AlertMinInterval 节流
// 重复提醒（「还没恢复」的心跳，避免告警被淹没后遗忘），恢复后发一条
// 「已恢复」——只告警不报恢复，人被叫起来却不知道何时能睡；结束时间能
// 直接算中断时长、判断是否要补数据。

import (
	"fmt"
	"time"

	core "github.com/alexwalt/gocdc-mysql-sync/common"
)

// alertState 告警状态机。
type alertState struct {
	ding *core.DingTalk

	alertAfter  time.Duration
	minInterval time.Duration

	// 连续失败起点。零值表示当前正常。
	failSince time.Time
	lastSent  time.Time

	// 最近一次失败原因（告警内容用）
	lastReason string
	// 失败期间累计的重试次数
	retries int
}

// newAlertState 按配置建状态机。未配置 webhook 时返回 nil（方法安全）。
// AlertAfter/MinInterval <= 0 时用默认 30 分钟：配成 0 会网络抖一下就告警。
func newAlertState(cfg *Config) *alertState {
	d := core.NewDingTalk(core.DingTalkConfig{
		Webhook:     cfg.AlertWebhook,
		Secret:      cfg.AlertSecret,
		Timeout:     cfg.AlertTimeout,
		MinInterval: 0, // 去重由本文件的 alertState 负责，这里不重复
	})
	if !d.Enabled() {
		return nil
	}
	after := cfg.AlertAfter
	if after <= 0 {
		after = 30 * time.Minute
	}
	interval := cfg.AlertMinInterval
	if interval <= 0 {
		interval = 30 * time.Minute
	}
	return &alertState{ding: d, alertAfter: after, minInterval: interval}
}

// enabled 是否可用。
func (a *alertState) enabled() bool { return a != nil && a.ding.Enabled() }

// onFailure 记录一次推送失败，到阈值且该发时发告警。由推送路径每次失败
// 调用，只做内存判断 + 偶尔发 HTTP，不发 HTTP 时开销是几次时间比较。
func (a *alertState) onFailure(reason string, file string, pos int64, pendingTxns int) {
	if !a.enabled() {
		return
	}
	now := time.Now()
	a.retries++
	a.lastReason = reason

	if a.failSince.IsZero() {
		a.failSince = now
	}

	elapsed := now.Sub(a.failSince)
	if elapsed < a.alertAfter {
		// 还没到阈值，只累计。
		return
	}

	// 到阈值了。首次发，或距上次已超过重复间隔
	if !a.lastSent.IsZero() && now.Sub(a.lastSent) < a.minInterval {
		return
	}
	a.lastSent = now

	// 缓存里还有多少事务没发出去——这是判断「会丢多少」的关键指标
	title := "CDC 同步中断告警"
	lines := []string{
		fmt.Sprintf("**持续失败**：%s", durText(elapsed)),
	}
	// 位点：拿不到时不要输出「:0」这种误导性的值
	if file != "" && pos > 0 {
		lines = append(lines, fmt.Sprintf("**当前位点**：`%s:%d`（位点未推进）", file, pos))
	} else if pos > 0 {
		lines = append(lines, fmt.Sprintf("**当前位点**：`%d`（位点未推进）", pos))
	}
	lines = append(lines,
		fmt.Sprintf("**失败原因**：%s", truncate(reason, 400)),
		fmt.Sprintf("**重试次数**：%d", a.retries),
	)
	if pendingTxns > 0 {
		lines = append(lines, fmt.Sprintf(
			"**待发事务**：%d 个（已落本地缓存，恢复后自动补发）", pendingTxns))
	}
	lines = append(lines, fmt.Sprintf("**起始时间**：%s",
		a.failSince.Format("2006-01-02 15:04:05")))

	go func() {
		if err := a.ding.SendMarkdown(title, joinLines(lines), ""); err != nil {
			LogErr("发送告警失败：%v", err)
		}
	}()
	Log("已发送中断告警（已失败 %s）", durText(elapsed))
}

// onSuccess 推送成功：如果之前处于失败状态，发一条恢复通知。
func (a *alertState) onSuccess() {
	if !a.enabled() || a.failSince.IsZero() {
		return
	}
	elapsed := time.Since(a.failSince)
	start := a.failSince
	retries := a.retries

	a.failSince = time.Time{}
	a.lastSent = time.Time{}
	a.retries = 0
	a.lastReason = ""

	// 只有真正发过告警（或失败够久）才发恢复，避免抖动时来回报
	if elapsed < a.alertAfter {
		Log("推送已恢复（中断 %s，未达告警阈值，不发通知）", durText(elapsed))
		return
	}

	title := "CDC 同步已恢复"
	lines := []string{
		fmt.Sprintf("**中断时长**：%s", durText(elapsed)),
		fmt.Sprintf("**开始时间**：%s", start.Format("2006-01-02 15:04:05")),
		fmt.Sprintf("**结束时间**：%s", time.Now().Format("2006-01-02 15:04:05")),
		fmt.Sprintf("**期间重试**：%d 次", retries),
	}
	go func() {
		if err := a.ding.SendMarkdown(title, joinLines(lines), ""); err != nil {
			LogErr("发送恢复通知失败：%v", err)
		}
	}()
	Log("已发送恢复通知（中断 %s）", durText(elapsed))
}

// FailedFor 当前已连续失败多久。未失败返回 0。
func (a *alertState) FailedFor() time.Duration {
	if a == nil || a.failSince.IsZero() {
		return 0
	}
	return time.Since(a.failSince)
}

// 辅助

func durText(d time.Duration) string {
	if d < time.Minute {
		return fmt.Sprintf("%.0f 秒", d.Seconds())
	}
	if d < time.Hour {
		return fmt.Sprintf("%.1f 分钟", d.Minutes())
	}
	h := int(d.Hours())
	m := int(d.Minutes()) % 60
	if m == 0 {
		return fmt.Sprintf("%d 小时", h)
	}
	return fmt.Sprintf("%d 小时 %d 分钟", h, m)
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}

func joinLines(lines []string) string {
	out := ""
	for i, l := range lines {
		if i > 0 {
			out += "\n\n"
		}
		out += l
	}
	return out
}
