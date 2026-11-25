package main

// 定时对账任务，用 robfig/cron/v3 调度：标准 5 段 cron 表达式、内置时区处理，
// 跨天跨月等边界由库负责。不做分布式锁——对账只读，重复跑只是浪费资源，
// 两份简报各推一次可接受。
// 兼容性：--daily-at 接受 HH:MM（内部转 "M H * * *"）或完整 cron 表达式。

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/robfig/cron/v3"

	"github.com/alexwalt/gocdc-mysql-sync/recon"
)

// buildCronSpec 把 --daily-at 的输入转成 cron 表达式。
// 支持 "09:00"（转成 "0 9 * * *"）与完整 cron 表达式（如 "0 9 * * 1-5"）原样使用。
// 判断依据：含空格视为完整 cron 表达式，否则按 HH:MM 解析。
func buildCronSpec(at string) (string, error) {
	at = strings.TrimSpace(at)
	if at == "" {
		return "", fmt.Errorf("--daily-at 为空")
	}
	// 含空格 → 当成完整 cron 表达式交给库校验
	if strings.ContainsAny(at, " \t") {
		return at, nil
	}
	// @daily 这类宏
	if strings.HasPrefix(at, "@") {
		return at, nil
	}
	hh, mm, err := parseHHMM(at)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%d %d * * *", mm, hh), nil
}

// runDaily 按 cron 表达式定时跑，直到进程被杀。
func runDaily(at, dir string, keepDays int,
	webhook, secret, when, tables string) error {

	spec, err := buildCronSpec(at)
	if err != nil {
		return err
	}
	if when != "always" && when != "fail" && when != "never" {
		return fmt.Errorf("--dingtalk-when 只能是 always / fail / never，当前 %q", when)
	}
	if webhook != "" && when != "never" && secret == "" {
		return fmt.Errorf("配了 --dingtalk-webhook 就必须配 --dingtalk-secret" +
			"（钉钉加签模式），或显式 --dingtalk-when never 关掉推送")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("创建报告目录 %s 失败：%w", dir, err)
	}

	ding := &recon.DingTalk{Webhook: webhook, Secret: secret}
	if webhook != "" && when != "never" {
		fmt.Printf("钉钉推送已启用（when=%s）\n", when)
	}

	// 用本地时区（容器里由 TZ 决定），不硬编码 UTC+8，否则换个部署环境就要改代码。
	c := cron.New(cron.WithLocation(time.Local))

	_, err = c.AddFunc(spec, func() {
		defer func() {
			// 单次对账 panic 不能把整个调度器带崩
			if r := recover(); r != nil {
				fmt.Fprintf(os.Stderr, "对账过程 panic：%v\n", r)
			}
		}()

		code, brief := doReconcile(tables, dir)
		cleanupOldReports(dir, keepDays)

		shouldPush := false
		switch when {
		case "always":
			shouldPush = webhook != ""
		case "fail":
			shouldPush = webhook != "" && code != 0
		case "never":
			shouldPush = false
		}
		if shouldPush {
			title := fmt.Sprintf("CDC 对账简报 %s", brief.At.Format("01-02"))
			if err := ding.SendMarkdown(title, brief.Summary()); err != nil {
				// 推送失败不影响对账本身，但要能在日志里看到
				fmt.Fprintf(os.Stderr, "钉钉推送失败：%v\n", err)
			} else {
				fmt.Println("简报已推送到钉钉")
			}
		}
	})
	if err != nil {
		return fmt.Errorf("cron 表达式 %q 非法：%w", spec, err)
	}

	fmt.Printf("定时对账已启动：cron=%q（输入 %q），报告目录 %s，保留 %d 天\n",
		spec, at, dir, keepDays)
	fmt.Printf("对账表：%s\n", tables)

	c.Start()
	// 打印下次执行时刻，便于确认调度生效
	for _, e := range c.Entries() {
		fmt.Printf("下次执行：%s\n", e.Next.Format("2006-01-02 15:04:05"))
	}

	// 阻塞直到进程被杀。用 ctx 而不是 select{} 是为了将来支持优雅退出。
	<-context.Background().Done()
	return nil
}

// doReconcile 跑一次对账并落盘报告。
func doReconcile(tables, dir string) (int, *recon.Brief) {
	t0 := time.Now()
	fmt.Printf("\n========== 开始对账 %s ==========\n", t0.Format("2006-01-02 15:04:05"))

	logf := func(format string, args ...any) {
		fmt.Printf(format+"\n", args...)
	}

	src, err := recon.NewDbSide(*srcHost, *srcPort, *srcUser, *srcPwd,
		*srcChar, "源端")
	if err != nil {
		fmt.Fprintf(os.Stderr, "%v\n", err)
		return 2, recon.NewBrief(nil, time.Since(t0))
	}
	defer src.Close()

	dst, err := buildDstSide()
	if err != nil {
		fmt.Fprintf(os.Stderr, "%v\n", err)
		return 2, recon.NewBrief(nil, time.Since(t0))
	}
	defer dst.Close()

	var results []*recon.TableResult

	// 展开通配符（与单次模式同一套逻辑）
	specs, err := recon.ExpandTableSpec(strings.Split(tables, ","), dst)
	if err != nil {
		fmt.Fprintf(os.Stderr, "展开表清单失败：%v\n", err)
		return 2, recon.NewBrief(nil, time.Since(t0))
	}
	if len(specs) == 0 {
		fmt.Fprintln(os.Stderr, "没有要对账的表")
		return 2, recon.NewBrief(nil, time.Since(t0))
	}
	var expandedCount int
	for _, s := range specs {
		if s.Expanded {
			expandedCount++
		}
	}
	if expandedCount > 0 {
		fmt.Printf("通配符展开为 %d 张表：%s\n", len(specs),
			strings.Join(recon.SortedTableNames(specs), ", "))
	}

	for _, spec := range specs {
		pkName := *pk
		if spec.PK != "" {
			pkName = spec.PK
		}
		r := recon.ReconTable(src, dst, spec.DB, spec.Table, pkName, recon.Options{
			Chunk: *chunk, Drill: *drill, MaxDrill: *maxDrill,
			Page: *page, Logf: logf,
		})
		results = append(results, r)
		fmt.Println(r.Summary())
	}

	elapsed := time.Since(t0)
	brief := recon.NewBrief(results, elapsed)
	code := exitCode(results)

	// 落盘：每天一个文件 + latest.json
	day := t0.Format("20060102")
	daily := filepath.Join(dir, "report-"+day+".json")
	if err := writeJSON(daily, results, elapsed); err != nil {
		fmt.Fprintf(os.Stderr, "写报告失败：%v\n", err)
	}
	latest := filepath.Join(dir, "latest.json")
	if err := writeJSON(latest, results, elapsed); err != nil {
		fmt.Fprintf(os.Stderr, "写 latest.json 失败：%v\n", err)
	}

	fmt.Printf("对账结束：%s（退出码 %d），报告 %s\n", brief.Verdict(), code, daily)
	return code, brief
}

// buildDstSide 构造目标端（直连）。
func buildDstSide() (recon.Side, error) {
	if *dstHost == "" {
		return nil, fmt.Errorf("必须指定 --dst-host（目标库地址）")
	}
	return recon.NewDbSide(*dstHost, *dstPort, *dstUser, *dstPwd, *srcChar, "目标端")
}

// parseHHMM 解析 "HH:MM"。
func parseHHMM(s string) (int, int, error) {
	parts := strings.Split(strings.TrimSpace(s), ":")
	if len(parts) != 2 {
		return 0, 0, fmt.Errorf("--daily-at 格式应为 HH:MM 或完整 cron 表达式，当前 %q", s)
	}
	hh, err1 := strconv.Atoi(parts[0])
	mm, err2 := strconv.Atoi(parts[1])
	if err1 != nil || err2 != nil || hh < 0 || hh > 23 || mm < 0 || mm > 59 {
		return 0, 0, fmt.Errorf("--daily-at 时间非法：%q", s)
	}
	return hh, mm, nil
}

// cleanupOldReports 删除超过保留期的报告文件。
// 只删 report-YYYYMMDD.json，不碰 latest.json 和别的文件——
// 万一 --report-dir 指到了别的目录，也不会误删。
func cleanupOldReports(dir string, keepDays int) {
	if keepDays <= 0 {
		return
	}
	cutoff := time.Now().AddDate(0, 0, -keepDays)

	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, e := range entries {
		name := e.Name()
		if !strings.HasPrefix(name, "report-") || !strings.HasSuffix(name, ".json") {
			continue
		}
		dayStr := strings.TrimSuffix(strings.TrimPrefix(name, "report-"), ".json")
		day, err := time.ParseInLocation("20060102", dayStr, time.Local)
		if err != nil {
			continue
		}
		if day.Before(cutoff) {
			if err := os.Remove(filepath.Join(dir, name)); err == nil {
				fmt.Printf("清理过期报告：%s\n", name)
			}
		}
	}
}
