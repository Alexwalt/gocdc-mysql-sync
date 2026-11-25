// cdc-recon 对账工具入口。两种运行方式：单次模式（默认，退出码 0/1/2）、
// 定时模式（--daily-at HH:MM，每天跑一次并推简报）。两端都直连 MySQL，
// 报告默认落在本机：/var/log/cdc/recon/report-YYYYMMDD.json 每天完整结果，
// latest.json 供监控读取。
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/alexwalt/gocdc-mysql-sync/recon"
)

var appVersion = "1.0.0"

// 全部命令行参数提到包级，供 runOnce 与定时模式共用。
var (
	srcHost = flag.String("src-host", "127.0.0.1", "源库地址")
	srcPort = flag.Int("src-port", 3306, "源库端口")
	srcUser = flag.String("src-user", "root", "源库用户")
	srcPwd  = flag.String("src-password", "", "源库密码")
	srcChar = flag.String("src-charset", "utf8mb4", "源库字符集")

	dstHost = flag.String("dst-host", "", "目标库地址（必填）")
	dstPort = flag.Int("dst-port", 3306, "目标库端口")
	dstUser = flag.String("dst-user", "root", "目标库用户")
	dstPwd  = flag.String("dst-password", "", "目标库密码")
	dstChar = flag.String("dst-charset", "utf8mb4", "目标库字符集")

	tables = flag.String("tables", "",
		"要对的表，逗号分隔。支持 库.表 / 库.* / 库.前缀* 三种写法")
	pk    = flag.String("pk", "id", "主键列名（单列整数）")
	chunk = flag.Int64("chunk", 5000, "每桶主键宽度")
	// 下钻默认开启：不开的话简报只有桶数、拿不到可定位的主键，对账等于白做。
	// 成本可控（只钻差异桶）；只想快速看有没有差异时用 --drill=false 关掉。
	drill    = flag.Bool("drill", true, "是否下钻差异桶到行（默认开；关掉更快但拿不到具体主键）")
	maxDrill = flag.Int("max-drill", 20, "最多下钻几个桶")
	page     = flag.Int("page", 1000, "下钻翻页大小")
	jsonOut  = flag.String("json", "", "单次模式下把结果写成 JSON 文件的路径")
	quiet    = flag.Bool("quiet", false, "只输出结论，不输出过程日志")
	// 打印钉钉简报文本（不发出去）：没有 webhook 看不到简报长什么样，
	// 这个开关让单次模式直接把简报打到终端，部署前后可核对格式。
	printBrief = flag.Bool("brief", false, "打印钉钉简报文本（只打印，不推送）")

	// ---- 定时任务 ----
	dailyAt = flag.String("daily-at", "",
		"每天定时跑并推简报，格式 HH:MM（如 09:00）。留空则只跑一次后退出")
	reportDir = flag.String("report-dir", "/var/log/cdc/recon",
		"定时模式的报告目录")
	reportKeep = flag.Int("report-keep", 90, "报告保留天数")

	// ---- 钉钉 ----
	dingURL    = flag.String("dingtalk-webhook", "", "钉钉机器人 webhook（含 access_token）")
	dingSecret = flag.String("dingtalk-secret", "", "钉钉加签密钥（SEC 开头）")
	dingWhen   = flag.String("dingtalk-when", "always",
		"何时推送：always（每次都推）/ fail（仅异常时）/ never（不推）")

	// ---- 版本 ----
	showVersion = flag.Bool("version", false, "打印版本号后退出")
)

func main() {
	flag.Parse()

	// 版本自证优先于参数校验：构建期和部署后都要能单独查版本，
	// 不能因为没传 --tables 就失败（Dockerfile 里的断言依赖这一点）。
	if *showVersion {
		fmt.Println(appVersion)
		return
	}

	if *tables == "" {
		fmt.Fprintln(os.Stderr, "必须用 --tables 指定要对的表（格式 库.表，逗号分隔）")
		fmt.Fprintln(os.Stderr, "用 -version 查看版本")
		os.Exit(2)
	}

	if *dailyAt != "" {
		if err := runDaily(*dailyAt, *reportDir, *reportKeep,
			*dingURL, *dingSecret, *dingWhen, *tables); err != nil {
			fmt.Fprintf(os.Stderr, "%v\n", err)
			os.Exit(2)
		}
		return
	}

	os.Exit(runOnce())
}

// runOnce 跑一次对账，返回退出码（0 一致 / 1 有差异 / 2 出错）。
func runOnce() int {
	logf := func(format string, args ...any) {
		if *quiet {
			return
		}
		fmt.Printf(format+"\n", args...)
	}

	// 源端：直连
	src, err := recon.NewDbSide(*srcHost, *srcPort, *srcUser, *srcPwd,
		*srcChar, "源端")
	if err != nil {
		fmt.Fprintf(os.Stderr, "%v\n", err)
		return 2
	}
	defer src.Close()

	// 目标端：直连
	if *dstHost == "" {
		fmt.Fprintln(os.Stderr, "必须指定 --dst-host（目标库地址）")
		return 2
	}
	dst, err := recon.NewDbSide(*dstHost, *dstPort, *dstUser, *dstPwd,
		*dstChar, "目标端")
	if err != nil {
		fmt.Fprintf(os.Stderr, "%v\n", err)
		return 2
	}
	defer dst.Close()
	fmt.Printf("目标端：直连 %s:%d\n", *dstHost, *dstPort)

	t0 := time.Now()
	var results []*recon.TableResult

	// 展开通配符：需向目标端查表清单，结果是「库里所有单列整数主键的表」。
	specs, err := recon.ExpandTableSpec(strings.Split(*tables, ","), dst)
	if err != nil {
		fmt.Fprintf(os.Stderr, "展开表清单失败：%v\n", err)
		return 2
	}
	if len(specs) == 0 {
		fmt.Fprintln(os.Stderr, "没有要对账的表")
		return 2
	}
	// 展开了才打印清单：精确匹配时打一长串等于噪音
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
	logf("共 %d 张表待对账", len(specs))

	for _, spec := range specs {
		// 展开时带回了实际主键名（不一定是 id），精确匹配时用命令行 --pk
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
		// 下钻明细要打到终端：只写 JSON 人看不到，--drill 等于白算。
		for _, d := range r.RowDiffs {
			printRowDiff(d)
		}
	}

	// 简报预览：与钉钉推送的是同一段文本，便于核对「差异主键有没有打出来」
	if *printBrief {
		b := recon.NewBrief(results, time.Since(t0))
		fmt.Println("----- 钉钉简报预览（未推送） -----")
		fmt.Println(b.Summary())
		fmt.Println("----- 简报结束 -----")
	}

	// JSON 输出
	if *jsonOut != "" {
		if err := writeJSON(*jsonOut, results, time.Since(t0)); err != nil {
			fmt.Fprintf(os.Stderr, "写 JSON 失败：%v\n", err)
		} else {
			fmt.Printf("结果已写入 %s\n", *jsonOut)
		}
	}

	return exitCode(results)
}

// writeJSON 把结果写成 JSON 文件（先写临时文件再 rename，避免读到半个文件）。
func writeJSON(path string, results []*recon.TableResult, elapsed time.Duration) error {
	payload := map[string]any{
		"version": appVersion,
		"at":      time.Now().Format("2006-01-02 15:04:05"),
		"elapsed": float64(int64(elapsed.Seconds()*1000)) / 1000,
		"tables":  results,
	}
	b, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// exitCode 0 全部一致 / 1 有差异 / 2 有错误。
func exitCode(results []*recon.TableResult) int {
	code := 0
	for _, r := range results {
		if r.Error != "" {
			return 2
		}
		if !r.Consistent {
			code = 1
		}
	}
	return code
}

// printRowDiff 打印一个差异桶的下钻结果。
func printRowDiff(d recon.RowDiff) {
	if d.Note != "" {
		// unstable：桶指纹不等但行级一致，通常是对比期间源库还在写
		fmt.Printf("    桶 [%d,%d]  %s\n", d.Lo, d.Hi, d.Note)
		return
	}
	if d.Counts == nil {
		fmt.Printf("    桶 [%d,%d]  有差异\n", d.Lo, d.Hi)
		return
	}
	fmt.Printf("    桶 [%d,%d]  差异 %d 行\n", d.Lo, d.Hi,
		d.Counts.OnlySrc+d.Counts.OnlyDst+d.Counts.Changed)
	if len(d.OnlySrc) > 0 {
		fmt.Printf("      仅源端有 %d 行：%s\n", d.Counts.OnlySrc, joinPK(d.OnlySrc))
	}
	if len(d.OnlyDst) > 0 {
		fmt.Printf("      仅目标端有 %d 行：%s\n", d.Counts.OnlyDst, joinPK(d.OnlyDst))
	}
	if len(d.Changed) > 0 {
		fmt.Printf("      内容不同 %d 行：%s\n", d.Counts.Changed, joinPK(d.Changed))
	}
}

// joinPK 拼接主键列表，最多显示 20 个（后端已截到 200，终端打两百个没人看）。
func joinPK(pks []string) string {
	const max = 20
	if len(pks) <= max {
		return strings.Join(pks, ", ")
	}
	return strings.Join(pks[:max], ", ") + fmt.Sprintf(" …（共 %d 个）", len(pks))
}
