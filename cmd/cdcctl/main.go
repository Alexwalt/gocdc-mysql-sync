// cdcctl 是采集端的运行时控制工具，不重启进程完成运维动作。
// 子命令：status 看状态/位点/推送计数，pause 暂停（位点停在最后成功推送处），
// resume 恢复，stop 优雅停止，setpos <file> <pos> [--yes] 改位点并重建读取流
// （危险动作，需确认），version 打印版本，ping 只探活供脚本用。
//
// 设计取舍：只连回环 127.0.0.1，不提供远程控制（鉴权/防重放超出职责，
// 外部操作先 docker exec）；每个子命令一次请求一次响应，不常驻。
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"time"
)

// appVersion 编译期可覆盖的版本号（-ldflags -X 注入，必须是 var）。默认 "dev"
// 表示未经版本注入的本地构建，不是正式发布产物。
var appVersion = "dev"

func main() {
	addr := flag.String("addr", envOr("CDC_CTL_ADDR", "127.0.0.1:9102"), "控制接口地址")
	token := flag.String("token", os.Getenv("CDC_CTL_TOKEN"), "控制接口令牌")
	timeout := flag.Int("timeout", 10, "请求超时秒数")
	asJSON := flag.Bool("json", false, "以 JSON 输出，便于脚本处理")
	showVersion := flag.Bool("version", false, "打印版本号后退出")
	flag.Usage = usage
	flag.Parse()

	// 版本自证：镜像标签与二进制内版本号可能不一致，-version 是最直接的核对手段。
	if *showVersion {
		fmt.Println(appVersion)
		return
	}

	args := flag.Args()
	if len(args) == 0 {
		usage()
		os.Exit(2)
	}

	c := &client{addr: *addr, token: *token,
		hc: &http.Client{Timeout: time.Duration(*timeout) * time.Second}}

	var err error
	switch args[0] {
	case "status":
		err = c.do("GET", "/ctl/status", nil, *asJSON, printStatus)
	case "pause":
		reason := ""
		if len(args) > 1 {
			reason = args[1]
		}
		q := map[string]string{}
		if reason != "" {
			q["reason"] = reason
		}
		err = c.do("POST", "/ctl/pause", q, *asJSON, printSimple)
	case "resume":
		err = c.do("POST", "/ctl/resume", nil, *asJSON, printSimple)
	case "stop":
		err = c.do("POST", "/ctl/stop", nil, *asJSON, printSimple)
	case "ping":
		err = c.do("GET", "/ctl/status", nil, false, func(m map[string]any) {
			fmt.Println("ok")
		})
	case "setpos":
		if len(args) < 3 {
			fmt.Fprintln(os.Stderr, "用法：cdcctl setpos <binlog 文件> <位点> [--yes]")
			fmt.Fprintln(os.Stderr, "例：  cdcctl setpos mysql-bin.000046 382213184")
			fmt.Fprintln(os.Stderr)
			fmt.Fprintln(os.Stderr, "改位点不可逆：往前跳过的数据同步进程不会回头补，")
			fmt.Fprintln(os.Stderr, "往回退会重放一大段。确认后加 --yes 跳过交互确认。")
			os.Exit(2)
		}
		if _, e := strconv.ParseInt(args[2], 10, 64); e != nil {
			fmt.Fprintf(os.Stderr, "位点必须是整数：%q\n", args[2])
			os.Exit(2)
		}
		// 交互确认：服务端已要求 confirm 参数（防误解协议直接调接口），这里再加
		// 一层，防的是「命令行里打错一个数字」——这种错误靠自己看不出来。
		confirmed := false
		for _, a := range args[3:] {
			if a == "--yes" || a == "-y" {
				confirmed = true
			}
		}
		if !confirmed {
			want := args[1] + ":" + args[2]
			fmt.Printf("即将把同步进程位点改为 %s\n", want)
			fmt.Printf("这会丢弃当前进度、直接从该位置重读。\n")
			fmt.Printf("确认请输入 %s（其他任何输入都会取消）：", want)
			var input string
			fmt.Scanln(&input)
			if input != want {
				fmt.Fprintln(os.Stderr, "已取消，位点未改动")
				os.Exit(1)
			}
		}
		err = c.do("POST", "/ctl/setpos",
			map[string]string{"file": args[1], "pos": args[2],
				"confirm": args[1] + ":" + args[2]},
			*asJSON, printSimple)
	case "version":
		fmt.Println(appVersion)
		return
	default:
		fmt.Fprintf(os.Stderr, "未知子命令：%s\n\n", args[0])
		usage()
		os.Exit(2)
	}

	if err != nil {
		fmt.Fprintf(os.Stderr, "%v\n", err)
		os.Exit(1)
	}
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func usage() {
	fmt.Fprintf(os.Stderr, `cdcctl %s —— 采集端运行时控制

用法：
  cdcctl [选项] <子命令> [参数]

子命令：
  status                查看状态、位点、推送计数
  pause [原因]          暂停读取（位点停在最后一次成功推送处）
  resume                恢复读取
  stop                  优雅停止（收尾后进程退出）
  setpos <file> <pos>   改位点并重建读取流，如 setpos mysql-bin.000046 382213184
  ping                  只探活，成功输出 ok
  version               版本

选项：
  -addr string    控制接口地址（默认 127.0.0.1:9102，或环境变量 CDC_CTL_ADDR）
  -token string   令牌（默认取环境变量 CDC_CTL_TOKEN）
  -timeout int    请求超时秒数（默认 10）
  -json           以 JSON 输出，便于脚本处理

示例：
  # 源库要维护，先暂停，完了再恢复
  cdcctl pause "源库主备切换"
  cdcctl status
  cdcctl resume

  # 位点坏了，从接收端反推出的位点重新开始
  cdcctl pause
  cdcctl setpos mysql-bin.000046 382213184
  cdcctl status
  cdcctl resume

注意：
  这只是「停读」，进程还在。要彻底下线用 docker compose stop。
  容器的 restart 策略是 unless-stopped，stop 之后被信号终止的话会被拉起。
`, appVersion)
}

type client struct {
	addr  string
	token string
	hc    *http.Client
}

func (c *client) do(method, path string, q map[string]string,
	asJSON bool, show func(map[string]any)) error {

	u := "http://" + c.addr + path
	if len(q) > 0 {
		u += "?"
		first := true
		for k, v := range q {
			if !first {
				u += "&"
			}
			u += k + "=" + urlEscape(v)
			first = false
		}
	}

	req, err := http.NewRequest(method, u, nil)
	if err != nil {
		return err
	}
	if c.token != "" {
		req.Header.Set("X-CDC-Token", c.token)
	}

	resp, err := c.hc.Do(req)
	if err != nil {
		// 连不上是最常见的情况，直接给出排查方向，不要只抛裸错误
		return fmt.Errorf("连不上控制接口 %s：%v\n"+
			"  ① 同步进程是否在跑：docker compose ps\n"+
			"  ② 控制端口是否启用：CDC_CTL_PORT 是否为 0\n"+
			"  ③ 是否要在容器内执行：docker compose exec sync cdcctl status",
			c.addr, err)
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))

	// 用 UseNumber 解码：大整数位点解成 float64 超过 2^53 会丢精度，
	// 还会打印成科学计数法，运维没法直接用。
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var m map[string]any
	_ = dec.Decode(&m)

	if resp.StatusCode != 200 {
		if e, ok := m["error"]; ok {
			return fmt.Errorf("失败（HTTP %d）：%v", resp.StatusCode, e)
		}
		return fmt.Errorf("失败（HTTP %d）：%s", resp.StatusCode, string(body))
	}

	if asJSON {
		fmt.Println(string(body))
		return nil
	}
	if m == nil {
		fmt.Print(string(body))
		return nil
	}
	show(m)
	return nil
}

// urlEscape 只转义必要的字符。参数都是文件名、位点、原因说明，
// 不引第三方包就够用。
func urlEscape(s string) string {
	out := make([]byte, 0, len(s)*3)
	for i := 0; i < len(s); i++ {
		ch := s[i]
		switch {
		case ch >= 'a' && ch <= 'z', ch >= 'A' && ch <= 'Z',
			ch >= '0' && ch <= '9', ch == '-', ch == '_', ch == '.', ch == ':':
			out = append(out, ch)
		default:
			out = append(out, '%')
			const hex = "0123456789ABCDEF"
			out = append(out, hex[ch>>4], hex[ch&0xF])
		}
	}
	return string(out)
}

func printStatus(m map[string]any) {
	state, _ := m["state"].(string)
	fmt.Printf("状态      %s\n", stateLabel(state))
	if r, ok := m["reason"]; ok && r != "" {
		fmt.Printf("暂停原因  %v\n", r)
	}
	if v, ok := m["paused_seconds"]; ok {
		fmt.Printf("已暂停    %v 秒\n", v)
	}
	if v, ok := m["read_pos"]; ok && v != "" {
		fmt.Printf("读取位点  %v\n", v)
	}
	if v, ok := m["applied_pos"]; ok && v != "" {
		fmt.Printf("落库位点  %v\n", v)
	}
	if v, ok := m["spool_txns"]; ok {
		fmt.Printf("待落库    %v 个事务", v)
		if f, ok := toFloat(v); ok && f > 0 {
			fmt.Printf("（目标库落后或不可用，读取仍在继续）")
		}
		fmt.Println()
	}
	if v, ok := m["spool_bytes"]; ok {
		fmt.Printf("缓存占用  %v 字节\n", v)
	}
	if v, ok := m["batches"]; ok {
		fmt.Printf("已落库    %v 批\n", v)
	}
	if v, ok := m["rows_total"]; ok {
		fmt.Printf("已读取    %v 行\n", v)
	}
	if v, ok := m["large_txn"]; ok {
		fmt.Printf("大事务    %v 次\n", v)
	}
}

func toFloat(v any) (float64, bool) {
	switch x := v.(type) {
	case json.Number:
		f, err := x.Float64()
		return f, err == nil
	case float64:
		return x, true
	case int:
		return float64(x), true
	case int64:
		return float64(x), true
	}
	return 0, false
}

func stateLabel(s string) string {
	switch s {
	case "running":
		return "running  （正常读取推送）"
	case "paused":
		return "paused   （已暂停，位点不再推进）"
	case "stopped":
		return "stopped  （正在停止）"
	}
	return s
}

func printSimple(m map[string]any) {
	if s, ok := m["state"]; ok {
		fmt.Printf("状态已变为 %v\n", s)
	}
	if n, ok := m["note"]; ok {
		fmt.Printf("%v\n", n)
	}
	if f, ok := m["file"]; ok {
		// pos 可能是 json.Number，直接 %v 会打印接口类型的内部形式，统一转字符串
		fmt.Printf("目标位点 %v:%s\n", f, fmtNum(m["pos"]))
	}
	if ok, _ := m["ok"].(bool); ok {
		if _, hasState := m["state"]; !hasState {
			fmt.Println("成功")
		}
	}
}

// fmtNum 把数字字段转成不带科学计数法的字符串。
func fmtNum(v any) string {
	if n, ok := v.(json.Number); ok {
		return n.String()
	}
	return fmt.Sprint(v)
}
