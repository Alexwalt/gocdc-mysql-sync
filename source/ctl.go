package source

// 运行时控制：暂停（源库维护/异常时先刹住）、恢复、改位点（重放定位）。
// 「暂停」做在事件循环顶部：读到新事件后先等放行信号再处理；绝不在事务
// 中间暂停——一个事务的多行事件必须整批处理完，中途停会残缺，恢复后
// 行为不可预测。控制接口走本地 HTTP（默认 127.0.0.1:9102）不对外监听；
// 不用 unix socket：容器里挂 socket 还要多一层卷映射，回环端口已够用。

import (
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"
)

// CtlState 采集端的运行状态。
type CtlState int

const (
	// StateRunning 正常读 binlog 并推送
	StateRunning CtlState = iota
	// StatePaused 暂停：不再读新事件，位点停在最后一次成功推送的位置
	StatePaused
	// StateStopped 停止中：正在收尾，进程即将退出
	StateStopped
)

func (s CtlState) String() string {
	switch s {
	case StateRunning:
		return "running"
	case StatePaused:
		return "paused"
	case StateStopped:
		return "stopped"
	}
	return "unknown"
}

// Ctl 运行时控制器的共享状态。暂停用 channel 做门闸：resume 关闭当前
// channel 放行等待者，下一次 pause 换新 channel——不用轮询、无惊群。
type Ctl struct {
	mu            sync.Mutex
	state         CtlState
	gate          chan struct{} // 关闭表示放行；未关闭表示暂停中
	pausedAt      time.Time
	pauseComplete bool
	reason        string

	// 改位点的请求。事件循环在顶部检查，有值就重建读取流。
	setPos *SetPosReq

	// 由 main 注入，用于真正执行「停」
	stopFn func()
}

// SetPosReq 一次改位点请求。
type SetPosReq struct {
	File string `json:"file"`
	Pos  int64  `json:"pos"`
}

// NewCtl 构造控制器，初始为运行态。
func NewCtl() *Ctl {
	g := make(chan struct{})
	close(g) // 初始放行
	return &Ctl{state: StateRunning, gate: g}
}

// SetStopFn 注入停止函数。
func (c *Ctl) SetStopFn(fn func()) { c.stopFn = fn }

// State 当前状态。
func (c *Ctl) State() (CtlState, string, time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.state, c.reason, c.pausedAt
}

// WaitIfPaused waits for an active pause to end.
func (c *Ctl) WaitIfPaused(stop <-chan struct{}) error {
	c.mu.Lock()
	gate := c.gate
	c.mu.Unlock()
	select {
	case <-gate:
		return nil
	case <-stop:
		return fmt.Errorf("暂停期间收到停止信号")
	}
}

// waitIfPaused runs only at a transaction boundary. Flush before reporting
// that writes have stopped, and ignore a stale drain after resume or a new pause.
func (c *Ctl) waitIfPaused(stop <-chan struct{}, flush func() error) error {
	for {
		c.mu.Lock()
		gate := c.gate
		paused := c.state == StatePaused
		c.mu.Unlock()
		if !paused {
			return nil
		}
		if err := flush(); err != nil {
			return err
		}
		c.mu.Lock()
		if c.state == StatePaused && c.gate == gate {
			c.pauseComplete = true
		}
		c.mu.Unlock()

		select {
		case <-gate:
		case <-stop:
			return nil
		}
	}
}

// Pause 暂停。已在暂停态时幂等返回。
func (c *Ctl) Pause(reason string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.state == StateStopped {
		return fmt.Errorf("进程正在停止，无法暂停")
	}
	if c.state == StatePaused {
		return nil
	}
	c.state = StatePaused
	c.reason = reason
	c.pausedAt = time.Now()
	c.pauseComplete = false
	c.gate = make(chan struct{}) // 未关闭 = 拦住
	Log("已暂停：%s", reason)
	return nil
}

// Resume 恢复。
func (c *Ctl) Resume() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.state != StatePaused {
		return nil
	}
	close(c.gate) // 放行
	c.state = StateRunning
	c.reason = ""
	c.pausedAt = time.Time{}
	c.pauseComplete = false
	Log("已恢复")
	return nil
}

// RequestSetPos 请求改位点，实际生效在事件循环下次检查时。不直接改：
// 改位点要重建 binlog 读取流，读取流只在事件循环里被持有。
//
// confirm 必须等于 file:pos。setpos 是唯一「错了没法自动恢复」的动作：
// 往前跳中间数据永不补、往回退重放一大段、落非法位置进程退出，所以要求
// 调用方把目标位点原样回传，杜绝参数写错这类低级错误。
func (c *Ctl) RequestSetPos(file string, pos int64, confirm string) error {
	if file == "" {
		return fmt.Errorf("必须指定 binlog 文件名")
	}
	if pos < 4 {
		// 4 是 binlog 文件头之后第一个事件的位置。小于 4 的位点读不出东西
		return fmt.Errorf("位点 %d 不合法，最小为 4", pos)
	}
	want := fmt.Sprintf("%s:%d", file, pos)
	if confirm != want {
		return fmt.Errorf("改位点是不可逆操作，需二次确认：请把 confirm 参数设为 %q（当前 %q）",
			want, confirm)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.setPos = &SetPosReq{File: file, Pos: pos}
	Log("收到改位点请求：%s:%d（将在下次事件循环生效）", file, pos)
	return nil
}

// TakeSetPos 取出并清空改位点请求。由事件循环调用。
func (c *Ctl) TakeSetPos() *SetPosReq {
	c.mu.Lock()
	defer c.mu.Unlock()
	p := c.setPos
	c.setPos = nil
	return p
}

// MarkStopped 标记为停止中。
func (c *Ctl) MarkStopped() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.state == StatePaused {
		close(c.gate)
	}
	c.state = StateStopped
	c.pauseComplete = false
}

// --- HTTP 控制接口 ---

// CtlServer 控制接口服务。
type CtlServer struct {
	ctl   *Ctl
	stats func() map[string]any
	token string
}

// NewCtlServer 构造，token 非空时校验 token 头。回环端口挡不住容器内其他
// 进程（可能跑着排障工具），token 防误操作——改位点点错方向就是重放几小时数据。
func NewCtlServer(ctl *Ctl, stats func() map[string]any, token string) *CtlServer {
	return &CtlServer{ctl: ctl, stats: stats, token: token}
}

// Serve 在 addr 上启动，addr 形如 127.0.0.1:9102。addr 为空返回错误：
// 调用方应先判断 CtlAddr 的返回值，不该把空串传进来。
func (s *CtlServer) Serve(addr string) error {
	if addr == "" {
		return fmt.Errorf("控制接口地址为空，应先用 CDC_CTL_PORT=0 关闭或给出有效端口")
	}
	// 防御：只允许回环。配置里若被写成 0.0.0.0，等于把「改位点」暴露给整个网络。
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("控制接口地址 %q 非法：%w", addr, err)
	}
	if host != "127.0.0.1" && host != "localhost" && host != "::1" {
		return fmt.Errorf("控制接口只允许监听回环（127.0.0.1），当前配置 %q 会把它暴露到网络", addr)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/ctl/status", s.handleStatus)
	mux.HandleFunc("/ctl/pause", s.handlePause)
	mux.HandleFunc("/ctl/resume", s.handleResume)
	mux.HandleFunc("/ctl/stop", s.handleStop)
	mux.HandleFunc("/ctl/setpos", s.handleSetPos)

	srv := &http.Server{
		Addr:              addr,
		Handler:           s.auth(mux),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
	}
	Log("控制接口 http://%s/ctl/status", addr)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		return err
	}
	return nil
}

// auth 校验 token。实现了「本机 + token」双重限制。
func (s *CtlServer) auth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.token != "" {
			if r.Header.Get("X-CDC-Token") != s.token {
				writeCtl(w, 401, map[string]any{"ok": false, "error": "token 不对"})
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

func writeCtl(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}

func (s *CtlServer) handleStatus(w http.ResponseWriter, r *http.Request) {
	s.ctl.mu.Lock()
	st, reason, pausedAt, pauseComplete := s.ctl.state, s.ctl.reason, s.ctl.pausedAt, s.ctl.pauseComplete
	s.ctl.mu.Unlock()
	out := map[string]any{
		"ok":    true,
		"state": st.String(),
		"pid":   os.Getpid(),
	}
	if st == StatePaused {
		out["pause_complete"] = pauseComplete
		out["reason"] = reason
		out["paused_at"] = pausedAt.Format("2006-01-02 15:04:05")
		out["paused_seconds"] = int64(time.Since(pausedAt).Seconds())
	}
	for k, v := range s.stats() {
		out[k] = v
	}
	writeCtl(w, 200, out)
}

func (s *CtlServer) handlePause(w http.ResponseWriter, r *http.Request) {
	reason := r.URL.Query().Get("reason")
	if reason == "" {
		reason = "人工暂停"
	}
	if err := s.ctl.Pause(reason); err != nil {
		writeCtl(w, 409, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	writeCtl(w, 200, map[string]any{"ok": true, "state": "paused", "pause_complete": false, "reason": reason})
}

func (s *CtlServer) handleResume(w http.ResponseWriter, r *http.Request) {
	if err := s.ctl.Resume(); err != nil {
		writeCtl(w, 409, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	writeCtl(w, 200, map[string]any{"ok": true, "state": "running"})
}

func (s *CtlServer) handleStop(w http.ResponseWriter, r *http.Request) {
	writeCtl(w, 200, map[string]any{"ok": true, "state": "stopping",
		"note": "正在收尾，容器重启策略可能把它拉起来；要彻底停用 docker compose stop"})
	if s.ctl.stopFn != nil {
		go func() {
			// 先回响应再停，否则客户端拿不到结果
			time.Sleep(100 * time.Millisecond)
			s.ctl.MarkStopped()
			s.ctl.stopFn()
		}()
	}
}

func (s *CtlServer) handleSetPos(w http.ResponseWriter, r *http.Request) {
	file := r.URL.Query().Get("file")
	posStr := r.URL.Query().Get("pos")
	confirm := r.URL.Query().Get("confirm")
	pos, err := strconv.ParseInt(posStr, 10, 64)
	if err != nil {
		writeCtl(w, 400, map[string]any{"ok": false, "error": "pos 必须是整数"})
		return
	}
	if err := s.ctl.RequestSetPos(file, pos, confirm); err != nil {
		writeCtl(w, 400, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	writeCtl(w, 200, map[string]any{"ok": true, "file": file, "pos": pos,
		"note": "已在下次事件循环生效，用 status 确认位点是否变化"})
}

// CtlAddr 返回控制接口监听地址；port<=0 返回空串表示不启动，调用方必须
// 检查（不能回退默认端口——那会让 CDC_CTL_PORT=0 关不掉反而占端口）。
func CtlAddr(port int) string {
	if port <= 0 {
		return "" // 关闭
	}
	return net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
}

// CtlTokenRequired 判断是否允许「不配 token」启动控制接口。默认强制：
// 三个动作误操作都很贵——setpos 改错方向就是重放几小时数据或跳过一段
// 永不补回；stop 后容器 restart 拉起像「没反应」；pause 太久源库 binlog
// 被 purge 只能重新全量。回环端口挡不住容器内进程（host 网络下其他容器
// 也能连），不配 token 等于零门槛。token 为空时拒绝启动，除非显式设
// CDC_CTL_ALLOW_NO_TOKEN=1（本地开发）。
func CtlTokenRequired(token string, allowNoToken bool) (ok bool, why string) {
	if token != "" {
		return true, ""
	}
	if allowNoToken {
		return true, ""
	}
	return false, "控制接口默认要求 CDC_CTL_TOKEN。" +
		"它可改位点/停进程，误操作代价很大；容器内任何进程都能连回环端口。" +
		"若确实不需要鉴权（如本地开发），显式设 CDC_CTL_ALLOW_NO_TOKEN=1，" +
		"或用 CDC_CTL_PORT=0 直接关掉控制接口"
}
