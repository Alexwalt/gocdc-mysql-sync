// Package source 是同步进程的读取侧：订阅源库 binlog，按事务边界攒批，
// 交给落地实现写入目标库。关键设计：批次号 = 事务起点（上一事务提交位点），
// 不能用行事件位点（读不到 BEGIN 与前一个 TableMap）；事务提交后 linger 攒批
// 摊薄单事务开销；大事务单独成批；DDL 无 BEGIN/XID 边界，不进事务缓冲，
// 单独成批且批次号加 "ddl:" 前缀；位点只前进不后退。
package source

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	core "github.com/alexwalt/gocdc-mysql-sync/common"
)

// AppName 与 AppVersion。
const AppName = "cdc-sync"

// AppVersion 是编译期可覆盖的版本号。必须是 var 而不是 const：-ldflags -X
// 只能改 var，镜像标签与代码内版本号须由同一构建参数生成（否则对不上）。
//
//	go build -ldflags "-X 'github.com/alexwalt/gocdc-mysql-sync/source.AppVersion=1.0.0'"
var AppVersion = "1.1.0"

// Config 读取侧配置。全部来自环境变量。
type Config struct {
	// 源库
	SRCHost     string
	SRCPort     int
	SRCUser     string
	SRCPassword string
	SRCCharset  string
	ServerID    uint32

	// 采集范围
	Schemas []string
	Tables  []string

	// 起点
	StartFile  string
	StartPos   int64
	StartForce bool

	// 攒批
	BatchMerge    bool
	BatchMaxTxns  int
	BatchMaxBytes int
	BatchLingerMS int

	// 大事务：行数或字节任一达标即单独成批，不进入合并队列。
	LargeTxnRows  int
	LargeTxnBytes int

	// MaxTxnBytes 单个事务的内存告警水位（不是硬上限）：超过只打一次 WARN
	// 并继续缓冲。不能切断——事务必须整批处理，中途放弃会丢已读部分，位点
	// 停在前一提交处 → 重启重读整个事务，反而反复读同一巨型事务。要防的是
	// OOM：看到 WARN 应加内存或在源库拆小事务，CDC 没有安全中断点。
	MaxTxnBytes int

	// 运行
	TaskID      string
	MetricsPort int

	// DrainTimeout 停机时等待落库消费者排空本地缓存的最长秒数；超时的事务
	// 留在 spool，下次启动继续消费。
	DrainTimeout int

	// CtlPort 运行时控制接口端口（仅回环）。0 表示关闭控制接口。
	CtlPort int

	// CtlToken 控制接口的鉴权令牌。空值时控制接口不会启动（除非
	// CtlAllowNoToken 为真）：它可改位点/停进程，误操作代价极高，回环端口挡不住容器内其他进程。
	CtlToken string

	// CtlAllowNoToken 显式允许无 token 启动控制接口。仅用于本地开发。
	CtlAllowNoToken bool

	LocalWrite bool
	OutDir     string
	Heartbeat  int
	MaxEvents  int
	TZOffset   int

	// 本地事务缓存：源库 binlog 保留期有限（云托管实例通常只留几份），更早的归档后
	// 读不到，读到的事务必须先落盘、目标端确认后再删。默认 OutDir/spool，设 "off"
	// 显式关闭（只在内存重试）——生产不该关。
	SpoolDir   string
	SpoolKeep  time.Duration // 超过这么久没确认就清理，默认 24h
	SpoolMaxMB int64         // 缓存目录总大小上限，<=0 不限制

	// 钉钉告警。webhook 为空表示关闭（默认关闭）。只用于「落库持续失败
	// 超过阈值」：目标库长时间不可用时一直重试、日志满是 WARN，没人看日志
	// 就没人知道同步停了。
	AlertWebhook     string
	AlertSecret      string        // 加签密钥（SEC 开头），为空则不签
	AlertAfter       time.Duration // 连续失败多久后告警，默认 30min
	AlertMinInterval time.Duration // 同类告警最小间隔，默认 30min
	AlertTimeout     time.Duration // 单次 HTTP 超时，默认 5s
}

// LoadConfig 从环境变量读配置。
func LoadConfig() (*Config, error) {
	c := &Config{
		SRCHost:     env("SRC_HOST", "127.0.0.1"),
		SRCPort:     envInt("SRC_PORT", 3306),
		SRCUser:     env("SRC_USER", "root"),
		SRCPassword: env("SRC_PASSWORD", ""),
		SRCCharset:  env("SRC_CHARSET", "utf8mb4"),
		ServerID:    uint32(envInt("CDC_SERVER_ID", 1001)),

		StartFile:  env("CDC_START_FILE", ""),
		StartPos:   int64(envInt("CDC_START_POS", 0)),
		StartForce: envBool("CDC_START_FORCE", false),

		BatchMerge: envBool("CDC_BATCH_MERGE", true),
		// 默认 64，不是 8。该值直接决定吞吐上限：落库端按行冲突把批内事务分组
		// 并行落库、各自 commit，组越多 group commit 合并 fsync 越有效——实测
		// 800 TPS 下 8/32 都跟不上，64 才追平（余量约 2.2 倍）。不能再大：
		// linger 100ms 自然批约 80 个，64 已接近上限，再大失败重放范围变大。
		BatchMaxTxns:  envInt("CDC_BATCH_MAX_TXNS", 64),
		BatchMaxBytes: envInt("CDC_BATCH_MAX_BYTES", 2*1024*1024),
		BatchLingerMS: envInt("CDC_BATCH_LINGER_MS", 100),

		LargeTxnRows:  envInt("CDC_LARGE_TXN_ROWS", 5000),
		LargeTxnBytes: envInt("CDC_LARGE_TXN_BYTES", 8388608),
		MaxTxnBytes:   envInt("CDC_MAX_TXN_BYTES", 256*1024*1024),

		TaskID:          env("CDC_TASK_ID", "app"),
		MetricsPort:     envInt("CDC_METRICS_PORT", 9101),
		DrainTimeout:    envInt("CDC_DRAIN_TIMEOUT_SEC", 30),
		CtlPort:         envInt("CDC_CTL_PORT", 9102),
		CtlToken:        env("CDC_CTL_TOKEN", ""),
		CtlAllowNoToken: envBool("CDC_CTL_ALLOW_NO_TOKEN", false),
		LocalWrite:      envBool("CDC_LOCAL_WRITE", false),
		OutDir:          env("CDC_OUT_DIR", "/opt/cdc"),
		Heartbeat:       envInt("CDC_HEARTBEAT", 5),
		MaxEvents:       envInt("CDC_MAX_EVENTS", 0),
		TZOffset:        envInt("CDC_TZ_OFFSET", 8),

		// 默认启用：源库 binlog 保留期有限，不落盘有丢数据风险；目录放 OutDir 下与位点同处。
		SpoolDir:   env("CDC_SPOOL_DIR", ""),
		SpoolKeep:  time.Duration(envInt("CDC_SPOOL_KEEP_HOURS", 24)) * time.Hour,
		SpoolMaxMB: int64(envInt("CDC_SPOOL_MAX_MB", 5120)),

		// 告警默认关闭：需要显式配 webhook 才启用。
		AlertWebhook:     env("CDC_ALERT_DINGTALK", ""),
		AlertSecret:      env("CDC_ALERT_DINGTALK_SECRET", ""),
		AlertAfter:       time.Duration(envInt("CDC_ALERT_AFTER_MIN", 30)) * time.Minute,
		AlertMinInterval: time.Duration(envInt("CDC_ALERT_MIN_INTERVAL", 1800)) * time.Second,
		AlertTimeout:     time.Duration(envInt("CDC_ALERT_TIMEOUT", 5)) * time.Second,
	}

	// spool 目录默认落在 OutDir 下；显式写 "off" 才关闭
	if c.SpoolDir == "" {
		c.SpoolDir = filepath.Join(c.OutDir, "spool")
	}
	if strings.EqualFold(c.SpoolDir, "off") || strings.EqualFold(c.SpoolDir, "none") {
		c.SpoolDir = ""
	}
	if c.SpoolDir == "" {
		return nil, fmt.Errorf("读/落解耦依赖本地事务缓存，CDC_SPOOL_DIR 不能关闭")
	}

	c.Schemas = splitCSV(env("CDC_SCHEMAS", ""))
	c.Tables = splitCSV(env("CDC_TABLES", ""))

	if c.SRCPassword == "" {
		return nil, fmt.Errorf("必须配置 SRC_PASSWORD")
	}
	return c, nil
}

func splitCSV(s string) []string {
	var out []string
	for _, x := range strings.Split(s, ",") {
		if x = strings.TrimSpace(x); x != "" {
			out = append(out, x)
		}
	}
	return out
}

func env(name, def string) string {
	if v, ok := os.LookupEnv(name); ok && strings.TrimSpace(v) != "" {
		return strings.TrimSpace(v)
	}
	return def
}

func envInt(name string, def int) int {
	if v, ok := os.LookupEnv(name); ok {
		if n, err := strconv.Atoi(strings.TrimSpace(v)); err == nil {
			return n
		}
	}
	return def
}

func envBool(name string, def bool) bool {
	if v, ok := os.LookupEnv(name); ok {
		switch strings.ToLower(strings.TrimSpace(v)) {
		case "1", "true", "yes", "on":
			return true
		case "0", "false", "no", "off":
			return false
		}
	}
	return def
}

// --- 日志与统计 ---

var logMu sync.Mutex

// logLine 统一日志格式：时间 [组件][级别] 内容。级别固定 INFO/WARN/ERROR。
func logLine(level, msg string) string {
	return fmt.Sprintf("%s [%s][%s] %s", core.NowStr(), AppName, level, msg)
}

// logLines 多行消息逐行加前缀：欢迎横幅、带换行的错误提示，后半段也必须
// 带级别，否则按行采集时那一行会丢级别。
func logLines(level, msg string) []string {
	parts := strings.Split(strings.TrimRight(msg, "\n"), "\n")
	out := make([]string, len(parts))
	for i, p := range parts {
		out[i] = logLine(level, p)
	}
	return out
}

// Log 打 INFO 日志；消息含换行时每行都带前缀。
func Log(format string, args ...any) {
	logMu.Lock()
	defer logMu.Unlock()
	for _, line := range logLines("INFO", fmt.Sprintf(format, args...)) {
		fmt.Fprintln(os.Stdout, line)
	}
}

// LogWarn 打 WARN 日志。警告走 stdout，与 INFO 同一条流，便于按顺序阅读。
func LogWarn(format string, args ...any) {
	logMu.Lock()
	defer logMu.Unlock()
	for _, line := range logLines("WARN", fmt.Sprintf(format, args...)) {
		fmt.Fprintln(os.Stdout, line)
	}
}

// LogErr 打 ERROR 日志到 stderr。
func LogErr(format string, args ...any) {
	logMu.Lock()
	defer logMu.Unlock()
	for _, line := range logLines("ERROR", fmt.Sprintf(format, args...)) {
		fmt.Fprintln(os.Stderr, line)
	}
}

// Stats 读取统计。主线程与 linger 线程都会读，必须原子。
type Stats struct {
	mu                  sync.Mutex
	Rows                int64
	Batches             int64
	DDL                 int64
	LargeTxn            int64
	DroppedTableSkipped int64
	LastPos             string
	ExitReason          string
	Finished            bool
	Ops                 map[string]int64
}

// CurrentStats 全局统计。
var CurrentStats = &Stats{Ops: map[string]int64{}}

// Inc 原子自增。
func (s *Stats) Inc(name string, n int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch name {
	case "rows":
		s.Rows += n
	case "batches":
		s.Batches += n
	case "ddl":
		s.DDL += n
	case "large_txn":
		s.LargeTxn += n
	case "dropped_table_skipped":
		s.DroppedTableSkipped += n
	}
}

// IncOp 按 op 类型累加行数。
func (s *Stats) IncOp(op string, n int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Ops == nil {
		s.Ops = map[string]int64{}
	}
	s.Ops[op] += n
}

// Set 设置字符串字段。
func (s *Stats) Set(name, v string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch name {
	case "last_pos":
		s.LastPos = v
	case "exit_reason":
		s.ExitReason = v
	}
}

// Snapshot 取值快照。返回 StatsSnapshot 而非 Stats：Stats 含 sync.Mutex，
// 按值返回会复制锁（go vet 报 "copies lock value"），并发保护形同虚设。
func (s *Stats) Snapshot() StatsSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	ops := make(map[string]int64, len(s.Ops))
	for k, v := range s.Ops {
		ops[k] = v
	}
	return StatsSnapshot{
		Rows: s.Rows, Batches: s.Batches, DDL: s.DDL,
		LargeTxn: s.LargeTxn, DroppedTableSkipped: s.DroppedTableSkipped,
		LastPos: s.LastPos, ExitReason: s.ExitReason,
		Finished: s.Finished, Ops: ops,
	}
}

// StatsSnapshot 统计快照，不含锁，可安全按值传递。
type StatsSnapshot struct {
	Rows                int64
	Batches             int64
	DDL                 int64
	LargeTxn            int64
	DroppedTableSkipped int64
	LastPos             string
	ExitReason          string
	Finished            bool
	Ops                 map[string]int64
}

// --- 记录结构 ---

// Rec 一条变更记录，即报文里的一个 op。用 map 而不是结构体：报文字段随
// 版本增减，map 能容忍未知字段，序列化顺序用 core.OrderedMap 控制。
type Rec = map[string]any

// NewRec 新记录。键的插入顺序固定为 op / row / before / schema / table /
// pos / ts——对账指纹按这个顺序拼 JSON，顺序变了同一行数据 CRC32 不同。
func NewRec(kind, schema, table, pos string, row, before map[string]any) Rec {
	r := Rec{"op": kind}
	if row != nil {
		r["row"] = row
	}
	if before != nil {
		r["before"] = before
	}
	r["schema"] = schema
	r["table"] = table
	r["pos"] = pos
	r["ts"] = core.NowStr()
	return r
}

// OrderedRec 把 Rec 转成有序结构供序列化。必须用它而不是直接序列化 map：
// Go 的 map 遍历顺序随机，同一份数据每次序列化字节不同，指纹不稳定。
func OrderedRec(r Rec) *core.OrderedMap {
	m := core.NewOrderedMap()
	for _, k := range []string{"op", "row", "before", "schema", "table", "pos", "ts"} {
		if v, ok := r[k]; ok {
			m.Set(k, orderedValue(v))
		}
	}
	// 兜底：未预期的新字段也要带上，否则数据会静默丢
	for k, v := range r {
		switch k {
		case "op", "row", "before", "schema", "table", "pos", "ts":
			continue
		}
		m.Set(k, orderedValue(v))
	}
	return m
}

func orderedValue(v any) any {
	switch x := v.(type) {
	case map[string]any:
		// 行内字段顺序同样要稳定，按字典序固定
		om := core.NewOrderedMap()
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sortStrings(keys)
		for _, k := range keys {
			om.Set(k, orderedValue(x[k]))
		}
		return om
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = orderedValue(e)
		}
		return out
	}
	return v
}

func sortStrings(s []string) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j] < s[j-1]; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
}

// clip 截断长文本用于日志：一条 DDL 可能几百字符，整条打出来会把日志刷屏。
func clip(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n]) + "…"
}

// --- 指标 ---

// Metrics 读取侧指标。
var Metrics = core.NewMetrics("cdc_source")

// SetupMetrics 声明全部指标。
func SetupMetrics() {
	Metrics.Declare("cdc_source_up", core.TypeGauge, "读取侧是否存活")
	Metrics.Declare("cdc_source_rows_total", core.TypeCounter, "累计采集行数（按 op 类型）")
	Metrics.Declare("cdc_source_batches_total", core.TypeCounter, "累计落地批次（按事务计）")
	Metrics.Declare("cdc_source_schema_retry_total", core.TypeCounter,
		"表结构读取中断重试次数")
	Metrics.Declare("cdc_source_binlog_file_num", core.TypeGauge, "当前 binlog 文件序号")
	Metrics.Declare("cdc_source_binlog_pos", core.TypeGauge, "当前 binlog 位点")
	Metrics.Declare("cdc_source_large_txn_total", core.TypeCounter, "按大事务处理的事务数")
	Metrics.Declare("cdc_source_ddl_total", core.TypeCounter, "传播的 DDL 数")
	Metrics.Declare("cdc_source_dcl_skipped_total", core.TypeCounter,
		"跳过的 DCL 数（GRANT/CREATE USER 等权限语句，不传播）")
	Metrics.Declare("cdc_source_ddl_out_of_scope_total", core.TypeCounter,
		"跳过的范围外 DDL 数（订阅库/表之外的表结构变更，不传播）")
	Metrics.Declare("cdc_source_dropped_table_skipped_total", core.TypeCounter,
		"跳过的已删除表行事件数（读到时源库已 DROP/RENAME 该表，待其后的 DDL 传播后两端一致）")
	Metrics.Declare("cdc_source_pending_txns", core.TypeGauge, "本地缓存里待落库的事务数")
	Metrics.Declare("cdc_source_spool_txns", core.TypeGauge, "本地缓存文件数")
	Metrics.Declare("cdc_source_spool_bytes", core.TypeGauge, "本地缓存占用字节")
	Metrics.Declare("cdc_source_spool_paused", core.TypeGauge, "本地缓存达到上限导致读取暂停")
}
