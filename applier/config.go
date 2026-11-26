package applier

// 落库端配置与共享元信息：目标库连接、元数据库、表结构缓存、统计与错误类型。
//
// 配置全部来自环境变量。连接与行为统一使用 DST_* / CDC_* 前缀，连接信息与
// 同步进程的源库配置（SRC_*）成对出现，部署时一眼能看清两端。

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	core "github.com/alexwalt/gocdc-mysql-sync/common"
)

// AppName 与 AppVersion 用于日志与镜像标签。
const AppName = "cdc-sync"

// AppVersion 是编译期可覆盖的版本号。
// 必须是 var 不是 const：Dockerfile 用 -ldflags -X 注入
// （`-X 'github.com/alexwalt/gocdc-mysql-sync/applier.AppVersion=x'`），
// -X 只能改字符串 var；这样镜像标签与版本号同源，否则对不上且二进制无法自证版本。
var AppVersion = "1.0.0"

// ------------------------------ 配置 ------------------------------

// Config 落库端配置。
type Config struct {
	// 目标库
	DSTHost     string
	DSTPort     int
	DSTUser     string
	DSTPassword string
	DSTCharset  string
	DSTTLS      bool

	// 元数据表所在库
	MetaDB string

	// 允许写入的库白名单，空表示不限制
	Schemas map[string]bool

	// 列与隔离级别
	StrictCols bool
	Isolation  string
	DryRun     bool
	SkipDDL    bool

	// 位点
	DeferProgressAsync bool
	AppliedRetainDays  int

	// 表结构缓存
	MetaTTL        int
	MetaTTLProblem int

	// MaxOpenConns 目标库连接池上限，同时决定落库并发组的并行度上限（见 ApplyMerged）：
	// 组数超过连接数时多出的组阻塞在取连接上。默认 32 实测 800 TPS 够用，
	// 并留余量给位点消费线程。
	MaxOpenConns     int
	ApplyConcurrency int

	GCInterval int

	// 压测专用：跳过位点更新。正式部署必须关掉。
	SkipProgress bool
}

// LoadConfig 从环境变量读配置。
func LoadConfig() (*Config, error) {
	c := &Config{
		DSTHost:     env("DST_HOST", "127.0.0.1"),
		DSTPort:     envInt("DST_PORT", 3306),
		DSTUser:     env("DST_USER", "root"),
		DSTPassword: env("DST_PASSWORD", ""),
		DSTCharset:  env("DST_CHARSET", "utf8mb4"),
		DSTTLS:      envBool("DST_TLS", false),
		MetaDB:      env("CDC_META_DB", "cdc_meta"),

		StrictCols:         envBool("CDC_STRICT_COLUMNS", true),
		Isolation:          env("CDC_ISOLATION", "READ COMMITTED"),
		DryRun:             envBool("CDC_DRY_RUN", false),
		DeferProgressAsync: envBool("CDC_DEFER_PROGRESS_ASYNC", true),
		AppliedRetainDays:  envInt("CDC_APPLIED_RETAIN_DAYS", 0),
		MetaTTL:            envInt("CDC_META_TTL", 60),
		MetaTTLProblem:     envInt("CDC_META_TTL_PROBLEM", 2),
		MaxOpenConns:       envInt("CDC_MAX_OPEN_CONNS", 32),
		ApplyConcurrency:   envInt("CDC_APPLY_CONCURRENCY", 0),
		GCInterval:         envInt("CDC_GC_INTERVAL", 3600),
		SkipProgress:       envBool("CDC_SKIP_PROGRESS", false),
	}

	// An invalid value must not silently enable target DDL.
	skipDDL, err := strconv.ParseBool(env("CDC_SKIP_DDL", "false"))
	if err != nil {
		return nil, fmt.Errorf("CDC_SKIP_DDL 必须是布尔值：%w", err)
	}
	c.SkipDDL = skipDDL

	// 库白名单
	c.Schemas = make(map[string]bool)
	for _, s := range strings.Split(env("CDC_SCHEMAS", ""), ",") {
		if s = strings.TrimSpace(s); s != "" {
			c.Schemas[s] = true
		}
	}

	if c.DSTPassword == "" {
		return nil, fmt.Errorf("必须配置 DST_PASSWORD")
	}
	return c, nil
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

// ------------------------------ 日志与统计 ------------------------------

var logMu sync.Mutex

// logLine 统一日志格式：时间 [组件] [级别] 内容。级别固定为 INFO/WARN/ERROR。
func logLine(level, msg string) string {
	return fmt.Sprintf("%s [%s] [%s] %s", core.NowStr(), AppName, level, msg)
}

// Log 打一行 INFO 日志。
func Log(format string, args ...any) {
	logMu.Lock()
	defer logMu.Unlock()
	fmt.Fprintln(os.Stdout, logLine("INFO", fmt.Sprintf(format, args...)))
}

// LogWarn 打一行 WARN 日志。
func LogWarn(format string, args ...any) {
	logMu.Lock()
	defer logMu.Unlock()
	fmt.Fprintln(os.Stdout, logLine("WARN", fmt.Sprintf(format, args...)))
}

// LogErr 打一行 ERROR 日志到 stderr。
func LogErr(format string, args ...any) {
	logMu.Lock()
	defer logMu.Unlock()
	fmt.Fprintln(os.Stderr, logLine("ERROR", fmt.Sprintf(format, args...)))
}

// Stats 运行统计。并发落库时多个组线程会同时写，必须原子。
type Stats struct {
	mu          sync.Mutex
	StartedAt   string
	Applied     int64
	Duplicate   int64
	Rows        int64
	DDL         int64
	LastBatchID string
	LastError   string
}

// CurrentStats 全局统计。
var CurrentStats = &Stats{StartedAt: core.NowStr()}

// Inc 原子自增一个具名字段。
func (s *Stats) Inc(name string, n int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch name {
	case "applied":
		s.Applied += n
	case "duplicate":
		s.Duplicate += n
	case "rows":
		s.Rows += n
	case "ddl":
		s.DDL += n
	}
}

// SetStr 原子设置字符串字段。
func (s *Stats) SetStr(name, v string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch name {
	case "last_batch_id":
		s.LastBatchID = v
	case "last_error":
		s.LastError = v
	}
}

// Snapshot 取一份一致快照：逐个读会读到「applied 已加、rows 未加」的自相矛盾中间态。
func (s *Stats) Snapshot() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	return Stats{
		StartedAt:   s.StartedAt,
		Applied:     s.Applied,
		Duplicate:   s.Duplicate,
		Rows:        s.Rows,
		DDL:         s.DDL,
		LastBatchID: s.LastBatchID,
		LastError:   s.LastError,
	}
}

// ------------------------------ 错误类型 ------------------------------

// ApplyError 带原因码的业务错误。Reason 用于区分「重试」还是「停下来等人工」：
// Code 落在 4xx 表示确定性失败，重试不会成功。
type ApplyError struct {
	Code   int
	Msg    string
	Reason string
}

func (e *ApplyError) Error() string { return e.Msg }

// NewApplyError 构造业务错误。
func NewApplyError(code int, reason, format string, args ...any) *ApplyError {
	return &ApplyError{Code: code, Msg: fmt.Sprintf(format, args...), Reason: reason}
}

// ErrTableMissing 目标表不存在。
func ErrTableMissing(db, table string) *ApplyError {
	return NewApplyError(409, "table_missing", "%s.%s 在目标库不存在", db, table)
}

// ------------------------------ 表结构元信息 ------------------------------

// ColumnMeta 单列定义。
type ColumnMeta struct {
	Name     string
	DataType string // DATA_TYPE，如 bigint / varchar
	FullType string // COLUMN_TYPE，含长度与 unsigned
	Nullable bool
	Extra    string
}

// TableMeta 一张表的结构。
type TableMeta struct {
	Columns   []ColumnMeta
	ColType   map[string]string // 列名 → DATA_TYPE
	ColFull   map[string]string // 列名 → COLUMN_TYPE
	PK        []string
	Generated map[string]bool // 生成列，不可写
	Writable  []string

	// ForeignKeys 本表的外键。落库并发分组必须考虑：写子表时 InnoDB 会对父表对应行
	// 加 S 锁做外键检查，而 TxnConflictKeys 只看各表自己的主键，判不出这种跨表锁重叠
	// ——改父行与改子行的事务被判可并发，实际在父行上互相等待。
	ForeignKeys []ForeignKey
}

// ForeignKey 一条外键定义。
type ForeignKey struct {
	Name     string   // 约束名
	Columns  []string // 子表侧列
	RefTable string   // 父表
	RefCols  []string // 父表侧列
}

// HasPK 是否有主键。
func (m *TableMeta) HasPK() bool { return len(m.PK) > 0 }

// IsGenerated 是否生成列。
func (m *TableMeta) IsGenerated(col string) bool { return m.Generated[col] }

// isGeneratedCol 判断一列是否是真正的生成列（由表达式计算、不可写入）。
//
// 不能只看 EXTRA 含 "GENERATED" 字样：DEFAULT_GENERATED 是带默认值的普通列，
// 可以且必须写入（含 ON UPDATE CURRENT_TIMESTAMP 变体）；只有 VIRTUAL GENERATED /
// STORED GENERATED 是真生成列。误把前者当生成列跳过会让 CDC 不传 created_at 等
// 列，目标库自填 DEFAULT CURRENT_TIMESTAMP(3)，主备时间字段永久不一致且不报错。
//
// 用 Fields 分词精确匹配 VIRTUAL / STORED，兼容
// "DEFAULT_GENERATED on update ... STORED GENERATED" 这类组合写法。
func isGeneratedCol(extra string) bool {
	for _, w := range strings.Fields(strings.ToUpper(extra)) {
		if w == "VIRTUAL" || w == "STORED" {
			return true
		}
	}
	return false
}

// HasColumn 判断列是否存在。
func (m *TableMeta) HasColumn(col string) bool {
	_, ok := m.ColType[col]
	return ok
}

// metaEntry 缓存条目。第三项「可疑」决定用长 TTL 还是短 TTL。
type metaEntry struct {
	at         time.Time
	meta       *TableMeta
	suspicious bool
}

var (
	metaMu    sync.Mutex
	metaCache = map[string]metaEntry{}
)

func metaKey(db, table string) string { return db + "." + table }

// InvalidateMeta 清空表结构缓存。收到 DDL 或结构类报错时调用。
func InvalidateMeta() {
	metaMu.Lock()
	defer metaMu.Unlock()
	metaCache = map[string]metaEntry{}
}

// MarkMetaSuspicious 把表标成「结构可疑」改用短 TTL。触发于「源端推来的列目标表没有」
// ——几乎总是运维补 DDL 的中间态，最多 MetaTTLProblem 秒自动重读 information_schema，
// 无需人工重启。只标记不删除：删掉会每批立刻重查，而人工操作要几十秒，反复重查无意义。
func MarkMetaSuspicious(db, table string) {
	metaMu.Lock()
	defer metaMu.Unlock()
	k := metaKey(db, table)
	if e, ok := metaCache[k]; ok {
		e.suspicious = true
		metaCache[k] = e
	}
}

// ClearMetaSuspicious 结构恢复正常：该表回到常规 TTL。
func ClearMetaSuspicious(db, table string) {
	metaMu.Lock()
	defer metaMu.Unlock()
	k := metaKey(db, table)
	if e, ok := metaCache[k]; ok && e.suspicious {
		e.suspicious = false
		metaCache[k] = e
	}
}

// getMetaCache 读缓存。命中且未过期返回 meta。
func getMetaCache(db, table string, normalTTL, problemTTL int) (*TableMeta, bool) {
	metaMu.Lock()
	defer metaMu.Unlock()
	k := metaKey(db, table)
	e, ok := metaCache[k]
	if !ok {
		return nil, false
	}
	ttl := normalTTL
	if e.suspicious {
		ttl = problemTTL
	}
	// TTL<=0 直接判过期：写入与读取常在同一时钟刻度内（Windows 单调时钟粒度约 0.5ms），时间比较会误判。
	if ttl <= 0 || time.Since(e.at) > time.Duration(ttl)*time.Second {
		return nil, false
	}
	return e.meta, true
}

// putMetaCache 写缓存，保留原有的「可疑」标记：重读结构不代表问题已解决，
// 这里若重置为 false，短 TTL 只生效一次，等于没修。
func putMetaCache(db, table string, m *TableMeta) {
	metaMu.Lock()
	defer metaMu.Unlock()
	k := metaKey(db, table)
	susp := false
	if e, ok := metaCache[k]; ok {
		susp = e.suspicious
	}
	metaCache[k] = metaEntry{at: time.Now(), meta: m, suspicious: susp}
}

// 一个未使用的导入占位
var _ = atomic.Int64{}
