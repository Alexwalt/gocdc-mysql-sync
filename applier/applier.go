package applier

// 落库服务：把同步进程读到的事务写进目标库。
//
// 这个包不持有监听端口、不解析报文——调用方（source 包的订阅器）在同一个进程里
// 直接调用 ApplyBatch / ApplyMerged。幂等靠 _cdc_applied 占位（唯一键冲突即已处理，
// 崩溃重放天然安全）；并发只发生在合并批内部，按行冲突分组、组间无交集；含 DDL 的
// 批次必须等所有在途数据批落完且不许新批插队（否则数据按旧结构写一半、DDL 已落库）；
// 位点异步串行落库，晚落只影响崩溃后的重放范围；隔离级别用 READ COMMITTED
// （RR 下并发 upsert 的 gap 锁会持续死锁 1213）。

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	core "github.com/alexwalt/gocdc-mysql-sync/common"

	// 具名导入 MySQL 驱动：完成注册（driver 的 init）并拿到 Config 安全构造 DSN。
	// 必须放本包而非 main：sql.Open 在 New 里调用，只导入到 main 时驱动尚未注册，
	// 报 sql: unknown driver "mysql"。
	"github.com/go-sql-driver/mysql"
)

// Applier 落库服务。字段在构造后只读，可被多个 goroutine 并发使用。
type Applier struct {
	Cfg      *Config
	DB       *sql.DB
	Metrics  *core.Metrics
	Gate     *OrderGate
	Progress *ProgressQueue

	// txOpts 每条事务显式带隔离级别，不依赖连接级状态漂移（DSN 已设一份，这是第二道保障）。
	txOpts *sql.TxOptions

	// applyMu 串行化单批落库。同进程内订阅器本来就是串行调用，这里保留是为了让
	// 直接调用方（测试、将来的多订阅器）也不会并发进入同一条 DDL 屏障路径。
	applyMu sync.Mutex
}

// New 组装落库服务。
func New(cfg *Config) (*Applier, error) {
	// 用驱动自带的 Config 构造 DSN，不要手工拼字符串：手工 Sprintf 在密码/用户名含
	// 特殊字符时两类致命——密码里的 % 被当格式化动词（报 "lookup %!s(MISSING)"，
	// 不指向密码）；含 @ / ? / = 被 DSN 解析器截错段。FormatDSN 按规范转义，均不存在。
	//
	// DSN 不带库名：cdc_meta 作默认库且未建时连接即报 Error 1049，而建库需先连上，
	// 首启永远失败。代价是每条 SQL 必须写全 `库`.`表`（本包已这么做，见 metaTable）。
	mc := mysql.NewConfig()
	mc.User = cfg.DSTUser
	mc.Passwd = cfg.DSTPassword
	mc.Net = "tcp"
	mc.Addr = net.JoinHostPort(cfg.DSTHost, strconv.Itoa(cfg.DSTPort))
	mc.ParseTime = false
	mc.Loc = time.Local
	mc.InterpolateParams = false

	// 隔离级别先解析出来，DSN 与 TxOptions 都要用
	if strings.TrimSpace(cfg.Isolation) == "" {
		cfg.Isolation = "READ COMMITTED"
	}
	iso, err := sqlIsolation(cfg.Isolation)
	if err != nil {
		return nil, err
	}

	// DSN 上带 transaction_isolation 保证池里每条新连接都是这个级别：SET SESSION
	// 只影响当前连接，TxOptions 管不到没显式开事务的查询（元数据表读取）。
	//
	// time_zone 必须与 binlog 里 TIMESTAMP 的渲染时区一致：go-mysql 给出的
	// TIMESTAMP 是墙钟字符串（业务会话 +08:00），目标会话若是 UTC，写进去整体
	// 偏移 8 小时——行数对得上，只有逐列校验和能发现。用 CDC_TZ_OFFSET 统一
	// 两端；recon 的直连 DSN 用的是同一套。
	mc.Params = map[string]string{
		"charset":               cfg.DSTCharset,
		"transaction_isolation": "'" + dsnIsolationName(iso) + "'",
		"time_zone":             "'" + core.TzSuffix() + "'",
	}
	if cfg.DSTTLS {
		mc.TLSConfig = "true"
	}
	dsn := mc.FormatDSN()

	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, fmt.Errorf("打开目标库失败：%w", err)
	}
	// 连接池上限由配置决定，同时作为落库并行度的上限（见 ApplyMerged）。
	mx := cfg.MaxOpenConns
	if mx <= 0 {
		mx = 32
	}
	db.SetMaxOpenConns(mx)
	db.SetMaxIdleConns(mx / 2)
	db.SetConnMaxLifetime(0)

	a := &Applier{
		Cfg:     cfg,
		DB:      db,
		Metrics: core.NewMetrics("cdc_apply"),
		Gate:    NewOrderGate(),
		txOpts:  &sql.TxOptions{Isolation: iso},
	}

	Log("落库隔离级别 %s 位点更新 %s",
		dsnIsolationName(iso),
		map[bool]string{true: "异步", false: "同步"}[cfg.DeferProgressAsync])

	if err := a.RegisterMetrics(); err != nil {
		return nil, err
	}
	return a, nil
}

// sqlIsolation 把配置里的隔离级别名字翻译成 database/sql 的常量。
// 接受空格/连字符/下划线写法（"READ COMMITTED" / "READ-COMMITTED"），
// 避免运维照抄 MySQL 变量值时被拒。
func sqlIsolation(name string) (sql.IsolationLevel, error) {
	n := strings.ToUpper(strings.TrimSpace(name))
	n = strings.NewReplacer(" ", "", "-", "", "_", "").Replace(n)
	switch n {
	case "READCOMMITTED", "RC":
		return sql.LevelReadCommitted, nil
	case "REPEATABLEREAD", "RR":
		return sql.LevelRepeatableRead, nil
	case "READUNCOMMITTED", "RU":
		return sql.LevelReadUncommitted, nil
	case "SERIALIZABLE", "SERIAL":
		return sql.LevelSerializable, nil
	case "":
		return sql.LevelReadCommitted, nil
	default:
		return 0, fmt.Errorf("CDC_ISOLATION 取值无法识别：%q（可用 READ COMMITTED / REPEATABLE-READ 等）", name)
	}
}

// dsnIsolationName 返回 MySQL 的 transaction_isolation 变量值写法。
func dsnIsolationName(iso sql.IsolationLevel) string {
	switch iso {
	case sql.LevelReadUncommitted:
		return "READ-UNCOMMITTED"
	case sql.LevelRepeatableRead:
		return "REPEATABLE-READ"
	case sql.LevelSerializable:
		return "SERIALIZABLE"
	default:
		return "READ-COMMITTED"
	}
}

// AcceptIsolation 启动期校验：目标库连接真的按配置的隔离级别在跑吗。配置「读了但
// 没生效」仅靠日志无法发现，连上来之后必须实际查询服务端比对。返回 error 时应拒绝
// 启动——错误隔离级别下并发落库会持续死锁重试，现场看到的是「随机卡顿」而非「配置错了」。
func (a *Applier) AcceptIsolation(ctx context.Context) error {
	if a.txOpts == nil {
		return nil // 未配置隔离级别（测试构造的 Applier），不校验
	}
	want := dsnIsolationName(a.txOpts.Isolation)

	var got string
	if err := a.DB.QueryRowContext(ctx,
		"SELECT @@transaction_isolation").Scan(&got); err != nil {
		// 查不到不阻断启动，但要显式记录：部分代理层不支持该变量
		LogErr("无法确认连接隔离级别（SELECT @@transaction_isolation 失败）：%v", err)
		return nil
	}

	if !strings.EqualFold(got, want) {
		return fmt.Errorf(
			"隔离级别未生效：配置要求 %s，目标库连接实际是 %s。"+
				"检查 CDC_ISOLATION 与目标库 transaction_isolation；"+
				"RR 下并发 upsert 会因 gap 锁频繁死锁（1213），不能带着它上线", want, got)
	}
	Log("隔离级别确认：%s（已向目标库核实）", got)
	return nil
}

// RegisterMetrics 声明指标。只声明真正会写入的项：声明了不写等于面板上的假信号。
func (a *Applier) RegisterMetrics() error {
	m := a.Metrics
	m.Declare("cdc_apply_rows_total", core.TypeCounter, "落库行数（按 op 类型）")
	m.Declare("cdc_apply_seconds", core.TypeSummary, "单事务落库耗时")
	m.Declare("cdc_apply_last_batch_rows", core.TypeGauge, "最近一批落库行数")
	m.Declare("cdc_apply_merged_groups", core.TypeCounter, "合并批次切出的并发组数总和")
	m.Declare("cdc_apply_merged_seconds", core.TypeSummary, "单个合并批从进屏障到全部提交的耗时")
	m.Declare("cdc_apply_skipped_columns_total", core.TypeCounter,
		"因目标表缺少该列而被跳过的列数（严格校验关闭时才会有）")
	m.Declare("cdc_apply_progress_dropped_total", core.TypeCounter,
		"位点异步队列满时被丢弃的位点更新数（丢弃只影响崩溃后的重放范围）")
	return nil
}

// StartProgressWorker 启动位点异步更新线程。
func (a *Applier) StartProgressWorker(ctx context.Context) {
	if !a.Cfg.DeferProgressAsync || a.Cfg.SkipProgress {
		return
	}
	q := NewProgressQueue(256)
	a.Progress = q
	// 先注册再起 goroutine：Start 里的 wg.Add 必须发生在 Close 之前。写成 `go q.Run(...)`
	// 时 Add 在另一 goroutine 执行，停机窗口内 Close 的 Wait 可能先返回，队列里的位点就丢了。
	go func() {
		q.Start(func(u ProgressUpdate) error {
			return a.AdvanceProgressSync(ctx, u)
		})
	}()
	Log("位点更新 异步（队列上限 256）")
}

// StopProgressWorker 停机排空位点队列。
func (a *Applier) StopProgressWorker() {
	if a.Progress != nil {
		a.Progress.Close()
		a.Progress = nil
	}
}
