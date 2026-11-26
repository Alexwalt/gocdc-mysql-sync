package source

// binlog 订阅与事务跟踪。
//
// 批次号 = 本事务在 binlog 里的起点，即「上一个事务的提交位点」（刚启动时
// 取续读位点）：从它读下去 GTID/BEGIN/TableMap/行事件/Xid 一个不少，可直接
// 喂给 CDC_START_POS；重放时算出的批次号相同，接收端据此去重。不能用行事件
// 位点（事务内部，读不到 BEGIN 与前一个 TableMap，行解析成残缺），也不能用
// log_pos-event_size 反算（EventSize 不含公共头与 CRC32，位点落事件中间，
// MySQL 报 1236）。位置只能从「上一个事件在哪结束」推。

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"

	core "github.com/alexwalt/gocdc-mysql-sync/common"
)

// TxnBroken 起点落在 binlog 事务中间。继续读会丢前半段，只能中止。
type TxnBroken struct {
	File string
	Pos  int64
}

func (e *TxnBroken) Error() string {
	return fmt.Sprintf("位点 %s:%d 处读到了行事件，但之前没有读到 BEGIN，说明起始位点"+
		"落在事务中间。继续读会丢掉这个事务前半段的行，剩下的行还会以新的批次号落库。"+
		"请改用可重放的位点：_cdc_applied 的 batch_id（事务起点）、"+
		"progress.json 的 pos 或 _cdc_applied 的 commit_pos（提交位点）、"+
		"或 SHOW MASTER STATUS 的位点", e.File, e.Pos)
}

// TxnTracker 跟踪事务边界，给出可以重放的批次号。
//
// opened 是一道闸：读到行事件却没读到 BEGIN，说明起点在事务中间，此时读到
// 的行不完整，必须立刻停下，不能当成正常事务推送出去。
type TxnTracker struct {
	start    [2]any // (file, pos)
	fileName string
	pos      int64
	firstRow bool
	opened   bool
}

// NewTxnTracker 构造。
func NewTxnTracker(file string, pos int64) *TxnTracker {
	return &TxnTracker{fileName: file, pos: pos}
}

// OnBegin BEGIN 只用来开闸。
//
// 批次号不能用它：BEGIN 前面还有 GTID 事件，从 BEGIN 起读会漏掉 GTID，
// 虽然不影响行数据，但位点不再是事务起点。
func (t *TxnTracker) OnBegin() { t.opened = true }

// OnRow 遇到行事件。未开闸说明起点在事务中间，立刻报错。
func (t *TxnTracker) OnRow(file string, pos int64) error {
	if !t.opened {
		return &TxnBroken{File: file, Pos: pos}
	}
	t.firstRow = true
	return nil
}

// OnCommit 事务结束（提交、回滚、DDL、binlog 轮转）：位点滚到结束处。
//
// 滚过去的位点就是下一个事务的起点，同时也是本事务「做过就算」的凭证：
// 进度里记的是提交位点，去重表里记的是起点，两者都要推进。
func (t *TxnTracker) OnCommit(file string, pos int64) {
	t.fileName = file
	t.pos = pos
	t.firstRow = false
	t.opened = false
}

// Opened 闸门是否打开（事务进行中）。
func (t *TxnTracker) Opened() bool { return t.opened }

// BatchID 本事务的批次号 = 起点。
func (t *TxnTracker) BatchID() string {
	return fmt.Sprintf("%s:%d", t.fileName, t.pos)
}

// Position 当前位点。
func (t *TxnTracker) Position() (string, int64) { return t.fileName, t.pos }

// ---------------------------------------------------------------------------
// 订阅
// ---------------------------------------------------------------------------

// Subscriber binlog 订阅器。
type Subscriber struct {
	cfg    *Config
	syncer *replication.BinlogSyncer
	stream *replication.BinlogStreamer

	// 攒批队列
	pending      []*TxnItem
	pendingBytes int
	pendingSince time.Time
	pendMu       sync.Mutex
	flushMu      sync.Mutex

	// 退出信号
	stop     chan struct{}
	stopOnce sync.Once

	// 致命错误：后台线程（linger）遇确定性失败时写入，主循环停机时取出
	// 作为 Start 的返回值，让进程以退出码 1（而不是 0）结束。
	fatalMu  sync.Mutex
	fatalErr error

	// 落地实现
	applier BatchApplier

	// 本地事务缓存：读到的事务先落盘，接收端确认后删；nil 表示未启用。
	// 必须落盘：源库 PolarDB binlog 只保留 4 份，更早的归档后读不到，
	// 网络中断时只靠内存重试，进程一重启数据就永久丢失。
	spool *Spool

	// 持续失败告警。nil 表示未配置（默认关闭）。
	alert *alertState

	// 位点持久化
	progress *Progress

	// 运行时控制（暂停/恢复/改位点）。可为 nil（未启用控制接口时）。
	ctl *Ctl

	// 最近一次确认提交的位点，供读取中断后重连续读。
	// 与 progress.json 的区别：progress 是落盘的、可能落后；这里是内存即时值。
	resumeMu   sync.Mutex
	resumeFile string
	resumePos  int64

	// 已删除表的跳过日志限流。见 rowsTableGone / skipGoneTableEvent。
	goneMu     sync.Mutex
	goneWarned map[string]time.Time

	// 行事件取列名的实现，nil 时回退到 colsFor（查 information_schema）。
	// 单独提出来是为了让 rowsColNames 的分流决策可以脱离源库测试。
	colsForFn func(schema, table string) ([]string, error)
}

// PendingTransactions reports committed source transactions queued for sending.
func (s *Subscriber) PendingTransactions() int {
	s.pendMu.Lock()
	defer s.pendMu.Unlock()
	return len(s.pending)
}

// setResumePoint 记录最近一次确认提交的位点。
func (s *Subscriber) setResumePoint(file string, pos int64) {
	s.resumeMu.Lock()
	defer s.resumeMu.Unlock()
	s.resumeFile, s.resumePos = file, pos
}

// resumePoint 返回最近一次确认提交的位点。
func (s *Subscriber) resumePoint() (string, int64) {
	s.resumeMu.Lock()
	defer s.resumeMu.Unlock()
	return s.resumeFile, s.resumePos
}

// SetCtl 注入运行时控制器。必须在 Start 之前调用。
func (s *Subscriber) SetCtl(c *Ctl) { s.ctl = c }

// NewSubscriber 构造订阅器。
func NewSubscriber(cfg *Config, ap BatchApplier, progress *Progress) *Subscriber {
	sp := NewSpool(cfg.SpoolDir, cfg.SpoolKeep, cfg.SpoolMaxMB*1024*1024)
	if sp.Enabled() {
		Log("本地事务缓存已启用：%s（保留 %s，上限 %d MB）",
			cfg.SpoolDir, cfg.SpoolKeep, cfg.SpoolMaxMB)
	} else {
		LogWarn(" 本地事务缓存未启用。源库 binlog 轮换快时，网络中断期间" +
			"已读出的事务在进程重启后可能无法从源库重读，存在丢数据风险")
	}

	al := newAlertState(cfg)
	if al.enabled() {
		Log("持续失败告警已启用：连续失败 %s 后推送钉钉，重复间隔 %s",
			al.alertAfter, al.minInterval)
	}

	// 把告警接到落地实现上：连接中断或落库持续失败时，重试发生在实现方内部，
	// 只能在重试点通知。位点传空串占位，确定性失败时由调用方补上。
	if al.enabled() && ap != nil {
		ap.SetRetryHook(func(reason, file string, pos int64) {
			al.onFailure(reason, file, pos, 0)
		})
	}

	return &Subscriber{
		cfg:        cfg,
		applier:    ap,
		progress:   progress,
		spool:      sp,
		alert:      al,
		stop:       make(chan struct{}),
		goneWarned: map[string]time.Time{},
	}
}

// Start 从指定位点开始订阅并逐事务处理，返回即表示流结束或收到停止信号。
// binlogSyncerConfig 构造 syncer 配置，首次启动与改位点重建共用一份，
// 避免两处漂移（缺心跳周期时空闲会永久阻塞在 socket 读上）。
func (s *Subscriber) binlogSyncerConfig() replication.BinlogSyncerConfig {
	cfg := s.cfg
	config := replication.BinlogSyncerConfig{
		ServerID: cfg.ServerID,
		Flavor:   "mysql",
		Host:     cfg.SRCHost,
		Port:     uint16(cfg.SRCPort),
		User:     cfg.SRCUser,
		Password: cfg.SRCPassword,
		Charset:  cfg.SRCCharset,
		// 心跳：空闲时让 ReadBinlogEvent 有返回，从而能接住停止信号。
		// 不设的话主循环会永久阻塞在 socket 读上，Ctrl+C 要等下一个事务。
		HeartbeatPeriod: time.Duration(cfg.Heartbeat) * time.Second,

		// JSON 列必须按 MySQL 文本渲染（go-mysql v1.13+ 的开关，别降级）：
		// 默认解码路径「解成 Go 值再 Marshal」对 JSONB 里的 DOUBLE 有损
		// （10.0 变 "10"，JSON_TYPE 从 DOUBLE 退化成 INTEGER），且对象 key
		// 顺序被 Go map 重排、与源库文本不逐字节一致。开启后按原始类型
		// 标签渲染：DOUBLE 输出 "1.0"、DATE 输出 YYYY-MM-DD、key 序保持
		// JSONB 原序。
		RenderJSONAsMySQLText: true,
	}
	if cfg.SRCTLS {
		config.TLSConfig = &tls.Config{ServerName: cfg.SRCHost, MinVersion: tls.VersionTLS12}
	}
	return config
}

func (s *Subscriber) Start(ctx context.Context, file string, pos int64) error {
	// 外层重试：表结构暂时拿不到（权限/超时/DDL 刚建表）时不退出进程，
	// 断开重连后从「已确认提交的位点」续读。不在行事件处原地 sleep 重试：
	// 出错时事务只读到一半，就地重试会让事务状态错乱（前半截已进 curOps），
	// 断开重连最干净。重试期间位点不推进，不丢数据。
	attempt := 0
	for {
		err := s.startOnce(ctx, file, pos)
		if err == nil || !isRetryableSchemaErr(err) {
			return err
		}

		attempt++
		if f, p := s.resumePoint(); f != "" {
			file, pos = f, p
		}
		// 退避 1s,2s,4s…上限 30s：这类问题通常几秒自愈，
		// 但权限类错误可能持续很久，上限不能太短也不能无限增长。
		delay := time.Duration(1<<uint(minInt(attempt-1, 5))) * time.Second
		LogErr("读取中断（第 %d 次）：%v。%s 后重试，位点保持 %s:%d 不动",
			attempt, err, delay, file, pos)
		CurrentStats.Inc("schema_retry", 1)
		Metrics.Inc("cdc_source_schema_retry_total", nil, 1)

		select {
		case <-ctx.Done():
			CurrentStats.Set("exit_reason", "重试等待期间收到停止信号")
			return nil
		case <-s.stop:
			CurrentStats.Set("exit_reason", "重试等待期间收到停止信号")
			return nil
		case <-time.After(delay):
		}
	}
}

// minInt 整数取小。
func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// startOnce 建立一次 binlog 流并读到出错或结束。
//
// 返回值若满足 isRetryableSchemaErr，由 Start 的外层循环重连重试。
func (s *Subscriber) startOnce(ctx context.Context, file string, pos int64) error {
	cfg := s.cfg

	// 先补发 spool 缓存再读 binlog：缓存里事务的位点都更小（位点只在推送
	// 成功后推进），先补发保证接收端看到的顺序连续。源库 binlog 只留 4 份，
	// 这些事务可能已归档读不到，缓存是唯一副本。
	if err := s.replaySpool(ctx); err != nil {
		return err
	}

	// 每次（重）连前清空表结构缓存：上次失败很可能就是因为缓存里存了空结果。
	InvalidateTableCache()

	s.syncer = replication.NewBinlogSyncer(s.binlogSyncerConfig())

	posObj := mysql.Position{Name: file, Pos: uint32(pos)}
	stream, err := s.syncer.StartSync(posObj)
	if err != nil {
		return fmt.Errorf("启动 binlog 同步失败：%w", err)
	}
	s.stream = stream
	Log("已连接 binlog 流 %s:%d，等待变更", file, pos)

	Metrics.Set("cdc_source_up", nil, 1)
	UpdatePosMetrics(file, pos)

	// 攒批定时器
	lingerStop := make(chan struct{})
	var lingerWg sync.WaitGroup
	if cfg.BatchMerge && cfg.BatchLingerMS > 0 {
		lingerWg.Add(1)
		go func() {
			defer lingerWg.Done()
			s.lingerLoop(lingerStop)
		}()
		// 检查间隔是阈值的 1/5（下限 5ms），见 lingerLoop 的说明。
		// 日志里把两个数分开写，避免让人以为「间隔 == 阈值」。
		check := cfg.BatchLingerMS / 5
		if check < 5 {
			check = 5
		}
		Log("linger 定时线程已启动（检查间隔 %d ms，发送阈值 %d ms，最坏延迟约 %d ms）",
			check, cfg.BatchLingerMS, cfg.BatchLingerMS+check)
	}

	curFile := file
	curOps := []Rec{}
	curBytes := 0
	txn := NewTxnTracker(file, pos)
	lastPos := pos
	warnTxnSize := false

	defer func() {
		// 停定时线程再 flush：否则两边同时看到队列非空，同一批数据发两次。
		close(lingerStop)
		lingerWg.Wait()

		// 退出前把已攒的事务发完，否则位点没推进，正常退出也会白重放一遍。
		if err := s.flushPending("退出"); err != nil {
			LogWarn(" 退出前发送待发事务失败：%v（位点未推进，重启后会重放）", err)
		}
		if s.syncer != nil {
			s.syncer.Close()
		}
		// 未提交的事务不推送、不推进位点：binlog 里没有它的 COMMIT，
		// 重启后从原位置重新读到，语义正确。
		if len(curOps) > 0 {
			Log("退出时存在未提交事务 %d 行，丢弃并保留位点 %s:%d",
				len(curOps), curFile, lastPos)
		}
		Metrics.Set("cdc_source_up", nil, 0)
	}()

	for {
		select {
		case <-s.stop:
			// 停机来自外部信号或 linger 线程确定性失败后的主动 Stop；
			// 后者必须返回错误，否则进程以 0 退出，看起来像「正常结束」。
			if err := s.takeFatal(); err != nil {
				CurrentStats.Set("exit_reason", "推送被确定性拒绝")
				return err
			}
			CurrentStats.Set("exit_reason", "收到信号")
			return nil
		case <-ctx.Done():
			if err := s.takeFatal(); err != nil {
				CurrentStats.Set("exit_reason", "推送被确定性拒绝")
				return err
			}
			CurrentStats.Set("exit_reason", "收到信号")
			return nil
		default:
		}

		// Pause and reposition only between transactions.
		if s.ctl != nil && !txn.Opened() {
			if err := s.ctl.waitIfPaused(s.stop, func() error { return s.flushPending("暂停前") }); err != nil {
				return fmt.Errorf("暂停前发送待发事务失败：%w", err)
			}
			select {
			case <-s.stop:
				continue
			case <-ctx.Done():
				continue
			default:
			}
			if req := s.ctl.TakeSetPos(); req != nil {
				Log("应用改位点请求：%s:%d → %s:%d", curFile, lastPos, req.File, req.Pos)
				// 先把攒批里的事务发完，否则它们带着旧位点推出去后
				// 又被新位点覆盖，对账看到次序错乱的记录。
				if err := s.flushPending("改位点前"); err != nil {
					return fmt.Errorf("改位点前发送待发事务失败：%w", err)
				}
				// 必须新建 syncer：Close 会 cancel 自己的 context，旧
				// syncer 上任何 StartSync 都立即报 "Sync was closed"，
				// 关掉的永久不可用。
				if s.syncer != nil {
					s.syncer.Close()
				}
				s.syncer = replication.NewBinlogSyncer(s.binlogSyncerConfig())
				posObj2 := mysql.Position{Name: req.File, Pos: uint32(req.Pos)}
				stream2, err2 := s.syncer.StartSync(posObj2)
				if err2 != nil {
					return fmt.Errorf("按新位点重建读取流失败：%w", err2)
				}
				s.stream = stream2
				curFile, lastPos = req.File, req.Pos
				curOps, curBytes = []Rec{}, 0
				txn.OnCommit(curFile, lastPos)
				s.setResumePoint(txn.fileName, txn.pos)
				// 位点立刻落盘：否则进程被 kill 后重启还是会从旧位点读
				if err := s.progress.Save(curFile, lastPos, "setpos"); err != nil {
					LogErr("改位点后保存失败：%v", err)
				}
				UpdatePosMetrics(curFile, lastPos)
				Log("位点已切换到 %s:%d", curFile, lastPos)
			}
		}

		// 带超时的读：阻塞读会把停止信号卡住；超时不产生数据，只是让循环
		// 回顶部检查停止信号。必须用 s.stream 而非局部捕获的 stream——
		// 改位点会换掉底层流，局部变量还指着已 Close 的那个。
		readCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		ev, err := s.stream.GetEvent(readCtx)
		cancel()
		if err != nil {
			if err == context.DeadlineExceeded || strings.Contains(err.Error(), "deadline") {
				continue
			}
			if ctx.Err() != nil {
				CurrentStats.Set("exit_reason", "收到信号")
				return nil
			}
			return fmt.Errorf("读 binlog 失败：%w", err)
		}

		switch e := ev.Event.(type) {
		case *replication.RotateEvent:
			// 轮转后下一个事务的起点是 e.Position（通常是 4）。事务可能跨
			// 文件：未提交时起点必须留在老文件里，闸门不能关，否则剩下的
			// 行会被判成残缺。
			curFile = string(e.NextLogName)
			lastPos = int64(e.Position)
			if !txn.Opened() {
				txn.OnCommit(curFile, lastPos)
				s.setResumePoint(txn.fileName, txn.pos)
			}
			Log("binlog 轮转 -> %s", curFile)
			continue

		case *replication.XIDEvent:
			lastPos = int64(ev.Header.LogPos)
			if err := s.submitTxn(curFile, lastPos, curOps, curBytes, txn); err != nil {
				return err
			}
			curOps, curBytes = []Rec{}, 0
			txn.OnCommit(curFile, lastPos)
			s.setResumePoint(txn.fileName, txn.pos)
			if cfg.MaxEvents > 0 && CurrentStats.Snapshot().Rows >= int64(cfg.MaxEvents) {
				CurrentStats.Set("exit_reason", fmt.Sprintf("达到 CDC_MAX_EVENTS=%d", cfg.MaxEvents))
				Log("达到 CDC_MAX_EVENTS=%d，主动退出", cfg.MaxEvents)
				return nil
			}

		case *replication.QueryEvent:
			q := strings.TrimSpace(string(e.Query))
			qu := strings.ToUpper(q)
			lastPos = int64(ev.Header.LogPos)

			switch {
			case strings.HasPrefix(qu, "COMMIT"):
				if err := s.submitTxn(curFile, lastPos, curOps, curBytes, txn); err != nil {
					return err
				}
				curOps, curBytes = []Rec{}, 0
				txn.OnCommit(curFile, lastPos)
				s.setResumePoint(txn.fileName, txn.pos)
				if cfg.MaxEvents > 0 && CurrentStats.Snapshot().Rows >= int64(cfg.MaxEvents) {
					CurrentStats.Set("exit_reason", fmt.Sprintf("达到 CDC_MAX_EVENTS=%d", cfg.MaxEvents))
					return nil
				}

			case strings.HasPrefix(qu, "ROLLBACK"):
				if len(curOps) > 0 {
					Log("ROLLBACK，丢弃未提交的 %d 行", len(curOps))
				}
				curOps, curBytes = []Rec{}, 0
				txn.OnCommit(curFile, lastPos)
				s.setResumePoint(txn.fileName, txn.pos)

			case strings.HasPrefix(qu, "BEGIN") || strings.HasPrefix(qu, "START TRANSACTION"):
				// 事务开始，开闸。批次号此时已经定好了（上一个提交位点），
				// 这里只负责让后面的行事件能通过检查。
				txn.OnBegin()

			default:
				// 其余 QueryEvent 按语句类型分流（见 stmtkind.go）：DDL 转发
				// 执行、DCL 与控制语句静默跳过。分流抽成 onQueryOther 是为了
				// 让接线与单测覆盖同一段代码——逻辑埋在 binlog 大循环里曾
				// 出现过「单测全绿、接线没接」的缺陷。
				if err := s.onQueryOther(q, string(e.Schema),
					curFile, int64(ev.Header.LogPos), txn); err != nil {
					return err
				}
			}

		case *replication.RowsEvent:
			// 这一步会在「起点落在事务中间」时直接报错，比读完半截再落库好
			if err := txn.OnRow(curFile, int64(ev.Header.LogPos)); err != nil {
				return err
			}

			kind := rowsEventKind(ev)
			if kind == "" {
				continue
			}

			schema := string(e.Table.Schema)
			if !s.allowSchema(schema) {
				continue
			}
			table := string(e.Table.Table)
			if !s.allowTable(table) {
				continue
			}
			pkIdx := TablePKIndex(schema, table)
			// 拿不到列名就返回可重试错误，不要用 __col_N 硬推：查询失败时
			// 用错误列名推出去会被接收端拒批、采集端退出，一次
			// information_schema 抖动就能让同步停摆。「表已删除」单独处理：
			// 跳过并推进位点，不能无限重试（见 rowsTableGone）。
			colNames, tableGone, err := s.rowsColNames(schema, table)
			if err != nil {
				return err
			}
			if tableGone {
				s.skipGoneTableEvent(schema, table, curFile, int64(ev.Header.LogPos))
				lastPos = int64(ev.Header.LogPos)
				continue
			}

			// UPDATE 的前后镜像是成对的：Rows[0]=前镜像、Rows[1]=后镜像……
			// （binlog 协议各带一个 column bitmap）。按「单行切两半」处理会
			// 列全错位（amount 拿到 updated_at 的值报 Incorrect decimal
			// value），所以 UPDATE 步长 2、INSERT/DELETE 步长 1。
			step := 1
			if kind == "u" {
				step = 2
			}
			for i := 0; i+step-1 < len(e.Rows); i += step {
				var rec Rec
				if kind == "u" {
					rec = s.buildUpdateRec(schema, table, curFile,
						int64(ev.Header.LogPos), e.Rows[i], e.Rows[i+1], colNames)
				} else {
					rec = s.buildRec(kind, schema, table, curFile,
						int64(ev.Header.LogPos), e.Rows[i], pkIdx, colNames)
				}
				if rec == nil {
					continue
				}
				curOps = append(curOps, rec)
				curBytes += core.OpSize(OrderedRec(rec))
				CurrentStats.Inc("rows", 1)
				CurrentStats.IncOp(kind, 1)
				Metrics.Inc("cdc_source_rows_total", map[string]string{"op": kind}, 1)
				s.emitLocal(rec)
			}
			lastPos = int64(ev.Header.LogPos)

			if curBytes > cfg.MaxTxnBytes && !warnTxnSize {
				warnTxnSize = true
				// 刻意不中断：事务的行事件必须整批处理，中途放弃等于反复
				// 重读同一个巨型事务永不前进。CDC_MAX_TXN_BYTES 的真实语义
				// 是内存告警水位，不是事务大小上限。
				LogWarn(" 当前事务已累积 %d 字节，超过内存告警水位 CDC_MAX_TXN_BYTES=%d，"+
					"继续缓冲（中断等于反复重读同一事务），请确认内存余量",
					curBytes, cfg.MaxTxnBytes)
			}
		}
	}
}

// errSchemaLookupFailed 表结构查询失败：可重试，不该让进程退出。
type errSchemaLookupFailed struct {
	schema, table string
	inner         error
}

func (e *errSchemaLookupFailed) Error() string {
	return fmt.Sprintf("取 %s.%s 列名失败：%v", e.schema, e.table, e.inner)
}
func (e *errSchemaLookupFailed) Unwrap() error { return e.inner }

// errTableNotInMeta 表在 information_schema 里查不到列。
// 「表已删除」与「查询失败」由 rowsColNames 区分处理。
type errTableNotInMeta struct{ schema, table string }

func (e *errTableNotInMeta) Error() string {
	return fmt.Sprintf("%s.%s 在源库 information_schema 中查不到列", e.schema, e.table)
}

// isRetryableSchemaErr 判断是否属于「表结构暂时拿不到，等一会再试」。
func isRetryableSchemaErr(err error) bool {
	var a *errSchemaLookupFailed
	var b *errTableNotInMeta
	return errors.As(err, &a) || errors.As(err, &b)
}

// rowsColNames 行事件取列名的统一入口，同时给出「表已删除」判定。
// 返回 tableGone=true 时 cols 与 err 均为 nil，调用方跳过该事件并记录；
// 其余错误原样返回交给重试循环。抽成独立方法是为了脱离 binlog 大循环
// 可测——埋进大循环的分流逻辑曾因无法测试而漏测。
func (s *Subscriber) rowsColNames(schema, table string) (cols []string, tableGone bool, err error) {
	fn := s.colsForFn
	if fn == nil {
		fn = s.colsFor
	}
	cols, err = fn(schema, table)
	if err == nil {
		return cols, false, nil
	}
	if rowsTableGone(err) {
		return nil, true, nil
	}
	return nil, false, err
}

// rowsTableGone 判断列查询失败是否因为「表在源库已不存在」。
//
// tap 读 binlog 有延迟：推送期间源库可能已执行 DROP TABLE——它在 binlog 里
// 排在这些行事件之后，tap 还没读到，但 information_schema 里表已经没了。
// 此前重试循环把它当「暂时拿不到」无限重试，位点永不前进、全部表停同步
// 且无告警。提交后的表对 information_schema 立即可见，查不到就是真的没了，
// 不会自愈，必须跳过。
//
// 跳过是安全的：binlog 全序保证其后必有 DROP/RENAME DDL 照常传播，两端
// 最终一致；drop 后重建的同名表按新结构正常读取。errSchemaLookupFailed
// （权限/超时/连接断）是环境问题，维持重试。
func rowsTableGone(err error) bool {
	var gone *errTableNotInMeta
	return errors.As(err, &gone)
}

// skipGoneTableEvent 记录跳过计数、指标与限流告警日志：同一张表的积压
// 事件可能很多，按表 60 秒限流，避免 WARN 刷屏。
func (s *Subscriber) skipGoneTableEvent(schema, table, file string, pos int64) {
	CurrentStats.Inc("dropped_table_skipped", 1)
	Metrics.Inc("cdc_source_dropped_table_skipped_total", nil, 1)

	if s.goneWarned == nil {
		// 直接构造的 Subscriber（测试/嵌入式用法）可能没初始化，
		// 退化为不限流：日志多点，计数与跳过行为不受影响。
		LogWarn(" 跳过已删除表的行事件 %s.%s（读到时源库已 DROP/RENAME 该表，位点 %s:%d）。"+
			"其后的 DROP/RENAME DDL 会照常传播，两端最终一致", schema, table, file, pos)
		return
	}

	key := schema + "." + table
	s.goneMu.Lock()
	if t, ok := s.goneWarned[key]; ok && time.Since(t) < 60*time.Second {
		s.goneMu.Unlock()
		return
	}
	s.goneWarned[key] = time.Now()
	s.goneMu.Unlock()

	LogWarn(" 跳过已删除表的行事件 %s（读到时源库已 DROP/RENAME 该表，位点 %s:%d）。"+
		"其后的 DROP/RENAME DDL 会照常传播，两端最终一致", key, file, pos)
}

// colsFor 取某张表的列名，失败时包成可重试错误。
func (s *Subscriber) colsFor(schema, table string) ([]string, error) {
	cols, err := s.tableColumnsErr(schema, table)
	if err != nil {
		return nil, &errSchemaLookupFailed{schema: schema, table: table, inner: err}
	}
	if len(cols) == 0 {
		return nil, &errTableNotInMeta{schema: schema, table: table}
	}
	return cols, nil
}

// rowsEventKind 判断 RowsEvent 的类型。
//
// go-mysql 把三种行事件归成同一个 RowsEvent 类型，靠 Header.EventType 区分。
func rowsEventKind(ev *replication.BinlogEvent) string {
	switch ev.Header.EventType {
	case replication.WRITE_ROWS_EVENTv1, replication.WRITE_ROWS_EVENTv2:
		return "c"
	case replication.UPDATE_ROWS_EVENTv1, replication.UPDATE_ROWS_EVENTv2:
		return "u"
	case replication.DELETE_ROWS_EVENTv1, replication.DELETE_ROWS_EVENTv2:
		return "d"
	}
	return ""
}

// Stop 请求停止。
func (s *Subscriber) Stop() {
	s.stopOnce.Do(func() { close(s.stop) })
}

// setFatal 记录致命错误（后台线程遇到确定性失败时调用）。
func (s *Subscriber) setFatal(err error) {
	s.fatalMu.Lock()
	defer s.fatalMu.Unlock()
	if s.fatalErr == nil {
		s.fatalErr = err
	}
}

// takeFatal 取出致命错误（只取一次）。
func (s *Subscriber) takeFatal() error {
	s.fatalMu.Lock()
	defer s.fatalMu.Unlock()
	e := s.fatalErr
	s.fatalErr = nil
	return e
}

func (s *Subscriber) allowSchema(name string) bool {
	if len(s.cfg.Schemas) == 0 {
		return true
	}
	for _, x := range s.cfg.Schemas {
		if x == name {
			return true
		}
	}
	return false
}

func (s *Subscriber) allowTable(name string) bool {
	if len(s.cfg.Tables) == 0 {
		return true
	}
	for _, x := range s.cfg.Tables {
		if x == name {
			return true
		}
	}
	return false
}

// allowDDLTarget 判断一条 DDL 的目标库/表是否在订阅范围内。
// schema 为空（语句无限定符、binlog 也没带当前库）时保守不传播。
// RENAME TABLE a TO b 只校验源表 a，b 由行事件路径按新表名继续过滤。
func (s *Subscriber) allowDDLTarget(schema, table string) bool {
	if schema == "" {
		return false
	}
	if !s.allowSchema(schema) {
		return false
	}
	if table != "" && !s.allowTable(table) {
		return false
	}
	return true
}

// onQueryOther 处理非事务类 QueryEvent（DDL / DCL / 控制语句）。
// 返回 error 表示订阅范围内的 DDL 推送失败，需要停止采集。
// 抽成独立方法的原因：分流逻辑必须能脱离 binlog 流单独测试，
// 否则就会出现「单测全绿、真实循环没接上」的缺陷。
func (s *Subscriber) onQueryOther(q, schema, curFile string,
	logPos int64, txn *TxnTracker) error {

	kind := ClassifyStatement(q)
	switch kind {
	case StmtDDL:
		// 只传播订阅范围内的库与表：范围外 DDL 传过去轻则无意义，
		// 重则把目标端的表删掉。
		tgtSchema, tgtTable := DDLTarget(q, schema)
		if !s.allowDDLTarget(tgtSchema, tgtTable) {
			CurrentStats.Inc("ddl_out_of_scope", 1)
			Metrics.Inc("cdc_source_ddl_out_of_scope_total", nil, 1)
			Log("跳过范围外 DDL（库 %s 表 %s）：%s",
				tgtSchema, tgtTable, clip(q, 120))
			s.setResumePoint(curFile, logPos)
			return nil
		}
		if err := s.flushPending("DDL 前"); err != nil {
			return err
		}
		if err := s.reviewDDL(PendingDDL{File: curFile, Position: logPos, Schema: tgtSchema, Table: tgtTable, SQL: q}); err != nil {
			return err
		}
		// DDL 语句本身不带库名（客户端先 USE 了），必须把 QueryEvent.Schema
		// 一起发过去，接收端才知道在哪个库执行。
		if err := s.commitDDL(curFile, logPos, q, tgtSchema, txn.BatchID()); err != nil {
			return err
		}
		txn.OnCommit(curFile, logPos)
		s.setResumePoint(txn.fileName, txn.pos)
		return nil

	case StmtDCL:
		// 权限类不传播；静默跳过但推进位点，否则位点卡死在这条语句上。
		CurrentStats.Inc("dcl_skipped", 1)
		Metrics.Inc("cdc_source_dcl_skipped_total", nil, 1)
		Log("跳过 DCL：%s", clip(q, 120))
		s.setResumePoint(curFile, logPos)
		return nil

	default:
		// 控制类（FLUSH / SET / KILL 等）与数据无关，跳过并推进位点。
		s.setResumePoint(curFile, logPos)
		return nil
	}
}

// buildRec 把 go-mysql 的一行转成报文记录，值经 normalizeForWire 归一化
// （DECIMAL 保留原始 scale 字符串、DATETIME 补 6 位微秒、TIME 渲染成
// HH:MM:SS.ffffff、BLOB/BINARY 转小写 hex）。归一化是对账能对上的前提：
// 同一行数据在任何环节都必须算出同一个 CRC32。
func (s *Subscriber) buildRec(kind, schema, table, file string,
	pos int64, row []any, pkIdx int, colNames []string) Rec {

	posStr := fmt.Sprintf("%s:%d", file, pos)

	switch kind {
	case "c":
		vals := s.rowToMap(schema, table, row, colNames)
		return NewRec("c", schema, table, posStr, vals, nil)

	case "u":
		// 单行形态的 UPDATE 不支持：go-mysql 把前后镜像放在 Rows 的两个元素里，
		// 见 buildUpdateRec。走到这里说明调用方用错了入口。
		return nil

	case "d":
		vals := s.rowToMap(schema, table, row, colNames)
		return NewRec("d", schema, table, posStr, nil, vals)
	}
	return nil
}

// buildUpdateRec 构造 UPDATE 记录。go-mysql 的 RowsEvent.Rows 布局与 binlog
// 协议一致：UPDATE 为 Rows[0]=前镜像、Rows[1]=后镜像 成对（各带一个 column
// bitmap），INSERT/DELETE 每项一整行。误按「单行切两半」处理会列全错位。
func (s *Subscriber) buildUpdateRec(schema, table, file string, pos int64,
	beforeRow, afterRow []any, colNames []string) Rec {

	posStr := fmt.Sprintf("%s:%d", file, pos)
	before := s.rowToMap(schema, table, beforeRow, colNames)
	after := s.rowToMap(schema, table, afterRow, colNames)
	return NewRec("u", schema, table, posStr, after, before)
}

// rowToMap 把一行值按列名映射成 map。列名来自 information_schema（见
// tableColumns 缓存）而非 TableMapEvent——后者在某些情况下列名会错位。
func (s *Subscriber) rowToMap(schema, table string, row []any, colNames []string) map[string]any {
	out := make(map[string]any, len(row))

	// 列类型决定 []byte 怎么处理：文本类按 UTF-8 还原，二进制类才转 hex。
	// 取不到类型时 meta 为 nil，IsTextColumn 返回 false，即退回转 hex。
	meta := tableMeta(schema, table)

	for i, v := range row {
		var name string
		if i < len(colNames) {
			name = colNames[i]
		} else {
			// 列数比缓存多：说明表结构变了但缓存还没刷新。
			// 用序号兜底，让数据能落下去并且明显可见（列名异常会被拒批）。
			name = fmt.Sprintf("__col_%d", i)
		}
		out[name] = normalizeForWire(v, meta.IsTextColumn(i))
	}
	return out
}

// normalizeForWire 把 go-mysql 的值归一化成确定的线上形态。isText 为 true
// 表示字符类型（VARCHAR/TEXT/ENUM/SET/JSON），[]byte 按 UTF-8 还原而非转 hex。
//
// 必须看列类型：go-mysql 对 VARCHAR/TEXT/BLOB/BIT 都返回 []byte，从值分不出
// 文本与二进制；一律转 hex 会让 TEXT 列中文变成十六进制文本（全量回归
// 20 张表对不上）。
func normalizeForWire(v any, isText bool) any {
	switch x := v.(type) {
	case nil:
		return nil
	case int:
		return int64(x)
	case int8:
		return int64(x)
	case int16:
		return int64(x)
	case int32:
		return int64(x)
	case int64:
		return x
	case uint:
		return int64(x)
	case uint8:
		return int64(x)
	case uint16:
		return int64(x)
	case uint32:
		return int64(x)
	case uint64:
		// 超过 int64 上限的值转字符串，避免溢出成负数
		if x > 1<<62 {
			return fmt.Sprintf("%d", x)
		}
		return int64(x)
	case float32:
		return float64(x)
	case float64:
		return x
	case string:
		return x
	case []byte:
		if isText {
			// 字符类型按 UTF-8 还原，非法字节用 U+FFFD 兜底，
			// 保证同一个值在两端算出同一个指纹。
			return strings.ToValidUTF8(string(x), "\uFFFD")
		}
		return hexLower(x) // BLOB/BINARY/BIT 转十六进制，统一小写
	case time.Time:
		return x.Format("2006-01-02 15:04:05.000000")
	case time.Duration:
		return core.MySQLTime(x)
	}
	// 未预期类型转字符串保留信息，而不是丢数据。
	return fmt.Sprintf("%v", v)
}

func hexLower(b []byte) string {
	const digits = "0123456789abcdef"
	out := make([]byte, len(b)*2)
	for i, c := range b {
		out[i*2] = digits[c>>4]
		out[i*2+1] = digits[c&0x0f]
	}
	return string(out)
}

// tableColumns 取表的列名（按序号）。带缓存，表结构变了要清。
func (s *Subscriber) tableColumns(schema, table string) []string {
	return TableColumns(schema, table)
}

// tableColumnsErr 取列名，查询失败时返回错误而不是 nil——nil 会让调用方
// 退化成 __col_N，把「查询失败」伪装成「表结构未知」。
func (s *Subscriber) tableColumnsErr(schema, table string) ([]string, error) {
	return TableColumnsErr(schema, table)
}
