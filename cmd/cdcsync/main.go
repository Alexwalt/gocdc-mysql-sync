// cdc-sync 同步进程入口：读源库 binlog，直连目标库落库。
//
// 一个进程同时持有两侧连接：源库只读（binlog 订阅 + information_schema），
// 目标库负责落库、幂等表与位点表。运行时可暂停/恢复/改位点，指标与健康检查
// 走同一个本地端口。
package main

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/alexwalt/gocdc-mysql-sync/applier"
	"github.com/alexwalt/gocdc-mysql-sync/bootstrap"
	"github.com/alexwalt/gocdc-mysql-sync/source"
)

func main() {
	cfg, err := source.LoadConfig()
	if err != nil {
		fmt.Fprintf(os.Stderr, "配置错误：%v\n", err)
		os.Exit(1)
	}
	acfg, err := applier.LoadConfig()
	if err != nil {
		fmt.Fprintf(os.Stderr, "配置错误：%v\n", err)
		os.Exit(1)
	}

	bcfg := bootstrap.LoadConfig()

	// Welcome 横幅：多行 INFO，逐行带时间与 [组件][级别] 前缀。
	source.Log("%s", strings.Join([]string{
		"============================================================",
		fmt.Sprintf(" Welcome to %s %s", source.AppName, source.AppVersion),
		fmt.Sprintf(" 任务号 %s   server_id %d   初始化 %s",
			cfg.TaskID, cfg.ServerID, onOff(bcfg.Enabled)),
		fmt.Sprintf(" 源库 %s:%d   目标库 %s:%d/%s   元数据库 %s",
			cfg.SRCHost, cfg.SRCPort, acfg.DSTHost, acfg.DSTPort, acfg.DSTUser, acfg.MetaDB),
		fmt.Sprintf(" 同步范围 库=%s 表=%s", listOrAll(cfg.Schemas), listOrAll(cfg.Tables)),
		fmt.Sprintf(" 大事务阈值 行数>=%d 或 字节>=%d",
			cfg.LargeTxnRows, cfg.LargeTxnBytes),
		fmt.Sprintf(" 严格列校验 %s   演练模式 %s   本地缓存 %s",
			onOff(acfg.StrictCols), onOff(acfg.DryRun), cfg.SpoolDir),
		"============================================================",
	}, "\n"))

	if acfg.SkipProgress {
		// 启动就吼一声：排障时能看到「位点不推进」是自己配的，而不是以为同步断了。
		source.LogWarn(" 位点更新已关闭（CDC_SKIP_PROGRESS=1）。位点不会推进，" +
			"重启会从原地重新读；仅用于压测，正式部署必须关掉")
	}
	if acfg.DryRun {
		source.LogWarn(" 演练模式：所有批次只走流程、不落库。" +
			"确认这是预期行为，正式接数据前必须关掉 CDC_DRY_RUN")
	}

	source.SetupMetrics()

	if err := source.InitLocalSink(cfg.OutDir, cfg.LocalWrite); err != nil {
		fmt.Fprintf(os.Stderr, "打开本地留档失败：%v\n", err)
		os.Exit(1)
	}
	defer source.CloseLocalSink()

	// 源库连接（查 information_schema 取列名）。必须用 Config 构造 DSN：手工拼字符串
	// 在密码含 % @ 等字符时会失败。
	mc := mysql.NewConfig()
	mc.User = cfg.SRCUser
	mc.Passwd = cfg.SRCPassword
	mc.Net = "tcp"
	mc.Addr = fmt.Sprintf("%s:%d", cfg.SRCHost, cfg.SRCPort)
	mc.ParseTime = false
	mc.Params = map[string]string{"charset": cfg.SRCCharset}

	srcDB, err := sql.Open("mysql", mc.FormatDSN())
	if err != nil {
		fmt.Fprintf(os.Stderr, "打开源库失败：%v\n", err)
		os.Exit(1)
	}
	defer srcDB.Close()
	srcDB.SetMaxOpenConns(4)
	if err := srcDB.Ping(); err != nil {
		fmt.Fprintf(os.Stderr, "连不上源库：%v\n", err)
		os.Exit(1)
	}
	source.SetSourceDB(srcDB)

	// 位点目录必须可写：跑起来了却存不下位点，重启时会静默重放大量数据，宁可不启动。
	progress := source.NewProgress(cfg.OutDir)
	if err := progress.CheckWritable(); err != nil {
		fmt.Fprintf(os.Stderr, "%v\n", err)
		os.Exit(1)
	}
	readProgress := source.NewReadProgress(cfg.OutDir)

	// 目标库：构造落库服务，建元数据表，核实隔离级别。任一步失败都不启动——
	// 带着错误隔离级别跑会持续死锁，比起不来更难排查。
	ap, err := applier.New(acfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "构造落库服务失败：%v\n", err)
		os.Exit(1)
	}
	defer ap.DB.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := ap.InitMeta(ctx); err != nil {
		if bcfg.Enabled {
			fmt.Fprintf(os.Stderr, "初始化前必须连上目标库：%v\n", err)
			os.Exit(1)
		}
		// 普通启动允许目标库暂不可用：读取侧继续读并落盘，消费者的 Prepare
		// 会在目标库恢复后补建元数据表并开始追平。
		source.LogWarn("目标库暂不可用（%v）：继续读取并落盘，落库端恢复后自动重试", err)
	} else {
		source.Log("元数据表就绪")
	}
	if err := ap.AcceptIsolation(ctx); err != nil {
		fmt.Fprintf(os.Stderr, "启动中止：%v\n", err)
		os.Exit(1)
	}

	var file string
	var pos int64
	if bcfg.Enabled {
		if err := prepareBootstrap(cfg, acfg, bcfg, progress, readProgress); err != nil {
			fmt.Fprintf(os.Stderr, "%v\n", err)
			os.Exit(1)
		}
		source.Log("开始全量初始化（FORCE=%v VERIFY=%v 批 %d 行/%d 字节）",
			bcfg.Force, bcfg.Verify, bcfg.BatchRows, bcfg.BatchBytes)
		file, pos, err = bootstrap.Run(ctx, srcDB, ap.DB,
			cfg.Schemas, cfg.Tables, acfg.MetaDB, bcfg)
		if err != nil {
			fmt.Fprintf(os.Stderr, "初始化失败：%v\n", err)
			os.Exit(1)
		}
		// 旧缓存属于旧位点；重建后必须清掉，否则消费者会把过期事务再落一遍。
		sp := source.NewSpool(cfg.SpoolDir, cfg.SpoolKeep, cfg.SpoolMaxMB*1024*1024)
		if err := sp.Clear(); err != nil {
			fmt.Fprintf(os.Stderr, "清空本地缓存失败：%v\n", err)
			os.Exit(1)
		}
		// 必须先落盘再开增量：否则进程在首批落库前崩溃，重启会从源库当前位置
		// 重新开始，漏掉初始化期间产生的变更。读取位点与落库位点都写。
		if err := progress.Save(file, pos, "bootstrap"); err != nil {
			fmt.Fprintf(os.Stderr, "初始化落库位点落盘失败：%v\n", err)
			os.Exit(1)
		}
		if err := readProgress.Save(file, pos, "bootstrap"); err != nil {
			fmt.Fprintf(os.Stderr, "初始化读取位点落盘失败：%v\n", err)
			os.Exit(1)
		}
		source.Log("初始化完成，增量起点 %s:%d", file, pos)
	} else {
		file, pos, err = resolveStart(cfg, progress, readProgress)
		if err != nil {
			fmt.Fprintf(os.Stderr, "%v\n", err)
			os.Exit(1)
		}
	}
	source.Log("最终起始位点 %s:%d", file, pos)

	ap.StartProgressWorker(ctx)
	go applier.GCLoop(ctx, ap, acfg.GCInterval)

	local := applier.NewLocal(ctx, ap, cfg.TaskID)
	sub := source.NewSubscriber(cfg, local, progress)

	// 运行时控制：暂停 / 恢复 / 停止 / 改位点。
	ctl := source.NewCtl()
	ctl.SetStopFn(func() {
		sub.Stop()
	})
	sub.SetCtl(ctl)

	// 指标与健康检查：一个端口同时暴露读取侧与落库侧指标。
	if cfg.MetricsPort > 0 {
		go serveMetrics(cfg.MetricsPort, ap)
	}

	// 控制接口：默认必须配 token，CDC_CTL_PORT=0 真正关闭。
	ctlAddr := source.CtlAddr(cfg.CtlPort)
	if ctlAddr == "" {
		source.Log("控制接口已关闭（CDC_CTL_PORT=0）：无法通过 cdcctl 暂停/改位点，" +
			"只能重启容器")
	} else if ok, why := source.CtlTokenRequired(cfg.CtlToken, cfg.CtlAllowNoToken); !ok {
		source.LogErr("控制接口未启动：%s", why)
		source.LogWarn(" ctl 不可用，同步本身不受影响")
	} else {
		go func() {
			statsFn := func() map[string]any {
				s := source.CurrentStats.Snapshot()
				a := applier.CurrentStats.Snapshot()
				spn, spb := sub.SpoolStats()
				applied := ""
				if pd, _ := progress.Load(); pd != nil && pd.BinlogFile != "" {
					applied = fmt.Sprintf("%s:%d", pd.BinlogFile, pd.BinlogPos)
				}
				return map[string]any{
					"read_pos":      s.LastPos,
					"applied_pos":   applied,
					"spool_txns":    spn,
					"spool_bytes":   spb,
					"rows_total":    s.Rows,
					"batches":       s.Batches,
					"ddl":           s.DDL,
					"large_txn":     s.LargeTxn,
					"applied":       a.Applied,
					"duplicate":     a.Duplicate,
					"applied_rows":  a.Rows,
					"last_batch_id": a.LastBatchID,
					"last_error":    a.LastError,
				}
			}
			ctlSrv := source.NewCtlServer(ctl, statsFn, cfg.CtlToken)
			if err := ctlSrv.Serve(ctlAddr); err != nil {
				source.LogErr("控制接口启动失败：%v（不影响同步，但 ctl 不可用）", err)
			}
		}()
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigCh
		source.Log("收到停止信号，正在停机")
		ctl.MarkStopped()
		// 只停读取；消费者继续排空，由主流程等待 DrainTimeout 后取消。
		sub.Stop()
	}()

	if err := sub.Start(ctx, file, pos); err != nil {
		source.LogErr("%v", err)
		cancel()
		ap.StopProgressWorker()
		os.Exit(1)
	}

	// 读取已停，给消费者最多 DrainTimeout 秒把缓存排空；超时的事务留在 spool。
	sub.Drain(time.Duration(cfg.DrainTimeout) * time.Second)
	cancel()
	sub.WaitConsumer(5 * time.Second)
	ap.StopProgressWorker()
	s := source.CurrentStats.Snapshot()
	a := applier.CurrentStats.Snapshot()
	source.Log(`退出汇总 {"rows":%d,"batches":%d,"ddl":%d,"large_txn":%d,`+
		`"applied":%d,"duplicate":%d,"applied_rows":%d,"last_pos":%q,"exit_reason":%q}`,
		s.Rows, s.Batches, s.DDL, s.LargeTxn,
		a.Applied, a.Duplicate, a.Rows, s.LastPos, s.ExitReason)
}

// prepareBootstrap 初始化前置条件：有订阅范围、不是同一个实例、没有已存在的位点
// （除非显式 FORCE 重做）。
func prepareBootstrap(cfg *source.Config, acfg *applier.Config, bcfg *bootstrap.Config,
	progress, readProgress *source.Progress) error {

	if len(cfg.Schemas) == 0 {
		return fmt.Errorf("CDC_BOOTSTRAP=1 时必须配置 CDC_SCHEMAS，拒绝导出全部库")
	}
	if cfg.SRCHost == acfg.DSTHost && cfg.SRCPort == acfg.DSTPort {
		return fmt.Errorf("源库与目标库是同一个实例（%s:%d），拒绝自我初始化",
			cfg.SRCHost, cfg.SRCPort)
	}
	if cfg.StartFile != "" {
		source.LogWarn("CDC_BOOTSTRAP=1 时忽略 CDC_START_FILE/POS，以快照位点为准")
	}
	pd, err := progress.Load()
	if err != nil {
		if !bcfg.Force {
			return fmt.Errorf("位点文件损坏且未设 CDC_BOOTSTRAP_FORCE=1：%w", err)
		}
		source.LogWarn("位点文件损坏，FORCE=1 将继续初始化并覆盖：%v", err)
		return nil
	}
	if rd, rerr := readProgress.Load(); rerr == nil && rd != nil && rd.BinlogFile != "" && !bcfg.Force {
		return fmt.Errorf("已存在读取位点 %s:%d，说明初始化过。正常启动请去掉 CDC_BOOTSTRAP；"+
			"确需清空重做请设 CDC_BOOTSTRAP_FORCE=1", rd.BinlogFile, rd.BinlogPos)
	}
	if pd != nil && pd.BinlogFile != "" && !bcfg.Force {
		return fmt.Errorf("已存在位点 %s:%d，说明初始化过。正常启动请去掉 CDC_BOOTSTRAP；"+
			"确需清空重做请设 CDC_BOOTSTRAP_FORCE=1", pd.BinlogFile, pd.BinlogPos)
	}
	return nil
}

// resolveStart 决定从哪个位点开始读。
// 优先级：显式指定（CDC_START_FILE/POS）> 本地 read.json（已读并落盘）>
// progress.json（已落库）> 源库当前位点。显式指定时 StartForce 决定是否
// 覆盖本地检查点，避免「临时指定一次位点」变成「每次重启都回退」。
func resolveStart(cfg *source.Config, progress, readProgress *source.Progress) (string, int64, error) {
	local, lerr := readProgress.Load()
	fromRead := lerr == nil && local != nil && local.BinlogFile != ""
	if lerr != nil {
		source.LogWarn("读取位点文件损坏，回退到落库位点：%v", lerr)
	}
	if !fromRead {
		var err error
		local, err = progress.Load()
		if err != nil {
			// 位点文件损坏时不直接退出：只要显式给了位点（运维通常可从
			// _cdc_applied 或备份反推），就用它覆盖损坏的文件，避免被迫手工 rm。
			if cfg.StartFile != "" {
				source.LogWarn(" %v，改用显式指定位点 %s:%d",
					err, cfg.StartFile, cfg.StartPos)
				// 立刻重写一份，避免下次启动又踩同一个损坏文件。
				if e := progress.Save(cfg.StartFile, cfg.StartPos, "recovered"); e != nil {
					source.LogErr("重写落库位点文件失败：%v（本次仍按显式位点运行）", e)
				}
				if e := readProgress.Save(cfg.StartFile, cfg.StartPos, "recovered"); e != nil {
					source.LogErr("重写读取位点文件失败：%v（本次仍按显式位点运行）", e)
				}
				return cfg.StartFile, cfg.StartPos, nil
			}
			return "", 0, fmt.Errorf("%w\n"+
				"本地位点文件已损坏且未指定 CDC_START_FILE。两种处理方式：\n"+
				"  ① 从 _cdc_applied 反推位点后显式指定（推荐）\n"+
				"  ② 删除该文件让它从源库当前位点重读（会漏掉此前的变更）", err)
		}
	}

	if cfg.StartFile != "" && (cfg.StartForce || local == nil) {
		source.Log("使用显式指定位点 %s:%d（FORCE=%v）",
			cfg.StartFile, cfg.StartPos, cfg.StartForce)
		return cfg.StartFile, cfg.StartPos, nil
	}
	if local != nil && local.BinlogFile != "" {
		which := "落库位点"
		if fromRead {
			which = "读取位点"
		}
		source.Log("从本地%s续读 %s:%d（batch=%s，更新于 %s）",
			which, local.BinlogFile, local.BinlogPos, local.BatchID, local.UpdatedAt)
		return local.BinlogFile, local.BinlogPos, nil
	}

	// 都没有：从源库当前位点开始，只同步此后新增，历史数据要另外 dump 导入。
	// SHOW MASTER STATUS 的返回值是 []byte 而不是 string：用 fmt.Sprintf("%v", raw)
	// 会打印成 [109 121 ...] 字节数组，拿去当文件名不报错但读不到 binlog
	// （表现为「连上了但永远没有事件」），必须显式转成字符串。
	file, pos, err2 := source.ShowMasterStatus()
	if err2 == nil {
		source.Log("源库当前位点 %s:%d", file, pos)
	}
	if file == "" {
		return "", 0, fmt.Errorf("无法从源库取到 binlog 位点，请显式指定 CDC_START_FILE 与 CDC_START_POS")
	}
	source.Log("未找到本地进度，从源库当前位点开始 %s:%d（历史数据不在本次同步范围）",
		file, pos)
	return file, pos, nil
}

// serveMetrics 提供 Prometheus 指标与健康检查。
func serveMetrics(port int, ap *applier.Applier) {
	mux := http.NewServeMux()
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		fmt.Fprint(w, source.Metrics.Render())
		fmt.Fprint(w, ap.Metrics.Render())
	})
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"status":"ok","app":"cdc-sync","version":%q}`, source.AppVersion)
	})
	addr := ":" + strconv.Itoa(port)
	srv := &http.Server{Addr: addr, Handler: mux, ReadTimeout: 10 * time.Second}
	source.Log("指标服务 http://0.0.0.0:%d/metrics", port)
	if err := srv.ListenAndServe(); err != nil {
		source.LogErr("指标服务退出：%v", err)
	}
}

func onOff(b bool) string {
	if b {
		return "开"
	}
	return "关"
}

func listOrAll(v []string) string {
	if len(v) == 0 {
		return "全部"
	}
	return fmt.Sprint(v)
}
