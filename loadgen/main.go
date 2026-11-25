// CDC 压测发生器：精确限速的并发 DML 负载。限速循环必须足够轻——压测工具
// 自己成为瓶颈时，量出来的是工具的上限而不是数据库的上限。
//
// 三个必须守住的设计点，否则不同批次的数据不可比：
//  1. 限速按「全局每秒配额」算，不是每线程各自限速（后者在 N 线程下是 N 倍目标值）
//  2. 计数只统计 commit 成功的语句，失败、重试不计，才能和 binlog 事务数对账
//  3. 每个事务只写一行，保住「事务数」与「行数」一一对应（CDC 批次按事务切）
package main

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"sync"
	"sync/atomic"
	"time"

	_ "github.com/go-sql-driver/mysql"
)

// stats 是并发安全的计数器。用原子操作而不是互斥锁：限速循环每秒都要读
// 「已成功数」，互斥锁在多线程下竞争可观，会直接拖慢限速循环节奏。
type stats struct {
	ok      atomic.Int64
	fail    atomic.Int64
	latSum  atomic.Int64 // 纳秒累加，避免浮点原子问题
	latMax  atomic.Int64 // 纳秒
	stopped atomic.Bool
}

func (s *stats) addOk(d time.Duration) {
	s.ok.Add(1)
	ns := d.Nanoseconds()
	s.latSum.Add(ns)
	// CAS 更新最大值，避免读-比较-写三步被并发打断
	for {
		cur := s.latMax.Load()
		if ns <= cur {
			return
		}
		if s.latMax.CompareAndSwap(cur, ns) {
			return
		}
	}
}

func (s *stats) addFail() { s.fail.Add(1) }

// worker 单个写入线程：按全局配额限速地发 UPDATE。
// 每线程独占一条连接（db.Conn 而不是 db.Exec）：走连接池会混入建连与复用的
// 抖动，量出来的单事务延迟不可信。
func worker(ctx context.Context, db *sql.DB, args *config, st *stats,
	wg *sync.WaitGroup, t0 time.Time, deadline time.Time, index int) {

	defer wg.Done()

	conn, err := db.Conn(ctx)
	if err != nil {
		fmt.Fprintf(os.Stderr, "线程 %d 建连失败：%v\n", index, err)
		return
	}
	defer conn.Close()

	// 各线程用不同的随机种子，避免踩同一批主键造成行锁等待。必须用显式线程序号
	// 而非系统线程 ID：后者在某些环境极小且相邻，多线程会拿到同一序列、改同一行，
	// CDC 侧按行分组只剩 1 组，并发完全失效，像分组逻辑写错了。
	rnd := rand.New(rand.NewSource(args.seed + int64(index)*7919))

	sqlText := fmt.Sprintf(
		"UPDATE `%s`.`%s` SET uid=?, amount=?, status=?, note=?, updated_at=NOW() WHERE id=?",
		args.db, args.table)

	for !st.stopped.Load() && time.Now().Before(deadline) {
		// 全局限速：第 n 个事务应在 t0 + n/rate 之后发出。
		// 用「已成功数」而不是「已尝试数」，失败时不会白占配额。
		done := st.ok.Load()
		due := t0.Add(time.Duration(float64(done) / args.rate * float64(time.Second)))
		now := time.Now()
		if due.After(now) {
			wait := due.Sub(now)
			// sleep 上限 5ms：太长会让多线程同时醒来形成尖峰，
			// 实际速率也明显偏离目标（500 TPS 平均每 2ms 一个事务）。
			if wait > 5*time.Millisecond {
				wait = 5 * time.Millisecond
			}
			time.Sleep(wait)
			continue
		}

		rid := rnd.Intn(args.rows) + 1
		beg := time.Now()
		// context 超时兜底：数据库卡住时不能永久阻塞，否则压测停不下来。
		runCtx, cancel := context.WithTimeout(ctx, args.timeout)
		_, execErr := conn.ExecContext(runCtx, sqlText,
			rnd.Intn(50000)+1,
			float64(rnd.Intn(999999))/100.0,
			rnd.Intn(6),
			fmt.Sprintf("n%d", rid),
			rid)
		cancel()

		if execErr != nil {
			st.addFail()
			// 连接可能已坏（被服务端 kill、网络中断），换一条再继续，否则后续全失败。
			_ = conn.Close()
			newConn, e := db.Conn(ctx)
			if e != nil {
				// 连不上就先退出，让外层看到明确的失败数
				fmt.Fprintf(os.Stderr, "线程 %d 重建连接失败：%v\n", index, e)
				return
			}
			conn = newConn
			continue
		}
		st.addOk(time.Since(beg))
	}
}

type config struct {
	host     string
	port     int
	user     string
	password string
	db       string
	table    string
	rows     int
	rate     float64
	threads  int
	duration int
	interval int
	seed     int64
	timeout  time.Duration
}

func main() {
	var c config
	flag.StringVar(&c.host, "host", "127.0.0.1", "数据库地址")
	flag.IntVar(&c.port, "port", 13307, "数据库端口")
	flag.StringVar(&c.user, "user", "root", "用户名")
	flag.StringVar(&c.password, "password", "", "密码（必填）")
	flag.StringVar(&c.db, "db", "cdc_lab", "库名")
	flag.StringVar(&c.table, "table", "t_load", "表名")
	flag.IntVar(&c.rows, "rows", 50000, "主键上界")
	flag.Float64Var(&c.rate, "rate", 100, "全局目标 TPS")
	flag.IntVar(&c.threads, "threads", 8, "并发线程数")
	flag.IntVar(&c.duration, "time", 60, "持续秒数")
	flag.IntVar(&c.interval, "interval", 30, "报表间隔秒数")
	flag.Int64Var(&c.seed, "seed", 20261111, "随机种子")
	flag.DurationVar(&c.timeout, "timeout", 30*time.Second, "单条语句超时")
	flag.Parse()

	if c.password == "" {
		fmt.Fprintln(os.Stderr, "必须提供 --password")
		os.Exit(1)
	}
	if c.threads < 1 || c.rate <= 0 {
		fmt.Fprintln(os.Stderr, "--threads 与 --rate 必须为正")
		os.Exit(1)
	}

	// 连接池上限要大于线程数：worker 独占连接之外，重建连接还需空闲连接可用。
	dsn := fmt.Sprintf("%s:%s@tcp(%s:%d)/%s?charset=utf8mb4&parseTime=false&loc=Local",
		c.user, c.password, c.host, c.port, c.db)
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		fmt.Fprintf(os.Stderr, "打开数据库失败：%v\n", err)
		os.Exit(1)
	}
	defer db.Close()
	db.SetMaxOpenConns(c.threads + 4)
	db.SetMaxIdleConns(c.threads + 4)
	db.SetConnMaxLifetime(0)

	ctx := context.Background()
	if err := db.PingContext(ctx); err != nil {
		fmt.Fprintf(os.Stderr, "连不上数据库：%v\n", err)
		os.Exit(1)
	}

	var st stats
	// t0 是「第一个事务最早可发出的时刻」，往后 0.5 秒给线程建连留出余量。
	t0 := time.Now().Add(500 * time.Millisecond)
	// 窗口结束严格按 t0 + duration 算，不加缓冲秒数：否则「实际耗时」被抬高、
	// TPS 低估；启动抖动由 t0 的 0.5 秒偏移吸收。
	windowEnd := t0.Add(time.Duration(c.duration) * time.Second)
	// worker 停止比窗口多给 2 秒：让在飞语句收尾，不至于把「已发出未提交」算成失败。
	workerDeadline := windowEnd.Add(2 * time.Second)

	var wg sync.WaitGroup
	for i := 0; i < c.threads; i++ {
		wg.Add(1)
		go worker(ctx, db, &c, &st, &wg, t0, workerDeadline, i)
	}

	fmt.Printf("目标 %.0f TPS，%d 线程，%d 秒，表 %s.%s（主键上界 %d）\n",
		c.rate, c.threads, c.duration, c.db, c.table, c.rows)

	start := time.Now()
	nextReport := start.Add(time.Duration(c.interval) * time.Second)
	var lastOk int64
	lastT := start
	var peakLag float64

	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()

loop:
	for {
		select {
		case now := <-ticker.C:
			if now.After(windowEnd) {
				break loop
			}
			if !now.Before(nextReport) {
				ok := st.ok.Load()
				fail := st.fail.Load()
				latSum := st.latSum.Load()
				latMax := st.latMax.Load()

				window := now.Sub(lastT).Seconds()
				winTPS := float64(ok-lastOk) / window
				// 瞬时落后量：期望进度与实际进度之差，持续增长说明被拖慢
				expect := now.Sub(t0).Seconds() * c.rate
				lag := expect - float64(ok)
				if lag < 0 {
					lag = 0
				}
				if lag > peakLag {
					peakLag = lag
				}
				avgMs := 0.0
				if ok > 0 {
					avgMs = float64(latSum) / float64(ok) / 1e6
				}
				fmt.Printf("[%4.0fs] 窗口 %.1f TPS  累计 %d  失败 %d  均延迟 %.1fms  最大 %.1fms  落后 %.0f\n",
					now.Sub(start).Seconds(), winTPS, ok, fail, avgMs,
					float64(latMax)/1e6, lag)

				nextReport = now.Add(time.Duration(c.interval) * time.Second)
				lastOk, lastT = ok, now
			}
		}
	}

	st.stopped.Store(true)
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		fmt.Fprintln(os.Stderr, "部分线程未在 10 秒内退出")
	}

	ok := st.ok.Load()
	fail := st.fail.Load()
	latSum := st.latSum.Load()
	latMax := st.latMax.Load()
	// 结束时刻取 min(windowEnd, 实际停下时刻)，不取「线程 join 完」：
	// 退出有尾部延迟，算进耗时会低估 TPS。
	endAt := time.Now()
	if windowEnd.Before(endAt) {
		endAt = windowEnd
	}
	elapsed := endAt.Sub(start).Seconds()

	avgMs := 0.0
	if ok > 0 {
		avgMs = float64(latSum) / float64(ok) / 1e6
	}
	tps := 0.0
	if elapsed > 0 {
		tps = float64(ok) / elapsed
	}

	fmt.Println()
	fmt.Println("=== 汇总 ===")
	// 两个口径分开报：成功事务 = 全程累计（含窗口后收尾），用于和 binlog 对账；
	// 实际 TPS 分母取窗口耗时。两种口径不能直接比，显式区分，
	// 避免对账时把口径差异误读成丢数据。
	fmt.Printf("成功事务      : %d\n", ok)
	fmt.Printf("失败事务      : %d\n", fail)
	fmt.Printf("实际耗时      : %.1f 秒\n", elapsed)
	fmt.Printf("实际 TPS      : %.2f（目标 %.0f）\n", tps, c.rate)
	fmt.Printf("平均延迟      : %.2f ms\n", avgMs)
	fmt.Printf("最大延迟      : %.2f ms\n", float64(latMax)/1e6)
	fmt.Printf("最大落后量    : %.0f 个事务\n", peakLag)
	// 供外层脚本与 binlog 事务数对账，别用 sysbench 那种口径
	fmt.Printf("OK_COUNT=%d\n", ok)
}
