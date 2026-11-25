// 多表混合事务压测器。与 loadgen（单表 UPDATE、测写入上限）不同，本工具面向
// 「最终一致性验证」，制造会让 CDC 出错的形态：多表事务（考验落库顺序与外键）、
// 外键依赖（先父后子、删除反向，顺序错报 1452/1451）、大事务（单事务上千行，
// 走分片暂存）、唯一键冲突、INSERT/UPDATE/DELETE 混合。
// 与 loadgen 一致的三点（否则两边数据不可比）：限速按全局配额、只统计 commit
// 成功的事务、每次 commit 是一个完整事务。
package main

import (
	"context"
	"database/sql"
	"errors"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/go-sql-driver/mysql"
)

// 事务类型。按权重随机选，权重由命令行给出。
const (
	opUserUpdate   = "user_update"   // 单表：改用户余额
	opOrderUpdate  = "order_update"  // 单表：改订单状态
	opMultiTable   = "multi_table"   // 多表：同时改用户+订单+订单项
	opInsertOrder  = "insert_order"  // 插入：订单+订单项，考验外键顺序
	opDeleteOrder  = "delete_order"  // 删除：级联删订单项
	opLargeTxn     = "large_txn"     // 大事务：批量改订单项
	opUniqConflict = "uniq_conflict" // 唯一键竞争：两个事务抢同一个 uid
)

type config struct {
	dsn       string
	rate      float64
	threads   int
	duration  int
	interval  int
	timeout   time.Duration
	users     int
	orders    int
	items     int
	largeRows int
	seed      int64

	// 权重，相对值
	wUpdate   int
	wMulti    int
	wInsert   int
	wDelete   int
	wLarge    int
	wConflict int
}

// 插入用的全局序号。必须全局原子递增，不能用「线程段 + 线程内随机」：
// 随机会撞 t_order 主键/唯一键报 1062，混进「预期内冲突」之外的真失败里。
// 全局递增的 id 单调，在 B+ 树末尾追加不造成页分裂，更接近真实自增主键业务。
var insertSeq atomic.Int64

type stats struct {
	ok   atomic.Int64
	fail atomic.Int64
	// expected 是预期内的失败（唯一键竞争），单独计数不算失败
	expected atomic.Int64
	// sent 已发出的事务数，用于限速配额
	sent     atomic.Int64
	lagMax   atomic.Int64
	latSum   atomic.Int64
	latMax   atomic.Int64
	stopped  atomic.Bool
	byKindMu sync.Mutex
	byKind   map[string]int64
	byErrMu  sync.Mutex
	byErr    map[string]int64
}

func (s *stats) addLat(d time.Duration) {
	ns := d.Nanoseconds()
	s.latSum.Add(ns)
	for {
		cur := s.latMax.Load()
		if ns <= cur || s.latMax.CompareAndSwap(cur, ns) {
			break
		}
	}
}

func (s *stats) addExpected() { s.expected.Add(1) }

func (s *stats) addKind(k string) {
	s.byKindMu.Lock()
	s.byKind[k]++
	s.byKindMu.Unlock()
}

func (s *stats) addErr(k string) {
	s.byErrMu.Lock()
	s.byErr[k]++
	s.byErrMu.Unlock()
}

func main() {
	var c config
	var dsnUser, dsnPass, dsnHost string
	var dsnPort int

	flag.StringVar(&dsnHost, "host", "127.0.0.1", "源库地址")
	flag.IntVar(&dsnPort, "port", 13307, "源库端口")
	flag.StringVar(&dsnUser, "user", "root", "源库用户")
	flag.StringVar(&dsnPass, "password", "", "源库密码")
	flag.StringVar(&c.dsn, "db", "cdc_lab", "库名")
	flag.Float64Var(&c.rate, "rate", 800, "全局目标 TPS")
	flag.IntVar(&c.threads, "threads", 16, "并发线程数")
	flag.IntVar(&c.duration, "time", 3600, "持续秒数")
	flag.IntVar(&c.interval, "interval", 60, "报表间隔秒数")
	flag.DurationVar(&c.timeout, "timeout", 30*time.Second, "单事务超时")
	flag.IntVar(&c.users, "users", 20000, "用户表主键上界")
	flag.IntVar(&c.orders, "orders", 50000, "订单表主键上界")
	flag.IntVar(&c.items, "items", 100000, "订单项主键上界")
	flag.IntVar(&c.largeRows, "large-rows", 6000, "大事务改多少行（须超过 CDC_LARGE_TXN_ROWS=5000 才会走分片）")
	flag.Int64Var(&c.seed, "seed", 20261112, "随机种子")
	flag.IntVar(&c.wUpdate, "w-update", 40, "单表更新权重")
	flag.IntVar(&c.wMulti, "w-multi", 25, "多表联合更新权重")
	flag.IntVar(&c.wInsert, "w-insert", 15, "插入权重")
	flag.IntVar(&c.wDelete, "w-delete", 8, "删除权重")
	flag.IntVar(&c.wLarge, "w-large", 2, "大事务权重")
	flag.IntVar(&c.wConflict, "w-conflict", 10, "唯一键竞争权重")
	flag.Parse()

	if dsnPass == "" {
		fmt.Fprintln(os.Stderr, "必须用 --password 指定源库密码")
		os.Exit(1)
	}
	if c.rate <= 0 || c.threads <= 0 || c.duration <= 0 {
		fmt.Fprintln(os.Stderr, "rate / threads / time 必须为正")
		os.Exit(1)
	}

	mc := mysql.NewConfig()
	mc.User = dsnUser
	mc.Passwd = dsnPass
	mc.Net = "tcp"
	mc.Addr = fmt.Sprintf("%s:%d", dsnHost, dsnPort)
	// 必须带库名：SQL 没写 `库`.`表` 前缀（写了会让大事务 BETWEEN 更难读），
	// 靠连接默认库定位；不带时非限定表名报 1046 No database selected。
	mc.DBName = c.dsn
	mc.InterpolateParams = false
	mc.Params = map[string]string{"charset": "utf8mb4"}
	mc.Timeout = 10 * time.Second

	db, err := sql.Open("mysql", mc.FormatDSN())
	if err != nil {
		fmt.Fprintf(os.Stderr, "打开源库失败：%v\n", err)
		os.Exit(1)
	}
	defer db.Close()
	// 每线程独占连接，池上限要大于线程数
	db.SetMaxOpenConns(c.threads + 4)
	db.SetMaxIdleConns(c.threads + 4)
	if err := db.Ping(); err != nil {
		fmt.Fprintf(os.Stderr, "连不上源库：%v\n", err)
		os.Exit(1)
	}

	// 插入 id 起点取库里已有最大值：固定起点会在重启后从原地重发，
	// 撞上一轮插入的行报 1062，看着像 CDC 出问题、实际是压测器自己撞主键。
	var maxID sql.NullInt64
	if err := db.QueryRow("SELECT MAX(id) FROM t_order").Scan(&maxID); err != nil {
		fmt.Fprintf(os.Stderr, "查询 t_order 最大 id 失败：%v\n", err)
		os.Exit(1)
	}
	if maxID.Valid && maxID.Int64 > 2000000 {
		insertSeq.Store(maxID.Int64)
	} else {
		insertSeq.Store(2000000)
	}
	fmt.Printf("插入起点 id = %d（已有最大 %d）\n", insertSeq.Load()+1, maxID.Int64)

	fmt.Printf("目标 %.0f TPS，%d 线程，%d 秒，库 %s\n",
		c.rate, c.threads, c.duration, c.dsn)
	fmt.Printf("权重 更新=%d 多表=%d 插入=%d 删除=%d 大事务=%d 唯一键竞争=%d\n\n",
		c.wUpdate, c.wMulti, c.wInsert, c.wDelete, c.wLarge, c.wConflict)

	st := &stats{byKind: map[string]int64{}, byErr: map[string]int64{}}
	total := c.wUpdate + c.wMulti + c.wInsert + c.wDelete + c.wLarge + c.wConflict
	if total == 0 {
		fmt.Fprintln(os.Stderr, "权重全为 0")
		os.Exit(1)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigCh
		fmt.Println("\n收到停止信号")
		st.stopped.Store(true)
		cancel()
	}()

	t0 := time.Now().Add(500 * time.Millisecond)
	windowEnd := t0.Add(time.Duration(c.duration) * time.Second)
	workerDeadline := windowEnd.Add(3 * time.Second)

	var wg sync.WaitGroup
	for i := 0; i < c.threads; i++ {
		wg.Add(1)
		go worker(ctx, db, &c, st, &wg, t0, windowEnd, workerDeadline, i)
	}

	// 周期报表
	reportDone := make(chan struct{})
	go func() {
		tk := time.NewTicker(time.Duration(c.interval) * time.Second)
		defer tk.Stop()
		lastOK := int64(0)
		lastT := time.Now()
		for {
			select {
			case <-reportDone:
				return
			case <-tk.C:
				ok := st.ok.Load()
				now := time.Now()
				winTPS := float64(ok-lastOK) / now.Sub(lastT).Seconds()
				avg := 0.0
				if ok > 0 {
					avg = float64(st.latSum.Load()) / float64(ok) / 1e6
				}
				el := int(now.Sub(t0).Seconds())
				fmt.Printf("[%4ds] 窗口 %6.1f TPS  累计 %7d  失败 %d  均延迟 %.2fms  最大 %.1fms\n",
					el, winTPS, ok, st.fail.Load(), avg, float64(st.latMax.Load())/1e6)
				lastOK, lastT = ok, now
			}
		}
	}()

	wg.Wait()
	close(reportDone)
	time.Sleep(200 * time.Millisecond)

	ok := st.ok.Load()
	fail := st.fail.Load()
	endAt := time.Now()
	if windowEnd.Before(endAt) {
		endAt = windowEnd
	}
	elapsed := endAt.Sub(t0).Seconds()

	fmt.Println()
	fmt.Println("=== 按事务类型 ===")
	st.byKindMu.Lock()
	for _, k := range []string{opUserUpdate, opOrderUpdate, opMultiTable,
		opInsertOrder, opDeleteOrder, opLargeTxn, opUniqConflict} {
		if n := st.byKind[k]; n > 0 {
			fmt.Printf("  %-14s %8d  %5.1f%%\n", k, n, float64(n)/float64(ok)*100)
		}
	}
	st.byKindMu.Unlock()

	if len(st.byErr) > 0 {
		fmt.Println()
		fmt.Println("=== 失败分类 ===")
		st.byErrMu.Lock()
		for k, v := range st.byErr {
			fmt.Printf("  %-40s %6d\n", k, v)
		}
		st.byErrMu.Unlock()
	}

	exp := st.expected.Load()
	fmt.Println()
	fmt.Println("=== 汇总 ===")
	fmt.Printf("成功事务      : %d\n", ok)
	fmt.Printf("失败事务      : %d\n", fail)
	fmt.Printf("预期内冲突    : %d（唯一键竞争，非故障）\n", exp)
	fmt.Printf("实际耗时      : %.1f 秒\n", elapsed)
	// 报两个口径，不要合成一个数：发出 TPS 衡量「限速打准不准」，成功 TPS
	// 衡量「有效负载」。两者差在预期冲突上——冲突事务占配额但不算成功，
	// 合成一个数会把偏差误读成限速不准。
	fmt.Printf("发出 TPS      : %.2f（目标 %.0f，含预期冲突）\n",
		float64(ok+exp)/elapsed, c.rate)
	fmt.Printf("成功 TPS      : %.2f\n", float64(ok)/elapsed)
	if ok > 0 {
		fmt.Printf("平均延迟      : %.2f ms\n", float64(st.latSum.Load())/float64(ok)/1e6)
	}
	fmt.Printf("最大延迟      : %.1f ms\n", float64(st.latMax.Load())/1e6)
	fmt.Printf("OK_COUNT=%d\n", ok)
	// 预期冲突的批次也会产生 binlog（INSERT 被回滚，但 tap 仍会读到
	// 事务边界），对账时用这个总数更准。
	fmt.Printf("SENT_COUNT=%d\n", ok+exp)

	if fail > 0 {
		os.Exit(1)
	}
}

// worker 一个写入线程。每线程独占连接，避免池化带来的延迟抖动。
func worker(ctx context.Context, db *sql.DB, c *config, st *stats,
	wg *sync.WaitGroup, t0, windowEnd, deadline time.Time, index int) {

	defer wg.Done()

	conn, err := db.Conn(ctx)
	if err != nil {
		fmt.Fprintf(os.Stderr, "线程 %d 建连失败：%v\n", index, err)
		return
	}
	defer conn.Close()

	rnd := rand.New(rand.NewSource(c.seed + int64(index)*7919))

	for !st.stopped.Load() && time.Now().Before(deadline) {
		// 全局限速：第 n 个事务应在 t0 + n/rate 之后发出。配额必须用「已发出数」
		// 而不是「已完成数」——执行期间完成数不动，N 个线程会同时认为落后、
		// 一起冲出去，事务越慢偏差越大。先 Add 占号再等号到期是唯一正确顺序：
		// 占号后 sleep 会空转吃光配额，Load+1 再 CAS 会活锁；且占号与等待分离，
		// 等待期间不持任何锁、不阻塞别人。
		n := st.sent.Add(1)
		due := t0.Add(time.Duration(float64(n) / c.rate * float64(time.Second)))
		for {
			now := time.Now()
			if !now.Before(due) {
				break
			}
			wait := due.Sub(now)
			if wait > 5*time.Millisecond {
				wait = 5 * time.Millisecond
			}
			time.Sleep(wait)
		}
		// 这里判 windowEnd 而不是 deadline：deadline 多出的 3 秒只用于让在飞
		// 事务收尾，不该再发新事务；用 deadline 判会在窗口后多发出 3 秒的量、TPS 虚高。
		if st.stopped.Load() || time.Now().After(windowEnd) {
			break
		}

		kind := pick(rnd, c)
		beg := time.Now()
		runCtx, cancel := context.WithTimeout(ctx, c.timeout)
		err := runOne(runCtx, conn, c, st, rnd, kind, index)
		cancel()

		if err != nil {
			// context 取消是停机信号，不算失败
			if ctx.Err() != nil {
				return
			}
			st.fail.Add(1)
			st.addErr(classifyErr(err))
			continue
		}
		st.ok.Add(1)
		st.addKind(kind)
		st.addLat(time.Since(beg))
	}
}

// pick 按权重选事务类型。
func pick(rnd *rand.Rand, c *config) string {
	total := c.wUpdate + c.wMulti + c.wInsert + c.wDelete + c.wLarge + c.wConflict
	n := rnd.Intn(total)
	if n < c.wUpdate {
		return opUserUpdate
	}
	n -= c.wUpdate
	if n < c.wMulti {
		return opMultiTable
	}
	n -= c.wMulti
	if n < c.wInsert {
		return opInsertOrder
	}
	n -= c.wInsert
	if n < c.wDelete {
		return opDeleteOrder
	}
	n -= c.wDelete
	if n < c.wLarge {
		return opLargeTxn
	}
	return opUniqConflict
}

// runOne 执行一个事务。所有写操作在同一 tx 里、commit 成功才算成功——
// 与 CDC 的「一个 binlog 事务」对应，OK_COUNT 才能与 CDC 处理数直接比。
func runOne(ctx context.Context, conn *sql.Conn, c *config, st *stats,
	rnd *rand.Rand, kind string, threadIdx int) error {

	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	switch kind {
	case opUserUpdate:
		uid := rnd.Intn(c.users) + 1
		_, err = tx.ExecContext(ctx,
			"UPDATE t_user SET balance=balance+?, status=?, updated_at=NOW() WHERE id=?",
			float64(rnd.Intn(1000))/100.0, rnd.Intn(4), uid)

	case opOrderUpdate:
		// 改订单项价格再同步订单总额：同事务改两张表且 order 是父表，考验落库顺序。
		oid := rnd.Intn(c.orders) + 1
		var sum float64
		row := tx.QueryRowContext(ctx,
			"SELECT COALESCE(SUM(price*qty),0) FROM t_order_item WHERE order_id=?", oid)
		if err := row.Scan(&sum); err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx,
			"UPDATE t_order SET amount=?, status=?, updated_at=NOW() WHERE id=?", sum, rnd.Intn(4), oid)

	case opMultiTable:
		// 三表联合：改用户余额、改订单、改订单项
		uid := rnd.Intn(c.users) + 1
		oid := rnd.Intn(c.orders) + 1
		iid := rnd.Intn(c.items) + 1

		if _, err = tx.ExecContext(ctx,
			"UPDATE t_user SET balance=balance-?, updated_at=NOW() WHERE id=?",
			float64(rnd.Intn(500))/100.0, uid); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx,
			"UPDATE t_order SET note=?, updated_at=NOW() WHERE id=?",
			fmt.Sprintf("m%d-%d", threadIdx, rnd.Intn(1e6)), oid); err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx,
			"UPDATE t_order_item SET qty=?, updated_at=NOW() WHERE id=?", rnd.Intn(9)+1, iid)

	case opInsertOrder:
		// 先插父表订单再插子表订单项，顺序反了报外键 1452。
		// 订单 id 从 200 万起，与基线和删除区间不重叠，避免自我冲突。
		oid := insertSeq.Add(1)
		uid := rnd.Intn(c.users) + 1
		now := time.Now().Format("2006-01-02 15:04:05")
		if _, err = tx.ExecContext(ctx,
			"INSERT INTO t_order (id,user_id,order_no,amount,status,note,created_at,updated_at)"+
				" VALUES (?,?,?,?,?,?,?,?)",
			oid, uid, fmt.Sprintf("NO%d", oid),
			float64(rnd.Intn(10000))/100.0, 0, "ins", now, now); err != nil {
			return err
		}
		for k := 0; k < 2; k++ {
			iid := oid*10 + int64(k)
			if _, err = tx.ExecContext(ctx,
				"INSERT INTO t_order_item (id,order_id,sku,qty,price,updated_at) VALUES (?,?,?,?,?,?)",
				iid, oid, fmt.Sprintf("SKU%d", rnd.Intn(500)),
				rnd.Intn(5)+1, float64(rnd.Intn(5000))/100.0, now); err != nil {
				return err
			}
		}

	case opDeleteOrder:
		// 删订单，子表靠 ON DELETE CASCADE 自动删。这条路径最容易暴露落库顺序问题：
		// 源端 binlog 父表 DELETE 在前而 sink 先删子表时，行为不一致。
		oid := rnd.Intn(c.orders) + 1
		if _, err = tx.ExecContext(ctx, "DELETE FROM t_order WHERE id=?", oid); err != nil {
			return err
		}

	case opLargeTxn:
		// 大事务：一次改几千行订单项，走 sink 的分片路径。
		// 区间必须落在基线行数 dense 的段内：基线区间会因级联删除出现空洞，
		// 随机区间落进空洞时实际行数远小于 largeRows，IsLargeTxn 判不中、
		// 大事务永远不触发。
		start := rnd.Intn(c.items-c.largeRows) + 1
		end := start + c.largeRows - 1

		// 行数不足时先左移再右移找能填满的窗口；只试有限次数，找不到照原区间执行。
		for try := 0; try < 6; try++ {
			var n int
			if err := tx.QueryRowContext(ctx,
				"SELECT COUNT(*) FROM t_order_item WHERE id BETWEEN ? AND ?",
				start, end).Scan(&n); err != nil {
				return err
			}
			if n >= c.largeRows {
				break
			}
			// 左移半个窗口，试图跨过空洞
			if start > c.largeRows/2 {
				start -= c.largeRows / 4
			} else {
				start += c.largeRows / 4
			}
			if start < 1 {
				start = 1
			}
			if start+c.largeRows-1 > c.items {
				start = c.items - c.largeRows
				if start < 1 {
					start = 1
				}
			}
			end = start + c.largeRows - 1
		}

		qty := rnd.Intn(9) + 1
		now := time.Now().Format("2006-01-02 15:04:05")
		if _, err = tx.ExecContext(ctx,
			"UPDATE t_order_item SET qty=?, updated_at=? WHERE id BETWEEN ? AND ?",
			qty, now, start, end); err != nil {
			return err
		}

	case opUniqConflict:
		// 唯一键竞争：多个事务同时插同一个 uid，必然有失败。刻意制造，
		// 检验「唯一键冲突不被当成临时故障无限重试」「并发抢同一唯一键不死锁」。
		// 冲突要单独计数、不算失败，否则失败数稳定在权重占比左右，真实问题被噪声淹没。
		uid := fmt.Sprintf("conflict-%d", rnd.Intn(200)+1)
		_, err = tx.ExecContext(ctx,
			"INSERT INTO t_user (id,uid,name,status,balance,created_at,updated_at)"+
				" VALUES (?,?,?,?,?,NOW(),NOW())",
			int64(c.users)+int64(rnd.Intn(1000000))+1000000, uid, "conflict", 0, 0.0)
		if err != nil {
			if isDup(err) {
				// 预期内的冲突：回滚，当成正常结束
				tx.Rollback()
				st.addExpected()
				return nil
			}
			return err
		}
	}

	return tx.Commit()
}

// isDup 判断是否为唯一键冲突（1062）。
// 错误码与「消息含 Duplicate entry」两条并行判断：ExecContext 的错误可能被
// context 包装过，Unwrap 链不一定走到 *mysql.MySQLError，只认错误码会漏判。
func isDup(err error) bool {
	if err == nil {
		return false
	}
	var me *mysql.MySQLError
	if errors.As(err, &me) {
		return me.Number == 1062
	}
	return strings.Contains(err.Error(), "Duplicate entry")
}

// classifyErr 把错误归类，便于看失败集中在哪。
func classifyErr(err error) string {
	msg := err.Error()
	var me *mysql.MySQLError
	if errors.As(err, &me) {
		switch me.Number {
		case 1213:
			return "1213 死锁"
		case 1205:
			return "1205 锁等待超时"
		case 1452:
			return "1452 外键缺父行"
		case 1451:
			return "1451 外键被子行引用"
		case 1062:
			return "1062 唯一键冲突"
		case 1048:
			return "1048 列不能为NULL"
		case 1264:
			return "1264 数值越界"
		case 1406:
			return "1406 数据超长"
		default:
			return fmt.Sprintf("%d %s", me.Number, trunc(msg, 50))
		}
	}
	if strings.Contains(msg, "context deadline") || strings.Contains(msg, "timeout") {
		return "超时"
	}
	return trunc(msg, 60)
}

func trunc(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n]) + "..."
}
