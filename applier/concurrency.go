package applier

// 并发落库与顺序屏障。
//
// 数据批之间没有顺序要求（按行冲突分组，组间无交集），组间并行；DDL 批必须
// 独占——等前面所有数据批落完才执行，执行期间不许新批插入。否则「数据按旧
// 结构写了一半、DDL 已落库」，之后人工补执行 DDL，那一半数据永远对不上结构。

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// TxnItem 合并批次里的一个 binlog 事务。
type TxnItem struct {
	BatchID    string
	Ops        []Op
	CommitFile string
	CommitPos  int64
	Parts      int
}

// ConflictKey 事务碰到的一行：库.表.主键值。
type ConflictKey struct {
	DB    string
	Table string
	Key   string
}

// TxnConflictKeys 算一个事务会碰到的行集合，用于判断两个事务能否并发。
//
// 真正的冲突只有「两个事务改同一行」（InnoDB 行锁会让后者等锁直至回滚），
// 所以判定粒度是「库.表.主键值」而不是「表」：同表不同行可以并发，同一行
// 必须串行。
//
// 返回 (keys, wildcard)：wildcard 为真表示无法确定具体行（无主键、DDL、
// 元数据失败、外键列取不到值），这种事务与任何事务都可能冲突，必须独占执行。
func (s *Applier) TxnConflictKeys(ctx context.Context, ops []Op) (map[ConflictKey]bool, bool, error) {
	keys := map[ConflictKey]bool{}
	for _, op := range ops {
		if strOf(op["op"]) == OpDDL {
			return keys, true, nil
		}
		db := strOf(op["schema"])
		table := strOf(op["table"])
		if db == "" || table == "" {
			return keys, true, nil
		}
		m, err := s.LoadMeta(ctx, db, table)
		if err != nil || m == nil || !m.HasPK() {
			// 拿不到主键定义必须返回 wildcard 而不是 continue：空 keys 会让
			// 这个事务与谁都不冲突、被当可并发，而它实际可能改任何一行——
			// 最危险的一类漏判。宁可少并发，不能让冲突漏过去。
			return keys, true, nil
		}
		// 删除与更新都靠前镜像定位（主键可能被改），与 plan_op 的规则一致，
		// 否则这里判定的行集和实际加锁的行集对不上。
		src := asMap(op["before"])
		if src == nil {
			src = asMap(op["row"])
		}
		if src == nil {
			return keys, true, nil
		}
		parts := make([]string, 0, len(m.PK))
		missing := false
		for _, c := range m.PK {
			v, ok := src[c]
			if !ok || v == nil {
				missing = true
				break
			}
			parts = append(parts, fmt.Sprintf("%v", v))
		}
		if missing {
			// 主键列缺失：可能更新后新增了列，退回用后镜像再试一次
			src = asMap(op["row"])
			parts = parts[:0]
			for _, c := range m.PK {
				v, ok := src[c]
				if !ok || v == nil {
					return keys, true, nil
				}
				parts = append(parts, fmt.Sprintf("%v", v))
			}
		}
		keys[ConflictKey{DB: db, Table: table, Key: strings.Join(parts, "\x00")}] = true

		// 子表外键列变更会让 InnoDB 对父行加 S 锁做存在性检查，父行也算进
		// 冲突键：否则「A 改父行、B 改同父的子行」被判可并发，实际两事务
		// 在父行上互相等待，同父的父子事务必须进同一组串行。
		for _, fk := range m.ForeignKeys {
			refVal, ok := fkValue(src, fk)
			if !ok {
				// 外键列取不到值（整行为空或是 DELETE 的完整前镜像缺失），
				// 无法定位父行。此时退回独占，宁可串行也不冒漏判的险。
				return keys, true, nil
			}
			keys[ConflictKey{
				DB:    db,
				Table: fk.RefTable,
				Key:   refVal,
			}] = true
		}
	}
	return keys, false, nil
}

// fkValue 从行镜像里取出外键对应的父行主键值。
//
// 返回串必须与父表自身算出的 ConflictKey.Key 完全一致（按列顺序、\x00 连接），
// 否则两边拼不到一起、隔离形同虚设。
func fkValue(row map[string]any, fk ForeignKey) (string, bool) {
	parts := make([]string, 0, len(fk.Columns))
	for _, col := range fk.Columns {
		v, ok := row[col]
		if !ok || v == nil {
			return "", false
		}
		parts = append(parts, fmt.Sprintf("%v", v))
	}
	return strings.Join(parts, "\x00"), true
}

// Group 一个可并发执行的组。组内串行、组间并行。
type Group struct {
	Keys     map[ConflictKey]bool
	Wildcard bool
	Items    []*TxnItem

	// StrictOrder 调用方契约：Items 已由 GroupForConcurrency 按 binlog 位点
	// 排好序；执行方必须串行跑完本组，且不与任何组并行。
	StrictOrder bool
}

// sortItemsByPos 按 binlog 位点给事务排序（文件正序，同文件内位点正序）。
// 分组会把同组事务聚到一起、打乱跨组先后关系，而 wildcard 可能与任何行
// 冲突，顺序错即数据错——退化串行前必须先恢复原始顺序。
func sortItemsByPos(items []*TxnItem) {
	sort.SliceStable(items, func(i, j int) bool {
		if items[i].CommitFile != items[j].CommitFile {
			return items[i].CommitFile < items[j].CommitFile
		}
		return items[i].CommitPos < items[j].CommitPos
	})
}

// GroupForConcurrency 把一批事务分成若干可并发执行的组。
//
// 规则：行集有交集（或任一为 wildcard）的事务必须同组——标准的并查集式
// 合并。批内只要存在行集不可判定的 wildcard 事务（无主键表、元数据查询
// 失败、外键列取不到值、DDL），整批就退化成单个 StrictOrder 组按位点串行：
// wildcard 的定义就是「可能改任何一行」，早先「wild 组先跑完、普通组再并行」
// 的假设是错的——两组并发提交时谁最后写谁赢，与 binlog 顺序无关（实测事故：
// 同行两次 UPDATE 落同一合并批，整行镜像把新值覆盖回旧值，全程无报错）。
func (s *Applier) GroupForConcurrency(ctx context.Context, txns []*TxnItem) ([]*Group, error) {
	var groups []*Group
	hasWild := false
	for _, item := range txns {
		keys, wild, err := s.TxnConflictKeys(ctx, item.Ops)
		if err != nil {
			return nil, err
		}

		if wild {
			// 行集不可判定：不能与任何事务并行。只做标记，整批串行化在
			// 函数末尾统一做。
			hasWild = true
			groups = append(groups, &Group{Wildcard: true, Keys: keys, Items: []*TxnItem{item}})
			continue
		}

		var target *Group
		for _, g := range groups {
			if g.Wildcard {
				continue
			}
			if intersects(g.Keys, keys) {
				target = g
				break
			}
		}
		if target == nil {
			groups = append(groups, &Group{Keys: keys, Items: []*TxnItem{item}})
		} else {
			target.Items = append(target.Items, item)
			for k := range keys {
				target.Keys[k] = true
			}
		}
	}

	// 批内有 wildcard：整批退化成一个串行组，按位点顺序。
	if hasWild && len(txns) > 1 {
		all := &Group{StrictOrder: true}
		for _, g := range groups {
			all.Items = append(all.Items, g.Items...)
		}
		sortItemsByPos(all.Items)
		return []*Group{all}, nil
	}
	return groups, nil
}

func intersects(a, b map[ConflictKey]bool) bool {
	// 遍历较小的那个
	if len(b) < len(a) {
		a, b = b, a
	}
	for k := range a {
		if b[k] {
			return true
		}
	}
	return false
}

// ---------------------------------------------------------------------------
// 顺序屏障
// ---------------------------------------------------------------------------

// OrderGate 双向顺序屏障。
//
// 实现是「计数 + 条件变量」的简易读写屏障：
//   - 普通批次进入时计数加一
//   - DDL 批次到达时等计数归零，并置 DDL 活跃，阻塞后续批次进入
type OrderGate struct {
	mu       sync.Mutex
	cond     *sync.Cond
	inflight int // 在途数据批数
	ddl      int // 正在执行的 DDL 批数
}

// NewOrderGate 创建屏障。
func NewOrderGate() *OrderGate {
	g := &OrderGate{}
	g.cond = sync.NewCond(&g.mu)
	return g
}

// EnterData 数据批进入。DDL 执行期间要等。
func (g *OrderGate) EnterData() {
	g.mu.Lock()
	for g.ddl > 0 {
		g.cond.Wait()
	}
	g.inflight++
	g.mu.Unlock()
}

// ExitData 数据批退出。
func (g *OrderGate) ExitData() {
	g.mu.Lock()
	g.inflight--
	if g.inflight <= 0 {
		g.inflight = 0
		g.cond.Broadcast()
	}
	g.mu.Unlock()
}

// EnterDDL DDL 批进入：独占执行，且等前面所有数据批落完。
//
// 超时兜底：真出问题也不能把 DDL 永久卡死，宁可带着风险执行、留下日志，
// 让人能看见。
func (g *OrderGate) EnterDDL(timeout time.Duration) {
	g.mu.Lock()
	g.ddl++
	deadline := time.Now().Add(timeout)
	for g.inflight > 0 {
		remain := time.Until(deadline)
		if remain <= 0 {
			Log("WARN DDL 等待在途数据批次超时（仍有 %d 批未完成），"+
				"继续执行 DDL；若这些批次涉及同一张表，结构可能不一致", g.inflight)
			break
		}
		// sync.Cond 不支持超时，用一次性 timer 唤醒后重新判断
		timer := time.AfterFunc(remain, func() {
			g.mu.Lock()
			g.cond.Broadcast()
			g.mu.Unlock()
		})
		g.cond.Wait()
		timer.Stop()
	}
	g.mu.Unlock()
}

// ExitDDL DDL 批退出。
func (g *OrderGate) ExitDDL() {
	g.mu.Lock()
	g.ddl--
	if g.ddl <= 0 {
		g.ddl = 0
		g.cond.Broadcast()
	}
	g.mu.Unlock()
}

// HasDDL 这一批里有没有 DDL。
func HasDDL(ops []Op) bool {
	for _, o := range ops {
		if strOf(o["op"]) == OpDDL {
			return true
		}
	}
	return false
}

// ---------------------------------------------------------------------------
// 位点异步更新
// ---------------------------------------------------------------------------

// ProgressUpdate 一次位点更新请求。
type ProgressUpdate struct {
	TaskID string
	File   string
	Pos    int64
	Rows   int
}

// ProgressQueue 位点更新队列：从应答路径摘出去，由后台单线程串行落库。
// 位点晚落几百毫秒只影响崩溃后的重放范围（最多多放一个批，批次幂等），
// 不影响数据正确性。
type ProgressQueue struct {
	ch   chan ProgressUpdate
	done chan struct{}
	wg   sync.WaitGroup

	// sendMu 只保护「发送与 close 的竞争」：Submit 拿读锁（可并行）、
	// Close 拿写锁，两者互斥，不存在「检查通过、发送时 ch 已关」的窗口。
	// 不能用 select 同时监听 ch 与 done——两 case 同时就绪时随机选中发送
	// 会 panic（send on closed channel），停机时 HTTP 请求还在跑，必然触发。
	sendMu sync.RWMutex

	// closedFlag 用原子读，Submit 的第一个判断走它，避免每次都抢锁。
	closedFlag atomic.Bool

	// startMu 保护 wg 的 Add/Wait 配对：Start 可能在另一个 goroutine 里执行
	// （server.go 就是 `go func(){ q.Start(...) }()`），Close 可能在 Add 之前
	// Wait 返回，已投递未消费的位点全部丢失（go test -race 曾稳定报 DATA
	// RACE）。Add 与 Wait 在这把锁下串行，先 Add 的必然计入 Wait。
	startMu sync.Mutex

	// startOnce 保证 Start 只真正启动一次（重复调用直接返回）。
	// 防的是「同一条位点被两个消费线程各写一次」。
	startOnce sync.Once
	started   bool
}

// NewProgressQueue 创建队列。cap 是缓冲深度。
func NewProgressQueue(cap int) *ProgressQueue {
	return &ProgressQueue{
		ch:   make(chan ProgressUpdate, cap),
		done: make(chan struct{}),
	}
}

// Submit 投递一次更新，永不阻塞调用方：队列满直接丢弃并计数
// （cdc_sink_progress_dropped_total）。位点语义允许丢弃——只前进不后退，
// 丢一次下次带更新位置再来，代价只是崩溃后多重放一批（批次幂等挡住）。
// 阻塞的代价曾是整条链路停摆：队列满的根因是消费线程拿不到连接，于是
// 落库组等连接池、消费线程等连接、Submit 等队列，三者互等，HTTP 请求
// 永不返回而 /v1/health 看起来正常。
func (q *ProgressQueue) Submit(u ProgressUpdate) bool {
	if q.closedFlag.Load() {
		return false
	}
	// 与 Close 竞争的那一小段仍要保护：Close 关掉 ch 的同时置位 closedFlag。
	q.sendMu.RLock()
	defer q.sendMu.RUnlock()
	if q.closedFlag.Load() {
		return false
	}
	select {
	case q.ch <- u:
		return true
	default:
		// 队列满：丢弃，不阻塞调用方
		return false
	}
}

// Start 后台消费，fn 是实际落库函数；只能真正启动一次（startOnce 保证，
// 重复调用直接返回，避免两个消费线程把同一位点写两次）。
//
// wg.Add 必须与 Close 的 Wait 串行（见 startMu）：Add 写在 `go Run()` 内部
// 时存在「Close 先 Wait 返回、已投递位点全丢」的窗口，测试里投 3 条 Close
// 消费 0 条曾稳定复现。已关闭时也要照常消费缓冲剩余条目——排空丢弃等于
// 丢位点。
func (q *ProgressQueue) Start(fn func(ProgressUpdate) error) {
	q.startOnce.Do(func() {
		q.startMu.Lock()
		q.started = true
		q.wg.Add(1)
		q.startMu.Unlock()

		defer q.wg.Done()
		// channel 已关闭时 range 会取完缓冲剩余条目再结束，不丢。
		for u := range q.ch {
			if err := fn(u); err != nil {
				LogErr("位点异步更新失败（%s:%d）：%v", u.File, u.Pos, err)
			}
		}
	})
}

// Close 停机排空，最多等 5 秒。拿写锁等所有在途 Submit 退出再关 channel，
// 与 Submit 的读锁互斥；若某条 Submit 卡在满队列上，消费线程仍在跑、
// 最终会腾出空间，不会永久阻塞。
func (q *ProgressQueue) Close() {
	q.sendMu.Lock()
	if q.closedFlag.Load() {
		q.sendMu.Unlock()
		return
	}
	q.closedFlag.Store(true)
	close(q.ch)
	close(q.done)
	q.sendMu.Unlock()

	q.waitDrained()
}

// waitDrained 等消费线程排空缓冲，最多 5 秒。
//
// 不能直接 wg.Wait()：Start 的 goroutine 可能还没被调度，Wait 立即返回
// 等于丢位点。也不能无限等 started——「构造了队列但没 Start」是合法用法。
// 折中：给 20ms 宽限等 Add 完成（正常情况微秒级就绪），再 Wait。
func (q *ProgressQueue) waitDrained() {
	// 宽限窗口：等 Start 完成 Add；「根本不 Start」时也不会明显拖慢停机。
	graceDeadline := time.Now().Add(20 * time.Millisecond)
	for time.Now().Before(graceDeadline) {
		q.startMu.Lock()
		started := q.started
		q.startMu.Unlock()
		if started {
			break
		}
		time.Sleep(200 * time.Microsecond)
	}

	waitCh := make(chan struct{})
	go func() { q.wg.Wait(); close(waitCh) }()
	select {
	case <-waitCh:
	case <-time.After(5 * time.Second):
		LogErr("位点队列排空超时，仍有更新未落库")
	}
}

// SortKeys 把冲突键排序后用于日志输出，保证可读且可复现。
func SortKeys(keys map[ConflictKey]bool) []string {
	out := make([]string, 0, len(keys))
	for k := range keys {
		out = append(out, k.DB+"."+k.Table+"#"+k.Key)
	}
	sort.Strings(out)
	return out
}
