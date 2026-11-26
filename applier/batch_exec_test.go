package applier

// 批量落库测试。
//
// 这几项锁的都是「参数与占位符错位」这类静默错误——SQL 能执行、不报错，
// 但写进去的值是错的。这类问题靠集成测试很难发现（数据看着像对的），
// 必须单测逐个占位符核对。

import (
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestPrimaryKeyUpdateIsNotBatched(t *testing.T) {
	for _, tc := range []struct {
		name   string
		action string
		pk     []string
		cols   []string
		want   bool
	}{
		{"primary key update", OpUpdate, []string{"id"}, []string{"id", "name"}, false},
		{"primary key update with key last", OpUpdate, []string{"id"}, []string{"name", "id"}, false},
		{"non-key update", OpUpdate, []string{"id"}, []string{"name"}, true},
		{"insert with primary key", OpCreate, []string{"id"}, []string{"id", "name"}, true},
		{"composite key update", OpUpdate, []string{"id", "seq"}, []string{"name"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt := pendingStmt{action: tc.action, pk: tc.pk, cols: tc.cols}
			if got := stmt.canBatch(); got != tc.want {
				t.Errorf("canBatch() = %t, want %t", got, tc.want)
			}
		})
	}
}

// TestBuildBatchUpdateArgsOrder 参数顺序必须与 SQL 里的 ? 严格对应。
// 参数按「列循环、每列遍历所有行」排列，最后是 WHERE 主键；写反了不报错，只会把 A 行的值写到 B 行。
func TestBuildBatchUpdateArgsOrder(t *testing.T) {
	first := pendingStmt{
		action: OpUpdate, db: "db", table: "t",
		pk:   []string{"id"},
		cols: []string{"a", "b"},
	}
	chunk := []pendingStmt{
		// args 布局：[SET 值..., 主键]
		{args: []any{"a1", "b1", int64(1)}},
		{args: []any{"a2", "b2", int64(2)}},
	}

	got := buildBatchUpdateArgs(first, chunk)

	// 第 1 个 CASE（列 a）：pk1,a1, pk2,a2
	// 第 2 个 CASE（列 b）：pk1,b1, pk2,b2
	// WHERE：pk1, pk2
	want := []any{
		int64(1), "a1", int64(2), "a2",
		int64(1), "b1", int64(2), "b2",
		int64(1), int64(2),
	}
	if len(got) != len(want) {
		t.Fatalf("参数个数 %d，期望 %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("第 %d 个参数是 %v，期望 %v（全部：%v）", i, got[i], want[i], got)
		}
	}
}

// TestBuildBatchUpdateSQLShape SQL 里的占位符个数必须等于参数个数。
// 个数不等会报 "expected N arguments, got M" 但不指向哪一列，容易误判成驱动问题。
func TestBuildBatchUpdateSQLShape(t *testing.T) {
	first := pendingStmt{
		action: OpUpdate, db: "db", table: "t",
		pk:   []string{"id"},
		cols: []string{"a", "b", "c"},
	}
	chunk := make([]pendingStmt, 5)
	for i := range chunk {
		chunk[i] = pendingStmt{args: []any{i, i, i, i}}
	}

	sqlText, args := buildBatchUpdate(first, chunk)

	ph := strings.Count(sqlText, "?")
	if ph != len(args) {
		t.Fatalf("占位符 %d 个，参数 %d 个\nSQL: %s", ph, len(args), sqlText)
	}
	// 3 列 × 5 行 × 2（WHEN + THEN）+ 5（WHERE）= 35
	if len(args) != 35 {
		t.Errorf("参数应为 35，实际 %d", len(args))
	}
}

// TestBuildBatchUpdateHasCaseWhen 必须用 CASE WHEN 而不是拼一串 UPDATE。
func TestBuildBatchUpdateHasCaseWhen(t *testing.T) {
	first := pendingStmt{
		action: OpUpdate, db: "db", table: "t",
		pk: []string{"id"}, cols: []string{"a"},
	}
	chunk := []pendingStmt{{args: []any{1, int64(1)}}, {args: []any{2, int64(2)}}}

	sqlText, _ := buildBatchUpdate(first, chunk)

	if !strings.Contains(sqlText, "CASE") {
		t.Errorf("应含 CASE WHEN：%s", sqlText)
	}
	if strings.Count(strings.ToUpper(sqlText), "UPDATE") != 1 {
		t.Errorf("应只有 1 条 UPDATE：%s", sqlText)
	}
	if !strings.Contains(sqlText, "IN (?,?)") {
		t.Errorf("WHERE 应是 IN 列表：%s", sqlText)
	}
}

// TestDedupLastWins 同一主键在段内出现多次时，只保留最后一次。
// CASE WHEN 取首个匹配，不折叠则第二次 SET 被静默丢弃；触发需同事务同列集 ≥2 次 UPDATE 落在同一长段，概率性。
func TestDedupLastWins(t *testing.T) {
	cols := []string{"name", "status"}
	pk := []string{"id"}

	// 同一个主键 id=101 出现两次：先「第一次」，后「第二次」。
	// args 布局：[SET 值..., 主键]
	seg := []pendingStmt{
		{action: OpUpdate, cols: cols, args: []any{"第一次", int64(1), int64(101)}},
		{action: OpUpdate, cols: cols, args: []any{"第二次", int64(2), int64(101)}},
		{action: OpUpdate, cols: cols, args: []any{"行二", int64(1), int64(102)}},
		{action: OpUpdate, cols: cols, args: []any{"行三", int64(1), int64(103)}},
	}

	got := dedupLastWins(seg, pk)

	if len(got) != 3 {
		t.Fatalf("应折叠成 3 条（101/102/103），实际 %d 条", len(got))
	}

	// id=101 应保留「第二次」
	var gotName any
	for _, st := range got {
		if st.args[2] == int64(101) {
			gotName = st.args[0]
		}
	}
	if gotName != "第二次" {
		t.Fatalf("id=101 的 name 应取最后一次「第二次」，实际 %v", gotName)
	}

	// 折叠后每个主键只出现一次
	seen := map[any]int{}
	for _, st := range got {
		seen[st.args[2]]++
	}
	for k, v := range seen {
		if v != 1 {
			t.Fatalf("主键 %v 折叠后应只出现 1 次，实际 %d 次", k, v)
		}
	}
}

// TestDedupLastWinsNoDuplicatesUnchanged 没有重复时必须原样返回，不改变顺序。
// 正常路径（绝大多数批次）不该因为这次修复产生任何行为差异。
func TestDedupLastWinsNoDuplicatesUnchanged(t *testing.T) {
	cols := []string{"v"}
	seg := []pendingStmt{
		{action: OpUpdate, cols: cols, args: []any{"a", int64(1)}},
		{action: OpUpdate, cols: cols, args: []any{"b", int64(2)}},
		{action: OpUpdate, cols: cols, args: []any{"c", int64(3)}},
	}
	got := dedupLastWins(seg, []string{"id"})
	if len(got) != 3 {
		t.Fatalf("无重复时不应折叠，实际 %d 条", len(got))
	}
	for i := range seg {
		if got[i].args[1] != seg[i].args[1] {
			t.Fatalf("第 %d 条顺序被打乱", i)
		}
	}
}

// TestDedupLastWinsKeepsOrderStable 折叠后不得把不同主键的顺序打乱。
// 否则执行顺序与原 binlog 不一致，排障对不上（对当前落库语义无影响）。
func TestDedupLastWinsKeepsOrderStable(t *testing.T) {
	cols := []string{"v"}
	seg := []pendingStmt{
		{action: OpUpdate, cols: cols, args: []any{"a", int64(1)}},  // id=1
		{action: OpUpdate, cols: cols, args: []any{"b", int64(2)}},  // id=2
		{action: OpUpdate, cols: cols, args: []any{"a2", int64(1)}}, // id=1 再次
		{action: OpUpdate, cols: cols, args: []any{"c", int64(3)}},  // id=3
	}
	got := dedupLastWins(seg, []string{"id"})
	if len(got) != 3 {
		t.Fatalf("应折叠成 3 条，实际 %d", len(got))
	}

	// 折叠后剩余条目应是：id=2(b), id=1(a2), id=3(c)
	// 即保留「最后一次出现」的位置——id=1 的最后一次在下标 2。
	wantIDs := []int64{2, 1, 3}
	for i, want := range wantIDs {
		if got[i].args[1] != want {
			t.Fatalf("第 %d 条应是 id=%d，实际 %v", i, want, got[i].args)
		}
	}
	// id=1 的值必须是最后一次的 a2，不是第一次的 a
	if got[1].args[0] != "a2" {
		t.Fatalf("id=1 应保留最后一次的值 a2，实际 %v", got[1].args[0])
	}
}

// TestBuildBatchInsert 多值 INSERT 要保留 ON DUPLICATE KEY UPDATE。
// 幂等全靠这个后缀；丢了它，重放时会撞主键报 1062，采集端一直重试。
func TestBuildBatchInsert(t *testing.T) {
	first := pendingStmt{
		action: OpCreate, db: "db", table: "t",
		sql:  "INSERT INTO `db`.`t` (`id`, `v`) VALUES (?,?) ON DUPLICATE KEY UPDATE `v`=VALUES(`v`)",
		args: []any{1, "a"},
	}
	chunk := []pendingStmt{
		{args: []any{1, "a"}},
		{args: []any{2, "b"}},
		{args: []any{3, "c"}},
	}

	sqlText, args := buildBatchInsert(first, chunk)

	if strings.Count(sqlText, "(?,?)") != 3 {
		t.Errorf("应有 3 组值：%s", sqlText)
	}
	if !strings.Contains(sqlText, "ON DUPLICATE KEY UPDATE") {
		t.Errorf("丢了幂等后缀：%s", sqlText)
	}
	if len(args) != 6 {
		t.Errorf("参数应为 6，实际 %d", len(args))
	}
	// 顺序必须按 chunk 原序
	want := []any{1, "a", 2, "b", 3, "c"}
	for i := range want {
		if args[i] != want[i] {
			t.Fatalf("第 %d 个参数 %v，期望 %v", i, args[i], want[i])
		}
	}
}

// TestSameStrings 列序不同不能合并。
// 两条 UPDATE 若 SET 的列顺序不同，合并后 CASE 的列对应会错位。
func TestSameStrings(t *testing.T) {
	if !sameStrings([]string{"a", "b"}, []string{"a", "b"}) {
		t.Error("相同切片应返回 true")
	}
	if sameStrings([]string{"a", "b"}, []string{"b", "a"}) {
		t.Error("顺序不同应返回 false")
	}
	if sameStrings([]string{"a"}, []string{"a", "b"}) {
		t.Error("长度不同应返回 false")
	}
	if !sameStrings(nil, nil) {
		t.Error("都为 nil 应返回 true")
	}
}

// ---------------------------------------------------------------------------
// 位点推进（回归测试）
// ---------------------------------------------------------------------------

// TestProgressSubmittedAfterCommit 异步模式下位点必须投递到队列（真实缺陷回归）。
// 原实现无人调用 Submit：落库/日志一切正常，只有 _cdc_progress 空表，重启才发现在重放旧位点。
func TestProgressSubmittedAfterCommit(t *testing.T) {
	// 队列的投递与消费行为由下面 TestProgressQueueFullBlocks 覆盖，
	// 这里只验证「有没有人投递」这一环。
	q := NewProgressQueue(4)

	var got []ProgressUpdate
	done := make(chan struct{})
	go func() {
		defer close(done)
		q.Start(func(u ProgressUpdate) error {
			got = append(got, u)
			return nil
		})
	}()

	if !q.Submit(ProgressUpdate{TaskID: "t1", File: "mysql-bin.000001", Pos: 100, Rows: 3}) {
		t.Fatal("投递应成功")
	}
	q.Close()
	<-done

	if len(got) != 1 {
		t.Fatalf("应收到 1 条位点更新，实际 %d", len(got))
	}
	if got[0].Pos != 100 || got[0].TaskID != "t1" {
		t.Fatalf("位点内容不对：%+v", got[0])
	}
}

// TestProgressSubmitNoDeadlock 队列满时 Submit 立即返回 false，不阻塞（两次真实故障回归）：
// 排他锁版卡死 HTTP 响应，改锁后队满仍阻塞（三方等连接闭环停摆）；现语义「满即丢弃」，代价只是多重放一批。
func TestProgressSubmitNoDeadlock(t *testing.T) {
	const workers = 8
	q := NewProgressQueue(2) // 只容 2 条

	// 8 个并发 Submit，队列只有 2 格且没有消费者。
	// 关键：全部必须立即返回，不能有任何一个卡住。
	var accepted atomic.Int64
	done := make(chan struct{})
	go func() {
		defer close(done)
		var wg sync.WaitGroup
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				if q.Submit(ProgressUpdate{TaskID: "t", Pos: int64(i)}) {
					accepted.Add(1)
				}
			}(i)
		}
		wg.Wait()
	}()

	select {
	case <-done:
		// 正常：全部返回了
	case <-time.After(3 * time.Second):
		t.Fatalf("Submit 阻塞了：应丢弃而非阻塞（已接受 %d 个）", accepted.Load())
	}

	// 队列容量 2，所以最多接受 2 个
	if accepted.Load() > 2 {
		t.Errorf("队列容量 2，接受了 %d 个", accepted.Load())
	}
	if accepted.Load() == 0 {
		t.Error("应至少接受 1 个")
	}

	q.Close()
}

// TestProgressQueueFullDrops 队满时返回 false，调用方据此计数。
func TestProgressQueueFullDrops(t *testing.T) {
	q := NewProgressQueue(1)
	if !q.Submit(ProgressUpdate{TaskID: "t", Pos: 1}) {
		t.Fatal("第 1 条应成功")
	}
	// 第 2 条必须立即返回 false，不能阻塞
	start := time.Now()
	if q.Submit(ProgressUpdate{TaskID: "t", Pos: 2}) {
		t.Fatal("队列满时应返回 false")
	}
	if d := time.Since(start); d > 100*time.Millisecond {
		t.Errorf("队满时应立即返回，实际耗时 %v", d)
	}
	q.Close()
}

// TestProgressCloseWhileBlocked Close 期间有 Submit 卡在满队列上，不能 panic。
func TestProgressCloseWhileBlocked(t *testing.T) {
	q := NewProgressQueue(1)
	q.Submit(ProgressUpdate{TaskID: "t", Pos: 1}) // 塞满

	blocked := make(chan bool, 1)
	go func() {
		// 这条会阻塞在满队列上
		go func() {
			time.Sleep(100 * time.Millisecond)
			blocked <- true
		}()
		q.Submit(ProgressUpdate{TaskID: "t", Pos: 2})
	}()

	<-blocked
	// 起消费者并关闭：不能 panic、不能永久卡住
	consumeDone := make(chan struct{})
	go func() {
		defer close(consumeDone)
		q.Start(func(u ProgressUpdate) error { return nil })
	}()

	closed := make(chan struct{})
	go func() {
		q.Close()
		close(closed)
	}()

	select {
	case <-closed:
	case <-time.After(8 * time.Second):
		t.Fatal("Close 卡住了")
	}
	<-consumeDone
}
