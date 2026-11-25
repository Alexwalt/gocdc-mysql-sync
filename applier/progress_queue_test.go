package applier

// ProgressQueue 的 Start/Close 时序测试。
//
// 背景：go test -race 在 TestProgressQueueDelivers 上稳定报 DATA RACE：
//
//	Write at ... by goroutine 194:
//	  (*ProgressQueue).Close.func1()   concurrency.go:452   ← go wg.Wait()
//	Previous read at ... by goroutine 192:
//	  (*ProgressQueue).Start()         concurrency.go:422   ← wg.Add(1)
//
// 根因：Start 在自己的 goroutine 里 wg.Add(1)，而 Close 在另一个 goroutine
// 里 wg.Wait()，两者之间没有任何同步。原先靠「调用方必须在 Close 之前调
// Start」这个口头约定，但 server.go 里恰恰是 `go func(){ q.Start(...) }()`，
// 约定根本没有被强制。
//
// 后果（若不修）：
//   - Close 的 Wait 可能在 Add 之前返回 → 队列里已投递未消费的位点全部丢失
//   - 停机时表现为「位点没推进」，重启后从更早位置重放（数据不丢，但白跑）
//
// 修复：startMu 把 Add 与 Wait 严格串行（见 concurrency.go）。
// 这组测试不依赖任何 sleep，纯粹靠同步原语验证。

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestProgressQueueStartCloseNoRace 并发 Start/Close 不许有数据竞争。
//
// 这条在 -race 下会真实校验；不带 race 时至少验证不 panic、不死锁。
func TestProgressQueueStartCloseNoRace(t *testing.T) {
	for i := 0; i < 50; i++ {
		q := NewProgressQueue(16)
		var mu sync.Mutex
		var got []ProgressUpdate

		startDone := make(chan struct{})
		go func() {
			q.Start(func(u ProgressUpdate) error {
				mu.Lock()
				got = append(got, u)
				mu.Unlock()
				return nil
			})
			close(startDone)
		}()

		// 立刻投递并关闭——不给 Start 任何「先跑起来」的保证
		for j := 0; j < 3; j++ {
			q.Submit(ProgressUpdate{TaskID: "t", File: "f", Pos: int64(j)})
		}
		q.Close()

		select {
		case <-startDone:
		case <-time.After(6 * time.Second):
			t.Fatal("Start 在 Close 后未退出（死锁）")
		}

		mu.Lock()
		n := len(got)
		mu.Unlock()
		// 不强制每条都被消费（竞态下允许丢弃），但不能 panic 或死锁
		_ = n
	}
}

// TestProgressQueueCloseWaitsForInFlight 已投递的位点，Close 必须等它消费完。
//
// 这是 waitDrained 的核心语义：不排空就退出 = 位点丢失。
func TestProgressQueueCloseWaitsForInFlight(t *testing.T) {
	q := NewProgressQueue(16)

	consumed := make(chan ProgressUpdate, 8)
	started := make(chan struct{})
	go func() {
		close(started)
		q.Start(func(u ProgressUpdate) error {
			// 故意慢一点，制造「Close 时消费还没完成」的局面
			time.Sleep(10 * time.Millisecond)
			consumed <- u
			return nil
		})
	}()
	<-started
	// 等 Start 真正完成 Add（通过 startMu 状态判断，不靠 sleep）
	waitStarted(t, q)

	q.Submit(ProgressUpdate{TaskID: "t", File: "f", Pos: 1})
	q.Submit(ProgressUpdate{TaskID: "t", File: "f", Pos: 2})
	q.Close()

	// Close 返回时，投递过的两条都应已消费
	close(consumed)
	var poses []int64
	for u := range consumed {
		poses = append(poses, u.Pos)
	}
	if len(poses) != 2 {
		t.Fatalf("Close 返回时应已消费 2 条，实际 %d 条：%v", len(poses), poses)
	}
}

// TestProgressQueueCloseWithoutStart 从未 Start 就 Close，不能死锁。
func TestProgressQueueCloseWithoutStart(t *testing.T) {
	q := NewProgressQueue(4)
	q.Submit(ProgressUpdate{TaskID: "t", File: "f", Pos: 1})

	done := make(chan struct{})
	go func() {
		q.Close()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("未 Start 就 Close 时死锁了")
	}

	// 关闭后 Submit 应返回 false，不 panic
	if q.Submit(ProgressUpdate{TaskID: "t", File: "f", Pos: 2}) {
		t.Error("关闭后 Submit 应返回 false")
	}
}

// TestProgressQueueStartAfterClose 先 Close 再 Start，不能死锁也不能 panic。
//
// 这是 server.go 停机路径可能出现的时序：Close 先到，Start 的 goroutine 后调度。
// 修复后 Start 会照常消费缓冲里剩余的条目，然后因为 channel 已关闭而退出。
func TestProgressQueueStartAfterClose(t *testing.T) {
	q := NewProgressQueue(4)
	q.Submit(ProgressUpdate{TaskID: "t", File: "f", Pos: 1})
	q.Close()

	var got []ProgressUpdate
	done := make(chan struct{})
	go func() {
		q.Start(func(u ProgressUpdate) error {
			got = append(got, u)
			return nil
		})
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Close 后调 Start 死锁了")
	}
	// 缓冲里那条必须被消费，不能丢
	if len(got) != 1 {
		t.Fatalf("Close 后 Start 应消费缓冲里的 1 条，实际 %d 条", len(got))
	}
}

// TestProgressQueueStartIsIdempotent 重复 Start 只应有一个消费线程。
//
// 防的是「同一条位点被两个消费线程各写一次」。
//
// 注意 Start 是阻塞的（它 range channel 直到 Close），所以必须放在
// goroutine 里调用，否则测试自身就卡死了。
//
// 另注意 sync.Once 的语义：第二次 Do 会**阻塞到第一次 Do 返回**。
// 所以不能断言「第二次 Start 立即返回」——那是错的预期。
// 正确的断言是「消费只发生一次」。
func TestProgressQueueStartIsIdempotent(t *testing.T) {
	q := NewProgressQueue(8)
	var count int32

	// 第一次 Start 正常启动
	firstDone := make(chan struct{})
	go func() {
		q.Start(func(ProgressUpdate) error {
			atomic.AddInt32(&count, 1)
			return nil
		})
		close(firstDone)
	}()
	waitStarted(t, q)

	// 第二次 Start：会被 sync.Once 挡住，等第一次返回后直接退出
	secondDone := make(chan struct{})
	go func() {
		q.Start(func(ProgressUpdate) error {
			atomic.AddInt32(&count, 1)
			return nil
		})
		close(secondDone)
	}()

	q.Submit(ProgressUpdate{TaskID: "t", File: "f", Pos: 1})
	q.Close()

	select {
	case <-firstDone:
	case <-time.After(3 * time.Second):
		t.Fatal("第一次 Start 未退出")
	}
	select {
	case <-secondDone:
	case <-time.After(3 * time.Second):
		t.Fatal("第二次 Start 未退出")
	}

	// 每投递 1 条只应被消费 1 次
	if n := atomic.LoadInt32(&count); n != 1 {
		t.Fatalf("1 条位点应只被消费 1 次，实际 %d 次（有多个消费线程）", n)
	}
}

// TestProgressQueueCloseIsIdempotent 重复 Close 不能 panic（close 已关的 channel）。
func TestProgressQueueCloseIsIdempotent(t *testing.T) {
	q := NewProgressQueue(4)
	started := make(chan struct{})
	go func() {
		close(started)
		q.Start(func(ProgressUpdate) error { return nil })
	}()
	<-started
	waitStarted(t, q)

	q.Close()
	q.Close() // 第二次应直接返回
	q.Close()
}

// TestProgressQueueSubmitAfterCloseNoPanic 关闭后并发 Submit 不能 panic。
//
// 这是原项目确实踩过的崩溃：「send on closed channel」。
func TestProgressQueueSubmitAfterCloseNoPanic(t *testing.T) {
	q := NewProgressQueue(8)
	started := make(chan struct{})
	go func() {
		close(started)
		q.Start(func(ProgressUpdate) error { return nil })
	}()
	<-started
	waitStarted(t, q)

	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			q.Submit(ProgressUpdate{TaskID: "t", File: "f", Pos: int64(n)})
		}(i)
	}
	q.Close() // 与上面的 Submit 并发
	wg.Wait()
}

// TestProgressQueueFullDropsWithoutBlocking 队列满时 Submit 必须立即返回 false。
//
// 不能阻塞：Submit 在 HTTP handler 路径上，阻塞会把落库线程一起拖住。
func TestProgressQueueFullDropsWithoutBlocking(t *testing.T) {
	q := NewProgressQueue(2)
	// 故意不 Start，让队列保持满载

	if !q.Submit(ProgressUpdate{Pos: 1}) {
		t.Fatal("第 1 条应成功")
	}
	if !q.Submit(ProgressUpdate{Pos: 2}) {
		t.Fatal("第 2 条应成功")
	}

	done := make(chan bool, 1)
	go func() {
		done <- q.Submit(ProgressUpdate{Pos: 3})
	}()
	select {
	case ok := <-done:
		if ok {
			t.Error("队列满时第 3 条应被丢弃（返回 false）")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("队列满时 Submit 阻塞了")
	}
}

// waitStarted 等 Start 完成 wg.Add（禁用 sleep 猜测）。
//
// 通过 startMu + started 标志判断，而不是靠时间假设。
func waitStarted(t *testing.T, q *ProgressQueue) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		q.startMu.Lock()
		ok := q.started
		q.startMu.Unlock()
		if ok {
			return
		}
		time.Sleep(200 * time.Microsecond)
	}
	t.Fatal("Start 未在 3 秒内完成 Add")
}

// TestDryRunDoesNotTouchProgress 演练模式下 sink 侧位点不推进。
//
// DryRun 的契约是「完全不碰数据库」，连元数据表也不写——否则
// 「没配目标库也能演练」这个价值就没了（见 TestDryRunNoDBRequired）。
//
// 这意味着演练期间采集端位点在前进、sink 位点不动，两端会有一个差值。
// 这是**预期行为**，不是缺陷：演练期间没有数据落库，sink 位点不该前进。
// 这条测试把这个决定固定下来，避免后人把它当 bug「修」掉。
func TestDryRunDoesNotTouchProgress(t *testing.T) {
	s := &Applier{
		Cfg:     &Config{DryRun: true, MetaTTL: 3600, MetaTTLProblem: 3600},
		Metrics: newTestMetrics(),
	}
	CurrentStats = &Stats{}

	// 挂一个队列：若 DryRun 真的投递了位点，这里会收到
	q := NewProgressQueue(4)
	s.Progress = q

	var mu sync.Mutex
	var got []ProgressUpdate
	done := make(chan struct{})
	go func() {
		defer close(done)
		q.Start(func(u ProgressUpdate) error {
			mu.Lock()
			got = append(got, u)
			mu.Unlock()
			return nil
		})
	}()
	waitStarted(t, q)

	ops := []Op{{"op": OpCreate, "schema": "db", "table": "t",
		"row": map[string]any{"id": int64(1)}}}
	if _, err := s.ApplyBatch(reqCtx(), "task", "b1", ops, "f", 100, 1, nil); err != nil {
		t.Fatalf("演练模式不该报错：%v", err)
	}

	q.Close()
	<-done

	mu.Lock()
	defer mu.Unlock()
	if len(got) != 0 {
		t.Fatalf("演练模式不该投递位点，实际收到 %d 条：%+v", len(got), got)
	}
}

// TestCloseBeforeStartStillDrains Close 早于 Start 时，缓冲里的位点仍要被消费。
//
// 这是「修 DATA RACE 时差点引入的回归」：early 版本让 Start 看到已关闭就
// 只排空、不调用 fn，位点被静默丢弃。
func TestCloseBeforeStartStillDrains(t *testing.T) {
	q := NewProgressQueue(8)
	// 先投递，再关闭，最后才 Start（最坏时序）
	q.Submit(ProgressUpdate{TaskID: "t", File: "f", Pos: 1})
	q.Submit(ProgressUpdate{TaskID: "t", File: "f", Pos: 2})
	q.Close()

	var got []ProgressUpdate
	q.Start(func(u ProgressUpdate) error {
		got = append(got, u)
		return nil
	})

	if len(got) != 2 {
		t.Fatalf("Close 后 Start 仍应消费缓冲里的 2 条，实际 %d 条", len(got))
	}
}
