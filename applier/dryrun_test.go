package applier

// 演练模式与位点队列测试。
//
// 演练模式（CDC_DRY_RUN=1）是个危险开关：它的用途是「首次联调时确认 SQL 能拼对，
// 而不留下任何数据」。漏实现会让人以为在演练，而数据已经在改——这个错误不会报任何异常。

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestDryRunSkipsApply 演练模式不落库，但状态仍返回 applied。
// 返回 applied 是刻意的：让采集端正常推进位点，否则正式启动会重放一大段。
func TestDryRunSkipsApply(t *testing.T) {
	s := &Applier{
		Cfg:     &Config{DryRun: true},
		Metrics: newTestMetrics(),
	}
	CurrentStats = &Stats{}

	ops := []Op{
		{"op": OpCreate, "schema": "db", "table": "t",
			"row": map[string]any{"id": int64(1)}},
		{"op": OpUpdate, "schema": "db", "table": "t",
			"row": map[string]any{"id": int64(2)}},
	}
	res, err := s.ApplyBatch(reqCtx(), "task", "b1", ops, "f", 100, 1, nil)
	if err != nil {
		t.Fatalf("演练模式不该报错：%v", err)
	}
	if res.Status != "applied" {
		t.Errorf("演练模式应返回 applied（让位点推进），实际 %s", res.Status)
	}
	if res.Rows != 0 {
		t.Errorf("演练模式不该计行数，实际 %d", res.Rows)
	}
	if !res.DryRun {
		t.Error("结果里应标明这是演练")
	}
}

// TestDryRunNoDBRequired 演练模式不需要数据库连接。
// 这是它作为「联调第一步」的价值：还没配好目标库就能验证报文与 SQL 生成。
func TestDryRunNoDBRequired(t *testing.T) {
	s := &Applier{Cfg: &Config{DryRun: true}, Metrics: newTestMetrics()}
	CurrentStats = &Stats{}

	ops := []Op{{"op": OpCreate, "schema": "db", "table": "t",
		"row": map[string]any{"id": int64(1)}}}

	// DB 是 nil：如果演练模式真的不碰库，这里不会 panic
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("演练模式下不该碰数据库（DB 为 nil 却 panic）：%v", r)
		}
	}()
	if _, err := s.ApplyBatch(reqCtx(), "t", "b", ops, "f", 1, 1, nil); err != nil {
		t.Fatalf("不该报错：%v", err)
	}
}

// TestDryRunIncrementsApplied 演练模式也累计 applied 计数。
// 便于在 /health 上区分演练与真实落库（rows 记 0、dry_run 为 true）。
func TestDryRunIncrementsApplied(t *testing.T) {
	s := &Applier{Cfg: &Config{DryRun: true}, Metrics: newTestMetrics()}
	CurrentStats = &Stats{}

	for i := 0; i < 3; i++ {
		s.ApplyBatch(reqCtx(), "t", "b", []Op{{"op": OpCreate}},
			"f", 1, 1, nil)
	}
	st := CurrentStats.Snapshot()
	if st.Applied != 3 {
		t.Errorf("applied 应累计 3，实际 %d", st.Applied)
	}
	if st.Rows != 0 {
		t.Errorf("演练模式 rows 应保持 0，实际 %d", st.Rows)
	}
}

// ---------------------------------------------------------------------------
// 位点异步队列
// ---------------------------------------------------------------------------

// TestProgressQueueDelivers 投递的更新都要被消费。
func TestProgressQueueDelivers(t *testing.T) {
	q := NewProgressQueue(16)
	var got int64
	var mu sync.Mutex
	seen := map[string]bool{}
	started := startQueue(t, q, func(u ProgressUpdate) error {
		mu.Lock()
		seen[u.File] = true
		mu.Unlock()
		atomic.AddInt64(&got, 1)
		return nil
	})
	defer started()

	for i := 0; i < 5; i++ {
		q.Submit(ProgressUpdate{TaskID: "t", File: "f" + itoa(i), Pos: int64(i)})
	}
	q.Close()

	if atomic.LoadInt64(&got) != 5 {
		t.Errorf("应消费 5 条，实际 %d", got)
	}
	mu.Lock()
	defer mu.Unlock()
	for i := 0; i < 5; i++ {
		if !seen["f"+itoa(i)] {
			t.Errorf("f%d 未被消费", i)
		}
	}
}

// TestProgressQueueCloseDrains 停机时要排空队列，不能丢位点。
// 丢了位点意味着重启后从更早位置重放——数据不丢但白跑，大表上可能几十分钟。
func TestProgressQueueCloseDrains(t *testing.T) {
	q := NewProgressQueue(64)
	var got int64
	started := startQueue(t, q, func(u ProgressUpdate) error {
		atomic.AddInt64(&got, 1)
		time.Sleep(time.Millisecond) // 模拟落库耗时
		return nil
	})
	defer started()

	const n = 20
	for i := 0; i < n; i++ {
		q.Submit(ProgressUpdate{TaskID: "t", File: "f", Pos: int64(i)})
	}
	q.Close()

	if atomic.LoadInt64(&got) != n {
		t.Errorf("排空后应消费 %d 条，实际 %d", n, got)
	}
}

// TestProgressQueueSubmitAfterClose 关闭后投递返回 false，不 panic。
// 停机时 HTTP 请求可能还在跑，投递到已关闭 channel 的 panic 会让停机变成崩溃。
func TestProgressQueueSubmitAfterClose(t *testing.T) {
	q := NewProgressQueue(4)
	started := startQueue(t, q, func(u ProgressUpdate) error { return nil })
	q.Close()
	started()

	if q.Submit(ProgressUpdate{File: "f"}) {
		t.Error("关闭后投递应返回 false")
	}
}

// TestProgressQueueErrorDoesNotStop 单条更新失败不能让消费线程退出。
// 否则一次瞬时锁冲突会让后续所有位点都不再落库，位点永久停在原地。
func TestProgressQueueErrorDoesNotStop(t *testing.T) {
	q := NewProgressQueue(16)
	var count int64
	done := make(chan struct{})

	started := startQueue(t, q, func(u ProgressUpdate) error {
		n := atomic.AddInt64(&count, 1)
		if n == 1 {
			return errFake
		}
		return nil
	})
	go func() {
		started()
		close(done)
	}()

	for i := 0; i < 3; i++ {
		q.Submit(ProgressUpdate{File: "f", Pos: int64(i)})
	}
	q.Close()

	// 等消费线程真正退出再读计数：Close 的 wg 与这里另起的 goroutine 不是同一套，
	// 直接读 count 会读到还没处理完的中间值（上一版就因此读到 0）。
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("消费线程未在 5 秒内退出")
	}

	if got := atomic.LoadInt64(&count); got != 3 {
		t.Errorf("单条失败后应继续消费，实际只处理了 %d 条", got)
	}
}

var errFake = &ApplyError{Code: 500, Msg: "模拟失败", Reason: "fake"}

// startQueue 启动消费线程并返回「等待其退出」的函数。不能直接 go q.Start(...)：
// Start 的 wg.Add 与 Close 的 wg.Wait 并发会 race/丢位点，须 startMu 串行 + waitStarted 精确等待。
func startQueue(t *testing.T, q *ProgressQueue,
	fn func(ProgressUpdate) error) func() {

	t.Helper()
	done := make(chan struct{})
	go func() {
		q.Start(fn)
		close(done)
	}()
	// 等 Add 真正完成（不靠时间假设）
	waitStarted(t, q)
	return func() {
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Log("消费线程未在 5 秒内退出")
		}
	}
}

// TestProgressQueueSubmitCloseRace 并发投递与关闭不能 panic（真踩到的崩溃）。
// 原 Submit 裸 select 发送，两 case 同时就绪时选中发送而 ch 已 close 即 panic；停机时必触发，让优雅停机变崩溃。
func TestProgressQueueSubmitCloseRace(t *testing.T) {
	q := NewProgressQueue(4)
	started := startQueue(t, q, func(u ProgressUpdate) error { return nil })

	var wg sync.WaitGroup
	// 多个生产者持续投递
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() {
				if r := recover(); r != nil {
					t.Errorf("投递时 panic：%v", r)
				}
			}()
			for j := 0; j < 200; j++ {
				if !q.Submit(ProgressUpdate{File: "f", Pos: int64(j)}) {
					return // 已关闭，正常退出
				}
			}
		}()
	}

	// 立刻关闭，与投递竞争
	q.Close()
	wg.Wait()
	started()
}

// TestProgressQueueCloseIdempotent 重复 Close 不能 panic。
// close(ch) 对已关闭 channel 会 panic；停机路径可能被调两次（信号处理 + defer 清理）。
func TestProgressQueueCloseIdempotent(t *testing.T) {
	q := NewProgressQueue(4)
	started := startQueue(t, q, func(u ProgressUpdate) error { return nil })
	q.Close()
	q.Close()
	q.Close()
	started()
}
