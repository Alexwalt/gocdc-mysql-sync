package source

// 位点续读与重试退避测试。
//
// 背景：P0-5 修复给 Start 加了一层「表结构暂时拿不到就断开重连、从已提交
// 位点续读」的循环。这层逻辑的价值全在**位点不倒退**上：
//
//   - 若重连时退回最初的起点，会重复读一大段 binlog（数据不丢但白跑，
//     大表上可能几分钟追不上）
//   - 若重连时位点前进了却没真正推送成功，就是**丢数**
//
// 所以这组测试锁三件事：
//   1. resumePoint 记录的是「最近一次提交」，而不是开始位置
//   2. 退避序列有单调上限，不会算出负数或无限增长
//   3. 可重试错误与不可重试错误的判定边界

import (
	"errors"
	"fmt"
	"testing"
	"time"
)

// TestResumePointTracksLatestCommit resumePoint 必须跟随最近一次提交。
//
// 这是 P0-5 重连续读的正确性基础。
func TestResumePointTracksLatestCommit(t *testing.T) {
	s := &Subscriber{}

	// 初始未设置，返回空
	if f, p := s.resumePoint(); f != "" || p != 0 {
		t.Fatalf("初始应为空，实际 %q:%d", f, p)
	}

	s.setResumePoint("mysql-bin.000003", 100)
	if f, p := s.resumePoint(); f != "mysql-bin.000003" || p != 100 {
		t.Fatalf("应为 003:100，实际 %s:%d", f, p)
	}

	// 后续提交覆盖
	s.setResumePoint("mysql-bin.000003", 500)
	if _, p := s.resumePoint(); p != 500 {
		t.Fatalf("应更新到 500，实际 %d", p)
	}

	// 跨文件轮转
	s.setResumePoint("mysql-bin.000004", 4)
	if f, p := s.resumePoint(); f != "mysql-bin.000004" || p != 4 {
		t.Fatalf("应为 004:4，实际 %s:%d", f, p)
	}
}

// TestResumePointConcurrent 并发读写不能有数据竞争。
//
// 用 -race 跑时会真正验证；不带 race 也至少验证最终值是被写过的之一。
func TestResumePointConcurrent(t *testing.T) {
	s := &Subscriber{}
	done := make(chan struct{})

	go func() {
		for i := 1; i <= 1000; i++ {
			s.setResumePoint("mysql-bin.000003", int64(i))
		}
		close(done)
	}()
	for i := 0; i < 1000; i++ {
		s.resumePoint()
	}
	<-done

	if _, p := s.resumePoint(); p != 1000 {
		t.Fatalf("最终位点应为 1000，实际 %d", p)
	}
}

// TestMinIntForBackoff 退避里用的 minInt 边界。
func TestMinIntForBackoff(t *testing.T) {
	cases := []struct{ a, b, want int }{
		{0, 5, 0},
		{3, 5, 3},
		{5, 5, 5},
		{7, 5, 5},
		{-1, 5, -1},
	}
	for _, c := range cases {
		if got := minInt(c.a, c.b); got != c.want {
			t.Errorf("minInt(%d,%d)=%d，期望 %d", c.a, c.b, got, c.want)
		}
	}
}

// TestSchemaRetryDelayBounded 表结构重试的退避必须有上界。
//
// 权限错误可能持续很久，无上限的指数退避会让恢复时间不可预期。
func TestSchemaRetryDelayBounded(t *testing.T) {
	// 复刻 Start 里的计算方式
	calc := func(attempt int) time.Duration {
		d := time.Duration(1<<uint(minInt(attempt-1, 5))) * time.Second
		if d > 30*time.Second {
			d = 30 * time.Second
		}
		return d
	}
	prev := time.Duration(0)
	for attempt := 1; attempt <= 20; attempt++ {
		d := calc(attempt)
		if d <= 0 {
			t.Fatalf("第 %d 次重试的等待时间非法：%v", attempt, d)
		}
		if d > 30*time.Second {
			t.Fatalf("第 %d 次重试等待 %v 超过上限 30s", attempt, d)
		}
		if d < prev {
			t.Fatalf("第 %d 次等待 %v 小于上一次 %v（不该变短）", attempt, d, prev)
		}
		prev = d
	}
}

// TestSchemaRetryErrorClassification 只有表结构类错误才触发重连重试。
//
// 这条边界很关键：
//   - 表结构拿不到 → 可恢复，重试是对的
//   - 推送被接收端拒（4xx）→ 不可恢复，必须退出等人，否则会无限重试刷日志
func TestSchemaRetryErrorClassification(t *testing.T) {
	retryable := []error{
		&errSchemaLookupFailed{schema: "db", table: "t", inner: errors.New("timeout")},
		&errTableNotInMeta{schema: "db", table: "t"},
		// 嵌套包装后仍应识别
		fmt.Errorf("外层：%w", &errTableNotInMeta{schema: "db", table: "t"}),
	}
	for _, err := range retryable {
		if !isRetryableSchemaErr(err) {
			t.Errorf("应判定为可重试：%v", err)
		}
	}

	notRetryable := []error{
		nil,
		errors.New("推送被拒绝，退出：HTTP 409 column_missing"),
		&TxnBroken{File: "mysql-bin.000003", Pos: 100},
	}
	for _, err := range notRetryable {
		if isRetryableSchemaErr(err) {
			t.Errorf("不该判定为可重试：%v", err)
		}
	}
}

// TestTxnBrokenNotRetryable 位点落在事务中间的错误绝不能重试。
//
// 重连重试会从同一个位点再读一次、同样落到事务中间，形成死循环。
// 这类错误必须让人处理后改位点。
func TestTxnBrokenNotRetryable(t *testing.T) {
	err := &TxnBroken{File: "mysql-bin.000003", Pos: 12345}
	if isRetryableSchemaErr(err) {
		t.Fatal("TxnBroken 不该被当成可重试的表结构错误")
	}
	msg := err.Error()
	// 错误信息要能直接指导操作
	for _, want := range []string{"BEGIN", "_cdc_applied", "progress.json"} {
		if !contains(msg, want) {
			t.Errorf("TxnBroken 错误信息应提示 %q，实际：%s", want, msg)
		}
	}
}

func contains(s, sub string) bool {
	return len(s) >= len(sub) && (func() bool {
		for i := 0; i+len(sub) <= len(s); i++ {
			if s[i:i+len(sub)] == sub {
				return true
			}
		}
		return false
	})()
}
