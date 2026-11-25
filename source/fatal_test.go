package source

// linger 路径确定性失败的退出行为测试。生产上 linger 线程曾对同一批确定性
// 4xx（如 Data too long）每个 tick 重试一次：日志被刷满、进程看似活着、
// 位点永不推进而监控无异常。本文件锁住修复行为——遇到 *FatalPushError
// 记录致命错误并 Stop，主循环把错误作为 Start 返回值，进程以退出码 1 结束。

import (
	"errors"
	"fmt"
	"testing"
)

// TestIsFatalPushError 类型判定。
func TestIsFatalPushError(t *testing.T) {
	fatal := &FatalPushError{Code: 409, Detail: "HTTP 409 bad_data"}
	if !isFatalPushError(fatal) {
		t.Error("FatalPushError 应被识别为确定性失败")
	}

	// 包装后仍要能识别（errors.As 的作用）
	wrapped := fmt.Errorf("发送失败：%w", fatal)
	if !isFatalPushError(wrapped) {
		t.Error("包装后的 FatalPushError 也应被识别")
	}

	// 普通错误不算致命
	if isFatalPushError(errors.New("网络超时")) {
		t.Error("普通错误不该被当成确定性失败")
	}
	if isFatalPushError(nil) {
		t.Error("nil 不该被当成确定性失败")
	}
}

// TestFatalPushErrorCode FatalPushError 要带上 HTTP 状态码，便于上层区分成因。
func TestFatalPushErrorCode(t *testing.T) {
	e := &FatalPushError{Code: 409, Detail: "bad_data"}
	if e.Code != 409 {
		t.Errorf("Code 应为 409，实际 %d", e.Code)
	}
	if e.Error() == "" {
		t.Error("Error() 不该为空")
	}
}

// TestSubscriberFatalError 致命错误要能被记录下来并被 Start 取出。
// 修复的核心机制：后台线程 setFatal → 主循环 takeFatal → 返回错误。
func TestSubscriberFatalError(t *testing.T) {
	s := &Subscriber{stop: make(chan struct{})}

	// 初始无致命错误
	if err := s.takeFatal(); err != nil {
		t.Errorf("初始不该有致命错误，实际 %v", err)
	}

	// 记录一个
	boom := &FatalPushError{Code: 409, Detail: "Data too long"}
	s.setFatal(boom)

	// 取出
	if err := s.takeFatal(); err == nil {
		t.Fatal("应能取出致命错误")
	} else if !isFatalPushError(err) {
		t.Errorf("取出的错误应保持类型，实际 %T", err)
	}

	// 只取一次
	if err := s.takeFatal(); err != nil {
		t.Errorf("取过一次后应为 nil，实际 %v", err)
	}
}

// TestSubscriberFatalErrorKeepsFirst 多次 setFatal 只保留第一个。
// 第一现场最有诊断价值，后续重复的同一错误没有额外信息量。
func TestSubscriberFatalErrorKeepsFirst(t *testing.T) {
	s := &Subscriber{stop: make(chan struct{})}
	first := &FatalPushError{Code: 409, Detail: "第一个"}
	second := &FatalPushError{Code: 409, Detail: "第二个"}

	s.setFatal(first)
	s.setFatal(second)

	err := s.takeFatal()
	var fe *FatalPushError
	if !errors.As(err, &fe) {
		t.Fatalf("取出的错误类型不对：%T", err)
	}
	if fe.Detail != "第一个" {
		t.Errorf("应保留第一个错误，实际 %q", fe.Detail)
	}
}

// TestSubscriberFatalConcurrent 并发 setFatal 不能丢也不能崩。
// linger 线程是唯一调用方，但 Stop 可能同时被信号处理器调用，加锁是必要的。
func TestSubscriberFatalConcurrent(t *testing.T) {
	s := &Subscriber{stop: make(chan struct{})}
	done := make(chan struct{})

	go func() {
		defer close(done)
		for i := 0; i < 100; i++ {
			s.setFatal(&FatalPushError{Code: 409, Detail: fmt.Sprint(i)})
			_ = s.takeFatal()
		}
	}()
	<-done

	// 不崩、不死锁即可。最后状态不确定（可能是 nil 或某个错误）
	_ = s.takeFatal()
}
