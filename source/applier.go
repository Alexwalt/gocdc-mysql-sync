package source

// 落地接口：订阅器把每个事务交给实现方，由它负责写入目标端。
//
// 生产实现见 applier.Local（同进程直连目标库）；测试用假实现即可，
// 不需要数据库。
import (
	"context"
	"errors"
	"fmt"
)

// BatchApplier 事务落地目标。
//
// 语义约定：返回 nil 表示事务已确认（数据落库或幂等命中），订阅器才会推进位点；
// 返回 *FatalPushError 表示确定性失败，订阅器停机并以退出码 1 结束；返回其它
// error 表示可重试失败，订阅器不推进位点，由实现方自行决定重试节奏。
type BatchApplier interface {
	// Prepare 目标库就绪检查/初始化（建元数据表、核实隔离级别）。目标库
	// 不可用时返回可重试错误，消费者会退避重试，读取侧不受影响。
	Prepare(ctx context.Context) error
	// PushOne 落地单个事务（或一条 DDL）。large 为 true 时是大事务。
	PushOne(batchID string, ops []Rec, curFile string, pos int64, large bool) error
	// PushMerged 落地一个合并批，批内事务各自幂等。
	PushMerged(batch []*TxnItem) error
	// SetRetryHook 注入重试回调，用于持续失败告警。fn 可为 nil。
	SetRetryHook(fn func(reason, file string, pos int64))
}

// FatalPushError 确定性失败：数据本身不合法、白名单拒绝、目标表不存在等，
// 重试不会成功。Code 沿用原 HTTP 语义的 4xx 区间，便于日志对照。
type FatalPushError struct {
	Code   int
	Detail string
}

func (e *FatalPushError) Error() string {
	return fmt.Sprintf("确定性失败（%d）：%s", e.Code, e.Detail)
}

// isFatalPushError 判断是否为确定性失败。
func isFatalPushError(err error) bool {
	var f *FatalPushError
	return errors.As(err, &f)
}
