package applier

// Local 是同进程落地实现：订阅器读到的事务直接写目标库，不再经过报文、
// 加密与 HTTP。
//
// 错误分两类，与原来的推送语义保持一致：
//   - 确定性失败（ApplyError 的 4xx）→ 包成 source.FatalPushError 返回，进程停机等人工；
//   - 其它（连接断开、死锁 1213、锁等待超时 1205、5xx 类落库失败）→ 无限重试，
//     退避 1s→60s 封顶。目标库长时间不可用也不能丢数据：本地事务缓存此时兜底，
//     避免源库 binlog 被清理后无法重读。

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/alexwalt/gocdc-mysql-sync/source"
)

// Local 直连目标库的落地实现。
type Local struct {
	A      *Applier
	TaskID string

	ctx      context.Context
	onRetry  func(reason, file string, pos int64)
	attempts int64
}

// NewLocal 构造落地实现。ctx 用于停机时中断在途落库。
func NewLocal(ctx context.Context, a *Applier, taskID string) *Local {
	return &Local{A: a, TaskID: taskID, ctx: ctx}
}

// SetRetryHook 注入重试回调（持续失败告警用）。
func (l *Local) SetRetryHook(fn func(reason, file string, pos int64)) {
	l.onRetry = fn
}

// Prepare 建元数据表并核实隔离级别。目标库不可用时返回错误，由消费者重试。
func (l *Local) Prepare(ctx context.Context) error {
	if err := l.A.InitMeta(ctx); err != nil {
		return err
	}
	return l.A.AcceptIsolation(ctx)
}

// PushOne 落地单个事务或一条 DDL。
func (l *Local) PushOne(batchID string, recs []source.Rec, curFile string, pos int64, large bool) error {
	ops, err := toOps(recs)
	if err != nil {
		return &source.FatalPushError{Code: 400, Detail: "事务序列化失败：" + err.Error()}
	}

	for {
		res, err := l.applyOne(batchID, ops, curFile, pos)
		if err == nil {
			l.countResult(res)
			return nil
		}
		if fatal := fatalFrom(err); fatal != nil {
			return fatal
		}
		l.waitRetry(err, curFile, pos)
		if err := l.ctx.Err(); err != nil {
			return err
		}
	}
}

// PushMerged 落地合并批。
func (l *Local) PushMerged(batch []*source.TxnItem) error {
	items := make([]*TxnItem, 0, len(batch))
	for _, t := range batch {
		ops, err := toOps(t.Ops)
		if err != nil {
			return &source.FatalPushError{Code: 400, Detail: "合并批序列化失败：" + err.Error()}
		}
		items = append(items, &TxnItem{
			BatchID:    t.BatchID,
			Ops:        ops,
			CommitFile: t.CommitFile,
			CommitPos:  t.CommitPos,
			Parts:      1,
		})
	}

	for {
		results, err := l.applyMerged(items)
		if err == nil {
			for _, r := range results {
				if r.Err != nil {
					// 批内单个事务失败：确定性失败立即上报，否则整批重试
					if fatal := fatalFrom(r.Err); fatal != nil {
						return fatal
					}
					err = fmt.Errorf("事务 %s 落库失败：%w", r.BatchID, r.Err)
					break
				}
				l.countResult(r.Result)
			}
			if err == nil {
				return nil
			}
		}
		if fatal := fatalFrom(err); fatal != nil {
			return fatal
		}
		last := batch[len(batch)-1]
		l.waitRetry(err, last.CommitFile, last.CommitPos)
		if err := l.ctx.Err(); err != nil {
			return err
		}
	}
}

// applyOne 单批落库：含 DDL 的批次走独占屏障，数据批走共享屏障。
func (l *Local) applyOne(batchID string, ops []Op, curFile string, pos int64) (*ApplyResult, error) {
	var res *ApplyResult
	var err error
	if HasDDL(ops) {
		l.A.Gate.EnterDDL(30 * time.Second)
		defer l.A.Gate.ExitDDL()
	} else {
		l.A.Gate.EnterData()
		defer l.A.Gate.ExitData()
	}
	// 同进程内订阅器串行调用，这把锁只防御直接调用方并发进入。
	l.A.applyMu.Lock()
	defer l.A.applyMu.Unlock()
	res, err = l.A.ApplyBatch(l.ctx, l.TaskID, batchID, ops, curFile, pos, 1, nil)
	return res, err
}

// applyMerged 合并批：只走数据屏障，组间并发由 ApplyMerged 内部管理。
func (l *Local) applyMerged(items []*TxnItem) ([]*ItemResult, error) {
	l.A.Gate.EnterData()
	defer l.A.Gate.ExitData()
	return l.A.ApplyMerged(l.ctx, l.TaskID, items)
}

// countResult 统计。ApplyBatch 内部已累加 applied/rows/ddl，这里只补 duplicate。
func (l *Local) countResult(res *ApplyResult) {
	if res == nil {
		return
	}
	if res.Status == "duplicate" {
		CurrentStats.Inc("duplicate", 1)
	}
}

// waitRetry 退避重试。网络/数据库暂时不可用不设上限：宁可等，也不能让位点越过
// 尚未落库的事务。
func (l *Local) waitRetry(err error, file string, pos int64) {
	l.attempts++
	if l.onRetry != nil {
		l.onRetry(err.Error(), file, pos)
	}
	delay := retryDelay(l.attempts)
	LogWarn(" 落库失败，%s 后重试（第 %d 次）：%v", delay, l.attempts, err)
	select {
	case <-time.After(delay):
	case <-l.ctx.Done():
	}
}

// retryDelay 退避序列：1,2,4,8,16,32,60,60... 秒。
func retryDelay(attempt int64) time.Duration {
	if attempt <= 0 {
		return time.Second
	}
	sec := int64(1) << uint(attempt-1)
	if attempt > 6 || sec > 60 {
		sec = 60
	}
	return time.Duration(sec) * time.Second
}

// fatalFrom 把确定性失败翻译成 source.FatalPushError；其余返回 nil。
func fatalFrom(err error) *source.FatalPushError {
	var ae *ApplyError
	if errors.As(err, &ae) && ae.Code >= 400 && ae.Code < 500 {
		return &source.FatalPushError{Code: ae.Code, Detail: ae.Msg}
	}
	return nil
}

// toOps 把订阅器的记录转成落库 op。
//
// 中间做一次 JSON 往返不是多余的：订阅器侧的值已经归一化成 JSON 友好的形态，
// 但 Go 的 int64/uint64 与报文解码后的 json.Number 在 BindValue 里走不同分支
// （bit/binary 列尤其敏感）。往返一次让直连路径与原来的报文路径拿到完全一致的
// 类型，避免「换了链路，某类列静默写错」。
func toOps(recs []source.Rec) ([]Op, error) {
	raw, err := json.Marshal(recs)
	if err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var out []Op
	if err := dec.Decode(&out); err != nil {
		return nil, err
	}
	return out, nil
}
