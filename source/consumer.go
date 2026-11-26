package source

// 落库消费者：与读取协程解耦，按位点顺序把 spool 里的事务应用到目标库。
//
// 目标库失联时它停在队头无限退避，读取协程继续读 binlog 并写 spool；
// 目标库恢复后从这里按 (file,pos) 顺序追平，再删文件、推进 progress.json。
// read.json 只由读取侧推进，因此在失联期间仍会前进。

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	core "github.com/alexwalt/gocdc-mysql-sync/common"
)

// errStopped 读取侧在 spool 满暂停时收到停机信号。
var errStopped = errors.New("stopped")

// enqueueSpool 把事务写入本地缓存并推进读取位点。不落库、不等目标库。
func (s *Subscriber) enqueueSpool(item *TxnItem) error {
	if len(item.Ops) == 0 {
		// 空事务：没有数据要落，读取位点直接前移
		s.saveReadProgress(item.CommitFile, item.CommitPos, item.BatchID, true)
		return nil
	}
	if err := s.waitSpoolRoom(); err != nil {
		return err
	}
	if err := s.spool.Write(item); err != nil {
		// 写不进本地缓存就继续读，等于放弃「源库 binlog 被清理后还能补发」的
		// 唯一保障；必须停机，而不是静默降级。
		return &FatalPushError{Code: 500, Detail: fmt.Sprintf(
			"写本地缓存失败（位点 %s:%d）：%v；继续读取会在源库 binlog 清理后丢数据",
			item.CommitFile, item.CommitPos, err)}
	}
	s.saveReadProgress(item.CommitFile, item.CommitPos, item.BatchID, false)
	s.notifyConsumer()

	CurrentStats.Set("last_pos", fmt.Sprintf("%s:%d", item.CommitFile, item.CommitPos))
	Metrics.Set("cdc_source_binlog_pos", nil, float64(item.CommitPos))
	s.updateSpoolMetrics()
	return nil
}

// saveReadProgress 写 read.json。每秒或每 64 个事务落一次盘；崩溃最多重读
// 少量事务，spool 会覆盖同名文件、落库端幂等接住。
func (s *Subscriber) saveReadProgress(file string, pos int64, batchID string, force bool) {
	now := time.Now()
	if !force && now.Sub(s.lastReadSave) < time.Second && s.readSince < 64 {
		s.readSince++
		return
	}
	if err := s.readProgress.Save(file, pos, batchID); err != nil {
		LogErr("保存读取位点失败：%v", err)
		return
	}
	s.lastReadSave = now
	s.readSince = 0
}

// notifyConsumer 唤醒消费者；缓冲 1，读侧永不被目标库阻塞。
func (s *Subscriber) notifyConsumer() {
	select {
	case s.applyNotify <- struct{}{}:
	default:
	}
}

// waitSpoolRoom spool 达到 CDC_SPOOL_MAX_MB 时暂停读取，等消费者排空。
// 磁盘上限必须覆盖「目标库最长不可用时长 × 写入量」；暂停超过源库 binlog
// 保留期仍会丢数据，这是有限磁盘的固有约束。
func (s *Subscriber) waitSpoolRoom() error {
	max := s.cfg.SpoolMaxMB * 1024 * 1024
	if max <= 0 || !s.spool.Enabled() {
		return nil
	}
	ctx := s.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	paused := false
	lastWarn := time.Time{}
	for {
		// 每秒最多查一次目录，避免高 TPS 下每个事务都扫一遍 spool。
		if !paused && time.Since(s.lastSpoolCheck) < time.Second {
			return nil
		}
		s.lastSpoolCheck = time.Now()
		_, bytes := s.spool.Stats()
		if bytes < max {
			if paused {
				Log("本地缓存回落到 %d 字节，恢复读取", bytes)
				Metrics.Set("cdc_source_spool_paused", nil, 0)
			}
			return nil
		}
		if !paused {
			LogWarn("本地缓存达到上限 %d MB，暂停读取 binlog（落库追平后自动恢复）", max/1024/1024)
			Metrics.Set("cdc_source_spool_paused", nil, 1)
			paused = true
			lastWarn = time.Now()
		} else if time.Since(lastWarn) > 30*time.Second {
			LogWarn("本地缓存仍为 %d 字节（上限 %d），读取保持暂停", bytes, max)
			lastWarn = time.Now()
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.stop:
			return errStopped
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// applyLoop 消费循环。
func (s *Subscriber) applyLoop(ctx context.Context) {
	defer close(s.consumerDone)

	// 目标库不可用时也要让读取侧先跑起来：这里循环重试 Prepare（建元数据表、
	// 核实隔离级别），成功后再消费。进程重启时目标库仍失联的场景靠这段兜底。
	for {
		if err := s.applier.Prepare(ctx); err == nil {
			break
		} else {
			if ctx.Err() != nil {
				return
			}
			LogWarn("目标库未就绪，落库暂停，读取继续：%v", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(5 * time.Second):
			}
		}
	}

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}
		// 低流量时等一个 linger 窗口，让连续事务合并成批；高流量时缓存已经
		// 攒够，直接消费。
		if s.cfg.BatchLingerMS > 0 {
			if n, _ := s.spool.Stats(); n > 0 && n < s.cfg.BatchMaxTxns {
				select {
				case <-ctx.Done():
					return
				case <-time.After(time.Duration(s.cfg.BatchLingerMS) * time.Millisecond):
				}
			}
		}
		if err := s.applyAvailable(); err != nil {
			if ctx.Err() != nil {
				return
			}
			LogErr("落库消费者退出：%v", err)
			s.setFatal(err)
			s.Stop()
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-s.applyNotify:
		case <-time.After(s.applyPollInterval()):
		}
	}
}

// applyAvailable 按位点顺序取连续 spool 文件，合并成一批落库。
func (s *Subscriber) applyAvailable() error {
	pd, err := s.progress.Load()
	if err != nil {
		return fmt.Errorf("读取落库位点失败：%w", err)
	}
	af, ap := "", int64(0)
	if pd != nil {
		af, ap = pd.BinlogFile, pd.BinlogPos
	}

	txns, err := s.spool.List()
	if err != nil {
		return fmt.Errorf("读取本地缓存失败：%w", err)
	}
	var items []*TxnItem
	bytes := 0
	hasDDL, hasLarge := false, false
	for _, t := range txns {
		if af != "" && (t.CommitFile < af || (t.CommitFile == af && t.CommitPos <= ap)) {
			// 崩溃残留：该位点已经落库过，删掉
			s.spool.Remove(t.CommitFile, t.CommitPos)
			continue
		}
		ddl := strings.HasPrefix(t.BatchID, DDLBatchPrefix)
		large := core.IsLargeTxn(len(t.Ops), t.PlainBytes,
			s.cfg.LargeTxnRows, s.cfg.LargeTxnBytes)
		if len(items) > 0 && (ddl || large || hasDDL || hasLarge) {
			break
		}
		items = append(items, &TxnItem{
			BatchID:    t.BatchID,
			Ops:        t.Ops,
			CommitFile: t.CommitFile,
			CommitPos:  t.CommitPos,
			PlainBytes: t.PlainBytes,
		})
		bytes += t.PlainBytes
		hasDDL = hasDDL || ddl
		hasLarge = hasLarge || large
		if hasDDL || hasLarge {
			break
		}
		if len(items) >= s.cfg.BatchMaxTxns || bytes >= s.cfg.BatchMaxBytes {
			break
		}
	}
	if len(items) == 0 {
		s.updateSpoolMetrics()
		return nil
	}

	if s.cfg.BatchMerge && len(items) > 1 && !hasDDL && !hasLarge {
		Log("落库合并批 %d 个事务，到 %s:%d",
			len(items), items[len(items)-1].CommitFile, items[len(items)-1].CommitPos)
		if err := s.applier.PushMerged(items); err != nil {
			return err
		}
	} else {
		for _, it := range items {
			large := core.IsLargeTxn(len(it.Ops), it.PlainBytes,
				s.cfg.LargeTxnRows, s.cfg.LargeTxnBytes)
			if large {
				Log("落库大事务 %s（%d 行，%d 字节）", it.BatchID, len(it.Ops), it.PlainBytes)
			}
			if err := s.applier.PushOne(it.BatchID, it.Ops, it.CommitFile, it.CommitPos, large); err != nil {
				return err
			}
		}
	}

	last := items[len(items)-1]
	// 与 setpos 互斥：删文件 + 写 progress.json 必须原子，否则 setpos 刚写的新
	// 位点可能被消费者迟到的旧位点覆盖。
	s.applyMu.Lock()
	for _, it := range items {
		s.spool.Remove(it.CommitFile, it.CommitPos)
	}
	if err := s.progress.Save(last.CommitFile, last.CommitPos, last.BatchID); err != nil {
		LogErr("保存落库位点失败：%v", err)
	}
	s.applyMu.Unlock()
	CurrentStats.Inc("batches", int64(len(items)))
	s.alert.onSuccess()
	s.updateSpoolMetrics()
	return nil
}

func (s *Subscriber) applyPollInterval() time.Duration {
	ms := s.cfg.BatchLingerMS / 5
	if ms < 20 {
		ms = 20
	}
	return time.Duration(ms) * time.Millisecond
}

func (s *Subscriber) updateSpoolMetrics() {
	n, bytes := s.spool.Stats()
	Metrics.Set("cdc_source_spool_txns", nil, float64(n))
	Metrics.Set("cdc_source_spool_bytes", nil, float64(bytes))
	Metrics.Set("cdc_source_pending_txns", nil, float64(n))
}

// SpoolStats 供 cdcctl 状态展示。
func (s *Subscriber) SpoolStats() (int, int64) { return s.spool.Stats() }

// Drain 停机时等待消费者排空；超时的数据留在 spool，下次启动继续。
func (s *Subscriber) Drain(timeout time.Duration) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if n, _ := s.spool.Stats(); n == 0 {
			return
		}
		select {
		case <-s.consumerDone:
			return
		case <-time.After(200 * time.Millisecond):
		}
	}
	if n, _ := s.spool.Stats(); n > 0 {
		LogWarn("停机排空超时：%d 个事务留在本地缓存，下次启动继续落库", n)
	}
}

// WaitConsumer 等待消费者退出（取消上下文后）。
func (s *Subscriber) WaitConsumer(timeout time.Duration) {
	select {
	case <-s.consumerDone:
	case <-time.After(timeout):
		LogWarn("落库消费者未在 %s 内退出", timeout)
	}
}
