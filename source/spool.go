package source

// 本地事务缓存：把「已读出、但还没被接收端确认」的事务落盘，网络恢复后
// 优先本地重放。生产源库（PolarDB）binlog 只保留 4 份，更早的归档后读不到
// ——内存里未推送的批一旦因重启丢失、又无法从源库重读，就是数据永久丢失，
// 所以必须落盘、确认后再删。缓存的是解出并归一化后的事务（JSON 文本）而非
// binlog 原始字节，免二次解析；只缓存未确认那一小段，磁盘占用正常接近 0。
// 文件布局：<spool>/<file>-<pos>.json，每事务一个文件，文件名带位点、
// 按名排序即按位点排序；写入用「临时文件 + 原子改名」，避免读到半截文件。

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	core "github.com/alexwalt/gocdc-mysql-sync/common"
)

// SpooledTxn 一个落盘的事务。
type SpooledTxn struct {
	BatchID    string `json:"batch_id"`
	CommitFile string `json:"commit_file"`
	CommitPos  int64  `json:"commit_pos"`
	PlainBytes int    `json:"plain_bytes"`
	Ops        []Rec  `json:"ops"`
	WrittenAt  string `json:"written_at"`
}

// Spool tap 侧事务缓存。所有方法都对 nil 接收者安全（未启用时直接返回），
// 调用点不用处处判空——漏一处就是 nil panic。
type Spool struct {
	dir      string
	keepDur  time.Duration
	maxBytes int64

	mu sync.Mutex
}

// NewSpool 创建缓存。dir 为空表示不启用（返回 nil）。keepDur 超期自动清理
// （按 PolarDB 保留期选 24 小时）；maxBytes 兜底防写满磁盘，<=0 不限制。
func NewSpool(dir string, keepDur time.Duration, maxBytes int64) *Spool {
	if strings.TrimSpace(dir) == "" {
		return nil
	}
	return &Spool{dir: dir, keepDur: keepDur, maxBytes: maxBytes}
}

// Enabled 是否启用。
func (sp *Spool) Enabled() bool { return sp != nil && sp.dir != "" }

// spoolFileName 把位点变成文件名。位点里的冒号部分文件系统不能用，
// 改成 "文件-v位点.json"：天然按文件名排序即按位点排序（前提是 binlog
// 序号补零，MySQL 默认就是）。
func spoolFileName(file string, pos int64) string {
	safe := strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9',
			r == '-', r == '_', r == '.':
			return r
		}
		return '-'
	}, file)
	return fmt.Sprintf("%s-%020d.json", safe, pos)
}

// parseSpoolFileName 从文件名解析位点。不是缓存文件时返回 false。
func parseSpoolFileName(name string) (string, int64, bool) {
	if !strings.HasSuffix(name, ".json") {
		return "", 0, false
	}
	base := strings.TrimSuffix(name, ".json")
	i := strings.LastIndexByte(base, '-')
	if i <= 0 {
		return "", 0, false
	}
	pos, err := strconv.ParseInt(base[i+1:], 10, 64)
	if err != nil {
		return "", 0, false
	}
	return base[:i], pos, true
}

// Write 落盘一个事务。已存在则覆盖（重放时同一事务可能被写多次）。
func (sp *Spool) Write(t *TxnItem) error {
	if !sp.Enabled() || t == nil {
		return nil
	}
	sp.mu.Lock()
	defer sp.mu.Unlock()

	if err := os.MkdirAll(sp.dir, 0o755); err != nil {
		return fmt.Errorf("建缓存目录失败：%w", err)
	}

	st := SpooledTxn{
		BatchID:    t.BatchID,
		CommitFile: t.CommitFile,
		CommitPos:  t.CommitPos,
		PlainBytes: t.PlainBytes,
		Ops:        t.Ops,
		WrittenAt:  time.Now().Format("2006-01-02 15:04:05"),
	}
	b, err := json.Marshal(&st)
	if err != nil {
		return fmt.Errorf("序列化事务失败：%w", err)
	}

	final := filepath.Join(sp.dir, spoolFileName(t.CommitFile, t.CommitPos))
	tmp := final + ".tmp"

	// 先写临时文件、fsync 后原子改名：避免重放线程读到写了一半的 JSON；
	// read.json 会在这之后推进，文件没落盘就推进读取位点等于说谎。
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("写缓存失败：%w", err)
	}
	if _, err := f.Write(b); err != nil {
		f.Close()
		os.Remove(tmp)
		return fmt.Errorf("写缓存失败：%w", err)
	}
	if err := f.Sync(); err != nil {
		f.Close()
		os.Remove(tmp)
		return fmt.Errorf("缓存 fsync 失败：%w", err)
	}
	if err := f.Close(); err != nil {
		os.Remove(tmp)
		return fmt.Errorf("缓存关闭失败：%w", err)
	}
	if err := os.Rename(tmp, final); err != nil {
		os.Remove(tmp)
		return fmt.Errorf("缓存落盘改名失败：%w", err)
	}
	return nil
}

// List 列出所有缓存事务，按位点升序。解析失败的文件跳过并记日志——
// 单个文件坏掉不该阻断整体重放。
func (sp *Spool) List() ([]*SpooledTxn, error) {
	if !sp.Enabled() {
		return nil, nil
	}
	sp.mu.Lock()
	defer sp.mu.Unlock()

	entries, err := os.ReadDir(sp.dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}

	type item struct {
		file string
		pos  int64
		path string
	}
	var items []item
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		f, pos, ok := parseSpoolFileName(e.Name())
		if !ok {
			continue
		}
		items = append(items, item{file: f, pos: pos, path: filepath.Join(sp.dir, e.Name())})
	}

	// 按 (文件, 位点) 排序：先文件序再位点序，跨 binlog 文件也正确
	sort.Slice(items, func(i, j int) bool {
		if items[i].file != items[j].file {
			return items[i].file < items[j].file
		}
		return items[i].pos < items[j].pos
	})

	out := make([]*SpooledTxn, 0, len(items))
	for _, it := range items {
		b, err := os.ReadFile(it.path)
		if err != nil {
			LogErr("读缓存 %s 失败：%v", it.path, err)
			continue
		}
		var st SpooledTxn
		if err := json.Unmarshal(b, &st); err != nil {
			LogErr("解析缓存 %s 失败：%v", it.path, err)
			continue
		}
		out = append(out, &st)
	}
	return out, nil
}

// Remove 删除一个已确认的缓存。失败不返回错误：残留文件不影响正确性，
// 重放时接收端幂等会丢掉重复批次。
func (sp *Spool) Remove(file string, pos int64) {
	if !sp.Enabled() {
		return
	}
	sp.mu.Lock()
	defer sp.mu.Unlock()
	p := filepath.Join(sp.dir, spoolFileName(file, pos))
	if err := os.Remove(p); err != nil && !os.IsNotExist(err) {
		LogErr("删除缓存 %s 失败：%v", p, err)
	}
}

// RemoveUpTo 删除位点及之前的所有缓存（位点推进后调用）。比逐个 Remove
// 可靠：位点推进意味着之前的事务都已确认，一次扫过去全清掉。
func (sp *Spool) RemoveUpTo(file string, pos int64) {
	if !sp.Enabled() {
		return
	}
	sp.mu.Lock()
	defer sp.mu.Unlock()

	entries, err := os.ReadDir(sp.dir)
	if err != nil {
		return
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		f, p, ok := parseSpoolFileName(e.Name())
		if !ok {
			continue
		}
		if f < file || (f == file && p <= pos) {
			os.Remove(filepath.Join(sp.dir, e.Name()))
		}
	}
}

// Cleanup 按保留期与大小上限清理：先删超过 keepDur 的，再按总大小超
// maxBytes 从旧到新删。由后台 goroutine 定期调用，不占推送路径。
func (sp *Spool) Cleanup() (removed int, err error) {
	if !sp.Enabled() {
		return 0, nil
	}
	sp.mu.Lock()
	defer sp.mu.Unlock()

	entries, err := os.ReadDir(sp.dir)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, err
	}

	type entry struct {
		path string
		file string
		pos  int64
		size int64
		age  time.Duration
	}
	var list []entry
	now := time.Now()
	var total int64
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		f, p, ok := parseSpoolFileName(e.Name())
		if !ok {
			continue
		}
		fi, err := e.Info()
		if err != nil {
			continue
		}
		list = append(list, entry{
			path: filepath.Join(sp.dir, e.Name()),
			file: f, pos: p, size: fi.Size(), age: now.Sub(fi.ModTime()),
		})
		total += fi.Size()
	}

	// 按位点从旧到新
	sort.Slice(list, func(i, j int) bool {
		if list[i].file != list[j].file {
			return list[i].file < list[j].file
		}
		return list[i].pos < list[j].pos
	})

	// 1) 超期删除
	for _, it := range list {
		if sp.keepDur > 0 && it.age > sp.keepDur {
			if os.Remove(it.path) == nil {
				removed++
				total -= it.size
			}
		}
	}

	// 2) 超大小从旧到新删
	if sp.maxBytes > 0 {
		for _, it := range list {
			if total <= sp.maxBytes {
				break
			}
			if os.Remove(it.path) == nil {
				removed++
				total -= it.size
			}
		}
	}
	return removed, nil
}

// SpoolStats 返回缓存文件数与字节数（同 Stats，语义更明确）。
func (sp *Spool) Clear() error {
	if !sp.Enabled() {
		return nil
	}
	txns, err := sp.List()
	if err != nil {
		return err
	}
	for _, t := range txns {
		sp.Remove(t.CommitFile, t.CommitPos)
	}
	return nil
}

// Stats 返回缓存统计，供 /metrics 与排障使用。
func (sp *Spool) Stats() (count int, bytes int64) {
	if !sp.Enabled() {
		return 0, 0
	}
	sp.mu.Lock()
	defer sp.mu.Unlock()

	entries, err := os.ReadDir(sp.dir)
	if err != nil {
		return 0, 0
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		if _, _, ok := parseSpoolFileName(e.Name()); !ok {
			continue
		}
		fi, err := e.Info()
		if err != nil {
			continue
		}
		count++
		bytes += fi.Size()
	}
	return count, bytes
}

// ensure core 被使用（OrderedRec 需要），避免 import 未使用。
var _ = core.MarshalCanonical

// replaySpool 把本地缓存里的事务补发给接收端，启动时与断线重连时调用。
// 逐条推送而不是合并批：量不大；逐条清缓存，中途失败时已成功部分不用重推；
// 也不用管合并批的冲突分组逻辑。推送成功后立刻删缓存，删失败不影响正确性
// ——下次启动会再推，接收端按 batch_id 幂等丢掉重复。
//
// 返回错误表示有事务推不出去，调用方应放弃本次启动（位点不推进）。
// 不能带着未补发的缓存去读新 binlog：新事务会盖过旧位点，缓存数据永久悬空。
func (s *Subscriber) replaySpool(ctx context.Context) error {
	if !s.spool.Enabled() {
		return nil
	}

	txns, err := s.spool.List()
	if err != nil {
		// 列不出来（目录权限等）不阻断启动，但要让人看见
		LogErr("读取本地缓存失败：%v", err)
		return nil
	}
	if len(txns) == 0 {
		return nil
	}

	count, bytes := s.spool.Stats()
	Log("发现本地缓存 %d 个事务（%d 字节），先补发落库", count, bytes)
	Metrics.Set("cdc_source_spool_txns", nil, float64(count))

	replayed := 0
	for _, t := range txns {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		// 跳过已被位点覆盖的（可能是删除失败的残留）。位点优先取内存里的
		// resumePoint（startOnce 中已设置），为空（重启后第一次补发）回落到 progress 文件。
		curFile, curPos := s.resumePoint()
		if curFile == "" && s.progress != nil {
			if pd, err := s.progress.Load(); err == nil && pd != nil {
				curFile, curPos = pd.BinlogFile, pd.BinlogPos
			}
		}
		if curFile != "" {
			if t.CommitFile < curFile || (t.CommitFile == curFile && t.CommitPos <= curPos) {
				s.spool.Remove(t.CommitFile, t.CommitPos)
				continue
			}
		}

		item := &TxnItem{
			BatchID:    t.BatchID,
			Ops:        t.Ops,
			CommitFile: t.CommitFile,
			CommitPos:  t.CommitPos,
			PlainBytes: t.PlainBytes,
		}
		if err := s.commitTxn(t.CommitFile, t.CommitPos, t.Ops,
			t.PlainBytes, t.BatchID); err != nil {
			Metrics.Set("cdc_source_spool_txns", nil, float64(count-replayed))
			return fmt.Errorf("补发本地缓存失败（位点 %s:%d，已补 %d/%d）：%w",
				t.CommitFile, t.CommitPos, replayed, count, err)
		}
		s.spool.Remove(item.CommitFile, item.CommitPos)
		replayed++
	}

	Metrics.Set("cdc_source_spool_txns", nil, 0)
	Log("本地缓存补发完成：%d 个事务", replayed)

	// 补发完做一次清理，顺手把超期/超量的残留删掉
	if n, err := s.spool.Cleanup(); err != nil {
		LogErr("清理本地缓存失败：%v", err)
	} else if n > 0 {
		Log("清理本地缓存 %d 个残留文件", n)
	}
	return nil
}

// StartSpoolCleaner 起后台协程定期清理缓存。清理不占推送路径：网络断着时
// 推送路径本来就在忙重试，不该再等磁盘扫描。
func StartSpoolCleaner(ctx context.Context, s *Subscriber) {
	if s == nil || !s.spool.Enabled() {
		return
	}
	go func() {
		t := time.NewTicker(10 * time.Minute)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				if n, err := s.spool.Cleanup(); err != nil {
					LogErr("清理本地缓存失败：%v", err)
				} else if n > 0 {
					Log("清理本地缓存 %d 个文件", n)
				}
				count, bytes := s.spool.Stats()
				Metrics.Set("cdc_source_spool_txns", nil, float64(count))
				Metrics.Set("cdc_source_spool_bytes", nil, float64(bytes))
			}
		}
	}()
}
