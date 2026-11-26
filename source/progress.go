package source

// 位点持久化与本地留档。
//
// 位点写本地文件（progress.json），不写源库——采集端对源库只有读权限，
// 这是刻意的权限设计。本地文件在容器卷上，重启后能从正确位置续读。

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// Progress 位点持久化。
type Progress struct {
	path string
	mu   sync.Mutex
}

// ProgressData 位点文件结构。
type ProgressData struct {
	BinlogFile string `json:"binlog_file"`
	BinlogPos  int64  `json:"binlog_pos"`
	BatchID    string `json:"batch_id"`
	UpdatedAt  string `json:"updated_at"`
}

// NewProgress 构造。dir 是输出目录。
func NewProgress(dir string) *Progress {
	return &Progress{path: filepath.Join(dir, "progress.json")}
}

// NewReadProgress 读取位点 read.json：只表示「已读出并 fsync 到本地缓存」，
// 与 progress.json（已成功落库）分开。目标库失联时 read.json 继续前进，
// progress.json 不动。
func NewReadProgress(dir string) *Progress {
	return &Progress{path: filepath.Join(dir, "read.json")}
}

// CheckWritable 启动自检：输出目录必须可写。等第一次 Save 才发现就晚了——
// 写不进去时推送仍正常、只有零星 ERROR，重启才暴露，且目录不可写等于每次
// 重启都从头重放 binlog。非 root 运行时挂载目录默认属 root（755 不可写），
// 部署必须先 chown/chmod，这是硬性前置条件。
func (p *Progress) CheckWritable() error {
	dir := filepath.Dir(p.path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("创建输出目录 %s 失败：%w", dir, err)
	}
	probe := filepath.Join(dir, ".write-probe")
	f, err := os.OpenFile(probe, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("输出目录 %s 不可写（%w）。位点文件必须能写，否则重启会从"+
			"旧位点重放。容器以非 root 用户运行时，需要先给挂载目录授权："+
			"chown -R 10001:10001 %s", dir, err, dir)
	}
	f.Close()
	os.Remove(probe)
	return nil
}

// Load 读位点。文件不存在或损坏时返回零值（由调用方决定起点）。
func (p *Progress) Load() (*ProgressData, error) {
	raw, err := os.ReadFile(p.path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var d ProgressData
	if err := json.Unmarshal(raw, &d); err != nil {
		// 损坏文件不能当正常起点继续读，返回错误让调用方显式指定起点或拒绝启动。
		return nil, fmt.Errorf("位点文件损坏（%s）：%w", p.path, err)
	}
	return &d, nil
}

// Save 保存位点。用「临时文件 + 原子改名」：直接覆盖写写一半断电会留下
// 半个 JSON，下次启动解析失败、位点丢失。
func (p *Progress) Save(file string, pos int64, batchID string) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	d := ProgressData{
		BinlogFile: file,
		BinlogPos:  pos,
		BatchID:    batchID,
		UpdatedAt:  time.Now().Format("2006-01-02 15:04:05"),
	}
	raw, err := json.Marshal(d)
	if err != nil {
		return err
	}
	tmp := p.path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(raw); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	// fsync：断电后不能留下空文件——解析失败会退回起点，整库重放。
	if err := f.Sync(); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, p.path)
}

// --- 本地留档 ---

var (
	localMu  sync.Mutex
	localFh  *os.File
	localDir string
)

// InitLocalSink 打开本地留档文件。留档用于排障回看，不做持久化保证——
// 写失败不影响主链路。
func InitLocalSink(dir string, enabled bool) error {
	// 关闭时直接返回成功，不碰文件系统：CDC_LOCAL_WRITE=0 时若仍去 open，
	// 非 root 身份权限不够会 permission denied，可选功能变成启动前置条件。
	if !enabled {
		return nil
	}
	localMu.Lock()
	defer localMu.Unlock()
	if localFh != nil {
		return nil
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	localDir = dir
	name := fmt.Sprintf("cdc-%s.jsonl", time.Now().Format("20060102"))
	f, err := os.OpenFile(filepath.Join(dir, name),
		os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	localFh = f
	return nil
}

// LocalSink 追加一行到留档文件。写失败静默忽略。
func LocalSink(line []byte) {
	localMu.Lock()
	defer localMu.Unlock()
	if localFh == nil {
		return
	}
	localFh.Write(line)
	localFh.Write([]byte("\n"))
}

// CloseLocalSink 关闭留档文件。
func CloseLocalSink() {
	localMu.Lock()
	defer localMu.Unlock()
	if localFh != nil {
		localFh.Sync()
		localFh.Close()
		localFh = nil
	}
}

// UpdatePosMetrics 把位点写进指标。连上就写一次，否则重启后到第一个事务前
// 位点一直是 0，看板会误报「采集端挂了」。
func UpdatePosMetrics(file string, pos int64) {
	Metrics.Set("cdc_source_binlog_file_num", nil, float64(FileNumber(file)))
	Metrics.Set("cdc_source_binlog_pos", nil, float64(pos))
}

// FileNumber 从 binlog 文件名取序号（mysql-bin.000030 -> 30），供看板画进度；取不到返回 0。
func FileNumber(name string) int {
	n := 0
	found := false
	for i := len(name) - 1; i >= 0; i-- {
		c := name[i]
		if c < '0' || c > '9' {
			break
		}
		found = true
		n += int(c-'0') * pow10(len(name)-1-i)
	}
	if !found {
		return 0
	}
	return n
}

func pow10(e int) int {
	r := 1
	for i := 0; i < e; i++ {
		r *= 10
	}
	return r
}
