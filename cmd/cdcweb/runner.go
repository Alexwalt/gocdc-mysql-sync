package main

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	runnerAddress      = "127.0.0.1:19182"
	managedControlPort = "19183"
	runnerStateFile    = "task.json"
)

type endpoint struct {
	Host     string `json:"host"`
	Port     int    `json:"port"`
	User     string `json:"user"`
	Password string `json:"password"`
	TLS      bool   `json:"tls"`
}

func (e endpoint) address() string { return net.JoinHostPort(e.Host, fmt.Sprint(e.Port)) }

type connectionPair struct {
	ID        string   `json:"id"`
	Name      string   `json:"name"`
	Source    endpoint `json:"source"`
	Target    endpoint `json:"target"`
	Schemas   []string `json:"schemas"`
	Connector string   `json:"connector,omitempty"`
	MetaDB    string   `json:"meta_db"`
	ServerID  uint32   `json:"server_id"`
}

type jobSpec struct {
	CompareChunk     int          `json:"compare_chunk"`
	CompareDelayMS   int          `json:"compare_delay_ms"`
	Name             string       `json:"name"`
	SourceID         string       `json:"source_id"`
	TargetID         string       `json:"target_id"`
	ReadMiB          int          `json:"read_mib"`
	ReplaceFull      bool         `json:"replace_full"`
	WriteMiB         int          `json:"write_mib"`
	WriteConcurrency int          `json:"write_concurrency"`
	DDLReview        bool         `json:"ddl_review"`
	Schedule         taskSchedule `json:"schedule"`
	Pair             string       `json:"pair"`
	Schema           string       `json:"schema"`
	Tables           []string     `json:"tables"`
	Mode             string       `json:"mode"`
	File             string       `json:"file"`
	Position         int64        `json:"position"`
}

type schemaAudit struct {
	At     time.Time `json:"at"`
	Actor  string    `json:"actor"`
	SQL    string    `json:"sql"`
	Result string    `json:"result"`
}

type managedJob struct {
	Approvals []schemaAudit `json:"approvals,omitempty"`
	jobSpec
	ID                     string      `json:"id"`
	State                  string      `json:"state"`
	Phase                  string      `json:"phase"`
	Error                  string      `json:"error,omitempty"`
	LastSlot               time.Time   `json:"last_slot,omitempty"`
	Source                 string      `json:"source"`
	Target                 string      `json:"target"`
	CreatedAt              time.Time   `json:"created_at"`
	UpdatedAt              time.Time   `json:"updated_at"`
	ImportAttempted        bool        `json:"import_attempted,omitempty"`
	SnapshotBytes          int64       `json:"snapshot_bytes,omitempty"`
	TransferBytes          int64       `json:"transfer_bytes,omitempty"`
	TransferTotal          int64       `json:"transfer_total,omitempty"`
	SnapshotImported       bool        `json:"snapshot_imported,omitempty"`
	Checkpoint             *checkpoint `json:"checkpoint,omitempty"`
	runUntil               time.Time
	ActiveWriteConcurrency int           `json:"active_write_concurrency,omitempty"`
	Worker                 *workerStatus `json:"worker,omitempty"`
}

type jobRunner struct {
	notifier          *notificationService
	store             *documentStore
	comparisons       map[string]comparisonRun
	ctx               context.Context
	transferBytes     atomic.Int64
	transferTotal     atomic.Int64
	activeReadRate    atomic.Int64
	activeWriteRate   atomic.Int64
	activeConcurrency int
	root              string
	token             string
	pairs             map[string]connectionPair
	dataSources       map[string]dataSource
	networks          []netip.Prefix
	client            *http.Client
	mu                sync.Mutex
	jobs              map[string]managedJob
	active            string
	workerCancel      context.CancelFunc
	wg                sync.WaitGroup
}

var (
	sqlIdentifier = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]{0,63}$`)
	binlogName    = regexp.MustCompile(`^[a-zA-Z0-9_-][a-zA-Z0-9_.-]{0,127}[.][0-9]+$`)
	managedJobsID = regexp.MustCompile(`^job-[0-9a-f]{20}$`)
)

func newRunner(ctx context.Context, root, token, pairFile string) (*jobRunner, error) {
	if root == "" || len(token) < 24 {
		return nil, errors.New("runner requires state directory, connection profiles and a random control token")
	}
	var profiles []connectionPair
	if pairFile != "" {
		raw, err := os.ReadFile(pairFile)
		if err != nil {
			return nil, err
		}
		if err = json.Unmarshal(raw, &profiles); err != nil {
			return nil, fmt.Errorf("invalid connection profiles: %w", err)
		}
	}
	m := &jobRunner{ctx: ctx, root: root, token: token, pairs: map[string]connectionPair{}, jobs: map[string]managedJob{},
		client: &http.Client{Timeout: 4 * time.Second, CheckRedirect: refuseRedirect, Transport: &http.Transport{}}}
	store, err := openOptionalDocumentStore()
	if err != nil {
		return nil, err
	}
	m.store = store
	for _, pair := range profiles {
		if !taskID.MatchString(pair.ID) || pair.Name == "" || m.pairs[pair.ID].ID != "" ||
			!sqlIdentifier.MatchString(pair.MetaDB) || pair.ServerID == 0 ||
			pair.Source.address() == pair.Target.address() || len(pair.Schemas) == 0 || pair.driver() == nil {
			return nil, errors.New("invalid connection profile")
		}
		for _, e := range []endpoint{pair.Source, pair.Target} {
			if e.Host == "" || strings.HasPrefix(e.Host, "-") || e.Port < 1 || e.Port > 65535 || e.User == "" || e.Password == "" {
				return nil, errors.New("invalid MySQL endpoint")
			}
		}
		for _, schema := range pair.Schemas {
			if !validSchema(schema) || strings.EqualFold(schema, pair.MetaDB) {
				return nil, errors.New("invalid permitted schema")
			}
		}
		m.pairs[pair.ID] = pair
	}
	if err := m.loadComparisons(); err != nil {
		return nil, err
	}
	if err := m.loadDataSources(); err != nil {
		return nil, err
	}
	if m.store != nil {
		err := m.store.each("jobs", func(id string, raw []byte) error {
			var job managedJob
			if err := json.Unmarshal(raw, &job); err != nil || job.ID != id {
				return fmt.Errorf("invalid persisted task %s", id)
			}
			if job.State == "running" || job.State == "starting" || job.State == "stopping" {
				job.State = "interrupted"
				if err := m.store.put("jobs", id, job); err != nil {
					return err
				}
			}
			m.jobs[id] = job
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		id := entry.Name()
		if !entry.IsDir() || !managedJobsID.MatchString(id) {
			continue
		}
		data, err := os.ReadFile(filepath.Join(root, id, runnerStateFile))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, err
		}
		var job managedJob
		if err := json.Unmarshal(data, &job); err != nil || job.ID != id {
			return nil, fmt.Errorf("invalid persisted task %s", id)
		}
		if job.State == "running" || job.State == "starting" || job.State == "stopping" {
			job.State = "interrupted"
			if err := m.persist(job); err != nil {
				return nil, err
			}
			continue
		}
		if _, exists := m.jobs[id]; !exists {
			m.jobs[id] = job
			if m.store != nil {
				if err := m.store.put("jobs", id, job); err != nil {
					return nil, err
				}
			}
		}
	}
	return m, nil
}

func validSchema(schema string) bool {
	return sqlIdentifier.MatchString(schema) && !slices.Contains([]string{"mysql", "sys", "information_schema", "performance_schema"}, strings.ToLower(schema))
}

// save runs with the scheduler lock held, except while loading before it starts.
func (m *jobRunner) save(job managedJob) error {
	job.UpdatedAt = time.Now()
	if m.store != nil {
		if err := m.store.put("jobs", job.ID, job); err != nil {
			return err
		}
	}
	return m.persist(job)
}

func (m *jobRunner) persist(job managedJob) error {
	job.UpdatedAt = time.Now()
	if err := writeJobState(filepath.Join(m.root, job.ID), job); err != nil {
		return err
	}
	m.jobs[job.ID] = job
	return nil
}

func writeJobState(dir string, job managedJob) error {
	return writeJSONAtomically(dir, runnerStateFile, job)
}

func writeJSONAtomically(dir, name string, value any) error {
	f, err := os.CreateTemp(dir, ".task-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	if err := json.NewEncoder(f).Encode(value); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(f.Name(), filepath.Join(dir, name)); err != nil {
		return err
	}
	directory, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer directory.Close()
	return directory.Sync()
}

const limitsMessage = "吞吐须为 0–500 MiB/s，增量写入并发须为 1–16"

func limitsValid(read, write, concurrency int) bool {
	return read >= 0 && read <= 500 && write >= 0 && write <= 500 && concurrency >= 1 && concurrency <= 16
}

func (m *jobRunner) validate(spec jobSpec) (connectionPair, error) {
	pair, err := m.pairFor(spec)
	if err != nil {
		return pair, err
	}
	if !limitsValid(spec.ReadMiB, spec.WriteMiB, spec.WriteConcurrency) {
		return pair, errors.New(limitsMessage)
	}
	if err := spec.Schedule.validate(spec.Mode, spec.ReplaceFull); err != nil {
		return pair, err
	}
	if !slices.Contains(pair.Schemas, spec.Schema) {
		return pair, errors.New("数据库不在链路许可范围内")
	}
	if strings.TrimSpace(spec.Name) == "" || len(spec.Name) > 180 {
		return pair, errors.New("请填写任务名称，最多 180 字节")
	}
	if len(spec.Tables) == 0 || len(spec.Tables) > 100 {
		return pair, errors.New("请选择 1–100 张表")
	}
	seen := map[string]bool{}
	for _, table := range spec.Tables {
		name := strings.ToLower(table)
		if !sqlIdentifier.MatchString(table) || seen[name] {
			return pair, errors.New("表名无效或重复")
		}
		seen[name] = true
	}
	if spec.ReplaceFull && spec.Mode != "full" {
		return pair, errors.New("原子覆盖仅用于全量任务")
	}
	switch spec.Mode {
	case "full", "full-incremental":
		if spec.File != "" || spec.Position != 0 {
			return pair, errors.New("全量任务使用一致性快照记录的位点")
		}
	case "incremental":
		if !binlogName.MatchString(spec.File) || spec.Position < 4 || spec.Position > 4294967295 {
			return pair, errors.New("请填写与现有目标数据对应的 Binlog 文件和位置")
		}
	default:
		return pair, errors.New("请选择复制类型")
	}
	return pair, nil
}

func decodeJob(w http.ResponseWriter, r *http.Request) (jobSpec, error) {
	var spec jobSpec
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 32<<10))
	d.DisallowUnknownFields()
	if err := d.Decode(&spec); err != nil || d.Decode(new(any)) != io.EOF {
		return jobSpec{}, errors.New("任务配置格式有误")
	}
	spec.Name = strings.TrimSpace(spec.Name)
	if spec.WriteConcurrency == 0 {
		spec.WriteConcurrency = 1
	}
	return spec, nil
}

func (m *jobRunner) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /jobs", m.listJobs)
	mux.HandleFunc("GET /profiles", m.listProfiles)
	mux.HandleFunc("GET /data-sources", m.listDataSources)
	mux.HandleFunc("POST /data-sources", m.connectDataSource)
	mux.HandleFunc("POST /data-sources/test", m.connectDataSource)
	mux.HandleFunc("DELETE /data-sources/{id}", m.deleteDataSource)
	mux.HandleFunc("GET /data-sources/{id}/catalog", m.catalog)
	mux.HandleFunc("GET /comparisons", m.comparisonsAPI)
	mux.HandleFunc("POST /comparisons", m.comparisonUpload)
	mux.HandleFunc("GET /comparisons/{id}", m.comparisonDetail)
	mux.HandleFunc("DELETE /comparisons/{id}", m.deleteComparison)
	mux.HandleFunc("GET /jobs/{id}/review", m.jobReview)
	mux.HandleFunc("GET /tables", m.listTables)
	mux.HandleFunc("POST /preflight", m.checkJob)
	mux.HandleFunc("POST /jobs", m.createJob)
	mux.HandleFunc("GET /jobs/{id}", m.jobStatus)
	mux.HandleFunc("GET /jobs/{id}/logs", m.jobLogs)
	mux.HandleFunc("POST /jobs/{id}/{action}", m.jobAction)
	mux.HandleFunc("DELETE /jobs/{id}", m.deleteJob)
	digest := sha256.Sum256([]byte(m.token))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		value := sha256.Sum256([]byte(r.Header.Get("X-CDC-Runner-Token")))
		if subtle.ConstantTimeCompare(digest[:], value[:]) != 1 {
			fail(w, 401, "服务认证失败")
			return
		}
		mux.ServeHTTP(w, r)
	})
}

func (m *jobRunner) listProfiles(w http.ResponseWriter, _ *http.Request) {
	type profile struct {
		ID      string   `json:"id"`
		Name    string   `json:"name"`
		Source  string   `json:"source"`
		Target  string   `json:"target"`
		Schemas []string `json:"schemas"`
	}
	out := make([]profile, 0, len(m.pairs))
	for _, p := range m.pairs {
		out = append(out, profile{p.ID, p.Name, p.Source.address(), p.Target.address(), p.Schemas})
	}
	slices.SortFunc(out, func(a, b profile) int { return strings.Compare(a.ID, b.ID) })
	respond(w, 200, out)
}

func (m *jobRunner) listJobs(w http.ResponseWriter, _ *http.Request) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]managedJob, 0, len(m.jobs))
	for _, job := range m.jobs {
		out = append(out, job)
	}
	slices.SortFunc(out, func(a, b managedJob) int { return b.CreatedAt.Compare(a.CreatedAt) })
	respond(w, 200, out)
}

func (m *jobRunner) createJob(w http.ResponseWriter, r *http.Request) {
	spec, err := decodeJob(w, r)
	if err != nil {
		fail(w, 400, err.Error())
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	pair, err := m.validate(spec)
	if err != nil {
		fail(w, 400, err.Error())
		return
	}
	if len(m.jobs) >= 500 {
		fail(w, 409, "任务数量已达上限")
		return
	}
	for _, job := range m.jobs {
		if job.State == "archived" || job.Schema != spec.Schema || job.Target != pair.Target.address() {
			continue
		}
		for _, table := range spec.Tables {
			if slices.Contains(job.Tables, table) {
				fail(w, 409, "目标表已有任务，请先归档旧任务："+job.Name)
				return
			}
		}
	}
	dir, err := os.MkdirTemp(m.root, "draft-")
	if err != nil {
		fail(w, 500, "无法建立任务目录")
		return
	}
	defer os.Remove(dir)
	suffix, err := randomJobID()
	if err != nil {
		fail(w, 500, "无法生成任务编号")
		return
	}
	job := managedJob{jobSpec: spec, ID: suffix, State: "draft", Phase: "pending", Source: pair.Source.address(), Target: pair.Target.address(), CreatedAt: time.Now()}
	if err := os.Rename(dir, filepath.Join(m.root, job.ID)); err != nil {
		fail(w, 500, "无法建立任务目录")
		return
	}
	if err := m.save(job); err != nil {
		fail(w, 500, "无法持久化任务")
		return
	}
	respond(w, 201, job)
}

func (m *jobRunner) jobStatus(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	m.mu.Lock()
	job, ok := m.jobs[id]
	if id == m.active && job.Phase == "incremental" {
		job.ActiveWriteConcurrency = m.activeConcurrency
	}
	if id == m.active && (job.Phase == "exporting" || job.Phase == "importing") {
		job.TransferBytes = m.transferBytes.Load()
		job.TransferTotal = m.transferTotal.Load()
	}
	m.mu.Unlock()
	if !ok {
		fail(w, 404, "任务不存在")
		return
	}
	if job.Phase == "incremental" {
		job.Checkpoint = readJobCheckpoint(filepath.Join(m.root, id))
		if job.State == "running" {
			value, err := m.control(r.Context(), http.MethodGet, "status")
			if err == nil {
				value.LastError = ""
				job.Worker = &value
			}
		}
	}
	respond(w, 200, job)
}

func (m *jobRunner) jobLogs(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	m.mu.Lock()
	_, ok := m.jobs[id]
	m.mu.Unlock()
	if !ok {
		fail(w, 404, "任务不存在")
		return
	}
	f, err := os.Open(filepath.Join(m.root, id, "run.log"))
	if errors.Is(err, os.ErrNotExist) {
		respond(w, 200, map[string]string{"log": ""})
		return
	}
	if err != nil {
		fail(w, 500, "无法读取日志")
		return
	}
	defer f.Close()
	if stat, err := f.Stat(); err == nil && stat.Size() > 32768 {
		_, _ = f.Seek(-32768, io.SeekEnd)
	}
	raw, err := io.ReadAll(io.LimitReader(f, 32768))
	if err != nil {
		fail(w, 500, "无法读取日志")
		return
	}
	respond(w, 200, map[string]string{"log": string(raw)})
}

func (m *jobRunner) jobAction(w http.ResponseWriter, r *http.Request) {
	id, action := r.PathValue("id"), r.PathValue("action")
	m.mu.Lock()
	defer m.mu.Unlock()
	job, ok := m.jobs[id]
	if !ok {
		fail(w, 404, "任务不存在")
		return
	}
	switch action {
	case "start":
		if err := m.startJob(job, time.Time{}); err != nil {
			fail(w, 409, err.Error())
			return
		}
	case "approve":
		pair, err := m.validate(job.jobSpec)
		if err != nil {
			fail(w, 409, err.Error())
			return
		}
		m.approveAndContinue(w, r, job, pair)
		return
	case "stop":
		if m.active != id || job.Phase != "incremental" || job.State != "running" {
			fail(w, 409, "只有运行中的增量任务可以停止")
			return
		}
		job.State = "stopping"
		if err := m.save(job); err != nil {
			fail(w, 500, "无法保存任务状态")
			return
		}
		m.workerCancel()
	case "limits":
		if job.State == "archived" {
			fail(w, 409, "已归档任务不能修改")
			return
		}
		var settings struct {
			Read        *int `json:"read_mib"`
			Write       *int `json:"write_mib"`
			Concurrency *int `json:"write_concurrency"`
		}
		d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 2048))
		d.DisallowUnknownFields()
		if d.Decode(&settings) != nil || d.Decode(new(any)) != io.EOF || settings.Read == nil || settings.Write == nil || settings.Concurrency == nil ||
			!limitsValid(*settings.Read, *settings.Write, *settings.Concurrency) {
			fail(w, 400, limitsMessage)
			return
		}
		job.ReadMiB, job.WriteMiB, job.WriteConcurrency = *settings.Read, *settings.Write, *settings.Concurrency
		if err := m.save(job); err != nil {
			fail(w, 500, "无法保存任务限速")
			return
		}
		if m.active == id {
			m.activeReadRate.Store(int64(job.ReadMiB) * 1048576)
			m.activeWriteRate.Store(int64(job.WriteMiB) * 1048576)
		}
	case "schedule":
		if m.active == id || job.State == "archived" {
			fail(w, 409, "请停止任务后再修改调度")
			return
		}
		var schedule taskSchedule
		d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
		d.DisallowUnknownFields()
		if d.Decode(&schedule) != nil || d.Decode(new(any)) != io.EOF {
			fail(w, 400, "调度配置格式有误")
			return
		}
		if err := schedule.validate(job.Mode, job.ReplaceFull); err != nil {
			fail(w, 400, err.Error())
			return
		}
		job.Schedule = schedule
		if err := m.save(job); err != nil {
			fail(w, 500, "无法保存调度")
			return
		}
	case "archive":
		if m.active == id {
			fail(w, 409, "请先停止任务")
			return
		}
		job.State = "archived"
		if err := m.save(job); err != nil {
			fail(w, 500, "无法归档任务")
			return
		}
	case "pause", "resume":
		if m.active != id || job.Phase != "incremental" || job.State != "running" {
			fail(w, 409, "任务尚未进入增量复制")
			return
		}
		if _, err := m.control(r.Context(), http.MethodPost, action); err != nil {
			fail(w, 502, "增量进程暂未响应")
			return
		}
	default:
		fail(w, 404, "操作不存在")
		return
	}
	respond(w, 200, map[string]bool{"ok": true})
}

func (m *jobRunner) deleteJob(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	m.mu.Lock()
	defer m.mu.Unlock()
	job, ok := m.jobs[id]
	if !ok {
		fail(w, 404, "任务不存在")
		return
	}
	if !canDeleteJob(job, m.active) {
		fail(w, 409, "运行或等待审批的任务不能删除；请先停止")
		return
	}
	dir := filepath.Join(m.root, id)
	if err := os.RemoveAll(dir); err != nil {
		fail(w, 500, "无法删除任务记录")
		return
	}
	delete(m.jobs, id)
	if err := m.store.delete("jobs", id); err != nil {
		fail(w, 500, "无法删除任务记录")
		return
	}
	respond(w, 204, nil)
}

func canDeleteJob(job managedJob, activeID string) bool {
	return activeID != job.ID &&
		slices.Contains([]string{"draft", "failed", "stopped", "interrupted", "completed", "archived"}, job.State)
}

func (m *jobRunner) deleteComparison(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	m.mu.Lock()
	run, ok := m.comparisons[id]
	if ok && (run.State == "running" || m.active == "comparison") {
		m.mu.Unlock()
		fail(w, 409, "对比执行中，等待完成后再删除")
		return
	}
	if !ok {
		m.mu.Unlock()
		fail(w, 404, "对比任务不存在")
		return
	}
	delete(m.comparisons, id)
	m.mu.Unlock()
	if m.store != nil {
		if err := m.store.delete("comparison-runs", id); err != nil {
			fail(w, 500, "无法删除对比记录")
			return
		}
		if err := m.store.delete("comparison-rows", id); err != nil {
			fail(w, 500, "无法删除对比明细")
			return
		}
	}
	dir := m.reportsDirectory()
	if m.store == nil || func() bool {
		if _, err := os.Stat(filepath.Join(dir, id+".run.json")); err == nil {
			return true
		}
		if _, err := os.Stat(filepath.Join(dir, id+".rows.json")); err == nil {
			return true
		}
		return false
	}() {
		_ = os.Remove(filepath.Join(dir, id+".run.json"))
		_ = os.Remove(filepath.Join(dir, id+".rows.json"))
	}
	respond(w, 204, nil)
}

func canStartJob(job managedJob) bool {
	if job.State == "completed" {
		return job.Mode == "full" && job.ReplaceFull
	}
	return slices.Contains([]string{"draft", "failed", "stopped", "interrupted"}, job.State) &&
		(!job.ImportAttempted || job.SnapshotImported)
}

func (m *jobRunner) control(ctx context.Context, method, action string) (workerStatus, error) {
	var status workerStatus
	req, err := http.NewRequestWithContext(ctx, method, "http://127.0.0.1:"+managedControlPort+"/ctl/"+action, nil)
	if err != nil {
		return status, err
	}
	req.Header.Set("X-CDC-Token", m.token)
	res, err := m.client.Do(req)
	if err != nil {
		return status, err
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return status, errors.New("worker control failed")
	}
	err = json.NewDecoder(io.LimitReader(res.Body, 65536)).Decode(&status)
	return status, err
}

func serveRunner(ctx context.Context, notifier *notificationService) error {
	m, err := newRunner(ctx, os.Getenv("CDC_RUNNER_STATE_DIR"), os.Getenv("CDC_RUNNER_TOKEN"), os.Getenv("CDC_RUNNER_PROFILES"))
	if err != nil {
		return err
	}
	m.notifier = notifier
	defer m.wg.Wait()
	go m.schedules()
	listener, err := net.Listen("tcp", runnerAddress)
	if err != nil {
		return err
	}
	defer listener.Close()
	probe, err := net.Listen("tcp", "127.0.0.1:"+managedControlPort)
	if err != nil {
		return err
	}
	probe.Close()
	srv := &http.Server{Handler: m.routes(), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 40 * time.Second, IdleTimeout: 30 * time.Second}
	done := make(chan error, 1)
	go func() { done <- srv.Serve(listener) }()
	log.Printf("task runner listening at %s", runnerAddress)
	select {
	case err = <-done:
	case <-ctx.Done():
	}
	m.mu.Lock()
	if m.workerCancel != nil {
		m.workerCancel()
	}
	m.mu.Unlock()
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdown)
	return err
}

func (m *jobRunner) jobReview(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	job, ok := m.jobs[r.PathValue("id")]
	pair, err := m.validate(job.jobSpec)
	m.mu.Unlock()
	if !ok || job.State != "review" {
		fail(w, 409, "任务未等待审批")
		return
	}
	if err != nil {
		fail(w, 409, err.Error())
		return
	}
	m.schemaApproval(w, r, job, pair, false)
}
