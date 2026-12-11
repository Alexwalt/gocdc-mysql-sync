package main

import (
	"context"
	"embed"
	"encoding/json"
	"io"
	"io/fs"
	"log"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"time"
)

//go:embed ui/*
var assets embed.FS

type checkpoint struct {
	File     string `json:"binlog_file"`
	Position int64  `json:"binlog_pos"`
}

type workerStatus struct {
	OK                  bool        `json:"ok"`
	State               string      `json:"state"`
	LastPos             string      `json:"last_pos"`
	AppliedRows         int64       `json:"applied_rows"`
	RowsTotal           int64       `json:"rows_total"`
	Batches             int64       `json:"batches"`
	SkipDDL             *bool       `json:"skip_ddl"`
	PauseComplete       *bool       `json:"pause_complete,omitempty"`
	Checkpoint          *checkpoint `json:"checkpoint,omitempty"`
	PendingTransactions *int        `json:"pending_txns,omitempty"`
	LastError           string      `json:"last_error,omitempty"`
}

type taskSummary struct {
	ID       string   `json:"id"`
	Name     string   `json:"name"`
	Source   string   `json:"source"`
	Target   string   `json:"target"`
	Tables   []string `json:"tables"`
	Snapshot string   `json:"snapshot,omitempty"`
	Report   bool     `json:"report"`
}

type server struct {
	auth     *authService
	tasks    map[string]task
	locks    map[string]*sync.Mutex
	client   *http.Client
	platform *platform
}

func newServer(auth *authService, tasks map[string]task, platforms ...*platform) http.Handler {
	s := &server{auth: auth, tasks: tasks, locks: make(map[string]*sync.Mutex),
		client: &http.Client{Timeout: 4 * time.Second, CheckRedirect: refuseRedirect,
			Transport: &http.Transport{Proxy: nil}}}
	if len(platforms) > 0 {
		s.platform = platforms[0]
	}
	for id := range tasks {
		s.locks[id] = new(sync.Mutex)
	}
	mux := http.NewServeMux()
	if auth != nil {
		if auth.localDigest != nil {
			mux.HandleFunc("POST /auth/local/login", auth.localLogin)
		} else {
			mux.HandleFunc("GET /auth/oidc/login", auth.login)
			mux.HandleFunc("GET /auth/oidc/callback", auth.callback)
		}
		mux.HandleFunc("POST /auth/logout", auth.logout)
	}
	mux.HandleFunc("GET /api/session", s.protected(func(w http.ResponseWriter, r *http.Request, user session) { respond(w, 200, user) }))
	mux.HandleFunc("GET /api/tasks", s.protected(s.list))
	if s.platform != nil {
		mux.HandleFunc("GET /api/managed/{path...}", s.protected(s.managed))
		mux.HandleFunc("POST /api/managed/{path...}", s.protected(s.managed))
		mux.HandleFunc("DELETE /api/managed/{path...}", s.protected(s.managed))
		mux.HandleFunc("GET /api/settings/accounts", s.protected(s.platform.accountsAPI))
		mux.HandleFunc("DELETE /api/settings/accounts/{id}", s.protected(func(w http.ResponseWriter, r *http.Request, u session) {
			if s.auth.sameOrigin(w, r) {
				s.platform.accountsAPI(w, r, u)
			}
		}))
		mux.HandleFunc("POST /api/settings/accounts/{id}/role", s.protected(func(w http.ResponseWriter, r *http.Request, u session) {
			if s.auth.sameOrigin(w, r) {
				s.platform.accountsAPI(w, r, u)
			}
		}))
		mux.HandleFunc("POST /api/settings/local-password", s.protected(func(w http.ResponseWriter, r *http.Request, u session) {
			if s.auth.sameOrigin(w, r) {
				s.platform.localPasswordAPI(w, r, u)
			}
		}))
		mux.HandleFunc("GET /api/settings/dingtalk", s.protected(s.platform.dingtalk))
		mux.HandleFunc("DELETE /api/settings/dingtalk/{id}", s.protected(func(w http.ResponseWriter, r *http.Request, u session) {
			if s.auth.sameOrigin(w, r) {
				s.platform.dingtalk(w, r, u)
			}
		}))
		mux.HandleFunc("POST /api/settings/dingtalk/{verb}", s.protected(func(w http.ResponseWriter, r *http.Request, u session) {
			if s.auth.sameOrigin(w, r) {
				s.platform.dingtalk(w, r, u)
			}
		}))
		mux.HandleFunc("GET /api/settings/oidc", s.protected(s.platform.oidc))
		mux.HandleFunc("POST /api/settings/oidc/{verb}", s.protected(func(w http.ResponseWriter, r *http.Request, u session) {
			if s.auth.sameOrigin(w, r) {
				s.platform.oidc(w, r, u)
			}
		}))
	}
	mux.HandleFunc("GET /api/tasks/{id}/status", s.protected(s.status))
	mux.HandleFunc("GET /api/tasks/{id}/report", s.protected(s.report))
	mux.HandleFunc("POST /api/tasks/{id}/{action}", s.protected(s.action))
	ui, _ := fs.Sub(assets, "ui")
	files := http.FileServerFS(ui)
	for _, path := range []string{"/{$}", "/app.js", "/style.css", "/gocdc-icon.png"} {
		mux.Handle("GET "+path, files)
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("Content-Security-Policy", "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self'; connect-src 'self'; base-uri 'none'; form-action 'self'; frame-ancestors 'none'")
		mux.ServeHTTP(w, r)
	})
}

func respond(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func fail(w http.ResponseWriter, code int, message string) {
	respond(w, code, map[string]string{"error": message})
}

func (s *server) protected(next func(http.ResponseWriter, *http.Request, session)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.auth == nil {
			fail(w, 503, "管理台已部署，等待登记 Passport 登录客户端")
			return
		}
		user, ok := s.auth.current(r)
		if !ok {
			if s.auth.localDigest != nil {
				respond(w, http.StatusUnauthorized, map[string]string{"error": "请使用本地管理员登录", "login": "local"})
				return
			}
			fail(w, 401, "请通过 Passport 登录")
			return
		}
		next(w, r, user)
	}
}

func (s *server) list(w http.ResponseWriter, _ *http.Request, _ session) {
	tasks := make([]taskSummary, 0, len(s.tasks))
	for _, entry := range s.tasks {
		tasks = append(tasks, taskSummary{entry.ID, entry.Name, entry.Source, entry.Target, entry.Tables, entry.Snapshot, entry.Report != ""})
	}
	slices.SortFunc(tasks, func(a, b taskSummary) int { return strings.Compare(a.ID, b.ID) })
	respond(w, 200, tasks)
}

func (s *server) worker(ctx context.Context, entry task, method, action string) (workerStatus, bool) {
	var status workerStatus
	req, err := http.NewRequestWithContext(ctx, method, entry.Control+"/ctl/"+action, nil)
	if err != nil {
		return status, false
	}
	req.Header.Set("X-CDC-Token", entry.token)
	res, err := s.client.Do(req)
	if err != nil {
		return status, false
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK || json.NewDecoder(io.LimitReader(res.Body, 1<<20)).Decode(&status) != nil {
		return status, false
	}
	return status, status.OK
}

func (s *server) status(w http.ResponseWriter, r *http.Request, user session) {
	entry, ok := s.tasks[r.PathValue("id")]
	if !ok {
		fail(w, 404, "任务不存在")
		return
	}
	status, ok := s.worker(r.Context(), entry, http.MethodGet, "status")
	if !ok {
		fail(w, 502, "无法读取 worker 状态，请确认进程及控制接口")
		return
	}
	if !user.Operator {
		status.LastError = ""
	}
	respond(w, 200, status)
}

func (s *server) action(w http.ResponseWriter, r *http.Request, user session) {
	if !user.Operator {
		fail(w, 403, "此操作需要同步运维权限")
		return
	}
	if !s.auth.sameOrigin(w, r) {
		return
	}
	id, action := r.PathValue("id"), r.PathValue("action")
	entry, ok := s.tasks[id]
	if !ok || (action != "pause" && action != "resume") {
		fail(w, 404, "任务或操作不存在")
		return
	}
	lock := s.locks[id]
	if !lock.TryLock() {
		fail(w, 409, "此任务正在处理另一项操作")
		return
	}
	defer lock.Unlock()
	log.Printf("control requested subject=%q task=%q action=%q", user.Subject, id, action)
	_, ok = s.worker(r.Context(), entry, http.MethodPost, action)
	log.Printf("control result subject=%q task=%q action=%q acknowledged=%t", user.Subject, id, action, ok)
	if !ok {
		fail(w, 502, "未收到 worker 确认，请刷新状态")
		return
	}
	respond(w, 200, map[string]bool{"ok": true})
}

type reportTable struct {
	Table       string `json:"table"`
	RowsSrc     int64  `json:"rows_src"`
	RowsDst     int64  `json:"rows_dst"`
	DiffBuckets int    `json:"diff_buckets"`
	Consistent  bool   `json:"consistent"`
	Failed      bool   `json:"failed"`
}

type reportSummary struct {
	At     string        `json:"at"`
	Tables []reportTable `json:"tables"`
}

func (s *server) report(w http.ResponseWriter, r *http.Request, _ session) {
	entry, ok := s.tasks[r.PathValue("id")]
	if !ok || entry.Report == "" {
		fail(w, 404, "任务未配置对账报告")
		return
	}
	file, err := os.Open(entry.Report)
	if err != nil {
		fail(w, 404, "暂无对账报告")
		return
	}
	defer file.Close()
	var raw struct {
		At     string `json:"at"`
		Tables []struct {
			reportTable
			Error string `json:"error"`
		} `json:"tables"`
	}
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() > 16<<20 ||
		json.NewDecoder(io.LimitReader(file, 16<<20)).Decode(&raw) != nil || raw.Tables == nil {
		fail(w, 502, "无法读取对账报告")
		return
	}
	summary := reportSummary{At: raw.At, Tables: make([]reportTable, 0, len(raw.Tables))}
	for _, row := range raw.Tables {
		row.Failed = row.Error != ""
		summary.Tables = append(summary.Tables, row.reportTable)
	}
	respond(w, 200, summary)
}
