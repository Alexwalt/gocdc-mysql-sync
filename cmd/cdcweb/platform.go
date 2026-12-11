package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type oidcSettings struct {
	Enabled        bool   `json:"enabled"`
	Issuer         string `json:"issuer"`
	ClientID       string `json:"client_id"`
	Secret         string `json:"secret,omitempty"`
	Operators      string `json:"operators"`
	Administrators string `json:"administrators"`
}

type platform struct {
	accounts     *accountDirectory
	notifier     *notificationService
	localAdmin   *localAdminStore
	localAuth    *authService
	store        *documentStore
	runnerToken  string
	client       *http.Client
	oidcPath     string
	publicOrigin string
	allowHTTP    bool
	mu           sync.Mutex
	settings     oidcSettings
	settingsSet  bool
	public       atomic.Pointer[http.Handler]
	tasks        map[string]task
}

func newPlatform(tasks map[string]task) (*platform, error) {
	if os.Getenv("CDC_RUNNER_STATE_DIR") == "" {
		return nil, nil
	}
	token := os.Getenv("CDC_RUNNER_TOKEN")
	if len(token) < 24 {
		return nil, errors.New("CDC_RUNNER_TOKEN requires a random token of at least 24 characters")
	}
	p := &platform{runnerToken: token, client: &http.Client{Timeout: 38 * time.Second, CheckRedirect: refuseRedirect, Transport: &http.Transport{}},
		oidcPath:     filepath.Join(os.Getenv("CDC_RUNNER_STATE_DIR"), "oidc.json"),
		publicOrigin: os.Getenv("CDC_WEB_PUBLIC_ORIGIN"), allowHTTP: os.Getenv("CDC_WEB_ALLOW_HTTP") == "1", tasks: tasks}
	store, err := openOptionalDocumentStore()
	if err != nil {
		return nil, err
	}
	p.store = store
	legacyOIDC := false
	if p.store != nil {
		var saved oidcSettings
		found, storeErr := p.store.get("settings", "oidc", &saved)
		if storeErr != nil {
			return nil, storeErr
		}
		if found {
			p.settings, p.settingsSet = saved, true
		}
	}
	if !p.settingsSet {
		var raw []byte
		raw, err = os.ReadFile(p.oidcPath)
		if err == nil {
			err = json.Unmarshal(raw, &p.settings)
			p.settingsSet = err == nil
			legacyOIDC = p.settingsSet
		} else if !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
	}
	if !p.settingsSet && os.Getenv("CDC_WEB_PENDING_OIDC") != "1" {
		p.settings = oidcSettings{Enabled: true, Issuer: os.Getenv("CDC_WEB_OIDC_ISSUER"), ClientID: os.Getenv("CDC_WEB_OIDC_CLIENT_ID"),
			Secret: os.Getenv("CDC_WEB_OIDC_CLIENT_SECRET"), Operators: os.Getenv("CDC_WEB_OPERATORS")}
	}
	p.accounts, err = loadAccountsWithStore(filepath.Dir(p.oidcPath), p.store)
	if err != nil {
		return nil, err
	}
	p.localAdmin, err = loadLocalAdminWithStore(filepath.Dir(p.oidcPath), os.Getenv("CDC_WEB_BOOTSTRAP_SHA256"), p.store)
	if err != nil {
		return nil, err
	}
	if err = p.accounts.importLegacy(p.settings); err != nil {
		return nil, err
	}
	if p.store != nil && legacyOIDC {
		if err = p.store.put("settings", "oidc", p.settings); err != nil {
			return nil, err
		}
		_ = os.Rename(p.oidcPath, p.oidcPath+".imported")
	}
	p.notifier, err = newNotificationService(filepath.Dir(p.oidcPath), p.publicOrigin, p.store)
	if err != nil {
		return nil, err
	}
	return p, nil
}

func (p *platform) auth(ctx context.Context, s oidcSettings) (*authService, error) {
	a, err := newAuth(ctx, p.publicOrigin, s.Issuer, s.ClientID, s.Secret, p.allowHTTP, strings.Split(s.Operators, ","))
	if err != nil {
		return nil, err
	}
	a.accounts = p.accounts
	return a, nil
}

func (p *platform) setPublic(auth *authService) {
	handler := newServer(auth, p.tasks, p)
	p.public.Store(&handler)
}

func (p *platform) setLocalAuth(auth *authService) {
	if p.localAdmin.enabled() {
		auth.setLocalDigest(p.localAdmin.digest())
	}
	p.mu.Lock()
	p.localAuth = auth
	p.mu.Unlock()
}

func (p *platform) localPasswordAPI(w http.ResponseWriter, r *http.Request, u session) {
	if !u.Admin || u.Subject != "local:admin" || !p.localAdmin.enabled() {
		fail(w, 403, "仅本地恢复管理员可修改本地密码")
		return
	}
	if s := p.localAuth; s != nil {
		if !s.sameOrigin(w, r) {
			return
		}
	}
	var body struct {
		Current string `json:"current_password"`
		New     string `json:"new_password"`
	}
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 2048))
	d.DisallowUnknownFields()
	if d.Decode(&body) != nil || d.Decode(new(any)) != io.EOF ||
		len(body.New) < 12 || len(body.New) > 128 || len(body.Current) > 128 {
		fail(w, 400, "请填写当前密码和 12–128 位新密码")
		return
	}
	if !p.localAdmin.verify(body.Current) {
		fail(w, 401, "当前密码错误")
		return
	}
	if err := p.localAdmin.set(body.New); err != nil {
		fail(w, 500, "无法保存本地管理员密码")
		return
	}
	if s := p.localAuth; s != nil {
		s.setLocalDigest(p.localAdmin.digest())
	}
	respond(w, 200, map[string]bool{"ok": true})
}

func (p *platform) oidc(w http.ResponseWriter, r *http.Request, user session) {
	if !user.Admin {
		fail(w, 403, "仅平台管理员可管理 OIDC")
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if r.Method == http.MethodGet {
		view := p.settings
		view.Secret, view.Operators, view.Administrators = "", "", ""
		respond(w, 200, struct {
			oidcSettings
			HasSecret bool   `json:"has_secret"`
			Origin    string `json:"origin"`
		}{view, p.settings.Secret != "", p.publicOrigin})
		return
	}
	var s oidcSettings
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16384))
	d.DisallowUnknownFields()
	if d.Decode(&s) != nil || d.Decode(new(any)) != io.EOF {
		fail(w, 400, "OIDC 配置格式无效")
		return
	}
	if s.Secret == "" {
		s.Secret = p.settings.Secret
	}
	if r.PathValue("verb") == "test" {
		if _, err := p.auth(r.Context(), s); err != nil {
			fail(w, 409, err.Error())
			return
		}
		respond(w, 200, map[string]bool{"ok": true})
		return
	}
	if r.PathValue("verb") != "save" {
		fail(w, 404, "操作不存在")
		return
	}
	var auth *authService
	var err error
	if s.Enabled {

		auth, err = p.auth(r.Context(), s)
		if err != nil {
			fail(w, 409, err.Error())
			return
		}
	}
	if s.Issuer == p.settings.Issuer && s.ClientID == p.settings.ClientID {
		s.Operators, s.Administrators = p.settings.Operators, p.settings.Administrators
	} else {
		s.Operators, s.Administrators = "", ""
	}
	p.settings = s
	p.settingsSet = true
	if p.store != nil {
		if err := p.store.put("settings", "oidc", s); err != nil {
			fail(w, 500, "无法保存 OIDC 配置")
			return
		}
		p.setPublic(auth)
		respond(w, 200, map[string]bool{"ok": true})
		return
	}
	if err := writeJSONAtomically(filepath.Dir(p.oidcPath), filepath.Base(p.oidcPath), s); err != nil {
		fail(w, 500, "无法保存 OIDC 配置")
		return
	}
	p.setPublic(auth)
	respond(w, 200, map[string]bool{"ok": true})
}

func (s *server) managed(w http.ResponseWriter, r *http.Request, user session) {
	if s.platform == nil {
		fail(w, 404, "任务执行器未配置")
		return
	}
	path := strings.TrimPrefix(r.URL.Path, "/api/managed")
	if r.Method != http.MethodGet {
		if !user.Operator || ((strings.HasPrefix(path, "/data-sources") || strings.HasSuffix(path, "/approve")) && !user.Admin) {
			fail(w, 403, "此操作需要相应管理权限")
			return
		}
		if !s.auth.sameOrigin(w, r) {
			return
		}
	}
	if r.Method == http.MethodGet && strings.HasSuffix(path, "/logs") && !user.Operator {
		fail(w, 403, "任务日志仅对运维开放")
		return
	}
	req, err := http.NewRequestWithContext(r.Context(), r.Method, "http://"+runnerAddress+path, http.MaxBytesReader(w, r.Body, 32768))
	if err != nil {
		fail(w, 400, "请求无效")
		return
	}
	req.URL.RawQuery = r.URL.RawQuery
	req.Header.Set("X-CDC-Runner-Token", s.platform.runnerToken)
	req.Header.Set("X-CDC-Actor", user.Subject)
	if r.Method != http.MethodGet {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := s.platform.client.Do(req)
	if err != nil {
		fail(w, 502, "无法连接任务执行器")
		return
	}
	defer res.Body.Close()
	const maxOutput = 16 << 20
	raw, err := io.ReadAll(io.LimitReader(res.Body, maxOutput+1))
	if err != nil || len(raw) > maxOutput {
		fail(w, 502, "任务执行器响应超出限制")
		return
	}
	if res.StatusCode >= 400 {
		var body map[string]string
		if json.Unmarshal(raw, &body) == nil && body["error"] != "" {
			fail(w, res.StatusCode, body["error"])
			return
		}
		fail(w, res.StatusCode, "任务执行器无法处理该请求")
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(res.StatusCode)
	_, _ = w.Write(raw)
}

func frontend() error {
	public := os.Getenv("CDC_FRONTEND_PUBLIC_LISTEN")
	local := os.Getenv("CDC_FRONTEND_LOCAL_LISTEN")
	if public == "" || local == "" {
		return errors.New("frontend requires public and local listeners")
	}
	direct, err := newDirectAdminAccess(local, os.Getenv("CDC_FRONTEND_ADMIN_DIRECT_HOST"), os.Getenv("CDC_FRONTEND_ADMIN_DIRECT_CLIENT"))
	if err != nil {
		return err
	}
	servers := []*http.Server{}
	listeners := []net.Listener{}
	for _, cfg := range []struct {
		listen, backend string
		admin           bool
	}{{public, "127.0.0.1:19184", false}, {local, "127.0.0.1:19185", true}} {
		target := &url.URL{Scheme: "http", Host: cfg.backend}
		proxy := httputil.NewSingleHostReverseProxy(target)
		proxy.Transport = &http.Transport{DisableCompression: true}
		assets := newServer(nil, nil)
		handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/", "/app.js", "/style.css", "/gocdc-icon.png":
				assets.ServeHTTP(w, r)
			default:
				proxy.ServeHTTP(w, r)
			}
		})
		if cfg.admin && direct != nil {
			cfg.listen = direct.listen
			handler = direct.guard(handler)
		}
		ln, err := net.Listen("tcp", cfg.listen)
		if err != nil {
			return fmt.Errorf("frontend %s: %w", cfg.listen, err)
		}
		defer ln.Close()
		listeners = append(listeners, ln)
		servers = append(servers, &http.Server{Handler: handler, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 45 * time.Second})
	}
	done := make(chan error, 2)
	for i, srv := range servers {
		go func() { done <- srv.Serve(listeners[i]) }()
	}
	return <-done
}
