package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"regexp"
	"strings"
	"syscall"
	"time"
)

type task struct {
	ID       string   `json:"id"`
	Name     string   `json:"name"`
	Source   string   `json:"source"`
	Target   string   `json:"target"`
	Tables   []string `json:"tables"`
	Snapshot string   `json:"snapshot,omitempty"`
	Control  string   `json:"control_url,omitempty"`
	TokenEnv string   `json:"token_env,omitempty"`
	Report   string   `json:"report_path,omitempty"`
	token    string
}

var taskID = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`)

func loadTasks(path string) (map[string]task, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	decoder := json.NewDecoder(io.LimitReader(file, 1<<20))
	decoder.DisallowUnknownFields()
	var entries []task
	if err := decoder.Decode(&entries); err != nil {
		return nil, err
	}
	if decoder.Decode(new(any)) != io.EOF {
		return nil, fmt.Errorf("任务文件只能包含一个 JSON 数组")
	}
	tasks := make(map[string]task, len(entries))
	for _, entry := range entries {
		control, err := url.Parse(entry.Control)
		if err != nil || control.Scheme != "http" || control.User != nil ||
			control.Port() == "" || control.Path != "" || control.RawQuery != "" || control.Fragment != "" ||
			(control.Hostname() != "127.0.0.1" && control.Hostname() != "::1") {
			return nil, fmt.Errorf("任务 %q 的控制地址必须是带端口的 HTTP 回环地址", entry.ID)
		}
		if !taskID.MatchString(entry.ID) || entry.Name == "" {
			return nil, fmt.Errorf("任务标识或名称无效")
		}
		if _, exists := tasks[entry.ID]; exists {
			return nil, fmt.Errorf("任务标识重复：%s", entry.ID)
		}
		entry.token = os.Getenv(entry.TokenEnv)
		if entry.token == "" {
			return nil, fmt.Errorf("任务 %q 缺少控制令牌", entry.ID)
		}
		tasks[entry.ID] = entry
	}
	return tasks, nil
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	if len(os.Args) > 1 && os.Args[1] == "frontend" {
		return frontend()
	}
	tasks, err := loadTasks(os.Getenv("CDC_WEB_TASKS_FILE"))
	if err != nil {
		return fmt.Errorf("加载任务：%w", err)
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	plat, err := newPlatform(tasks)
	if err != nil {
		return err
	}
	runnerErr := make(chan error, 1)
	if plat != nil {
		go plat.notifier.run(ctx)
		go func() { runnerErr <- serveRunner(ctx, plat.notifier) }()
	}
	var auth *authService
	var servers []*http.Server
	pending := os.Getenv("CDC_WEB_PENDING_OIDC") == "1"
	if plat != nil && plat.settings.Enabled {
		auth, err = plat.auth(ctx, plat.settings)
		if err != nil {
			log.Print("saved Passport settings could not be initialized; use the local administrator")
		}
	} else if !pending && (plat == nil || !plat.settingsSet) {
		auth, err = newAuth(ctx, os.Getenv("CDC_WEB_PUBLIC_ORIGIN"), os.Getenv("CDC_WEB_OIDC_ISSUER"),
			os.Getenv("CDC_WEB_OIDC_CLIENT_ID"), os.Getenv("CDC_WEB_OIDC_CLIENT_SECRET"), os.Getenv("CDC_WEB_ALLOW_HTTP") == "1",
			strings.Split(os.Getenv("CDC_WEB_OPERATORS"), ","))
		if err != nil {
			return err
		}
	}
	if pending || plat != nil {
		listen := os.Getenv("CDC_WEB_BOOTSTRAP_LISTEN")
		digest := os.Getenv("CDC_WEB_BOOTSTRAP_SHA256")
		if listen != "" || digest != "" {
			local, err := newLocalAuth(envOr("CDC_WEB_BOOTSTRAP_ORIGIN_LISTEN", listen), digest)
			if err != nil {
				return err
			}
			plat.setLocalAuth(local)
			servers = append(servers, webServer(listen, local, tasks, plat))
		}
	}
	addr := os.Getenv("CDC_WEB_LISTEN")
	if addr == "" {
		addr = "127.0.0.1:9180"
	}
	public := webServer(addr, auth, tasks, plat)
	if plat != nil {
		plat.setPublic(auth)
		public.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { (*plat.public.Load()).ServeHTTP(w, r) })
	}
	servers = append(servers, public)
	listeners := make([]net.Listener, 0, len(servers))
	for _, server := range servers {
		listener, err := net.Listen("tcp", server.Addr)
		if err != nil {
			return err
		}
		defer listener.Close()
		listeners = append(listeners, listener)
	}
	errs := make(chan error, len(servers))
	for i, server := range servers {
		log.Printf("cdc-web listening at %s", server.Addr)
		go func() { errs <- server.Serve(listeners[i]) }()
	}
	select {
	case err := <-runnerErr:
		return err
	case err := <-errs:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		for _, server := range servers {
			_ = server.Shutdown(shutdown)
		}
		if plat != nil {
			select {
			case <-runnerErr:
			case <-time.After(20 * time.Second):
			}
		}
		return nil
	}
}

func webServer(addr string, auth *authService, tasks map[string]task, plat *platform) *http.Server {
	return &http.Server{
		Addr: addr, Handler: newServer(auth, tasks, plat),
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 43 * time.Second,
		IdleTimeout: 60 * time.Second, MaxHeaderBytes: 32 << 10,
	}
}
