package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/alexwalt/gocdc-mysql-sync/recon"
)

type notificationConfig struct {
	Enabled     bool   `json:"enabled"`
	Webhook     string `json:"webhook,omitempty"`
	Secret      string `json:"secret,omitempty"`
	Compare     bool   `json:"compare"`
	Replication bool   `json:"replication"`
}

type notification struct {
	ID    string    `json:"id"`
	Title string    `json:"title"`
	Text  string    `json:"text,omitempty"`
	State string    `json:"state"`
	At    time.Time `json:"at"`
}

type notificationService struct {
	mu     sync.Mutex
	dir    string
	store  *documentStore
	origin string
	config notificationConfig
	client *http.Client
}

func newNotificationService(root, origin string, store *documentStore) (*notificationService, error) {
	n := &notificationService{dir: filepath.Join(root, "dingtalk"), origin: origin,
		config: notificationConfig{Compare: true, Replication: true},
		client: &http.Client{Timeout: 8 * time.Second, CheckRedirect: refuseRedirect}}
	if store != nil {
		n.store = store
		found, err := store.get("settings", "dingtalk", &n.config)
		if err != nil {
			return nil, err
		}
		if !found {
			raw, err := os.ReadFile(filepath.Join(n.dir, "settings.json"))
			if err == nil {
				if err = json.Unmarshal(raw, &n.config); err == nil {
					if err = store.put("settings", "dingtalk", n.config); err != nil {
						return nil, err
					}
				}
			} else if !errors.Is(err, os.ErrNotExist) {
				return nil, err
			}
		}
		entries, err := os.ReadDir(n.dir)
		if err == nil {
			migrated := false
			for _, entry := range entries {
				id := strings.TrimSuffix(entry.Name(), ".json")
				if entry.IsDir() || entry.Name() == "settings.json" || !managedJobsID.MatchString(id) {
					continue
				}
				raw, err := os.ReadFile(filepath.Join(n.dir, entry.Name()))
				if err != nil {
					return nil, err
				}
				var item notification
				if err = json.Unmarshal(raw, &item); err != nil || item.ID != id {
					return nil, err
				}
				if err = store.put("dingtalk", id, item); err != nil {
					return nil, err
				}
				migrated = true
			}
			if migrated {
				_ = os.Rename(n.dir, n.dir+".imported")
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		if n.config.Enabled && validateRobot(n.config) != nil {
			return nil, errors.New("invalid saved DingTalk configuration")
		}
		return n, nil
	}
	if err := os.MkdirAll(n.dir, 0700); err != nil {
		return nil, err
	}
	raw, err := os.ReadFile(filepath.Join(n.dir, "settings.json"))
	if err == nil {
		err = json.Unmarshal(raw, &n.config)
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	if n.config.Enabled && validateRobot(n.config) != nil {
		return nil, errors.New("invalid saved DingTalk configuration")
	}
	return n, nil
}

func (n *notificationService) save(item notification) error {
	if n.store != nil {
		return n.store.put("dingtalk", item.ID, item)
	}
	return writeJSONAtomically(n.dir, item.ID+".json", item)
}

// remove is called with the service mutex held.
func (n *notificationService) remove(id string) error {
	if n.store != nil {
		return n.store.delete("dingtalk", id)
	}
	return os.Remove(filepath.Join(n.dir, id+".json"))
}

func validateRobot(c notificationConfig) error {
	u, err := url.Parse(c.Webhook)
	if err != nil || u.Scheme != "https" || u.Host != "oapi.dingtalk.com" || u.User != nil || u.Path != "/robot/send" ||
		u.Fragment != "" || len(u.Query()) != 1 || len(u.Query()["access_token"]) != 1 || u.Query().Get("access_token") == "" {
		return errors.New("请填写钉钉群机器人的官方 HTTPS Webhook，包含 access_token")
	}
	if !strings.HasPrefix(c.Secret, "SEC") || len(c.Secret) < 12 {
		return errors.New("请填写钉钉群机器人加签密钥")
	}
	return nil
}

func (n *notificationService) enqueue(kind, title, text string) {
	if n == nil {
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.config.Enabled || (kind == "compare" && !n.config.Compare) || (kind == "replication" && !n.config.Replication) {
		return
	}
	files, err := n.history()
	if err != nil {
		return
	}
	if len(files) >= 200 {
		removed := false
		for i := len(files) - 1; i >= 0; i-- {
			if files[i].State != "pending" && files[i].State != "sending" {
				if n.store != nil {
					removed = n.store.delete("dingtalk", files[i].ID) == nil
				} else {
					removed = os.Remove(filepath.Join(n.dir, files[i].ID+".json")) == nil
				}
				break
			}
		}
		if !removed {
			log.Print("DingTalk outbox is full")
			return
		}
	}
	id, err := randomJobID()
	if err != nil {
		return
	}
	item := notification{ID: id, Title: title, Text: text, State: "pending", At: time.Now()}
	if err := n.save(item); err != nil {
		log.Print("could not queue DingTalk notification")
	}
}

// Caller holds the service mutex.
func (n *notificationService) history() ([]notification, error) {
	if n.store != nil {
		out := []notification{}
		err := n.store.each("dingtalk", func(id string, raw []byte) error {
			var item notification
			if err := json.Unmarshal(raw, &item); err != nil || item.ID != id {
				return errors.New("invalid persisted notification")
			}
			out = append(out, item)
			return nil
		})
		if err != nil {
			return nil, err
		}
		slices.SortFunc(out, func(a, b notification) int { return b.At.Compare(a.At) })
		return out, nil
	}
	files, err := os.ReadDir(n.dir)
	if err != nil {
		return nil, err
	}
	out := []notification{}
	for _, f := range files {
		id := strings.TrimSuffix(f.Name(), ".json")
		if !managedJobsID.MatchString(id) || f.Name() != id+".json" {
			continue
		}
		data, err := os.ReadFile(filepath.Join(n.dir, f.Name()))
		if err != nil {
			return nil, err
		}
		var item notification
		if err = json.Unmarshal(data, &item); err != nil {
			return nil, err
		}
		if item.ID == id {
			out = append(out, item)
		}
	}
	slices.SortFunc(out, func(a, b notification) int { return b.At.Compare(a.At) })
	return out, nil
}

func (n *notificationService) run(ctx context.Context) {
	t := time.NewTicker(3 * time.Second)
	defer t.Stop()
	n.mu.Lock()
	items, _ := n.history()
	for _, item := range items {
		if item.State == "sending" {
			item.State = "unknown"
			_ = n.save(item)
		}
	}
	n.mu.Unlock()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			n.deliver()
		}
	}
}

func (n *notificationService) deliver() {
	n.mu.Lock()
	config := n.config
	if !config.Enabled {
		n.mu.Unlock()
		return
	}
	items, _ := n.history()
	var item notification
	for i := len(items) - 1; i >= 0; i-- {
		if items[i].State == "pending" {
			item = items[i]
			break
		}
	}
	if item.ID == "" {
		n.mu.Unlock()
		return
	}
	item.State = "sending"
	err := n.save(item)
	n.mu.Unlock()
	if err != nil {
		return
	}
	client := &recon.DingTalk{Webhook: config.Webhook, Secret: config.Secret, Client: n.client}
	item.State = "sent"
	if err := client.SendMarkdown(item.Title, item.Text); err != nil {
		item.State = "failed"
		log.Print("DingTalk delivery failed")
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	_ = n.save(item)
}

func (p *platform) dingtalk(w http.ResponseWriter, r *http.Request, u session) {
	if !u.Admin {
		fail(w, 403, "仅管理员可配置钉钉通知")
		return
	}
	n := p.notifier
	if r.Method == http.MethodGet {
		n.mu.Lock()
		defer n.mu.Unlock()
		c := n.config
		configured := c.Webhook != "" && c.Secret != ""
		c.Webhook, c.Secret = "", ""
		items, err := n.history()
		if err != nil {
			fail(w, 500, "无法读取通知记录")
			return
		}
		for i := range items {
			items[i].Text = ""
		}
		respond(w, 200, struct {
			notificationConfig
			Configured bool           `json:"configured"`
			History    []notification `json:"history"`
		}{c, configured, items[:min(len(items), 20)]})
		return
	}
	if r.Method == http.MethodDelete {
		id := r.PathValue("id")
		n.mu.Lock()
		defer n.mu.Unlock()
		items, err := n.history()
		if err != nil {
			fail(w, 500, "无法读取通知记录")
			return
		}
		if !slices.ContainsFunc(items, func(item notification) bool { return item.ID == id }) ||
			!managedJobsID.MatchString(id) {
			fail(w, 404, "通知记录不存在")
			return
		}
		if err := n.remove(id); err != nil && !errors.Is(err, os.ErrNotExist) {
			fail(w, 500, "无法删除通知记录")
			return
		}
		respond(w, http.StatusNoContent, nil)
		return
	}
	var input notificationConfig
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8192))
	d.DisallowUnknownFields()
	if d.Decode(&input) != nil || d.Decode(new(any)) != io.EOF {
		fail(w, 400, "通知设置格式无效")
		return
	}
	n.mu.Lock()
	if input.Webhook == "" {
		input.Webhook = n.config.Webhook
	}
	if input.Secret == "" {
		input.Secret = n.config.Secret
	}
	switch r.PathValue("verb") {
	case "test":
		n.mu.Unlock()
		if err := validateRobot(input); err != nil {
			fail(w, 400, err.Error())
			return
		}
		client := &recon.DingTalk{Webhook: input.Webhook, Secret: input.Secret, Client: n.client}
		title := "gocdc · 钉钉通知测试"
		body := "## " + title + "\n\n**结论**：机器人收件测试\n\n- 发送时间：" + time.Now().In(chinaTime).Format("2006-01-02 15:04:05") + "（北京时间）"
		if err := client.SendMarkdown(title, body); err != nil {
			fail(w, 502, "钉钉未确认收件，请检查 Webhook、加签密钥和服务器网络")
			return
		}
	case "save":
		defer n.mu.Unlock()
		if input.Enabled || input.Webhook != "" || input.Secret != "" {
			if err := validateRobot(input); err != nil {
				fail(w, 400, err.Error())
				return
			}
		}
		if input.Enabled && !input.Compare && !input.Replication {
			fail(w, 400, "请至少选择一类通知")
			return
		}
		// A queued report belongs to the robot configured when it was generated.
		if input.Webhook != n.config.Webhook || input.Secret != n.config.Secret || input.Enabled != n.config.Enabled ||
			input.Compare != n.config.Compare || input.Replication != n.config.Replication {
			items, err := n.history()
			if err != nil {
				fail(w, 500, "无法检查待发送记录")
				return
			}
			for _, item := range items {
				if item.State != "pending" {
					continue
				}
				item.State = "cancelled"
				if err := n.save(item); err != nil {
					fail(w, 500, "无法更新待发送记录")
					return
				}
			}
		}
		if n.store != nil {
			if err := n.store.put("settings", "dingtalk", input); err != nil {
				fail(w, 500, "无法保存钉钉设置")
				return
			}
		} else if err := writeJSONAtomically(n.dir, "settings.json", input); err != nil {
			fail(w, 500, "无法保存钉钉设置")
			return
		}
		n.config = input
	default:
		n.mu.Unlock()
		fail(w, 404, "操作不存在")
		return
	}
	respond(w, 200, map[string]bool{"ok": true})
}

func markdownText(s string) string {
	s = strings.Join(strings.Fields(s), " ")
	if r := []rune(s); len(r) > 140 {
		s = string(r[:140]) + "…"
	}
	return strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;", "\\", "\\\\", "[", "\\[", "]", "\\]", "*", "\\*", "_", "\\_", "`", "\\`").Replace(s)
}

func (n *notificationService) details(page, id string) string {
	return "\n\n[打开管理台查看详情](" + strings.TrimRight(n.origin, "/") + "/?" + page + "=" + id + ")"
}

func (n *notificationService) comparison(run comparisonRun) {
	if n == nil {
		return
	}
	kind := "数据对比"
	if run.Kind == "schema" {
		kind = "结构对比"
	}
	conclusion := "执行失败"
	var lines []string
	if s := run.Summary; run.State == "completed" && s != nil {
		conclusion = "核对通过"
		if s.Errors > 0 {
			conclusion = "有对象核对失败"
		} else if s.Different > 0 {
			conclusion = "发现差异"
		}
		lines = append(lines, fmt.Sprintf("- 一致 %d 张 · 差异 %d 张 · 核对失败 %d 张", s.Equal, s.Different, s.Errors))
		for _, x := range s.Preview {
			lines = append(lines, "- **"+markdownText(x.Table)+"** · "+markdownText(x.Reason))
		}
	}
	title := "gocdc · " + kind + conclusion
	text := "## " + title + "\n\n**结论**：" + conclusion + "\n\n**任务**：" + markdownText(run.Name) + "\n\n**数据库**：" + markdownText(run.Schema)
	if run.FinishedAt != nil {
		text += "\n\n**耗时**：" + run.FinishedAt.Sub(run.CreatedAt).Round(time.Second).String()
	}
	if len(lines) > 0 {
		text += "\n\n### 核对结果\n\n" + strings.Join(lines, "\n")
	}
	n.enqueue("compare", title, text+n.details("comparison", run.ID))
}

func (n *notificationService) replication(job managedJob, conclusion string) {
	if n == nil {
		return
	}
	title := "gocdc · " + conclusion
	text := fmt.Sprintf("## %s\n\n**结论**：%s\n\n**任务**：%s\n\n### 同步概要\n\n- 数据库 %s · %d 张表",
		title, conclusion, markdownText(job.Name), markdownText(job.Schema), len(job.Tables))
	if job.Checkpoint != nil {
		text += fmt.Sprintf("\n- Binlog 位点 %s:%d", markdownText(job.Checkpoint.File), job.Checkpoint.Position)
	}
	if job.SnapshotBytes > 0 {
		text += fmt.Sprintf("\n- 快照 %.2f MiB", float64(job.SnapshotBytes)/1048576)
	}
	n.enqueue("replication", title, text+n.details("task", job.ID))
}
