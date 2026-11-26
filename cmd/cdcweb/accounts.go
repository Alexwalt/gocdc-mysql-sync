package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

type platformAccount struct {
	ID        string     `json:"id"`
	Issuer    string     `json:"issuer,omitempty"`
	ClientID  string     `json:"client_id,omitempty"`
	Subject   string     `json:"subject,omitempty"`
	Username  string     `json:"username,omitempty"`
	Name      string     `json:"name"`
	Role      string     `json:"role"`
	LastLogin *time.Time `json:"last_login,omitempty"`
	ChangedBy string     `json:"changed_by,omitempty"`
	ChangedAt *time.Time `json:"changed_at,omitempty"`
}

type accountDirectory struct {
	mu      sync.RWMutex
	file    string
	store   *documentStore
	entries map[string]platformAccount
}

func loadAccounts(dir string) (*accountDirectory, error) {
	a := &accountDirectory{file: filepath.Join(dir, "accounts.json"), entries: map[string]platformAccount{}}
	data, err := os.ReadFile(a.file)
	if errors.Is(err, os.ErrNotExist) {
		return a, nil
	}
	if err != nil {
		return nil, err
	}
	if err = json.Unmarshal(data, &a.entries); err != nil {
		return nil, err
	}
	if a.entries == nil {
		a.entries = map[string]platformAccount{}
	}
	return a, nil
}

func loadAccountsWithStore(dir string, store *documentStore) (*accountDirectory, error) {
	a, err := loadAccounts(dir)
	if err != nil {
		return nil, err
	}
	a.store = store
	if store != nil {
		err := store.each("accounts", func(id string, raw []byte) error {
			var item platformAccount
			if err := json.Unmarshal(raw, &item); err != nil || item.ID != id {
				return fmt.Errorf("invalid persisted account %s", id)
			}
			a.entries[id] = item
			return nil
		})
		if err != nil {
			return nil, err
		}
		if len(a.entries) > 0 {
			_ = os.Rename(a.file, a.file+".imported")
		}
	}
	return a, nil
}

func accountID(issuer, client, subject string) string {
	b, _ := json.Marshal([3]string{issuer, client, subject})
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func (a *accountDirectory) delete(id string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	previous, exists := a.entries[id]
	if !exists {
		return os.ErrNotExist
	}
	delete(a.entries, id)
	if a.store != nil {
		if err := a.store.delete("accounts", id); err != nil {
			a.entries[id] = previous
			return err
		}
		return nil
	}
	if err := writeJSONAtomically(filepath.Dir(a.file), filepath.Base(a.file), a.entries); err != nil {
		a.entries[id] = previous
		return err
	}
	return nil
}

func (a *accountDirectory) save(entry platformAccount) error {
	previous, exists := a.entries[entry.ID]
	a.entries[entry.ID] = entry
	if a.store != nil {
		if err := a.store.put("accounts", entry.ID, entry); err != nil {
			if exists {
				a.entries[entry.ID] = previous
			} else {
				delete(a.entries, entry.ID)
			}
			return err
		}
		return nil
	}
	if err := writeJSONAtomically(filepath.Dir(a.file), filepath.Base(a.file), a.entries); err != nil {
		if exists {
			a.entries[entry.ID] = previous
		} else {
			delete(a.entries, entry.ID)
		}
		return err
	}
	return nil
}

// Import old subject-based grants once per identity. An explicit later role wins.
func (a *accountDirectory) importLegacy(c oidcSettings) error {
	if c.Issuer == "" || c.ClientID == "" {
		return nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, group := range []struct{ subjects, role string }{{c.Administrators, "admin"}, {c.Operators, "operator"}} {
		for _, subject := range strings.Split(group.subjects, ",") {
			subject = strings.TrimSpace(subject)
			if subject == "" {
				continue
			}
			id := accountID(c.Issuer, c.ClientID, subject)
			if _, exists := a.entries[id]; exists {
				continue
			}
			if err := a.save(platformAccount{ID: id, Issuer: c.Issuer, ClientID: c.ClientID, Subject: subject, Name: subject, Role: group.role}); err != nil {
				return err
			}
		}
	}
	return nil
}

func (a *accountDirectory) login(issuer, client, subject, name, username string, now time.Time) (string, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	id := accountID(issuer, client, subject)
	entry, exists := a.entries[id]
	if !exists {
		entry = platformAccount{ID: id, Issuer: issuer, ClientID: client, Subject: subject, Role: "viewer"}
	}
	entry.Name, entry.Username, entry.LastLogin = name, username, &now
	return id, a.save(entry)
}

func (a *accountDirectory) role(id string) string {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.entries[id].Role
}

func (p *platform) accountsAPI(w http.ResponseWriter, r *http.Request, u session) {
	if !u.Admin {
		fail(w, 403, "仅管理员可管理用户授权")
		return
	}
	a := p.accounts
	p.mu.Lock()
	issuer, client := p.settings.Issuer, p.settings.ClientID
	p.mu.Unlock()
	if r.Method == http.MethodGet {
		a.mu.RLock()
		entries := []platformAccount{{ID: "local", Username: "admin", Name: "本地超管", Role: "admin"}}
		for _, user := range a.entries {
			if user.Issuer == issuer && user.ClientID == client {
				entries = append(entries, user)
			}
		}
		a.mu.RUnlock()
		slices.SortFunc(entries[1:], func(x, y platformAccount) int {
			if c := strings.Compare(x.Name, y.Name); c != 0 {
				return c
			}
			return strings.Compare(x.ID, y.ID)
		})
		respond(w, 200, entries)
		return
	}
	if r.Method == http.MethodDelete {
		id := r.PathValue("id")
		if id == "local" || id == u.accountID {
			fail(w, http.StatusConflict, "不能删除当前账号或本地恢复账号")
			return
		}
		a.mu.RLock()
		entry, ok := a.entries[id]
		a.mu.RUnlock()
		if !ok || entry.Issuer != issuer || entry.ClientID != client {
			fail(w, http.StatusNotFound, "用户不存在")
			return
		}
		if err := a.delete(id); err != nil {
			fail(w, http.StatusInternalServerError, "无法删除用户授权")
			return
		}
		respond(w, http.StatusNoContent, nil)
		return
	}
	var body struct {
		Role string `json:"role"`
	}
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 2048))
	d.DisallowUnknownFields()
	if d.Decode(&body) != nil || d.Decode(new(any)) != io.EOF || !slices.Contains([]string{"viewer", "operator", "admin"}, body.Role) {
		fail(w, 400, "请选择有效角色")
		return
	}
	id := r.PathValue("id")
	if id == "local" || id == u.accountID {
		fail(w, 409, "不能修改当前账号或本地恢复账号的角色")
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	entry, ok := a.entries[id]
	if !ok || entry.Issuer != issuer || entry.ClientID != client {
		fail(w, 404, "用户不存在")
		return
	}
	now := time.Now()
	entry.Role, entry.ChangedBy, entry.ChangedAt = body.Role, u.Subject, &now
	if err := a.save(entry); err != nil {
		fail(w, 500, "无法保存用户授权")
		return
	}
	respond(w, 200, entry)
}
