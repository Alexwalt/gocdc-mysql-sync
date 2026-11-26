package main

import (
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"
)

const localPasswordIterations = 210000

type localAdminRecord struct {
	Algorithm  string `json:"algorithm"`
	Iterations int    `json:"iterations,omitempty"`
	Salt       string `json:"salt,omitempty"`
	Digest     string `json:"digest"`
}

type localAdminStore struct {
	bootstrap []byte
	file      string
	store     *documentStore
	mu        sync.RWMutex
	record    *localAdminRecord
}

func loadLocalAdmin(dir, bootstrap string) (*localAdminStore, error) {
	store := &localAdminStore{file: filepath.Join(dir, "local-admin.json")}
	if decoded, err := hex.DecodeString(bootstrap); err == nil && len(decoded) == sha256.Size {
		store.bootstrap = decoded
	}
	data, err := os.ReadFile(store.file)
	if errors.Is(err, os.ErrNotExist) {
		return store, nil
	}
	if err != nil {
		return nil, err
	}
	var record localAdminRecord
	if err = json.Unmarshal(data, &record); err != nil {
		return nil, err
	}
	if !validLocalRecord(&record) {
		return nil, errors.New("invalid local administrator password record")
	}
	store.record = &record
	return store, nil
}

func loadLocalAdminWithStore(dir, bootstrap string, store *documentStore) (*localAdminStore, error) {
	s, err := loadLocalAdmin(dir, bootstrap)
	if err != nil {
		return nil, err
	}
	s.store = store
	if store != nil {
		var record localAdminRecord
		found, err := store.get("settings", "local-admin", &record)
		if err != nil {
			return nil, err
		}
		if found && validLocalRecord(&record) {
			s.record = &record
			_ = os.Rename(s.file, s.file+".imported")
		} else if s.record != nil {
			if err = store.put("settings", "local-admin", *s.record); err != nil {
				return nil, err
			}
			_ = os.Rename(s.file, s.file+".imported")
		}
	}
	return s, nil
}

func validLocalRecord(record *localAdminRecord) bool {
	digest, err := hex.DecodeString(record.Digest)
	return err == nil && len(digest) == sha256.Size && (record.Algorithm == "sha256" ||
		(record.Algorithm == "pbkdf2-sha256" && record.Iterations >= 10000 && len(record.Salt) >= 32))
}

func (s *localAdminStore) enabled() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.record != nil || len(s.bootstrap) == sha256.Size
}

func (s *localAdminStore) verify(password string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.record == nil {
		if len(s.bootstrap) != sha256.Size {
			return false
		}
		digest := sha256.Sum256([]byte(password))
		return subtle.ConstantTimeCompare(digest[:], s.bootstrap) == 1
	}
	digest, err := hex.DecodeString(s.record.Digest)
	if err != nil {
		return false
	}
	if s.record.Algorithm == "sha256" {
		value := sha256.Sum256([]byte(password))
		return subtle.ConstantTimeCompare(value[:], digest) == 1
	}
	salt, _ := hex.DecodeString(s.record.Salt)
	value, err := pbkdf2.Key(sha256.New, password, salt, s.record.Iterations, sha256.Size)
	return err == nil && subtle.ConstantTimeCompare(value, digest) == 1
}

func (s *localAdminStore) digest() []byte {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.record == nil {
		return s.bootstrap
	}
	value, _ := hex.DecodeString(s.record.Digest)
	return value
}

func (s *localAdminStore) set(password string) error {
	salt := make([]byte, 16)
	if _, err := rand.Read(salt); err != nil {
		return err
	}
	value, err := pbkdf2.Key(sha256.New, password, salt, localPasswordIterations, sha256.Size)
	if err != nil {
		return err
	}
	record := &localAdminRecord{Algorithm: "pbkdf2-sha256", Iterations: localPasswordIterations,
		Salt: hex.EncodeToString(salt), Digest: hex.EncodeToString(value)}
	if s.store != nil {
		if err := s.store.put("settings", "local-admin", *record); err != nil {
			return err
		}
		s.mu.Lock()
		s.record = record
		s.mu.Unlock()
		return nil
	}
	if err := writeJSONAtomically(filepath.Dir(s.file), filepath.Base(s.file), record); err != nil {
		return err
	}
	s.mu.Lock()
	s.record = record
	s.mu.Unlock()
	return nil
}

func newLocalAuth(address, digest string) (*authService, error) {
	host, port, err := net.SplitHostPort(address)
	number, portErr := strconv.ParseUint(port, 10, 16)
	if err != nil || portErr != nil || number == 0 || (host != "127.0.0.1" && host != "::1") {
		return nil, fmt.Errorf("CDC_WEB_BOOTSTRAP_LISTEN 必须是带端口的回环地址")
	}
	decoded, err := hex.DecodeString(digest)
	if err != nil || len(decoded) != sha256.Size {
		return nil, fmt.Errorf("CDC_WEB_BOOTSTRAP_SHA256 必须是 64 位十六进制摘要")
	}
	return &authService{
		origin:      "http://" + net.JoinHostPort(host, strconv.FormatUint(number, 10)),
		localDigest: decoded, sessions: make(map[string]session),
	}, nil
}

func (a *authService) setLocalDigest(value []byte) {
	a.mu.Lock()
	a.localDigest = value
	a.mu.Unlock()
}

func (a *authService) localLogin(w http.ResponseWriter, r *http.Request) {
	if !a.sameOrigin(w, r) {
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, 1024)
	if r.ParseForm() != nil {
		fail(w, http.StatusBadRequest, "登录请求格式有误")
		return
	}
	password := r.PostForm.Get("password")
	digest := sha256.Sum256([]byte(password))
	if r.PostForm.Get("username") != "admin" || len(password) != 64 ||
		subtle.ConstantTimeCompare(digest[:], a.localDigest) != 1 {
		fail(w, http.StatusUnauthorized, "账号或密码错误")
		return
	}
	now := time.Now()
	user := session{Subject: "local:admin", Name: "admin", Operator: true, Admin: true, expires: now.Add(sessionTTL)}
	if a.createSession(w, r, user, now) {
		w.WriteHeader(http.StatusNoContent)
	}
}
