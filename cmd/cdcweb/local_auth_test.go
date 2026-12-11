package main

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

func TestLocalAdminLogin(t *testing.T) {
	const address = "127.0.0.1:19181"
	password := strings.Repeat("ab", 32)
	digest := fmt.Sprintf("%x", sha256.Sum256([]byte(password)))
	if _, err := newLocalAuth("0.0.0.0:19181", digest); err == nil {
		t.Fatal("local admin may only listen on loopback")
	}
	if _, err := newLocalAuth(address, "invalid"); err == nil {
		t.Fatal("invalid digest accepted")
	}
	auth, err := newLocalAuth(address, digest)
	if err != nil {
		t.Fatal(err)
	}
	worker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.URL.Path != "/ctl/pause" || r.Header.Get("X-CDC-Token") != "test-token" {
			t.Errorf("unexpected worker request: %s %s", r.Method, r.URL.Path)
		}
		respond(w, 200, workerStatus{OK: true})
	}))
	defer worker.Close()
	handler := newServer(auth, map[string]task{"test": {ID: "test", Control: worker.URL, token: "test-token"}})
	login := func(handler http.Handler, origin, submitted string) *httptest.ResponseRecorder {
		form := url.Values{"username": {"admin"}, "password": {submitted}}.Encode()
		req := httptest.NewRequest("POST", "/auth/local/login", strings.NewReader(form))
		req.Header.Set("Origin", origin)
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		return w
	}
	if response := serve(handler, "GET", "/api/session", "", nil); response.Code != 401 || !strings.Contains(response.Body.String(), `"login":"local"`) {
		t.Fatalf("wrong sign-in mode: %d %s", response.Code, response.Body.String())
	}
	if login(handler, "https://example.com", password).Code != 403 ||
		login(handler, auth.origin, strings.Repeat("x", 64)).Code != 401 ||
		login(newServer(nil, nil), auth.origin, password).Code != 404 ||
		login(newServer(&authService{}, nil), auth.origin, password).Code != 404 {
		t.Fatal("login accepted on a different origin, with the wrong password, or on the public listener")
	}
	beforeLogin := time.Now()
	response := login(handler, auth.origin, password)
	cookies := response.Result().Cookies()
	if response.Code != 204 || len(cookies) != 1 || !cookies[0].HttpOnly {
		t.Fatalf("login failed or unsafe cookie: %d", response.Code)
	}
	cookie := cookies[0]
	if cookie.MaxAge != 8*60*60 || cookie.SameSite != http.SameSiteLaxMode {
		t.Fatalf("unexpected session cookie lifetime or SameSite: %d, %v", cookie.MaxAge, cookie.SameSite)
	}
	expiry := auth.sessions[cookie.Value].expires
	if expiry.Before(beforeLogin.Add(8*time.Hour)) || expiry.After(time.Now().Add(8*time.Hour)) {
		t.Fatal("server-side session does not expire eight hours after login")
	}
	status := serve(handler, "GET", "/api/session", "", cookie)
	var user session
	if status.Code != 200 || json.Unmarshal(status.Body.Bytes(), &user) != nil || !user.Operator || user.Subject != "local:admin" {
		t.Fatalf("wrong role: %d %s", status.Code, status.Body.String())
	}
	if serve(handler, "POST", "/api/tasks/test/pause", auth.origin, cookie).Code != 200 ||
		serve(handler, "POST", "/auth/logout", auth.origin, cookie).Code != 204 ||
		serve(handler, "GET", "/api/session", "", cookie).Code != 401 {
		t.Fatal("operator action, logout, or session invalidation failed")
	}
}
