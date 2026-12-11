package main

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coreos/go-oidc/v3/oidc/oidctest"
	"github.com/go-jose/go-jose/v4"
	"golang.org/x/oauth2"
)

func TestPassportLogin(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name string
		code int
	}{
		{"success", 303}, {"long-lived token", 303}, {"viewer", 303}, {"bad state", 400}, {"missing cookie", 400},
		{"denied", 401}, {"bad nonce", 401}, {"bad audience", 401}, {"bad issuer", 401},
		{"bad authorized party", 401}, {"expired token", 401}, {"bad signature", 401},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var issuer, nonce, challenge string
			origin := "http://localhost:9180"
			mux := http.NewServeMux()
			mux.HandleFunc("GET /.well-known/openid-configuration", func(w http.ResponseWriter, _ *http.Request) {
				respond(w, 200, map[string]any{
					"issuer": issuer, "authorization_endpoint": issuer + "/authorize",
					"token_endpoint": issuer + "/token", "jwks_uri": issuer + "/keys",
					"id_token_signing_alg_values_supported": []string{"RS256"},
				})
			})
			mux.HandleFunc("GET /keys", func(w http.ResponseWriter, _ *http.Request) {
				respond(w, 200, jose.JSONWebKeySet{Keys: []jose.JSONWebKey{{Key: &key.PublicKey, KeyID: "test", Algorithm: "RS256", Use: "sig"}}})
			})
			mux.HandleFunc("POST /token", func(w http.ResponseWriter, r *http.Request) {
				id, secret, ok := r.BasicAuth()
				if !ok || id != "cdc-test" || secret != "client-secret" ||
					r.FormValue("code") != "code-1" ||
					r.FormValue("grant_type") != "authorization_code" ||
					r.FormValue("redirect_uri") != origin+"/auth/oidc/callback" ||
					oauth2.S256ChallengeFromVerifier(r.FormValue("code_verifier")) != challenge {
					t.Error("incorrect Basic, redirect URI, or PKCE verifier")
					http.Error(w, "bad exchange", 400)
					return
				}
				now := time.Now()
				claims := map[string]any{
					"iss": issuer, "sub": "operator", "aud": "cdc-test",
					"iat": now.Unix(), "exp": now.Add(5 * time.Minute).Unix(),
					"nonce": nonce, "name": "运维同事",
				}
				switch tc.name {
				case "long-lived token":
					claims["exp"] = now.Add(12 * time.Hour).Unix()
				case "viewer":
					claims["sub"] = "viewer"
				case "bad nonce":
					claims["nonce"] = "other-nonce"
				case "bad audience":
					claims["aud"] = "other-client"
				case "bad issuer":
					claims["iss"] = issuer + "/another"
				case "bad authorized party":
					claims["aud"] = []string{"cdc-test", "other-client"}
					claims["azp"] = "other-client"
				case "expired token":
					claims["exp"] = now.Add(-time.Minute).Unix()
				}
				payload, _ := json.Marshal(claims)
				jwt := oidctest.SignIDToken(key, "test", "RS256", string(payload))
				if tc.name == "bad signature" {
					parts := strings.Split(jwt, ".")
					parts[2] = strings.Repeat("A", len(parts[2]))
					jwt = strings.Join(parts, ".")
				}
				respond(w, 200, map[string]string{"access_token": "opaque-token", "token_type": "Bearer", "id_token": jwt})
			})
			provider := httptest.NewServer(mux)
			defer provider.Close()
			issuer = provider.URL
			a, err := newAuth(context.Background(), origin, issuer, "cdc-test", "client-secret", true, []string{"operator"})
			if err != nil {
				t.Fatal(err)
			}
			a.accounts, err = loadAccounts(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			if err := a.accounts.importLegacy(oidcSettings{Issuer: issuer, ClientID: "cdc-test", Operators: "operator"}); err != nil {
				t.Fatal(err)
			}
			handler := newServer(a, nil)
			start := serve(handler, "GET", "/auth/oidc/login", "", nil)
			redirect, err := url.Parse(start.Header().Get("Location"))
			if err != nil || start.Code != 302 || redirect.Path != "/authorize" {
				t.Fatalf("unexpected login redirect %d %v", start.Code, redirect)
			}
			params := redirect.Query()
			nonce, challenge = params.Get("nonce"), params.Get("code_challenge")
			if nonce == "" || challenge == "" || params.Get("code_challenge_method") != "S256" ||
				params.Get("scope") != "openid profile" || params.Get("response_type") != "code" ||
				params.Get("redirect_uri") != origin+"/auth/oidc/callback" {
				t.Fatal("missing Passport authorization parameters")
			}
			flow := start.Result().Cookies()[0]
			if !flow.HttpOnly || flow.SameSite != http.SameSiteLaxMode {
				t.Fatal("incorrect login cookie attributes")
			}
			callback := "/auth/oidc/callback?code=code-1&state=" + url.QueryEscape(params.Get("state"))
			switch tc.name {
			case "bad state":
				callback = "/auth/oidc/callback?code=code-1&state=bad"
			case "missing cookie":
				flow = nil
			case "denied":
				callback += "&error=access_denied"
			}
			finish := serve(handler, "GET", callback, "", flow)
			if finish.Code != tc.code {
				t.Fatalf("callback got %d, want %d: %s", finish.Code, tc.code, finish.Body.String())
			}
			var authenticated *http.Cookie
			for _, cookie := range finish.Result().Cookies() {
				if cookie.Name == sessionCookie {
					authenticated = cookie
				}
			}
			if tc.code != 303 {
				if authenticated != nil {
					t.Fatal("rejected callback issued a session")
				}
				return
			}
			if authenticated == nil || !authenticated.HttpOnly || finish.Header().Get("Location") != "/" {
				t.Fatal("missing session or clean redirect")
			}
			if tc.name == "long-lived token" {
				if authenticated.MaxAge != 8*60*60 {
					t.Fatalf("session must be capped at eight hours, got %d seconds", authenticated.MaxAge)
				}
			} else if authenticated.MaxAge <= 0 || authenticated.MaxAge > 5*60 {
				t.Fatalf("session must expire before its ID Token, got %d seconds", authenticated.MaxAge)
			}
			sessionRes := serve(handler, "GET", "/api/session", "", authenticated)
			var user session
			if json.Unmarshal(sessionRes.Body.Bytes(), &user) != nil || sessionRes.Code != 200 || user.Operator != (tc.name != "viewer") {
				t.Fatalf("incorrect role: %d %s", sessionRes.Code, sessionRes.Body.String())
			}
			if tc.name == "viewer" {
				id := accountID(issuer, "cdc-test", "viewer")
				entry := a.accounts.entries[id]
				if entry.LastLogin == nil || entry.Role != "viewer" {
					t.Fatal("verified Passport subject was not registered as read-only")
				}
				platform := &platform{accounts: a.accounts, settings: oidcSettings{Issuer: issuer, ClientID: "cdc-test"}}
				for _, role := range []string{"operator", "viewer"} {
					req := httptest.NewRequest("POST", "/api/settings/accounts/"+id+"/role", strings.NewReader(`{"role":"`+role+`"}`))
					req.SetPathValue("id", id)
					resp := httptest.NewRecorder()
					platform.accountsAPI(resp, req, session{Admin: true, Subject: "local:admin"})
					if resp.Code != 200 {
						t.Fatalf("role update failed: %s", resp.Body)
					}
					check := serve(handler, "GET", "/api/session", "", authenticated)
					if json.Unmarshal(check.Body.Bytes(), &user) != nil || user.Operator != (role == "operator") {
						t.Fatal("existing session did not pick up latest role")
					}
				}
			}
			if serve(handler, "GET", callback, "", flow).Code != 400 {
				t.Fatal("accepted callback replay")
			}
			if serve(handler, "POST", "/auth/logout", origin, authenticated).Code != 204 ||
				serve(handler, "GET", "/api/session", "", authenticated).Code != 401 {
				t.Fatal("logout did not revoke session")
			}
		})
	}
}

func serve(handler http.Handler, method, path, origin string, cookie *http.Cookie) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, nil)
	if origin != "" {
		r.Header.Set("Origin", origin)
	}
	if cookie != nil {
		r.AddCookie(cookie)
	}
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	return w
}

func TestTaskAPI(t *testing.T) {
	var actions []string
	worker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-CDC-Token") != "worker-secret" {
			t.Error("worker did not get its token")
		}
		if r.Method == "POST" {
			actions = append(actions, r.URL.Path)
		}
		if r.URL.Path == "/ctl/status" {
			fmt.Fprint(w, `{"ok":true,"state":"running","last_pos":"mysql-bin.000001:100","last_error":"restricted error"}`)
			return
		}
		fmt.Fprint(w, `{"ok":true}`)
	}))
	defer worker.Close()
	expires := time.Now().Add(time.Hour)
	auth := &authService{origin: "https://cdc.example.test", sessions: map[string]session{
		"operator": {Subject: "op", Operator: true, expires: expires},
		"viewer":   {Subject: "viewer", expires: expires},
		"expired":  {expires: time.Now().Add(-time.Minute)},
	}}
	reportFile := filepath.Join(t.TempDir(), "latest.json")
	if err := os.WriteFile(reportFile, []byte(`{"at":"now","tables":[{"table":"mock.users","rows_src":2,"rows_dst":1,"diff_buckets":1,"row_diffs":[{"only_src":["restricted data"]}]}]}`), 0600); err != nil {
		t.Fatal(err)
	}
	handler := newServer(auth, map[string]task{"mock": {
		ID: "mock", Name: "MySQL 任务", Control: worker.URL, TokenEnv: "SECRET_ENV",
		token: "worker-secret", Report: reportFile,
	}})
	for _, tc := range []struct {
		name, method, path, origin, sid string
		code                            int
	}{
		{"anonymous", "GET", "/api/tasks", "", "", 401},
		{"expired", "GET", "/api/tasks", "", "expired", 401},
		{"task list", "GET", "/api/tasks", "", "viewer", 200},
		{"status", "GET", "/api/tasks/mock/status", "", "viewer", 200},
		{"operator status", "GET", "/api/tasks/mock/status", "", "operator", 200},
		{"report", "GET", "/api/tasks/mock/report", "", "viewer", 200},
		{"viewer pause", "POST", "/api/tasks/mock/pause", auth.origin, "viewer", 403},
		{"cross-origin pause", "POST", "/api/tasks/mock/pause", "https://other.example", "operator", 403},
		{"missing origin", "POST", "/api/tasks/mock/resume", "", "operator", 403},
		{"pause", "POST", "/api/tasks/mock/pause", auth.origin, "operator", 200},
		{"resume", "POST", "/api/tasks/mock/resume", auth.origin, "operator", 200},
		{"unsupported setpos", "POST", "/api/tasks/mock/setpos", auth.origin, "operator", 404},
		{"unknown task", "GET", "/api/tasks/unknown/status", "", "viewer", 404},
		{"public assets", "GET", "/", "", "", 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := serve(handler, tc.method, tc.path, tc.origin, &http.Cookie{Name: sessionCookie, Value: tc.sid})
			if w.Code != tc.code {
				t.Fatalf("got %d want %d: %s", w.Code, tc.code, w.Body.String())
			}
			body := w.Body.String()
			for _, secret := range []string{worker.URL, "worker-secret", "SECRET_ENV", reportFile, "restricted data"} {
				if strings.Contains(body, secret) {
					t.Errorf("response leaked %q", secret)
				}
			}
			if tc.name == "status" && strings.Contains(body, "restricted error") {
				t.Fatal("viewer saw private worker error")
			}
		})
	}
	if fmt.Sprint(actions) != "[/ctl/pause /ctl/resume]" {
		t.Fatalf("unexpected forwarded actions: %v", actions)
	}
}

func TestLoadTasksRejectsNonLocalWorkers(t *testing.T) {
	t.Setenv("MOCK_WORKER_TOKEN", "secret")
	filename := filepath.Join(t.TempDir(), "tasks.json")
	for _, address := range []string{"http://127.0.0.1:9102", "http://[::1]:9102", "http://192.0.2.10:9102", "http://127.0.0.1:9102/internal"} {
		t.Run(address, func(t *testing.T) {
			b, _ := json.Marshal([]task{{ID: "test", Name: "test", Control: address, TokenEnv: "MOCK_WORKER_TOKEN"}})
			if err := os.WriteFile(filename, b, 0600); err != nil {
				t.Fatal(err)
			}
			_, err := loadTasks(filename)
			want := address == "http://127.0.0.1:9102" || address == "http://[::1]:9102"
			if (err == nil) != want {
				t.Fatalf("got error %v", err)
			}
		})
	}
}

func TestPendingOIDCDoesNotPermitTaskAccess(t *testing.T) {
	handler := newServer(nil, map[string]task{"private": {ID: "private", Name: "private"}})
	for _, route := range []struct{ method, path string }{
		{"GET", "/api/session"}, {"GET", "/api/tasks"}, {"GET", "/api/tasks/private/status"},
		{"GET", "/api/tasks/private/report"}, {"POST", "/api/tasks/private/pause"},
	} {
		response := serve(handler, route.method, route.path, "", nil)
		if response.Code != 503 || strings.Contains(response.Body.String(), "private") {
			t.Errorf("%s %s got %d: %s", route.method, route.path, response.Code, response.Body.String())
		}
	}
	if serve(handler, "GET", "/", "", nil).Code != 200 {
		t.Fatal("pending state should serve the landing page")
	}
}
