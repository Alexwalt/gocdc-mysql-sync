package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestDirectAdminAccessConfiguration(t *testing.T) {
	config, err := newDirectAdminAccess("127.0.0.1:19181", "", "")
	if err != nil || config != nil {
		t.Fatalf("direct admin should be opt-in: config=%+v err=%v", config, err)
	}
	config, err = newDirectAdminAccess("127.0.0.1:19181", "10.8.0.4", "10.8.0.6")
	if err != nil || config.listen != "0.0.0.0:19181" || config.remote != "10.8.0.4:19181" {
		t.Fatalf("unexpected direct admin config: %+v, %v", config, err)
	}
	for _, tc := range []struct{ local, host, client string }{
		{"0.0.0.0:19181", "10.8.0.4", "10.8.0.6"},
		{"127.0.0.1:0", "10.8.0.4", "10.8.0.6"},
		{"127.0.0.1:19181", "10.8.0.4", ""},
		{"127.0.0.1:19181", "10.8.0.4", "10.8.0.0/24"},
		{"127.0.0.1:19181", "192.0.2.4", "10.8.0.6"},
	} {
		if _, err := newDirectAdminAccess(tc.local, tc.host, tc.client); err == nil {
			t.Errorf("invalid configuration accepted: %+v", tc)
		}
	}
}

func TestDirectAdminAccessGuard(t *testing.T) {
	const local = "127.0.0.1:19181"
	const host = "10.8.0.4:19181"
	const client = "10.8.0.6:4321"
	config, err := newDirectAdminAccess(local, "10.8.0.4", "10.8.0.6")
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name, peer, host, method string
		origins                  []string
		forwardedOrigin          string
		want                     int
	}{
		{"loopback", "127.0.0.1:4330", local, http.MethodPost, []string{"http://" + local}, "http://" + local, 204},
		{"direct page", client, host, http.MethodGet, nil, "", 204},
		{"direct login", client, host, http.MethodPost, []string{"http://" + host}, "http://" + local, 204},
		{"unlisted client", "10.8.0.7:4330", host, http.MethodGet, nil, "", 403},
		{"foreign host", client, local, http.MethodGet, nil, "", 403},
		{"missing origin", client, host, http.MethodPost, nil, "", 403},
		{"cross-origin login", client, host, http.MethodPost, []string{"http://" + local}, "", 403},
		{"multiple origins", client, host, http.MethodPost, []string{"http://" + host, "http://other.example"}, "", 403},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, "http://"+tc.host+"/auth/local/login", nil)
			req.RemoteAddr = tc.peer
			req.Header.Set("X-Forwarded-For", "10.8.0.6")
			for _, origin := range tc.origins {
				req.Header.Add("Origin", origin)
			}
			originalOrigin := req.Header.Get("Origin")
			called := false
			handler := config.guard(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				called = true
				if got := r.Header.Get("Origin"); got != tc.forwardedOrigin {
					t.Errorf("forwarded origin = %q, want %q", got, tc.forwardedOrigin)
				}
				w.WriteHeader(http.StatusNoContent)
			}))
			res := httptest.NewRecorder()
			handler.ServeHTTP(res, req)
			if res.Code != tc.want || called != (tc.want == 204) {
				t.Fatalf("status = %d, handler called = %t, want status %d", res.Code, called, tc.want)
			}
			if req.Header.Get("Origin") != originalOrigin {
				t.Fatal("original request was modified")
			}
		})
	}
}
