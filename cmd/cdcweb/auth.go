package main

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
	"golang.org/x/oauth2"
)

const (
	flowCookie    = "cdc_web_login"
	sessionCookie = "cdc_web_session"
	loginTTL      = 5 * time.Minute
	sessionTTL    = 10 * time.Minute
)

type loginFlow struct {
	state, nonce, verifier string
	expires                time.Time
}

type session struct {
	accountID string
	Subject   string `json:"subject"`
	Name      string `json:"name"`
	Operator  bool   `json:"operator"`
	Admin     bool   `json:"admin"`
	expires   time.Time
}

type authService struct {
	accounts    *accountDirectory
	origin      string
	secure      bool
	config      oauth2.Config
	verifier    *oidc.IDTokenVerifier
	client      *http.Client
	operators   map[string]bool
	admins      map[string]bool
	localDigest []byte
	mu          sync.Mutex
	flows       map[string]loginFlow
	sessions    map[string]session
}

func webURL(raw string, allowHTTP bool) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || u.Fragment != "" ||
		(u.Scheme != "https" && !(allowHTTP && u.Scheme == "http")) {
		return nil, fmt.Errorf("OIDC 和管理地址应使用 HTTPS，内网联调可显式启用 HTTP")
	}
	return u, nil
}

func newAuth(ctx context.Context, origin, issuer, clientID, secret string, allowHTTP bool, operators []string) (*authService, error) {
	base, err := webURL(origin, allowHTTP)
	if err != nil || base.Path != "" || base.RawQuery != "" {
		return nil, fmt.Errorf("CDC_WEB_PUBLIC_ORIGIN 必须是合法的站点 Origin，且末尾没有斜线")
	}
	iss, err := webURL(issuer, allowHTTP)
	if err != nil || iss.RawQuery != "" || strings.HasSuffix(issuer, "/") || clientID == "" || secret == "" {
		return nil, fmt.Errorf("请配置 Passport Issuer、Client ID 和 Client Secret")
	}
	client := &http.Client{Timeout: 8 * time.Second, CheckRedirect: refuseRedirect}
	provider, err := oidc.NewProvider(oidc.ClientContext(ctx, client), issuer)
	if err != nil {
		return nil, fmt.Errorf("无法完成 Passport Discovery")
	}
	endpoint := provider.Endpoint()
	var discovery struct {
		JWKS string `json:"jwks_uri"`
	}
	if err := provider.Claims(&discovery); err != nil {
		return nil, fmt.Errorf("无法读取 Passport JWKS 配置")
	}
	for _, raw := range []string{endpoint.AuthURL, endpoint.TokenURL, discovery.JWKS} {
		u, err := webURL(raw, allowHTTP)
		if err != nil || u.Scheme != iss.Scheme || u.Host != iss.Host {
			return nil, fmt.Errorf("Passport 授权、Token 和 JWKS 地址须与 Issuer 同源")
		}
	}
	endpoint.AuthStyle = oauth2.AuthStyleInHeader
	a := &authService{
		origin: origin, secure: base.Scheme == "https", client: client,
		config: oauth2.Config{ClientID: clientID, ClientSecret: secret, Endpoint: endpoint,
			RedirectURL: origin + "/auth/oidc/callback", Scopes: []string{oidc.ScopeOpenID, "profile"}},
		verifier:  provider.Verifier(&oidc.Config{ClientID: clientID, SupportedSigningAlgs: []string{oidc.RS256}}),
		operators: make(map[string]bool), admins: make(map[string]bool), flows: make(map[string]loginFlow), sessions: make(map[string]session),
	}
	for _, subject := range operators {
		if subject := strings.TrimSpace(subject); subject != "" {
			a.operators[subject] = true
		}
	}
	return a, nil
}

func refuseRedirect(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

func (a *authService) cookie(w http.ResponseWriter, name, value string, maxAge int) {
	http.SetCookie(w, &http.Cookie{
		Name: name, Value: value, Path: "/", MaxAge: maxAge, HttpOnly: true,
		Secure: a.secure, SameSite: http.SameSiteLaxMode,
	})
}

func (a *authService) prune(now time.Time) {
	for id, flow := range a.flows {
		if !flow.expires.After(now) {
			delete(a.flows, id)
		}
	}
	for id, s := range a.sessions {
		if !s.expires.After(now) {
			delete(a.sessions, id)
		}
	}
}

func (a *authService) login(w http.ResponseWriter, r *http.Request) {
	id := rand.Text()
	flow := loginFlow{state: rand.Text(), nonce: rand.Text(), verifier: oauth2.GenerateVerifier(), expires: time.Now().Add(loginTTL)}
	a.mu.Lock()
	a.prune(time.Now())
	if prior, err := r.Cookie(flowCookie); err == nil {
		delete(a.flows, prior.Value)
	}
	if len(a.flows) >= 4096 {
		a.mu.Unlock()
		http.Error(w, "登录请求过多，请稍后重试", http.StatusServiceUnavailable)
		return
	}
	a.flows[id] = flow
	a.mu.Unlock()
	a.cookie(w, flowCookie, id, int(loginTTL.Seconds()))
	http.Redirect(w, r, a.config.AuthCodeURL(flow.state, oidc.Nonce(flow.nonce),
		oauth2.S256ChallengeOption(flow.verifier)), http.StatusFound)
}

func (a *authService) callback(w http.ResponseWriter, r *http.Request) {
	cookie, err := r.Cookie(flowCookie)
	if err != nil {
		http.Error(w, "登录已过期，请从首页重新登录", http.StatusBadRequest)
		return
	}
	query := r.URL.Query()
	a.mu.Lock()
	flow, ok := a.flows[cookie.Value]
	ok = ok && flow.expires.After(time.Now()) && subtle.ConstantTimeCompare([]byte(flow.state), []byte(query.Get("state"))) == 1
	if ok {
		delete(a.flows, cookie.Value)
	}
	a.mu.Unlock()
	if !ok {
		http.Error(w, "登录状态无效，请从首页重新登录", http.StatusBadRequest)
		return
	}
	a.cookie(w, flowCookie, "", -1)
	if query.Has("error") || query.Get("code") == "" {
		http.Error(w, "Passport 未完成授权，请检查应用权限并重新登录", http.StatusUnauthorized)
		return
	}

	ctx := oidc.ClientContext(r.Context(), a.client)
	token, err := a.config.Exchange(ctx, query.Get("code"), oauth2.VerifierOption(flow.verifier))
	if err != nil {
		http.Error(w, "Passport 授权码兑换失败，请重新登录", http.StatusUnauthorized)
		return
	}
	raw, _ := token.Extra("id_token").(string)
	identity, err := a.verifier.Verify(ctx, raw)
	now := time.Now()
	var claims struct {
		Name     string `json:"name"`
		Username string `json:"preferred_username"`
		Party    string `json:"azp"`
	}
	if err != nil || identity.Subject == "" || identity.Nonce != flow.nonce ||
		identity.IssuedAt.IsZero() || identity.IssuedAt.After(now.Add(time.Minute)) ||
		identity.Claims(&claims) != nil ||
		((len(identity.Audience) > 1 || claims.Party != "") && claims.Party != a.config.ClientID) {
		http.Error(w, "Passport 身份校验失败，请重新登录", http.StatusUnauthorized)
		return
	}
	expires := now.Add(sessionTTL)
	if identity.Expiry.Before(expires) {
		expires = identity.Expiry
	}
	seconds := int(time.Until(expires).Seconds())
	if seconds < 1 {
		http.Error(w, "Passport 身份已过期，请重新登录", http.StatusUnauthorized)
		return
	}
	name := claims.Name
	if name == "" {
		name = claims.Username
	}
	if name == "" {
		name = identity.Subject
	}

	u := session{Subject: identity.Subject, Name: name, Operator: a.operators[identity.Subject], Admin: a.admins[identity.Subject], expires: expires}
	if a.accounts != nil {
		u.accountID, err = a.accounts.login(identity.Issuer, a.config.ClientID, identity.Subject, name, claims.Username, now)
		if err != nil {
			fail(w, 500, "无法登记登录用户")
			return
		}
	}
	if !a.createSession(w, r, u, now) {
		return
	}
	http.Redirect(w, r, "/", http.StatusSeeOther)
}

func (a *authService) createSession(w http.ResponseWriter, r *http.Request, user session, now time.Time) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.prune(now)
	if old, err := r.Cookie(sessionCookie); err == nil {
		delete(a.sessions, old.Value)
	}
	if len(a.sessions) >= 4096 {
		fail(w, http.StatusServiceUnavailable, "登录会话已达上限，请稍后重试")
		return false
	}
	id := rand.Text()
	a.sessions[id] = user
	a.cookie(w, sessionCookie, id, int(user.expires.Sub(now).Seconds()))
	return true
}

func (a *authService) current(r *http.Request) (session, bool) {
	cookie, err := r.Cookie(sessionCookie)
	if err != nil {
		return session{}, false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	s, ok := a.sessions[cookie.Value]
	if ok && s.accountID != "" && a.accounts != nil {
		role := a.accounts.role(s.accountID)
		s.Admin = role == "admin"
		s.Operator = s.Admin || role == "operator"
	}
	return s, ok && s.expires.After(time.Now())
}

func (a *authService) logout(w http.ResponseWriter, r *http.Request) {
	if !a.sameOrigin(w, r) {
		return
	}
	if cookie, err := r.Cookie(sessionCookie); err == nil {
		a.mu.Lock()
		delete(a.sessions, cookie.Value)
		a.mu.Unlock()
	}
	a.cookie(w, sessionCookie, "", -1)
	w.WriteHeader(http.StatusNoContent)
}

func (a *authService) sameOrigin(w http.ResponseWriter, r *http.Request) bool {
	if r.Header.Get("Origin") != a.origin {
		fail(w, http.StatusForbidden, "请求来源与管理台配置不一致")
		return false
	}
	return true
}
