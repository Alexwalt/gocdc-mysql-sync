package main

import (
	"errors"
	"net"
	"net/http"
	"net/netip"
	"strconv"
)

type directAdminAccess struct {
	listen string
	local  string
	remote string
	client netip.Addr
}

func newDirectAdminAccess(local, host, client string) (*directAdminAccess, error) {
	if host == "" && client == "" {
		return nil, nil
	}
	localHost, port, splitErr := net.SplitHostPort(local)
	localIP, localErr := netip.ParseAddr(localHost)
	portNumber, portErr := strconv.ParseUint(port, 10, 16)
	if splitErr != nil || localErr != nil || !localIP.Is4() || !localIP.IsLoopback() || portErr != nil || portNumber == 0 {
		return nil, errors.New("direct admin requires a configured IPv4 loopback address and port")
	}
	hostIP, hostErr := netip.ParseAddr(host)
	clientIP, clientErr := netip.ParseAddr(client)
	if hostErr != nil || clientErr != nil || !hostIP.Is4() || !clientIP.Is4() || !hostIP.IsPrivate() || !clientIP.IsPrivate() {
		return nil, errors.New("direct admin requires exact private IPv4 addresses for the server and client")
	}
	return &directAdminAccess{
		listen: net.JoinHostPort("0.0.0.0", port),
		local:  local,
		remote: net.JoinHostPort(hostIP.String(), port),
		client: clientIP,
	}, nil
}

func (a *directAdminAccess) guard(next http.Handler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		peer, err := netip.ParseAddrPort(r.RemoteAddr)
		if err != nil {
			fail(w, http.StatusForbidden, "无法确认管理入口的客户端地址")
			return
		}
		ip := peer.Addr().Unmap()
		if ip.IsLoopback() && r.Host == a.local {
			next.ServeHTTP(w, r)
			return
		}
		if ip != a.client || r.Host != a.remote {
			fail(w, http.StatusForbidden, "当前地址无权访问超管直连入口")
			return
		}

		origins := r.Header.Values("Origin")
		if len(origins) == 0 && (r.Method == http.MethodGet || r.Method == http.MethodHead) {
			next.ServeHTTP(w, r)
			return
		}
		if len(origins) != 1 || origins[0] != "http://"+a.remote {
			fail(w, http.StatusForbidden, "请求来源与超管直连入口不一致")
			return
		}

		// Only translate the origin after verifying the browser-facing origin at the gateway.
		upstream := r.Clone(r.Context())
		upstream.Header.Set("Origin", "http://"+a.local)
		next.ServeHTTP(w, upstream)
	}
}
