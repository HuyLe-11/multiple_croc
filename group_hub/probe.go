package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strings"
	"time"
)

// ProbeResult reports reachability and round-trip latency to a Relay endpoint.
type ProbeResult struct {
	Address   string `json:"address"`
	Reachable bool   `json:"reachable"`
	RTTMs     int64  `json:"rttMs"`
	Protocol  string `json:"protocol"`
	Detail    string `json:"detail"`
	CheckedAt int64  `json:"checkedAt"`
}

// BinaryStatus reports whether croc and cloudflared are runnable on this host.
type BinaryStatus struct {
	CrocPath             string   `json:"crocPath"`
	CrocAvailable        bool     `json:"crocAvailable"`
	CrocVersion          string   `json:"crocVersion"`
	CloudflaredPath      string   `json:"cloudflaredPath"`
	CloudflaredAvailable bool     `json:"cloudflaredAvailable"`
	CloudflaredVersion   string   `json:"cloudflaredVersion"`
	Hostname             string   `json:"hostname"`
	OS                   string   `json:"os"`
	Arch                 string   `json:"arch"`
	LANIPs               []string `json:"lanIPs"`
}

// ProbeRelayEndpoint checks connectivity and latency from this machine to either
// a WebSocket relay URL (ws:// or wss://) or a TCP relay address (host:port).
func ProbeRelayEndpoint(ctx context.Context, rawAddr string) ProbeResult {
	trimmed := strings.TrimSpace(rawAddr)
	nowUnix := time.Now().UnixMilli()
	if trimmed == "" {
		return ProbeResult{
			Address:   "",
			Reachable: false,
			Detail:    "Chưa cấu hình địa chỉ",
			CheckedAt: nowUnix,
		}
	}

	lower := strings.ToLower(trimmed)
	if strings.HasPrefix(lower, "ws://") || strings.HasPrefix(lower, "wss://") ||
		strings.HasPrefix(lower, "http://") || strings.HasPrefix(lower, "https://") {
		return probeHTTPOrWSRelay(ctx, trimmed, nowUnix)
	}
	return probeTCPRelay(ctx, trimmed, nowUnix)
}

func probeHTTPOrWSRelay(ctx context.Context, rawAddr string, nowUnix int64) ProbeResult {
	u, err := url.Parse(rawAddr)
	if err != nil || u.Host == "" {
		return ProbeResult{
			Address:   rawAddr,
			Reachable: false,
			Protocol:  "ws",
			Detail:    "URL không hợp lệ",
			CheckedAt: nowUnix,
		}
	}

	httpScheme := "http"
	protoLabel := "WS"
	if strings.EqualFold(u.Scheme, "wss") || strings.EqualFold(u.Scheme, "https") {
		httpScheme = "https"
		protoLabel = "WSS/TLS"
	}
	healthURL := (&url.URL{
		Scheme: httpScheme,
		Host:   u.Host,
		Path:   "/healthz",
	}).String()

	probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	transport := &http.Transport{
		DisableKeepAlives: true,
		TLSClientConfig:   &tls.Config{MinVersion: tls.VersionTLS12},
	}
	defer transport.CloseIdleConnections()
	client := &http.Client{
		Transport: transport,
		Timeout:   5 * time.Second,
	}

	req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, healthURL, nil)
	if err != nil {
		return ProbeResult{
			Address:   rawAddr,
			Reachable: false,
			Protocol:  protoLabel,
			Detail:    err.Error(),
			CheckedAt: nowUnix,
		}
	}

	start := time.Now()
	resp, err := client.Do(req)
	elapsed := time.Since(start).Milliseconds()
	if err != nil {
		return ProbeResult{
			Address:   rawAddr,
			Reachable: false,
			RTTMs:     elapsed,
			Protocol:  protoLabel,
			Detail:    fmt.Sprintf("Không kết nối được: %v", err),
			CheckedAt: nowUnix,
		}
	}
	_ = resp.Body.Close()

	// Cloudflare tunnel origin errors return 502 / 503 / 530 when local relay or cloudflared died.
	if resp.StatusCode >= 500 {
		return ProbeResult{
			Address:   rawAddr,
			Reachable: false,
			RTTMs:     elapsed,
			Protocol:  protoLabel,
			Detail:    fmt.Sprintf("Tunnel/Relay đích không phản hồi (HTTP %d)", resp.StatusCode),
			CheckedAt: nowUnix,
		}
	}

	if resp.StatusCode == http.StatusOK {
		return ProbeResult{
			Address:   rawAddr,
			Reachable: true,
			RTTMs:     max(int64(1), elapsed),
			Protocol:  protoLabel,
			Detail:    "WS Bridge sẵn sàng (/healthz OK)",
			CheckedAt: nowUnix,
		}
	}

	return ProbeResult{
		Address:   rawAddr,
		Reachable: true,
		RTTMs:     max(int64(1), elapsed),
		Protocol:  protoLabel,
		Detail:    fmt.Sprintf("Phản hồi HTTP %d", resp.StatusCode),
		CheckedAt: nowUnix,
	}
}

func probeTCPRelay(ctx context.Context, rawAddr string, nowUnix int64) ProbeResult {
	target := rawAddr
	if _, _, err := net.SplitHostPort(target); err != nil {
		target = net.JoinHostPort(target, "9009")
	}

	probeCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	start := time.Now()
	conn, err := (&net.Dialer{Timeout: 3 * time.Second}).DialContext(probeCtx, "tcp", target)
	elapsed := time.Since(start).Milliseconds()
	if err != nil {
		return ProbeResult{
			Address:   rawAddr,
			Reachable: false,
			RTTMs:     elapsed,
			Protocol:  "TCP",
			Detail:    fmt.Sprintf("TCP lỗi: %v", err),
			CheckedAt: nowUnix,
		}
	}
	_ = conn.Close()
	return ProbeResult{
		Address:   rawAddr,
		Reachable: true,
		RTTMs:     max(int64(1), elapsed),
		Protocol:  "TCP",
		Detail:    fmt.Sprintf("TCP %s mở", target),
		CheckedAt: nowUnix,
	}
}

// CheckLocalBinaries inspects croc, cloudflared, and host network info.
func CheckLocalBinaries(cfg HubConfig) BinaryStatus {
	hostname, _ := os.Hostname()
	st := BinaryStatus{
		CrocPath:        cfg.CrocPath,
		CloudflaredPath: cfg.CloudflaredPath,
		Hostname:        hostname,
		OS:              runtime.GOOS,
		Arch:            runtime.GOARCH,
		LANIPs:          discoverLANIPv4s(),
	}

	if ver, ok := runQuickVersion(cfg.CrocPath, "--version"); ok {
		st.CrocAvailable = true
		st.CrocVersion = ver
	}
	if ver, ok := runQuickVersion(cfg.CloudflaredPath, "--version"); ok {
		st.CloudflaredAvailable = true
		st.CloudflaredVersion = ver
	}
	return st
}

func runQuickVersion(binPath string, arg string) (string, bool) {
	cleaned := CleanAndExpandTextPath(binPath)
	if cleaned == "" {
		cleaned = strings.TrimSpace(binPath)
	}
	if cleaned == "" {
		return "", false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2500*time.Millisecond)
	defer cancel()
	out, err := exec.CommandContext(ctx, cleaned, arg).CombinedOutput()
	if err != nil && len(out) == 0 {
		// Also try raw LookPath in case binPath was a bare binary name.
		if looked, lookErr := exec.LookPath(strings.TrimSpace(binPath)); lookErr == nil {
			out, err = exec.CommandContext(ctx, looked, arg).CombinedOutput()
		}
	}
	if err != nil {
		return "", false
	}
	firstLine := strings.TrimSpace(strings.Split(string(out), "\n")[0])
	return firstLine, true
}

func discoverLANIPv4s() []string {
	var out []string
	ifaces, err := net.Interfaces()
	if err != nil {
		return out
	}
	for _, iface := range ifaces {
		if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 {
			continue
		}
		addrs, addrErr := iface.Addrs()
		if addrErr != nil {
			continue
		}
		for _, a := range addrs {
			ipNet, ok := a.(*net.IPNet)
			if !ok || ipNet.IP == nil {
				continue
			}
			ip4 := ipNet.IP.To4()
			if ip4 != nil && !ip4.IsLoopback() {
				s := ip4.String()
				if !slices.Contains(out, s) {
					out = append(out, s)
				}
			}
		}
	}
	return out
}
