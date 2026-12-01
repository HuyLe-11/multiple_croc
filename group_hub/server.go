package main

import (
	"context"
	"crypto/tls"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

//go:embed static/*
var embeddedStaticFS embed.FS

//go:embed supabase/schema.sql
var embeddedSchemaSQL string

// HubServer wires the HTTP API, static embedded frontend, SSE broker, and CLI manager.
type HubServer struct {
	store  *ConfigStore
	broker *EventBroker
	pm     *ProcessManager
	mux    *http.ServeMux
}

func NewHubServer(store *ConfigStore) (*HubServer, error) {
	broker := NewEventBroker()
	pm := NewProcessManager(store, broker)
	s := &HubServer{
		store:  store,
		broker: broker,
		pm:     pm,
		mux:    http.NewServeMux(),
	}
	if err := s.registerRoutes(); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *HubServer) Handler() http.Handler {
	return s.mux
}

func (s *HubServer) Shutdown() {
	s.pm.StopAll()
}

func (s *HubServer) registerRoutes() error {
	staticSub, err := fs.Sub(embeddedStaticFS, "static")
	if err != nil {
		return err
	}
	fileServer := http.FileServer(http.FS(staticSub))

	s.mux.HandleFunc("/api/bootstrap", s.handleBootstrap)
	s.mux.HandleFunc("/api/config", s.handleConfig)
	s.mux.HandleFunc("/api/invite/decode", s.handleInviteDecode)
	s.mux.HandleFunc("/api/supabase/test", s.handleSupabaseTest)
	s.mux.HandleFunc("/api/paths/inspect", s.handlePathsInspect)
	s.mux.HandleFunc("/api/probe", s.handleProbe)
	s.mux.HandleFunc("/api/relay/start", s.handleRelayStart)
	s.mux.HandleFunc("/api/relay/stop", s.handleRelayStop)
	s.mux.HandleFunc("/api/transfer/preview", s.handleTransferPreview)
	s.mux.HandleFunc("/api/transfer/send", s.handleTransferSend)
	s.mux.HandleFunc("/api/transfer/receive", s.handleTransferReceive)
	s.mux.HandleFunc("/api/processes", s.handleProcessesList)
	s.mux.HandleFunc("/api/processes/stop", s.handleProcessesStop)
	s.mux.HandleFunc("/api/events", s.handleEvents)

	s.mux.Handle("/", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		fileServer.ServeHTTP(w, r)
	}))
	return nil
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]any{
		"ok":    false,
		"error": msg,
	})
}

func decodeJSONBody(w http.ResponseWriter, r *http.Request, dst any) error {
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	defer r.Body.Close()
	dec := json.NewDecoder(r.Body)
	if err := dec.Decode(dst); err != nil {
		return fmt.Errorf("dữ liệu JSON không hợp lệ: %w", err)
	}
	return nil
}

func (s *HubServer) handleBootstrap(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	cfg := s.store.Get()
	invite, _ := EncodeInviteToken(cfg)
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":                true,
		"config":            cfg,
		"inviteToken":       invite,
		"binaries":          CheckLocalBinaries(cfg),
		"sendInspection":    InspectSendPaths(cfg.SendPathsText),
		"receiveInspection": InspectReceiveDir(cfg.ReceiveDirText, false),
		"processes":         s.pm.ListSnapshots(true),
		"schemaSQL":         embeddedSchemaSQL,
	})
}

type configUpdateReq struct {
	DisplayName      *string           `json:"displayName"`
	GroupRoom        *string           `json:"groupRoom"`
	SupabaseURL      *string           `json:"supabaseUrl"`
	SupabaseAnonKey  *string           `json:"supabaseAnonKey"`
	CrocPath         *string           `json:"crocPath"`
	CloudflaredPath  *string           `json:"cloudflaredPath"`
	RelayPass        *string           `json:"relayPass"`
	ChunkPolicy      *string           `json:"chunkPolicy"`
	NoLocal          *bool             `json:"noLocal"`
	SendPathsText    *string           `json:"sendPathsText"`
	SavedSendPaths   *[]SavedPathEntry `json:"savedSendPaths"`
	ReceiveDirText   *string           `json:"receiveDirText"`
	SavedReceiveDirs *[]SavedPathEntry `json:"savedReceiveDirs"`
	LocalRelayAPorts *string           `json:"localRelayAPorts"`
	LocalRelayAWSPort *int             `json:"localRelayAWSPort"`
	LocalRelayBPorts *string           `json:"localRelayBPorts"`
	LocalRelayBWSPort *int             `json:"localRelayBWSPort"`
}

func (s *HubServer) handleConfig(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		cfg := s.store.Get()
		invite, _ := EncodeInviteToken(cfg)
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":          true,
			"config":      cfg,
			"inviteToken": invite,
		})
		return
	}
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	var req configUpdateReq
	if err := decodeJSONBody(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	updated, err := s.store.Update(func(cfg *HubConfig) {
		if req.DisplayName != nil {
			cfg.DisplayName = *req.DisplayName
		}
		if req.GroupRoom != nil {
			cfg.GroupRoom = *req.GroupRoom
		}
		if req.SupabaseURL != nil {
			cfg.SupabaseURL = *req.SupabaseURL
		}
		if req.SupabaseAnonKey != nil {
			cfg.SupabaseAnonKey = *req.SupabaseAnonKey
		}
		if req.CrocPath != nil {
			cfg.CrocPath = *req.CrocPath
		}
		if req.CloudflaredPath != nil {
			cfg.CloudflaredPath = *req.CloudflaredPath
		}
		if req.RelayPass != nil {
			cfg.RelayPass = *req.RelayPass
		}
		if req.ChunkPolicy != nil {
			cfg.ChunkPolicy = *req.ChunkPolicy
		}
		if req.NoLocal != nil {
			cfg.NoLocal = *req.NoLocal
		}
		if req.SendPathsText != nil {
			cfg.SendPathsText = *req.SendPathsText
		}
		if req.SavedSendPaths != nil {
			cfg.SavedSendPaths = *req.SavedSendPaths
		}
		if req.ReceiveDirText != nil {
			cfg.ReceiveDirText = *req.ReceiveDirText
		}
		if req.SavedReceiveDirs != nil {
			cfg.SavedReceiveDirs = *req.SavedReceiveDirs
		}
		if req.LocalRelayAPorts != nil {
			cfg.LocalRelayAPorts = *req.LocalRelayAPorts
		}
		if req.LocalRelayAWSPort != nil {
			cfg.LocalRelayAWSPort = *req.LocalRelayAWSPort
		}
		if req.LocalRelayBPorts != nil {
			cfg.LocalRelayBPorts = *req.LocalRelayBPorts
		}
		if req.LocalRelayBWSPort != nil {
			cfg.LocalRelayBWSPort = *req.LocalRelayBWSPort
		}
	})
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	invite, _ := EncodeInviteToken(updated)
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":                true,
		"config":            updated,
		"inviteToken":       invite,
		"binaries":          CheckLocalBinaries(updated),
		"sendInspection":    InspectSendPaths(updated.SendPathsText),
		"receiveInspection": InspectReceiveDir(updated.ReceiveDirText, false),
	})
}

func (s *HubServer) handleInviteDecode(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var req struct {
		Token string `json:"token"`
		Apply bool   `json:"apply"`
	}
	if err := decodeJSONBody(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	decoded, err := DecodeInviteToken(req.Token)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if !req.Apply {
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":     true,
			"invite": decoded,
		})
		return
	}
	updated, saveErr := s.store.Update(func(cfg *HubConfig) {
		if decoded.SupabaseURL != "" {
			cfg.SupabaseURL = decoded.SupabaseURL
		}
		if decoded.SupabaseAnonKey != "" {
			cfg.SupabaseAnonKey = decoded.SupabaseAnonKey
		}
		if decoded.GroupRoom != "" {
			cfg.GroupRoom = decoded.GroupRoom
		}
		if decoded.RelayPass != "" {
			cfg.RelayPass = decoded.RelayPass
		}
	})
	if saveErr != nil {
		writeError(w, http.StatusInternalServerError, saveErr.Error())
		return
	}
	invite, _ := EncodeInviteToken(updated)
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":          true,
		"invite":      decoded,
		"config":      updated,
		"inviteToken": invite,
	})
}

func (s *HubServer) handleSupabaseTest(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var req struct {
		SupabaseURL     string `json:"supabaseUrl"`
		SupabaseAnonKey string `json:"supabaseAnonKey"`
	}
	if err := decodeJSONBody(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	baseURL := strings.TrimRight(strings.TrimSpace(req.SupabaseURL), "/")
	anonKey := strings.TrimSpace(req.SupabaseAnonKey)
	if baseURL == "" || anonKey == "" {
		writeError(w, http.StatusBadRequest, "Vui lòng nhập đầy đủ Supabase URL và Anon Key")
		return
	}

	testURL := baseURL + "/rest/v1/croc_hub_rooms?select=room_id&limit=1"
	ctx, cancel := context.WithTimeout(r.Context(), 6*time.Second)
	defer cancel()

	transport := &http.Transport{
		DisableKeepAlives: true,
		TLSClientConfig:   &tls.Config{MinVersion: tls.VersionTLS12},
	}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 6 * time.Second}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, testURL, nil)
	if err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("Supabase URL không hợp lệ: %v", err))
		return
	}
	httpReq.Header.Set("apikey", anonKey)
	if strings.Count(anonKey, ".") == 2 {
		httpReq.Header.Set("Authorization", "Bearer "+anonKey)
	}

	start := time.Now()
	resp, err := client.Do(httpReq)
	rttMs := time.Since(start).Milliseconds()
	if err != nil {
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":          true,
			"reachable":   false,
			"keyValid":    false,
			"tablesReady": false,
			"rttMs":       rttMs,
			"message":     fmt.Sprintf("Không kết nối được tới Supabase: %v", err),
		})
		return
	}
	bodyBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
	_ = resp.Body.Close()
	bodyText := string(bodyBytes)

	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":          true,
			"reachable":   true,
			"keyValid":    false,
			"tablesReady": false,
			"rttMs":       rttMs,
			"message":     fmt.Sprintf("Supabase từ chối Key (HTTP %d). Kiểm tra lại Anon / Publishable Key.", resp.StatusCode),
		})
		return
	}

	if resp.StatusCode == http.StatusOK {
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":          true,
			"reachable":   true,
			"keyValid":    true,
			"tablesReady": true,
			"rttMs":       rttMs,
			"message":     fmt.Sprintf("Kết nối thành công (%d ms)! Đã có bảng SQL lưu trữ lịch sử + Realtime.", rttMs),
		})
		return
	}

	if resp.StatusCode == http.StatusNotFound || strings.Contains(bodyText, "PGRST205") || strings.Contains(bodyText, "42P01") {
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":          true,
			"reachable":   true,
			"keyValid":    true,
			"tablesReady": false,
			"rttMs":       rttMs,
			"message":     fmt.Sprintf("URL & Key hợp lệ (%d ms)! Chưa tạo bảng SQL -> hệ thống sẽ tự chạy ở chế độ Realtime Live (hoặc copy schema.sql chạy để lưu lịch sử).", rttMs),
		})
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"ok":          true,
		"reachable":   true,
		"keyValid":    resp.StatusCode < 500,
		"tablesReady": false,
		"rttMs":       rttMs,
		"message":     fmt.Sprintf("Phản hồi HTTP %d (%d ms): %s", resp.StatusCode, rttMs, strings.TrimSpace(bodyText)),
	})
}

func (s *HubServer) handlePathsInspect(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var req struct {
		SendPathsText    *string `json:"sendPathsText"`
		ReceiveDirText   *string `json:"receiveDirText"`
		CreateReceiveDir bool    `json:"createReceiveDir"`
		Persist          bool    `json:"persist"`
	}
	if err := decodeJSONBody(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	cfg := s.store.Get()
	sendText := cfg.SendPathsText
	recvText := cfg.ReceiveDirText
	if req.SendPathsText != nil {
		sendText = *req.SendPathsText
	}
	if req.ReceiveDirText != nil {
		recvText = *req.ReceiveDirText
	}

	if req.Persist {
		updated, err := s.store.Update(func(c *HubConfig) {
			if req.SendPathsText != nil {
				c.SendPathsText = *req.SendPathsText
			}
			if req.ReceiveDirText != nil {
				c.ReceiveDirText = *req.ReceiveDirText
			}
		})
		if err == nil {
			cfg = updated
		}
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"ok":                true,
		"config":            cfg,
		"sendInspection":    InspectSendPaths(sendText),
		"receiveInspection": InspectReceiveDir(recvText, req.CreateReceiveDir),
	})
}

func (s *HubServer) handleProbe(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var req struct {
		RelayA       string `json:"relayA"`
		RelayB       string `json:"relayB"`
		RelayADirect string `json:"relayADirect"`
	}
	if err := decodeJSONBody(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	var (
		wg      sync.WaitGroup
		resA    ProbeResult
		resB    ProbeResult
		resDirA ProbeResult
	)
	wg.Add(3)
	go func() {
		defer wg.Done()
		resA = ProbeRelayEndpoint(r.Context(), req.RelayA)
	}()
	go func() {
		defer wg.Done()
		resB = ProbeRelayEndpoint(r.Context(), req.RelayB)
	}()
	go func() {
		defer wg.Done()
		if strings.TrimSpace(req.RelayADirect) != "" {
			resDirA = ProbeRelayEndpoint(r.Context(), req.RelayADirect)
		}
	}()
	wg.Wait()

	writeJSON(w, http.StatusOK, map[string]any{
		"ok":           true,
		"relayA":       resA,
		"relayB":       resB,
		"relayADirect": resDirA,
		"binaries":     CheckLocalBinaries(s.store.Get()),
	})
}

func (s *HubServer) handleRelayStart(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var req StartRelayRequest
	if err := decodeJSONBody(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	started, err := s.pm.StartRelay(req)
	if err != nil {
		if len(started) > 0 {
			writeJSON(w, http.StatusOK, map[string]any{
				"ok":        true,
				"warning":   err.Error(),
				"processes": started,
			})
			return
		}
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":        true,
		"processes": started,
	})
}

func (s *HubServer) handleRelayStop(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var req struct {
		Slot string `json:"slot"`
	}
	if err := decodeJSONBody(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := s.pm.StopRelaySlot(req.Slot); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":        true,
		"processes": s.pm.ListSnapshots(false),
	})
}

func (s *HubServer) handleTransferPreview(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var req struct {
		Send    *StartSendRequest    `json:"send"`
		Receive *StartReceiveRequest `json:"receive"`
	}
	if err := decodeJSONBody(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	cfg := s.store.Get()
	resp := map[string]any{"ok": true}
	if req.Send != nil {
		_, _, preview, _, err := BuildSendCommand(cfg, *req.Send)
		if err != nil {
			resp["sendError"] = err.Error()
		} else {
			resp["sendPreview"] = preview
		}
	}
	if req.Receive != nil {
		_, _, preview, _, err := BuildReceiveCommand(cfg, *req.Receive)
		if err != nil {
			resp["receiveError"] = err.Error()
		} else {
			resp["receivePreview"] = preview
		}
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *HubServer) handleTransferSend(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var req StartSendRequest
	if err := decodeJSONBody(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if strings.TrimSpace(req.SendPathsText) != "" {
		_, _ = s.store.Update(func(c *HubConfig) {
			c.SendPathsText = req.SendPathsText
		})
	}
	snap, err := s.pm.StartSend(req)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	sendInfo := InspectSendPaths(s.store.Get().SendPathsText)
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":             true,
		"process":        snap,
		"sendInspection": sendInfo,
	})
}

func (s *HubServer) handleTransferReceive(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var req StartReceiveRequest
	if err := decodeJSONBody(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if strings.TrimSpace(req.ReceiveDirText) != "" {
		_, _ = s.store.Update(func(c *HubConfig) {
			c.ReceiveDirText = req.ReceiveDirText
		})
	}
	snap, err := s.pm.StartReceive(req)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":      true,
		"process": snap,
	})
}

func (s *HubServer) handleProcessesList(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":        true,
		"processes": s.pm.ListSnapshots(true),
	})
}

func (s *HubServer) handleProcessesStop(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var req struct {
		ID string `json:"id"`
	}
	if err := decodeJSONBody(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if strings.TrimSpace(req.ID) == "" {
		writeError(w, http.StatusBadRequest, "thiếu mã tiến trình (id)")
		return
	}
	if err := s.pm.StopProcess(req.ID); err != nil {
		if errors.Is(err, os.ErrProcessDone) {
			writeJSON(w, http.StatusOK, map[string]any{"ok": true})
			return
		}
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":        true,
		"processes": s.pm.ListSnapshots(false),
	})
}

func (s *HubServer) handleEvents(w http.ResponseWriter, r *http.Request) {
	s.broker.ServeSSE(w, r, func() any {
		return map[string]any{
			"processes": s.pm.ListSnapshots(true),
		}
	})
}
