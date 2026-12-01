package main

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
)

const inviteTokenPrefix = "crochub://v1/"

// SavedPathEntry stores a user-bookmarked text path for quick reuse.
type SavedPathEntry struct {
	Label string `json:"label"`
	Path  string `json:"path"`
}

// HubConfig holds persistent per-machine settings for the localhost web hub.
// All fields can be edited directly from the Web UI without touching JSON files.
type HubConfig struct {
	ClientID        string `json:"clientId"`
	DisplayName     string `json:"displayName"`
	GroupRoom       string `json:"groupRoom"`
	SupabaseURL     string `json:"supabaseUrl"`
	SupabaseAnonKey string `json:"supabaseAnonKey"`

	CrocPath        string `json:"crocPath"`
	CloudflaredPath string `json:"cloudflaredPath"`

	RelayPass   string `json:"relayPass"`
	ChunkPolicy string `json:"chunkPolicy"`
	NoLocal     bool   `json:"noLocal"`

	SendPathsText    string           `json:"sendPathsText"`
	SavedSendPaths   []SavedPathEntry `json:"savedSendPaths"`
	ReceiveDirText   string           `json:"receiveDirText"`
	SavedReceiveDirs []SavedPathEntry `json:"savedReceiveDirs"`

	LocalRelayAPorts  string `json:"localRelayAPorts"`
	LocalRelayAWSPort int    `json:"localRelayAWSPort"`
	LocalRelayBPorts  string `json:"localRelayBPorts"`
	LocalRelayBWSPort int    `json:"localRelayBWSPort"`
}

// InvitePayload is encoded into a shareable "crochub://v1/..." string so one
// member can share Supabase + Group credentials with teammates in one click.
type InvitePayload struct {
	SupabaseURL     string `json:"u"`
	SupabaseAnonKey string `json:"k"`
	GroupRoom       string `json:"r"`
	RelayPass       string `json:"p,omitempty"`
}

// ConfigStore manages thread-safe access and atomic persistence of HubConfig.
type ConfigStore struct {
	mu       sync.RWMutex
	filePath string
	cfg      HubConfig
}

func newRandomHex(byteLen int) string {
	buf := make([]byte, byteLen)
	if _, err := rand.Read(buf); err != nil {
		return "client-fallback"
	}
	return hex.EncodeToString(buf)
}

func detectDefaultCrocBinary(moduleDir string) string {
	exeSuffix := ""
	if runtime.GOOS == "windows" {
		exeSuffix = ".exe"
	}
	candidates := []string{
		filepath.Join(filepath.Dir(moduleDir), "croc"+exeSuffix),
		filepath.Join(moduleDir, "croc"+exeSuffix),
	}
	if exePath, err := os.Executable(); err == nil {
		exeDir := filepath.Dir(exePath)
		candidates = append(candidates,
			filepath.Join(exeDir, "croc"+exeSuffix),
			filepath.Join(filepath.Dir(exeDir), "croc"+exeSuffix),
		)
	}
	for _, c := range candidates {
		if info, err := os.Stat(c); err == nil && !info.IsDir() {
			if abs, absErr := filepath.Abs(c); absErr == nil {
				return abs
			}
			return c
		}
	}
	if found, err := exec.LookPath("croc" + exeSuffix); err == nil {
		return found
	}
	return filepath.Join(filepath.Dir(moduleDir), "croc"+exeSuffix)
}

func detectDefaultCloudflaredBinary() string {
	exeSuffix := ""
	if runtime.GOOS == "windows" {
		exeSuffix = ".exe"
	}
	if found, err := exec.LookPath("cloudflared" + exeSuffix); err == nil {
		return found
	}
	commonPaths := []string{
		"/opt/homebrew/bin/cloudflared",
		"/usr/local/bin/cloudflared",
		"/usr/bin/cloudflared",
	}
	if runtime.GOOS == "windows" {
		commonPaths = []string{
			`C:\Program Files (x86)\cloudflared\cloudflared.exe`,
			`C:\Program Files\cloudflared\cloudflared.exe`,
		}
	}
	for _, p := range commonPaths {
		if info, err := os.Stat(p); err == nil && !info.IsDir() {
			return p
		}
	}
	return "cloudflared" + exeSuffix
}

func defaultReceiveDirectory(dataDir string) string {
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		downloads := filepath.Join(home, "Downloads", "croc-inbox")
		return downloads
	}
	abs, err := filepath.Abs(filepath.Join(dataDir, "inbox"))
	if err == nil {
		return abs
	}
	return filepath.Join(dataDir, "inbox")
}

func NewConfigStore(dataDir, moduleDir, overrideCroc, overrideCloudflared string) (*ConfigStore, error) {
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return nil, fmt.Errorf("create data dir %s: %w", dataDir, err)
	}
	cfgPath := filepath.Join(dataDir, "hub_config.json")
	hostname, _ := os.Hostname()
	if hostname == "" {
		hostname = "May-Local"
	}

	def := HubConfig{
		ClientID:          "node-" + newRandomHex(6),
		DisplayName:       hostname,
		GroupRoom:         "nhom-croc-01",
		CrocPath:          detectDefaultCrocBinary(moduleDir),
		CloudflaredPath:   detectDefaultCloudflaredBinary(),
		RelayPass:         "croc-nhom-secret",
		ChunkPolicy:       "dynamic",
		NoLocal:           true,
		ReceiveDirText:    defaultReceiveDirectory(dataDir),
		SavedSendPaths:    []SavedPathEntry{},
		SavedReceiveDirs:  []SavedPathEntry{},
		LocalRelayAPorts:  "9009,9010,9011,9012,9013",
		LocalRelayAWSPort: 8080,
		LocalRelayBPorts:  "9019,9020,9021,9022,9023",
		LocalRelayBWSPort: 8081,
	}

	store := &ConfigStore{
		filePath: cfgPath,
		cfg:      def,
	}

	if raw, err := os.ReadFile(cfgPath); err == nil && len(raw) > 0 {
		var loaded HubConfig
		if jsonErr := json.Unmarshal(raw, &loaded); jsonErr == nil {
			store.cfg = normalizeConfig(loaded, def)
		}
	}

	if strings.TrimSpace(overrideCroc) != "" {
		store.cfg.CrocPath = strings.TrimSpace(overrideCroc)
	}
	if strings.TrimSpace(overrideCloudflared) != "" {
		store.cfg.CloudflaredPath = strings.TrimSpace(overrideCloudflared)
	}

	if err := store.saveLocked(); err != nil {
		return nil, err
	}
	return store, nil
}

func normalizeConfig(in, fallback HubConfig) HubConfig {
	if strings.TrimSpace(in.ClientID) == "" {
		in.ClientID = fallback.ClientID
	}
	if strings.TrimSpace(in.DisplayName) == "" {
		in.DisplayName = fallback.DisplayName
	}
	if strings.TrimSpace(in.GroupRoom) == "" {
		in.GroupRoom = fallback.GroupRoom
	}
	in.SupabaseURL = strings.TrimRight(strings.TrimSpace(in.SupabaseURL), "/")
	in.SupabaseAnonKey = strings.TrimSpace(in.SupabaseAnonKey)
	if strings.TrimSpace(in.CrocPath) == "" {
		in.CrocPath = fallback.CrocPath
	}
	if strings.TrimSpace(in.CloudflaredPath) == "" {
		in.CloudflaredPath = fallback.CloudflaredPath
	}
	if strings.TrimSpace(in.RelayPass) == "" {
		in.RelayPass = fallback.RelayPass
	}
	policy := strings.ToLower(strings.TrimSpace(in.ChunkPolicy))
	if policy != "dynamic" && policy != "parity" {
		policy = "dynamic"
	}
	in.ChunkPolicy = policy
	if strings.TrimSpace(in.ReceiveDirText) == "" {
		in.ReceiveDirText = fallback.ReceiveDirText
	}
	if in.SavedSendPaths == nil {
		in.SavedSendPaths = []SavedPathEntry{}
	}
	if in.SavedReceiveDirs == nil {
		in.SavedReceiveDirs = []SavedPathEntry{}
	}
	if strings.TrimSpace(in.LocalRelayAPorts) == "" {
		in.LocalRelayAPorts = fallback.LocalRelayAPorts
	}
	if in.LocalRelayAWSPort <= 0 {
		in.LocalRelayAWSPort = fallback.LocalRelayAWSPort
	}
	if strings.TrimSpace(in.LocalRelayBPorts) == "" {
		in.LocalRelayBPorts = fallback.LocalRelayBPorts
	}
	if in.LocalRelayBWSPort <= 0 {
		in.LocalRelayBWSPort = fallback.LocalRelayBWSPort
	}
	return in
}

func (s *ConfigStore) Get() HubConfig {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := s.cfg
	out.SavedSendPaths = slices.Clone(s.cfg.SavedSendPaths)
	out.SavedReceiveDirs = slices.Clone(s.cfg.SavedReceiveDirs)
	return out
}

func (s *ConfigStore) Update(mutator func(cfg *HubConfig)) (HubConfig, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	fallback := s.cfg
	mutator(&s.cfg)
	s.cfg = normalizeConfig(s.cfg, fallback)
	if err := s.saveLocked(); err != nil {
		return s.cfg, err
	}
	out := s.cfg
	out.SavedSendPaths = slices.Clone(s.cfg.SavedSendPaths)
	out.SavedReceiveDirs = slices.Clone(s.cfg.SavedReceiveDirs)
	return out, nil
}

func (s *ConfigStore) saveLocked() error {
	raw, err := json.MarshalIndent(s.cfg, "", "  ")
	if err != nil {
		return err
	}
	tmp := s.filePath + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, s.filePath)
}

// EncodeInviteToken packs Supabase and room settings into a single shareable string.
func EncodeInviteToken(cfg HubConfig) (string, error) {
	payload := InvitePayload{
		SupabaseURL:     strings.TrimRight(strings.TrimSpace(cfg.SupabaseURL), "/"),
		SupabaseAnonKey: strings.TrimSpace(cfg.SupabaseAnonKey),
		GroupRoom:       strings.TrimSpace(cfg.GroupRoom),
		RelayPass:       strings.TrimSpace(cfg.RelayPass),
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}
	return inviteTokenPrefix + base64.RawURLEncoding.EncodeToString(raw), nil
}

// DecodeInviteToken parses a "crochub://v1/..." token back into InvitePayload.
func DecodeInviteToken(token string) (InvitePayload, error) {
	trimmed := strings.TrimSpace(token)
	if !strings.HasPrefix(trimmed, inviteTokenPrefix) {
		return InvitePayload{}, errors.New("mã mời không đúng định dạng crochub://v1/...")
	}
	encoded := strings.TrimPrefix(trimmed, inviteTokenPrefix)
	raw, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		return InvitePayload{}, fmt.Errorf("không thể giải mã token: %w", err)
	}
	var out InvitePayload
	if err := json.Unmarshal(raw, &out); err != nil {
		return InvitePayload{}, fmt.Errorf("nội dung token không hợp lệ: %w", err)
	}
	out.SupabaseURL = strings.TrimRight(strings.TrimSpace(out.SupabaseURL), "/")
	out.SupabaseAnonKey = strings.TrimSpace(out.SupabaseAnonKey)
	out.GroupRoom = strings.TrimSpace(out.GroupRoom)
	out.RelayPass = strings.TrimSpace(out.RelayPass)
	if out.GroupRoom == "" {
		return InvitePayload{}, errors.New("mã mời thiếu tên phòng (groupRoom)")
	}
	return out, nil
}
