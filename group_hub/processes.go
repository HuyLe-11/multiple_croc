package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

const maxProcessLogLines = 300

var (
	ansiEscapeRE   = regexp.MustCompile(`\x1b\[[0-9;?]*[a-zA-Z]`)
	cfTunnelURLRE  = regexp.MustCompile(`https://[a-z0-9-]+\.trycloudflare\.com`)
	progressPctRE  = regexp.MustCompile(`(\d{1,3})%`)
	transferRateRE = regexp.MustCompile(`([0-9]+(?:\.[0-9]+)?\s*[kKMGT]i?B/s)`)
)

// ProcessSnapshot is the JSON-serializable state of a managed CLI process.
type ProcessSnapshot struct {
	ID             string   `json:"id"`
	Kind           string   `json:"kind"` // "relay-a" | "cloudflared-a" | "relay-b" | "cloudflared-b" | "send" | "receive"
	Slot           string   `json:"slot,omitempty"`
	Title          string   `json:"title"`
	CommandPreview string   `json:"commandPreview"`
	PID            int      `json:"pid"`
	Status         string   `json:"status"` // "running" | "completed" | "failed" | "stopped" | "kicked"
	ProgressPct    float64  `json:"progressPct"`
	SpeedText      string   `json:"speedText,omitempty"`
	PublicURL      string   `json:"publicUrl,omitempty"`
	KickReason     string   `json:"kickReason,omitempty"`
	TransferID     string   `json:"transferId,omitempty"`
	RoomCode       string   `json:"roomCode,omitempty"`
	StartedAt      int64    `json:"startedAt"`
	EndedAt        int64    `json:"endedAt,omitempty"`
	ExitCode       int      `json:"exitCode"`
	Logs           []string `json:"logs"`
}

type managedProc struct {
	mu         sync.Mutex
	snap       ProcessSnapshot
	cmd        *exec.Cmd
	cancel     context.CancelFunc
	stoppedByU bool
	lastEmitAt time.Time
}

func (p *managedProc) cloneSnapshot(includeLogs bool) ProcessSnapshot {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := p.snap
	if includeLogs {
		out.Logs = slices.Clone(p.snap.Logs)
	} else {
		out.Logs = nil
	}
	return out
}

// StartRelayRequest configures starting local Relay A or Relay B (+ optional Cloudflare Quick Tunnel).
type StartRelayRequest struct {
	Slot            string `json:"slot"` // "a" or "b" (strict max 2 relays)
	RelayPass       string `json:"relayPass"`
	Ports           string `json:"ports"`
	WSPort          int    `json:"wsPort"`
	PeerURL         string `json:"peerUrl"` // e.g. Relay B URL advertised by Relay A via --peers
	StartCloudflare bool   `json:"startCloudflare"`
	HTTP2Protocol   bool   `json:"http2Protocol"`
}

// StartSendRequest configures launching a `croc send` CLI process.
type StartSendRequest struct {
	TransferID     string `json:"transferId"`
	RoomCode       string `json:"roomCode"`
	RelayA         string `json:"relayA"`
	RelayB         string `json:"relayB"`
	RelayPass      string `json:"relayPass"`
	DualRelay      bool   `json:"dualRelay"`
	ChunkPolicy    string `json:"chunkPolicy"` // "dynamic" | "parity"
	Mode           string `json:"mode"`        // "1to1" | "fanout"
	Receivers      int    `json:"receivers"`
	MinReceivers   int    `json:"minReceivers"`
	WaitTimeoutSec int    `json:"waitTimeoutSec"`
	MinRateBps     int    `json:"minRateBps"`
	NoLocal        bool   `json:"noLocal"`
	NoCompress     bool   `json:"noCompress"`
	ThrottleUpload string `json:"throttleUpload"`
	SendPathsText  string `json:"sendPathsText"`
}

// StartReceiveRequest configures launching a `croc` receive CLI process.
type StartReceiveRequest struct {
	TransferID     string `json:"transferId"`
	RoomCode       string `json:"roomCode"`
	RelayA         string `json:"relayA"`
	RelayPass      string `json:"relayPass"`
	Fanout         bool   `json:"fanout"`
	NoLocal        bool   `json:"noLocal"`
	ReceiveDirText string `json:"receiveDirText"`
	SimRecvRateBps int    `json:"simRecvRateBps"`
}

// ProcessManager orchestrates local `croc` and `cloudflared` child processes.
type ProcessManager struct {
	mu      sync.Mutex
	store   *ConfigStore
	broker  *EventBroker
	procs   map[string]*managedProc
	order   []string
	seq     int64
}

func NewProcessManager(store *ConfigStore, broker *EventBroker) *ProcessManager {
	return &ProcessManager{
		store:  store,
		broker: broker,
		procs:  make(map[string]*managedProc),
	}
}

func (pm *ProcessManager) ListSnapshots(includeLogs bool) []ProcessSnapshot {
	pm.mu.Lock()
	items := make([]*managedProc, 0, len(pm.order))
	for _, id := range pm.order {
		if p, ok := pm.procs[id]; ok {
			items = append(items, p)
		}
	}
	pm.mu.Unlock()

	out := make([]ProcessSnapshot, 0, len(items))
	for i := len(items) - 1; i >= 0; i-- {
		out = append(out, items[i].cloneSnapshot(includeLogs))
	}
	return out
}

func (pm *ProcessManager) StopProcess(id string) error {
	pm.mu.Lock()
	p, ok := pm.procs[id]
	pm.mu.Unlock()
	if !ok {
		return fmt.Errorf("không tìm thấy tiến trình %q", id)
	}
	p.mu.Lock()
	if p.snap.Status != "running" {
		p.mu.Unlock()
		return nil
	}
	p.stoppedByU = true
	cancel := p.cancel
	cmd := p.cmd
	p.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if cmd != nil && cmd.Process != nil {
		_ = cmd.Process.Kill()
	}
	return nil
}

func (pm *ProcessManager) StopRelaySlot(slot string) error {
	s := strings.ToLower(strings.TrimSpace(slot))
	if s != "a" && s != "b" {
		return errors.New("slot relay chỉ được phép là 'a' hoặc 'b' (giới hạn tối đa 2 relay)")
	}
	_ = pm.StopProcess("cloudflared-" + s)
	_ = pm.StopProcess("relay-" + s)
	return nil
}

func (pm *ProcessManager) StopAll() {
	pm.mu.Lock()
	ids := slices.Clone(pm.order)
	pm.mu.Unlock()
	for _, id := range ids {
		_ = pm.StopProcess(id)
	}
}

// StartRelay launches local croc relay for slot "a" or "b", plus optional cloudflared tunnel.
func (pm *ProcessManager) StartRelay(req StartRelayRequest) ([]ProcessSnapshot, error) {
	slot := strings.ToLower(strings.TrimSpace(req.Slot))
	if slot != "a" && slot != "b" {
		return nil, errors.New("hệ thống giới hạn tối đa đúng 2 Relay: chỉ hỗ trợ Slot A hoặc Slot B")
	}

	cfg := pm.store.Get()
	crocBin, err := resolveExecutable(cfg.CrocPath)
	if err != nil {
		return nil, fmt.Errorf("không tìm thấy thực thi croc (%s): %w", cfg.CrocPath, err)
	}

	pass := strings.TrimSpace(req.RelayPass)
	if pass == "" {
		pass = cfg.RelayPass
	}
	ports := strings.TrimSpace(req.Ports)
	if ports == "" {
		if slot == "a" {
			ports = cfg.LocalRelayAPorts
		} else {
			ports = cfg.LocalRelayBPorts
		}
	}
	wsPort := req.WSPort
	if wsPort <= 0 {
		if slot == "a" {
			wsPort = cfg.LocalRelayAWSPort
		} else {
			wsPort = cfg.LocalRelayBWSPort
		}
	}

	// Stop any previous instance on this slot cleanly before restarting.
	_ = pm.StopRelaySlot(slot)
	time.Sleep(150 * time.Millisecond)

	wsListen := fmt.Sprintf("127.0.0.1:%d", wsPort)
	args := []string{
		"--no-update-check",
		"--pass", pass,
		"relay",
		"--host", "0.0.0.0",
		"--ports", ports,
		"--ws-listen", wsListen,
	}
	if peer := strings.TrimSpace(req.PeerURL); peer != "" {
		args = append(args, "--peers", peer)
	}

	relayID := "relay-" + slot
	title := fmt.Sprintf("Croc Relay %s (TCP %s | WS %s)", strings.ToUpper(slot), ports, wsListen)
	relaySnap, err := pm.launchProcess(launchSpec{
		id:        relayID,
		kind:      relayID,
		slot:      slot,
		title:     title,
		bin:       crocBin,
		args:      args,
		extraEnv:  map[string]string{"LOGGER": "info"},
		singleton: true,
	})
	if err != nil {
		return nil, err
	}

	started := []ProcessSnapshot{relaySnap}

	if req.StartCloudflare {
		cfBin, cfErr := resolveExecutable(cfg.CloudflaredPath)
		if cfErr != nil {
			return started, fmt.Errorf("đã bật Relay %s nhưng không tìm thấy cloudflared (%s): %w", strings.ToUpper(slot), cfg.CloudflaredPath, cfErr)
		}
		cfArgs := []string{"tunnel", "--no-autoupdate"}
		if req.HTTP2Protocol {
			cfArgs = append(cfArgs, "--protocol", "http2")
		}
		cfArgs = append(cfArgs, "--url", fmt.Sprintf("http://127.0.0.1:%d", wsPort))
		cfID := "cloudflared-" + slot
		cfTitle := fmt.Sprintf("Cloudflare Tunnel Relay %s (-> 127.0.0.1:%d)", strings.ToUpper(slot), wsPort)
		cfSnap, launchErr := pm.launchProcess(launchSpec{
			id:        cfID,
			kind:      cfID,
			slot:      slot,
			title:     cfTitle,
			bin:       cfBin,
			args:      cfArgs,
			singleton: true,
		})
		if launchErr != nil {
			return started, launchErr
		}
		started = append(started, cfSnap)
	}

	return started, nil
}

// BuildSendCommandPreview builds the exact CLI arguments and human-readable command preview for sending.
func BuildSendCommand(cfg HubConfig, req StartSendRequest) (bin string, args []string, preview string, absPaths []string, err error) {
	bin, err = resolveExecutable(cfg.CrocPath)
	if err != nil {
		bin = cfg.CrocPath
	}

	rawPaths := req.SendPathsText
	if strings.TrimSpace(rawPaths) == "" {
		rawPaths = cfg.SendPathsText
	}
	absPaths = ParseSendPathsText(rawPaths)
	if len(absPaths) == 0 {
		return "", nil, "", nil, errors.New("chưa nhập địa chỉ file hoặc thư mục gửi (dạng text)")
	}
	for _, p := range absPaths {
		if _, statErr := os.Stat(p); statErr != nil {
			return "", nil, "", nil, fmt.Errorf("đường dẫn gửi không tồn tại: %s", p)
		}
	}

	relayA := strings.TrimSpace(req.RelayA)
	if relayA == "" {
		return "", nil, "", nil, errors.New("chưa có địa chỉ Relay A (vui lòng khởi tạo hoặc nhập Relay A trước)")
	}
	roomCode := strings.TrimSpace(req.RoomCode)
	if len(roomCode) < 6 {
		return "", nil, "", nil, errors.New("mã phòng (CROC_SECRET) phải có ít nhất 6 ký tự")
	}
	pass := strings.TrimSpace(req.RelayPass)
	if pass == "" {
		pass = cfg.RelayPass
	}

	args = []string{"--no-update-check"}
	if req.NoLocal {
		args = append(args, "--no-local")
	}
	if req.NoCompress {
		args = append(args, "--no-compress")
	}
	if th := strings.TrimSpace(req.ThrottleUpload); th != "" {
		args = append(args, "--throttleUpload", th)
	}
	args = append(args, "--pass", pass, "--relay", relayA, "send", "--transport", "relay")

	if req.DualRelay {
		policy := strings.ToLower(strings.TrimSpace(req.ChunkPolicy))
		if policy != "parity" {
			policy = "dynamic"
		}
		args = append(args, "--dual-relay", "--chunk-policy", policy)
		if relayB := strings.TrimSpace(req.RelayB); relayB != "" {
			args = append(args, "--relay2", relayB)
		}
	}

	isFanout := strings.EqualFold(req.Mode, "fanout") || (strings.TrimSpace(req.Mode) == "" && req.Receivers > 1)
	if isFanout {
		n := max(2, req.Receivers)
		minN := req.MinReceivers
		if minN <= 0 {
			minN = 1
		}
		if minN > n {
			minN = n
		}
		waitSec := req.WaitTimeoutSec
		if waitSec <= 0 {
			waitSec = 120
		}
		args = append(args,
			"--receivers", strconv.Itoa(n),
			"--min-receivers", strconv.Itoa(minN),
			"--wait-timeout", fmt.Sprintf("%ds", waitSec),
		)
		if req.MinRateBps > 0 {
			args = append(args, "--min-rate", strconv.Itoa(req.MinRateBps))
		}
	}

	args = append(args, absPaths...)
	preview = formatShellPreview(map[string]string{"CROC_SECRET": roomCode}, bin, args)
	return bin, args, preview, absPaths, nil
}

// StartSend validates paths and launches a `croc send` process.
func (pm *ProcessManager) StartSend(req StartSendRequest) (ProcessSnapshot, error) {
	cfg := pm.store.Get()
	if _, err := resolveExecutable(cfg.CrocPath); err != nil {
		return ProcessSnapshot{}, fmt.Errorf("không tìm thấy thực thi croc (%s): %w", cfg.CrocPath, err)
	}
	bin, args, _, absPaths, err := BuildSendCommand(cfg, req)
	if err != nil {
		return ProcessSnapshot{}, err
	}

	pm.mu.Lock()
	pm.seq++
	procID := fmt.Sprintf("send-%d", pm.seq)
	pm.mu.Unlock()

	modeLabel := "1→1"
	if strings.EqualFold(req.Mode, "fanout") || (strings.TrimSpace(req.Mode) == "" && req.Receivers > 1) {
		modeLabel = fmt.Sprintf("Fan-out 1→%d", max(2, req.Receivers))
	}
	if req.DualRelay {
		modeLabel += " [Dual-Relay]"
	}
	title := fmt.Sprintf("Gửi %s (%d mục, mã: %s)", modeLabel, len(absPaths), req.RoomCode)

	return pm.launchProcess(launchSpec{
		id:         procID,
		kind:       "send",
		title:      title,
		bin:        bin,
		args:       args,
		transferID: req.TransferID,
		roomCode:   strings.TrimSpace(req.RoomCode),
		extraEnv: map[string]string{
			"CROC_SECRET": strings.TrimSpace(req.RoomCode),
			"LOGGER":      "info",
		},
	})
}

// BuildReceiveCommand builds the exact CLI arguments and preview for receiving.
func BuildReceiveCommand(cfg HubConfig, req StartReceiveRequest) (bin string, args []string, preview string, absOutDir string, err error) {
	bin, err = resolveExecutable(cfg.CrocPath)
	if err != nil {
		bin = cfg.CrocPath
	}

	rawDir := strings.TrimSpace(req.ReceiveDirText)
	if rawDir == "" {
		rawDir = cfg.ReceiveDirText
	}
	absOutDir = CleanAndExpandTextPath(rawDir)
	if absOutDir == "" {
		return "", nil, "", "", errors.New("chưa nhập địa chỉ thư mục nhận (dạng text)")
	}

	relayA := strings.TrimSpace(req.RelayA)
	if relayA == "" {
		return "", nil, "", "", errors.New("chưa có địa chỉ Relay A")
	}
	roomCode := strings.TrimSpace(req.RoomCode)
	if len(roomCode) < 6 {
		return "", nil, "", "", errors.New("mã phòng (CROC_SECRET) phải có ít nhất 6 ký tự")
	}
	pass := strings.TrimSpace(req.RelayPass)
	if pass == "" {
		pass = cfg.RelayPass
	}

	args = []string{
		"--no-update-check",
		"--yes",
		"--overwrite",
	}
	if req.NoLocal {
		args = append(args, "--no-local")
	}
	if req.Fanout {
		args = append(args, "--fanout")
	}
	if req.SimRecvRateBps > 0 {
		args = append(args, "--sim-recv-rate", strconv.Itoa(req.SimRecvRateBps))
	}
	args = append(args,
		"--out", absOutDir,
		"--pass", pass,
		"--relay", relayA,
	)

	preview = formatShellPreview(map[string]string{"CROC_SECRET": roomCode}, bin, args)
	return bin, args, preview, absOutDir, nil
}

// StartReceive creates the target directory if needed and launches a `croc` receive process.
func (pm *ProcessManager) StartReceive(req StartReceiveRequest) (ProcessSnapshot, error) {
	cfg := pm.store.Get()
	if _, err := resolveExecutable(cfg.CrocPath); err != nil {
		return ProcessSnapshot{}, fmt.Errorf("không tìm thấy thực thi croc (%s): %w", cfg.CrocPath, err)
	}
	bin, args, _, absOutDir, err := BuildReceiveCommand(cfg, req)
	if err != nil {
		return ProcessSnapshot{}, err
	}
	if mkErr := os.MkdirAll(absOutDir, 0o755); mkErr != nil {
		return ProcessSnapshot{}, fmt.Errorf("không thể tạo thư mục nhận %s: %w", absOutDir, mkErr)
	}

	pm.mu.Lock()
	pm.seq++
	procID := fmt.Sprintf("recv-%d", pm.seq)
	pm.mu.Unlock()

	modeLabel := "1→1 / Resume"
	if req.Fanout {
		modeLabel = "Fan-out"
	}
	title := fmt.Sprintf("Nhận %s (mã: %s -> %s)", modeLabel, req.RoomCode, absOutDir)

	return pm.launchProcess(launchSpec{
		id:         procID,
		kind:       "receive",
		title:      title,
		bin:        bin,
		args:       args,
		workDir:    absOutDir,
		transferID: req.TransferID,
		roomCode:   strings.TrimSpace(req.RoomCode),
		extraEnv: map[string]string{
			"CROC_SECRET": strings.TrimSpace(req.RoomCode),
			"LOGGER":      "info",
		},
	})
}

type launchSpec struct {
	id         string
	kind       string
	slot       string
	title      string
	bin        string
	args       []string
	workDir    string
	transferID string
	roomCode   string
	extraEnv   map[string]string
	singleton  bool
}

func (pm *ProcessManager) launchProcess(spec launchSpec) (ProcessSnapshot, error) {
	ctx, cancel := context.WithCancel(context.Background())
	cmd := exec.CommandContext(ctx, spec.bin, spec.args...)
	if spec.workDir != "" {
		cmd.Dir = spec.workDir
	}

	env := os.Environ()
	for k, v := range spec.extraEnv {
		env = append(env, k+"="+v)
	}
	cmd.Env = env

	pr, pw := io.Pipe()
	cmd.Stdout = pw
	cmd.Stderr = pw

	if err := cmd.Start(); err != nil {
		cancel()
		_ = pw.Close()
		_ = pr.Close()
		return ProcessSnapshot{}, fmt.Errorf("khởi chạy %s thất bại: %w", spec.bin, err)
	}

	previewEnv := map[string]string{}
	if sec, ok := spec.extraEnv["CROC_SECRET"]; ok && sec != "" {
		previewEnv["CROC_SECRET"] = sec
	}

	proc := &managedProc{
		snap: ProcessSnapshot{
			ID:             spec.id,
			Kind:           spec.kind,
			Slot:           spec.slot,
			Title:          spec.title,
			CommandPreview: formatShellPreview(previewEnv, spec.bin, spec.args),
			PID:            cmd.Process.Pid,
			Status:         "running",
			TransferID:     spec.transferID,
			RoomCode:       spec.roomCode,
			StartedAt:      time.Now().UnixMilli(),
			Logs:           []string{},
		},
		cmd:    cmd,
		cancel: cancel,
	}

	pm.mu.Lock()
	if spec.singleton {
		if existingIdx := slices.Index(pm.order, spec.id); existingIdx >= 0 {
			pm.order = slices.Delete(pm.order, existingIdx, existingIdx+1)
		}
	}
	pm.procs[spec.id] = proc
	pm.order = append(pm.order, spec.id)
	// Bound history to 24 processes while preserving running ones.
	if len(pm.order) > 24 {
		for i := 0; i < len(pm.order) && len(pm.order) > 24; i++ {
			candID := pm.order[i]
			if cp := pm.procs[candID]; cp != nil {
				st := cp.cloneSnapshot(false).Status
				if st != "running" {
					delete(pm.procs, candID)
					pm.order = slices.Delete(pm.order, i, i+1)
					i--
				}
			}
		}
	}
	pm.mu.Unlock()

	snap := proc.cloneSnapshot(true)
	pm.broker.Publish("process_update", snap)

	go pm.consumeOutput(proc, pr)
	go func() {
		waitErr := cmd.Wait()
		_ = pw.Close()
		cancel()

		exitCode := 0
		if waitErr != nil {
			var exitErr *exec.ExitError
			if errors.As(waitErr, &exitErr) {
				exitCode = exitErr.ExitCode()
			} else {
				exitCode = -1
			}
		}

		proc.mu.Lock()
		proc.snap.EndedAt = time.Now().UnixMilli()
		proc.snap.ExitCode = exitCode
		switch {
		case proc.stoppedByU:
			proc.snap.Status = "stopped"
		case proc.snap.KickReason != "":
			proc.snap.Status = "kicked"
		case waitErr == nil:
			proc.snap.Status = "completed"
			proc.snap.ProgressPct = 100
		default:
			proc.snap.Status = "failed"
		}
		kickReason := proc.snap.KickReason
		kind := proc.snap.Kind
		workDir := spec.workDir
		transferID := proc.snap.TransferID
		roomCode := proc.snap.RoomCode
		proc.mu.Unlock()

		finalSnap := proc.cloneSnapshot(false)
		pm.broker.Publish("process_update", finalSnap)

		// If a receive job failed or was kicked, inspect receive dir for .partial + .crocmap!
		if kind == "receive" && workDir != "" && finalSnap.Status != "completed" {
			insp := InspectReceiveDir(workDir, false)
			if len(insp.Partials) > 0 || kickReason != "" {
				pm.broker.Publish("fanout_kicked", map[string]any{
					"processId":  spec.id,
					"transferId": transferID,
					"roomCode":   roomCode,
					"reason":     kickReason,
					"partials":   insp.Partials,
					"receiveDir": insp.AbsPath,
				})
			}
		}
	}()

	return snap, nil
}

func (pm *ProcessManager) consumeOutput(proc *managedProc, reader *io.PipeReader) {
	defer reader.Close()
	buf := make([]byte, 4096)
	var pending bytes.Buffer

	handleSegment := func(rawSeg string, endedWithCR bool) {
		clean := strings.TrimSpace(ansiEscapeRE.ReplaceAllString(rawSeg, ""))
		if clean == "" {
			return
		}

		// 1. Detect Cloudflare Quick Tunnel URL on cloudflared processes.
		if m := cfTunnelURLRE.FindString(clean); m != "" {
			wsURL := strings.Replace(m, "https://", "wss://", 1) + "/ws"
			proc.mu.Lock()
			already := proc.snap.PublicURL == wsURL
			proc.snap.PublicURL = wsURL
			slot := proc.snap.Slot
			proc.mu.Unlock()
			if !already {
				pm.broker.Publish("tunnel_ready", map[string]any{
					"processId": proc.snap.ID,
					"slot":      slot,
					"httpsUrl":  m,
					"wsUrl":     wsURL,
				})
				pm.broker.Publish("process_update", proc.cloneSnapshot(false))
			}
		}

		// 2. Detect slow-receiver kick notices from croc fan-out.
		lower := strings.ToLower(clean)
		if strings.Contains(lower, "disconnected by relay:") || strings.Contains(lower, "kicked from fanout session") {
			proc.mu.Lock()
			if proc.snap.KickReason == "" {
				proc.snap.KickReason = clean
			}
			proc.mu.Unlock()
		}

		// 3. Parse progress % and speed (croc progress bar updates via \r).
		pctMatch := progressPctRE.FindStringSubmatch(clean)
		rateMatch := transferRateRE.FindStringSubmatch(clean)
		if pctMatch != nil {
			if pctVal, err := strconv.ParseFloat(pctMatch[1], 64); err == nil && pctVal >= 0 && pctVal <= 100 {
				now := time.Now()
				proc.mu.Lock()
				proc.snap.ProgressPct = pctVal
				if rateMatch != nil {
					proc.snap.SpeedText = strings.TrimSpace(rateMatch[1])
				}
				shouldEmit := now.Sub(proc.lastEmitAt) >= 150*time.Millisecond || pctVal >= 100
				if shouldEmit {
					proc.lastEmitAt = now
				}
				proc.mu.Unlock()
				if shouldEmit {
					pm.broker.Publish("process_update", proc.cloneSnapshot(false))
				}
				if endedWithCR {
					// Do not spam log buffer with hundreds of \r progress bar redraws.
					return
				}
			}
		}

		// 4. Append regular log line and publish immediately.
		proc.mu.Lock()
		proc.snap.Logs = append(proc.snap.Logs, clean)
		if len(proc.snap.Logs) > maxProcessLogLines {
			proc.snap.Logs = append([]string(nil), proc.snap.Logs[len(proc.snap.Logs)-maxProcessLogLines:]...)
		}
		procID := proc.snap.ID
		proc.mu.Unlock()

		pm.broker.Publish("process_log", map[string]any{
			"processId": procID,
			"line":      clean,
			"ts":        time.Now().UnixMilli(),
		})
	}

	for {
		n, err := reader.Read(buf)
		if n > 0 {
			chunk := buf[:n]
			for _, b := range chunk {
				if b == '\r' || b == '\n' {
					seg := pending.String()
					pending.Reset()
					handleSegment(seg, b == '\r')
				} else {
					pending.WriteByte(b)
				}
			}
		}
		if err != nil {
			if pending.Len() > 0 {
				handleSegment(pending.String(), false)
				pending.Reset()
			}
			return
		}
	}
}

func resolveExecutable(rawPath string) (string, error) {
	cleaned := CleanAndExpandTextPath(rawPath)
	if cleaned != "" {
		if info, err := os.Stat(cleaned); err == nil && !info.IsDir() {
			return cleaned, nil
		}
	}
	trimmed := strings.TrimSpace(rawPath)
	if trimmed == "" {
		return "", errors.New("đường dẫn thực thi trống")
	}
	found, err := exec.LookPath(trimmed)
	if err != nil {
		return "", err
	}
	return found, nil
}

func shellQuoteArg(s string) string {
	if s == "" {
		return "''"
	}
	safe := true
	for _, r := range s {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' ||
			r == '-' || r == '_' || r == '.' || r == '/' || r == ':' || r == ',' || r == '=' || r == '\\') {
			safe = false
			break
		}
	}
	if safe {
		return s
	}
	if runtime.GOOS == "windows" {
		return `"` + strings.ReplaceAll(s, `"`, `\"`) + `"`
	}
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

func formatShellPreview(env map[string]string, bin string, args []string) string {
	var parts []string
	if runtime.GOOS == "windows" {
		for k, v := range env {
			parts = append(parts, fmt.Sprintf("$env:%s=%s;", k, shellQuoteArg(v)))
		}
	} else {
		for k, v := range env {
			parts = append(parts, fmt.Sprintf("%s=%s", k, shellQuoteArg(v)))
		}
	}
	parts = append(parts, shellQuoteArg(bin))
	for _, a := range args {
		parts = append(parts, shellQuoteArg(a))
	}
	return strings.Join(parts, " ")
}
