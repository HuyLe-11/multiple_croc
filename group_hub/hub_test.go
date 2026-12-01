package main

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestConfigStoreAndInviteTokenRoundTrip(t *testing.T) {
	tmpDir := t.TempDir()
	store, err := NewConfigStore(tmpDir, tmpDir, "/custom/croc", "/custom/cloudflared")
	if err != nil {
		t.Fatalf("NewConfigStore failed: %v", err)
	}

	updated, err := store.Update(func(cfg *HubConfig) {
		cfg.DisplayName = "Máy 1 - Huy"
		cfg.GroupRoom = "nhom-ltm-vip"
		cfg.SupabaseURL = "https://exampleproj.supabase.co/"
		cfg.SupabaseAnonKey = "sb_publishable_test_key_12345"
		cfg.RelayPass = "mat-khau-nhom"
	})
	if err != nil {
		t.Fatalf("Update failed: %v", err)
	}
	if updated.SupabaseURL != "https://exampleproj.supabase.co" {
		t.Fatalf("expected trailing slash trimmed, got %q", updated.SupabaseURL)
	}

	token, err := EncodeInviteToken(updated)
	if err != nil {
		t.Fatalf("EncodeInviteToken failed: %v", err)
	}
	if !strings.HasPrefix(token, inviteTokenPrefix) {
		t.Fatalf("unexpected token prefix: %q", token)
	}

	decoded, err := DecodeInviteToken(token)
	if err != nil {
		t.Fatalf("DecodeInviteToken failed: %v", err)
	}
	if decoded.SupabaseURL != "https://exampleproj.supabase.co" ||
		decoded.SupabaseAnonKey != "sb_publishable_test_key_12345" ||
		decoded.GroupRoom != "nhom-ltm-vip" ||
		decoded.RelayPass != "mat-khau-nhom" {
		t.Fatalf("decoded invite mismatch: %+v", decoded)
	}

	// Reload from disk to verify atomic persistence
	reloaded, err := NewConfigStore(tmpDir, tmpDir, "", "")
	if err != nil {
		t.Fatalf("reload NewConfigStore failed: %v", err)
	}
	got := reloaded.Get()
	if got.DisplayName != "Máy 1 - Huy" || got.SupabaseAnonKey != "sb_publishable_test_key_12345" {
		t.Fatalf("reloaded config mismatch: %+v", got)
	}
}

func TestTextPathManagerAndCrocmapSidecarDetection(t *testing.T) {
	tmpDir := t.TempDir()

	// 1. Create sample send file and folder
	fileA := filepath.Join(tmpDir, "report.pdf")
	if err := os.WriteFile(fileA, bytes.Repeat([]byte("A"), 4096), 0o644); err != nil {
		t.Fatal(err)
	}
	subFolder := filepath.Join(tmpDir, "dataset")
	if err := os.MkdirAll(subFolder, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(subFolder, "part1.bin"), bytes.Repeat([]byte("B"), 8192), 0o644); err != nil {
		t.Fatal(err)
	}

	rawSendText := "\n  \"" + fileA + "\"  \n" + subFolder + "\n" + filepath.Join(tmpDir, "missing.txt") + "\n"
	sendRes := InspectSendPaths(rawSendText)
	if sendRes.ValidCount != 2 || sendRes.InvalidCount != 1 {
		t.Fatalf("unexpected valid/invalid count: %+v", sendRes)
	}
	if sendRes.TotalBytes != 4096+8192 {
		t.Fatalf("expected totalBytes=%d, got %d", 4096+8192, sendRes.TotalBytes)
	}

	// 2. Inspect receive directory + synthetic CROCMAP1 sidecar (37 of 100 chunks marked)
	recvDir := filepath.Join(tmpDir, "inbox")
	recvRes := InspectReceiveDir(recvDir, true)
	if !recvRes.Exists || !recvRes.IsDir || !recvRes.Writable {
		t.Fatalf("expected created writable receive dir, got %+v", recvRes)
	}

	partialPath := filepath.Join(recvDir, "movie.mp4.partial")
	const expectedSize = int64(100 * 32768)
	if err := os.WriteFile(partialPath, make([]byte, 1024), 0o644); err != nil {
		t.Fatal(err)
	}

	// Build LittleEndian CROCMAP1 binary matching src/croc/chunk_bitmap.go
	totalChunks := 100
	wordCount := 2 // (100 + 63) / 64
	hashBytes := []byte("0123456789abcdef")
	headerSize := 32 + len(hashBytes)
	buf := make([]byte, headerSize+wordCount*8)
	copy(buf[:8], crocMapMagicBytes[:])
	binary.LittleEndian.PutUint64(buf[8:16], uint64(expectedSize))
	binary.LittleEndian.PutUint64(buf[16:24], 32768)
	binary.LittleEndian.PutUint32(buf[24:28], uint32(totalChunks))
	binary.LittleEndian.PutUint32(buf[28:32], uint32(len(hashBytes)))
	copy(buf[32:headerSize], hashBytes)

	// Mark 30 bits in word 0 and 7 bits in word 1 => 37 chunks total
	var w0 uint64 = (uint64(1) << 30) - 1
	var w1 uint64 = (uint64(1) << 7) - 1
	binary.LittleEndian.PutUint64(buf[headerSize:headerSize+8], w0)
	binary.LittleEndian.PutUint64(buf[headerSize+8:headerSize+16], w1)

	if err := os.WriteFile(partialPath+".crocmap", buf, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(recvDir, "completed.txt"), []byte("done"), 0o644); err != nil {
		t.Fatal(err)
	}

	recvRes2 := InspectReceiveDir("  "+recvDir+"  ", false)
	if len(recvRes2.Partials) != 1 {
		t.Fatalf("expected 1 partial file, got %+v", recvRes2.Partials)
	}
	pf := recvRes2.Partials[0]
	if !pf.HasCrocmap || pf.TargetName != "movie.mp4" || pf.TotalChunks != 100 || pf.DoneChunks != 37 {
		t.Fatalf("unexpected partial crocmap parse: %+v", pf)
	}
	if pf.Percent < 36.9 || pf.Percent > 37.1 {
		t.Fatalf("expected ~37.0%%, got %f", pf.Percent)
	}
	if len(recvRes2.RecentFiles) != 1 || recvRes2.RecentFiles[0].Name != "completed.txt" {
		t.Fatalf("unexpected recent files: %+v", recvRes2.RecentFiles)
	}
}

func TestCLIBuildersAndTwoRelayCapValidation(t *testing.T) {
	tmpDir := t.TempDir()
	sampleFile := filepath.Join(tmpDir, "payload.bin")
	if err := os.WriteFile(sampleFile, []byte("hello world"), 0o644); err != nil {
		t.Fatal(err)
	}

	cfg := HubConfig{
		CrocPath:       "/usr/local/bin/croc",
		RelayPass:      "secret-pass",
		SendPathsText:  sampleFile,
		ReceiveDirText: filepath.Join(tmpDir, "out"),
	}

	// 1. Verify 1-to-1 mode NEVER includes --receivers even if Receivers > 1 was left in struct
	_, args1to1, _, _, err := BuildSendCommand(cfg, StartSendRequest{
		RoomCode:    "room-12345",
		RelayA:      "wss://relay-a.trycloudflare.com/ws",
		RelayB:      "wss://relay-b.trycloudflare.com/ws",
		DualRelay:   true,
		ChunkPolicy: "dynamic",
		Mode:        "1to1",
		Receivers:   5,
		NoLocal:     true,
	})
	if err != nil {
		t.Fatalf("BuildSendCommand 1to1 failed: %v", err)
	}
	joined1to1 := strings.Join(args1to1, " ")
	if strings.Contains(joined1to1, "--receivers") {
		t.Fatalf("1to1 mode must not pass --receivers, got: %s", joined1to1)
	}
	if !strings.Contains(joined1to1, "--dual-relay --chunk-policy dynamic --relay2 wss://relay-b.trycloudflare.com/ws") {
		t.Fatalf("missing dual-relay flags in: %s", joined1to1)
	}

	// 2. Verify Fan-out 1-to-N mode includes --receivers, --min-receivers, --wait-timeout, --min-rate
	_, argsFan, previewFan, _, err := BuildSendCommand(cfg, StartSendRequest{
		RoomCode:       "fanout-999",
		RelayA:         "wss://relay-a.trycloudflare.com/ws",
		DualRelay:      false,
		Mode:           "fanout",
		Receivers:      8,
		MinReceivers:   4,
		WaitTimeoutSec: 90,
		MinRateBps:     262144,
		NoLocal:        true,
	})
	if err != nil {
		t.Fatalf("BuildSendCommand fanout failed: %v", err)
	}
	joinedFan := strings.Join(argsFan, " ")
	for _, expected := range []string{"--receivers 8", "--min-receivers 4", "--wait-timeout 90s", "--min-rate 262144"} {
		if !strings.Contains(joinedFan, expected) {
			t.Fatalf("expected %q in %q", expected, joinedFan)
		}
	}
	if !strings.Contains(previewFan, "CROC_SECRET") {
		t.Fatalf("expected CROC_SECRET in preview: %s", previewFan)
	}

	// 3. Verify Receive command builder
	_, recvArgs, _, _, err := BuildReceiveCommand(cfg, StartReceiveRequest{
		RoomCode:       "fanout-999",
		RelayA:         "wss://relay-a.trycloudflare.com/ws",
		Fanout:         true,
		NoLocal:        true,
		SimRecvRateBps: 76800,
	})
	if err != nil {
		t.Fatalf("BuildReceiveCommand failed: %v", err)
	}
	joinedRecv := strings.Join(recvArgs, " ")
	for _, expected := range []string{"--yes", "--overwrite", "--no-local", "--fanout", "--sim-recv-rate 76800"} {
		if !strings.Contains(joinedRecv, expected) {
			t.Fatalf("expected %q in receive args %q", expected, joinedRecv)
		}
	}
}

func TestHTTPAPIAndProcessStreamParsing(t *testing.T) {
	tmpDir := t.TempDir()
	store, err := NewConfigStore(tmpDir, tmpDir, "", "")
	if err != nil {
		t.Fatal(err)
	}
	srv, err := NewHubServer(store)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Shutdown()

	// 1. Embedded index.html check
	reqIndex := httptest.NewRequest(http.MethodGet, "/", nil)
	recIndex := httptest.NewRecorder()
	srv.Handler().ServeHTTP(recIndex, reqIndex)
	if recIndex.Code != http.StatusOK || !strings.Contains(recIndex.Body.String(), "Croc Group Hub") {
		t.Fatalf("unexpected index response: code=%d", recIndex.Code)
	}

	// 2. Bootstrap API check
	reqBoot := httptest.NewRequest(http.MethodGet, "/api/bootstrap", nil)
	recBoot := httptest.NewRecorder()
	srv.Handler().ServeHTTP(recBoot, reqBoot)
	if recBoot.Code != http.StatusOK {
		t.Fatalf("bootstrap failed: %d %s", recBoot.Code, recBoot.Body.String())
	}
	var bootPayload map[string]any
	if err := json.Unmarshal(recBoot.Body.Bytes(), &bootPayload); err != nil {
		t.Fatal(err)
	}
	if bootPayload["ok"] != true || !strings.Contains(bootPayload["schemaSQL"].(string), "croc_hub_rooms") {
		t.Fatalf("invalid bootstrap payload: %+v", bootPayload)
	}

	// 3. Enforce strict max 2 relays on /api/relay/start (slot "c" must fail with 400)
	reqBadSlot := httptest.NewRequest(http.MethodPost, "/api/relay/start", strings.NewReader(`{"slot":"c"}`))
	recBadSlot := httptest.NewRecorder()
	srv.Handler().ServeHTTP(recBadSlot, reqBadSlot)
	if recBadSlot.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for slot 'c' beyond 2-relay limit, got %d", recBadSlot.Code)
	}

	// 4. Verify live output parsing (Cloudflare tunnel URL + progress % + kick notice)
	if runtime.GOOS != "windows" {
		fakeScript := filepath.Join(tmpDir, "fake_cli.sh")
		scriptBody := "#!/bin/sh\n" +
			"printf '2026-12-01 INF |  https://bright-tiger-tunnel.trycloudflare.com  |\\n'\n" +
			"printf 'Receiving payload.bin 48%% (14.5 MB/s)\\r'\n" +
			"printf 'Disconnected by relay: transfer speed (75 kB/s) fell below threshold\\n'\n" +
			"exit 1\n"
		if err := os.WriteFile(fakeScript, []byte(scriptBody), 0o755); err != nil {
			t.Fatal(err)
		}

		var (
			mu          sync.Mutex
			gotTunnel   string
			gotKickedEv bool
		)
		ch := make(chan SSEEvent, 32)
		srv.broker.mu.Lock()
		srv.broker.clients[ch] = struct{}{}
		srv.broker.mu.Unlock()
		defer func() {
			srv.broker.mu.Lock()
			delete(srv.broker.clients, ch)
			srv.broker.mu.Unlock()
		}()

		recvDir := filepath.Join(tmpDir, "recv_kick")
		_ = os.MkdirAll(recvDir, 0o755)
		_ = os.WriteFile(filepath.Join(recvDir, "test.bin.partial"), []byte("partial"), 0o644)

		_, err := srv.pm.launchProcess(launchSpec{
			id:      "recv-test",
			kind:    "receive",
			slot:    "b",
			title:   "Fake CLI Stream",
			bin:     fakeScript,
			workDir: recvDir,
		})
		if err != nil {
			t.Fatalf("launchProcess failed: %v", err)
		}

		deadline := time.After(3 * time.Second)
		for {
			select {
			case ev := <-ch:
				mu.Lock()
				if ev.Type == "tunnel_ready" {
					if m, ok := ev.Data.(map[string]any); ok {
						gotTunnel, _ = m["wsUrl"].(string)
					}
				}
				if ev.Type == "fanout_kicked" {
					gotKickedEv = true
				}
				mu.Unlock()
				if gotTunnel != "" && gotKickedEv {
					goto doneStream
				}
			case <-deadline:
				t.Fatalf("timed out waiting for stream events (gotTunnel=%q gotKicked=%v)", gotTunnel, gotKickedEv)
			}
		}
	doneStream:
		if gotTunnel != "wss://bright-tiger-tunnel.trycloudflare.com/ws" {
			t.Fatalf("unexpected tunnel wsUrl: %q", gotTunnel)
		}
	}
}

func TestAllStaticAssetsAndFullAPIWorkflow(t *testing.T) {
	tmpDir := t.TempDir()
	cwd, _ := os.Getwd()
	store, err := NewConfigStore(tmpDir, cwd, "", "")
	if err != nil {
		t.Fatal(err)
	}
	srv, err := NewHubServer(store)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Shutdown()

	// 1. Verify all embedded static files serve 200 OK
	for _, asset := range []string{"/", "/styles.css", "/app.js", "/supabase-hub.js"} {
		req := httptest.NewRequest(http.MethodGet, asset, nil)
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusOK || rec.Body.Len() == 0 {
			t.Fatalf("static asset %s failed: status=%d len=%d", asset, rec.Code, rec.Body.Len())
		}
	}

	// 2. Update Supabase credentials & saved text paths via POST /api/config
	cfgBody := `{
		"displayName": "Máy 2 - Hoàng",
		"groupRoom": "phong-demo-01",
		"supabaseUrl": "https://demo123.supabase.co",
		"supabaseAnonKey": "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.demo.sig",
		"relayPass": "pass-nhom-2026"
	}`
	reqCfg := httptest.NewRequest(http.MethodPost, "/api/config", strings.NewReader(cfgBody))
	recCfg := httptest.NewRecorder()
	srv.Handler().ServeHTTP(recCfg, reqCfg)
	if recCfg.Code != http.StatusOK {
		t.Fatalf("POST /api/config failed: %d %s", recCfg.Code, recCfg.Body.String())
	}
	var cfgResp struct {
		OK          bool      `json:"ok"`
		InviteToken string    `json:"inviteToken"`
		Config      HubConfig `json:"config"`
	}
	if err := json.Unmarshal(recCfg.Body.Bytes(), &cfgResp); err != nil {
		t.Fatal(err)
	}
	if !cfgResp.OK || cfgResp.Config.SupabaseURL != "https://demo123.supabase.co" || cfgResp.InviteToken == "" {
		t.Fatalf("unexpected config response: %+v", cfgResp)
	}

	// 3. Apply invite token on a fresh second instance (simulating teammate's localhost)
	tmpDir2 := t.TempDir()
	store2, err := NewConfigStore(tmpDir2, cwd, "", "")
	if err != nil {
		t.Fatal(err)
	}
	srv2, err := NewHubServer(store2)
	if err != nil {
		t.Fatal(err)
	}
	defer srv2.Shutdown()

	invBody, _ := json.Marshal(map[string]any{
		"token": cfgResp.InviteToken,
		"apply": true,
	})
	reqInv := httptest.NewRequest(http.MethodPost, "/api/invite/decode", bytes.NewReader(invBody))
	recInv := httptest.NewRecorder()
	srv2.Handler().ServeHTTP(recInv, reqInv)
	if recInv.Code != http.StatusOK {
		t.Fatalf("POST /api/invite/decode failed: %d %s", recInv.Code, recInv.Body.String())
	}
	applied := store2.Get()
	if applied.SupabaseURL != "https://demo123.supabase.co" ||
		applied.GroupRoom != "phong-demo-01" ||
		applied.RelayPass != "pass-nhom-2026" {
		t.Fatalf("invite token did not apply cleanly: %+v", applied)
	}

	// 4. Test /api/transfer/preview for both send & receive
	testSendFile := filepath.Join(tmpDir, "demo_doc.txt")
	_ = os.WriteFile(testSendFile, []byte("croc group hub test"), 0o644)

	prevReqBody, _ := json.Marshal(map[string]any{
		"send": StartSendRequest{
			RoomCode:      "code-preview-1",
			RelayA:        "wss://a.trycloudflare.com/ws",
			RelayB:        "wss://b.trycloudflare.com/ws",
			DualRelay:     true,
			ChunkPolicy:   "dynamic",
			Mode:          "fanout",
			Receivers:     4,
			MinReceivers:  2,
			NoLocal:       true,
			SendPathsText: testSendFile,
		},
		"receive": StartReceiveRequest{
			RoomCode:       "code-preview-1",
			RelayA:         "wss://a.trycloudflare.com/ws",
			Fanout:         true,
			NoLocal:        true,
			ReceiveDirText: filepath.Join(tmpDir, "recv_out"),
		},
	})
	reqPrev := httptest.NewRequest(http.MethodPost, "/api/transfer/preview", bytes.NewReader(prevReqBody))
	recPrev := httptest.NewRecorder()
	srv.Handler().ServeHTTP(recPrev, reqPrev)
	if recPrev.Code != http.StatusOK {
		t.Fatalf("POST /api/transfer/preview failed: %d %s", recPrev.Code, recPrev.Body.String())
	}
	var prevResp map[string]any
	_ = json.Unmarshal(recPrev.Body.Bytes(), &prevResp)
	if !strings.Contains(prevResp["sendPreview"].(string), "--receivers 4") ||
		!strings.Contains(prevResp["receivePreview"].(string), "--fanout") {
		t.Fatalf("unexpected previews: %+v", prevResp)
	}
}

