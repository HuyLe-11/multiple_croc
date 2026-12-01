package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"syscall"
	"time"
)

func main() {
	var (
		addrFlag        = flag.String("addr", "127.0.0.1:8787", "Địa chỉ lắng nghe localhost cho giao diện Web (ví dụ 127.0.0.1:8787)")
		dataDirFlag     = flag.String("data-dir", "", "Thư mục lưu cấu hình riêng của máy này (mặc định: ./data cạnh module)")
		crocFlag        = flag.String("croc", "", "Ghi đè đường dẫn tới file thực thi croc")
		cloudflaredFlag = flag.String("cloudflared", "", "Ghi đè đường dẫn tới cloudflared")
		noOpenFlag      = flag.Bool("no-open", false, "Không tự động mở trình duyệt khi khởi động")
	)
	flag.Parse()

	moduleDir, err := os.Getwd()
	if err != nil {
		moduleDir = "."
	}
	dataDir := *dataDirFlag
	if dataDir == "" {
		dataDir = filepath.Join(moduleDir, "data")
	}

	store, err := NewConfigStore(dataDir, moduleDir, *crocFlag, *cloudflaredFlag)
	if err != nil {
		log.Fatalf("Lỗi khởi tạo cấu hình: %v", err)
	}

	hub, err := NewHubServer(store)
	if err != nil {
		log.Fatalf("Lỗi khởi tạo server: %v", err)
	}

	listener, err := net.Listen("tcp", *addrFlag)
	if err != nil {
		log.Fatalf("Không thể mở cổng %s: %v", *addrFlag, err)
	}

	httpServer := &http.Server{
		Handler:           hub.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	url := "http://" + listener.Addr().String()
	fmt.Printf("============================================================\n")
	fmt.Printf("  CROC GROUP HUB (Localhost Web Workspace)\n")
	fmt.Printf("  Mở trình duyệt tại: %s\n", url)
	fmt.Printf("  Thư mục dữ liệu  : %s\n", dataDir)
	fmt.Printf("  Nhấn Ctrl+C để dừng toàn bộ tiến trình con và thoát.\n")
	fmt.Printf("============================================================\n")

	if !*noOpenFlag {
		go func() {
			time.Sleep(300 * time.Millisecond)
			openBrowser(url)
		}()
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-sigCh
		fmt.Println("\nĐang dừng các tiến trình croc / cloudflared và đóng server...")
		hub.Shutdown()
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = httpServer.Shutdown(ctx)
	}()

	if serveErr := httpServer.Serve(listener); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
		log.Fatalf("HTTP server dừng với lỗi: %v", serveErr)
	}
}

func openBrowser(url string) {
	var cmd *exec.Cmd
	switch runtime.GOOS {
	case "darwin":
		cmd = exec.Command("open", url)
	case "windows":
		cmd = exec.Command("rundll32", "url.dll,FileProtocolHandler", url)
	default:
		cmd = exec.Command("xdg-open", url)
	}
	_ = cmd.Start()
}
