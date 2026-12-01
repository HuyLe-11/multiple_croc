package main

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io/fs"
	"math/bits"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

var crocMapMagicBytes = [8]byte{'C', 'R', 'O', 'C', 'M', 'A', 'P', '1'}

// SendPathItem describes one validated line in the Send Paths text box.
type SendPathItem struct {
	RawInput  string `json:"rawInput"`
	AbsPath   string `json:"absPath"`
	Name      string `json:"name"`
	Exists    bool   `json:"exists"`
	IsDir     bool   `json:"isDir"`
	SizeBytes int64  `json:"sizeBytes"`
	HumanSize string `json:"humanSize"`
	FileCount int    `json:"fileCount"`
	Error     string `json:"error,omitempty"`
}

// SendPathsInspection summarizes all text lines configured for sending.
type SendPathsInspection struct {
	Items        []SendPathItem `json:"items"`
	ValidCount   int            `json:"validCount"`
	InvalidCount int            `json:"invalidCount"`
	TotalBytes   int64          `json:"totalBytes"`
	TotalHuman   string         `json:"totalHuman"`
}

// PartialFileItem represents an interrupted/kicked fan-out transfer detected in
// the receive folder (.partial + optional .partial.crocmap).
type PartialFileItem struct {
	TargetName   string  `json:"targetName"`
	PartialName  string  `json:"partialName"`
	PartialPath  string  `json:"partialPath"`
	HasCrocmap   bool    `json:"hasCrocmap"`
	FileSize     int64   `json:"fileSize"`
	HumanSize    string  `json:"humanSize"`
	TotalChunks  int     `json:"totalChunks"`
	DoneChunks   int     `json:"doneChunks"`
	Percent      float64 `json:"percent"`
	ModifiedUnix int64   `json:"modifiedUnix"`
}

// ReceivedFileItem represents a completed regular file inside the receive folder.
type ReceivedFileItem struct {
	Name         string `json:"name"`
	AbsPath      string `json:"absPath"`
	SizeBytes    int64  `json:"sizeBytes"`
	HumanSize    string `json:"humanSize"`
	ModifiedUnix int64  `json:"modifiedUnix"`
}

// ReceiveDirInspection reports the status and contents of the text receive folder.
type ReceiveDirInspection struct {
	RawInput     string             `json:"rawInput"`
	AbsPath      string             `json:"absPath"`
	Exists       bool               `json:"exists"`
	IsDir        bool               `json:"isDir"`
	Writable     bool               `json:"writable"`
	Error        string             `json:"error,omitempty"`
	Partials     []PartialFileItem  `json:"partials"`
	RecentFiles  []ReceivedFileItem `json:"recentFiles"`
	PartialCount int                `json:"partialCount"`
}

// CleanAndExpandTextPath trims whitespace/quotes and expands leading "~" or env vars.
func CleanAndExpandTextPath(raw string) string {
	s := strings.TrimSpace(raw)
	if len(s) >= 2 {
		if (s[0] == '"' && s[len(s)-1] == '"') || (s[0] == '\'' && s[len(s)-1] == '\'') {
			s = strings.TrimSpace(s[1 : len(s)-1])
		}
	}
	if s == "" {
		return ""
	}
	if s == "~" || strings.HasPrefix(s, "~/") || strings.HasPrefix(s, `~\`) {
		if home, err := os.UserHomeDir(); err == nil && home != "" {
			if s == "~" {
				s = home
			} else {
				s = filepath.Join(home, s[2:])
			}
		}
	}
	s = os.ExpandEnv(s)
	if abs, err := filepath.Abs(s); err == nil {
		return abs
	}
	return filepath.Clean(s)
}

// ParseSendPathsText splits multi-line text input into cleaned file/folder paths.
func ParseSendPathsText(rawText string) []string {
	var out []string
	for line := range strings.SplitSeq(rawText, "\n") {
		trimmed := strings.TrimSpace(strings.TrimSuffix(line, "\r"))
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		cleaned := CleanAndExpandTextPath(trimmed)
		if cleaned != "" && !slices.Contains(out, cleaned) {
			out = append(out, cleaned)
		}
	}
	return out
}

// HumanBytes formats byte counts cleanly in binary units (KiB, MiB, GiB).
func HumanBytes(b int64) string {
	if b < 1024 {
		return fmt.Sprintf("%d B", b)
	}
	const unit = 1024
	div, exp := int64(unit), 0
	for n := b / unit; n >= unit && exp < 4; n /= unit {
		div *= unit
		exp++
	}
	suffixes := []string{"KiB", "MiB", "GiB", "TiB", "PiB"}
	return fmt.Sprintf("%.2f %s", float64(b)/float64(div), suffixes[exp])
}

// InspectSendPaths validates each text path line and computes sizes.
func InspectSendPaths(rawText string) SendPathsInspection {
	res := SendPathsInspection{
		Items: []SendPathItem{},
	}
	for line := range strings.SplitSeq(rawText, "\n") {
		rawLine := strings.TrimSpace(strings.TrimSuffix(line, "\r"))
		if rawLine == "" || strings.HasPrefix(rawLine, "#") {
			continue
		}
		absPath := CleanAndExpandTextPath(rawLine)
		item := SendPathItem{
			RawInput: rawLine,
			AbsPath:  absPath,
			Name:     filepath.Base(absPath),
		}
		info, err := os.Stat(absPath)
		if err != nil {
			item.Error = "Không tìm thấy đường dẫn trên máy này"
			if !os.IsNotExist(err) {
				item.Error = err.Error()
			}
			res.InvalidCount++
			res.Items = append(res.Items, item)
			continue
		}
		item.Exists = true
		item.IsDir = info.IsDir()
		if !info.IsDir() {
			item.SizeBytes = info.Size()
			item.HumanSize = HumanBytes(info.Size())
			item.FileCount = 1
		} else {
			var total int64
			var count int
			const maxWalkFiles = 20000
			_ = filepath.WalkDir(absPath, func(_ string, d fs.DirEntry, walkErr error) error {
				if walkErr != nil {
					return nil
				}
				if !d.IsDir() {
					count++
					if fi, statErr := d.Info(); statErr == nil {
						total += fi.Size()
					}
					if count >= maxWalkFiles {
						return fs.SkipAll
					}
				}
				return nil
			})
			item.SizeBytes = total
			item.HumanSize = HumanBytes(total)
			item.FileCount = count
		}
		res.ValidCount++
		res.TotalBytes += item.SizeBytes
		res.Items = append(res.Items, item)
	}
	res.TotalHuman = HumanBytes(res.TotalBytes)
	return res
}

// InspectReceiveDir checks (and optionally creates) the receive folder and lists
// both completed files and interrupted .partial + .crocmap fan-out files.
func InspectReceiveDir(rawPath string, createIfMissing bool) ReceiveDirInspection {
	absPath := CleanAndExpandTextPath(rawPath)
	out := ReceiveDirInspection{
		RawInput:    rawPath,
		AbsPath:     absPath,
		Partials:    []PartialFileItem{},
		RecentFiles: []ReceivedFileItem{},
	}
	if absPath == "" {
		out.Error = "Chưa nhập địa chỉ thư mục nhận"
		return out
	}

	if createIfMissing {
		if mkErr := os.MkdirAll(absPath, 0o755); mkErr != nil {
			out.Error = fmt.Sprintf("Không thể tạo thư mục: %v", mkErr)
			return out
		}
	}

	info, err := os.Stat(absPath)
	if err != nil {
		if os.IsNotExist(err) {
			out.Error = "Thư mục chưa tồn tại (bấm 'Tạo thư mục' hoặc khi nhận hệ thống sẽ tự tạo)"
		} else {
			out.Error = err.Error()
		}
		return out
	}
	out.Exists = true
	out.IsDir = info.IsDir()
	if !info.IsDir() {
		out.Error = "Đường dẫn này là file, không phải thư mục"
		return out
	}

	// Probe write permission safely.
	probeFile, probeErr := os.CreateTemp(absPath, ".crochub-writecheck-*")
	if probeErr == nil {
		probeName := probeFile.Name()
		_ = probeFile.Close()
		_ = os.Remove(probeName)
		out.Writable = true
	}

	entries, readErr := os.ReadDir(absPath)
	if readErr != nil {
		out.Error = readErr.Error()
		return out
	}

	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || strings.HasPrefix(name, ".crochub-") || strings.HasSuffix(name, ".crocmap") || strings.HasSuffix(name, ".tmp") {
			continue
		}
		fi, fiErr := entry.Info()
		if fiErr != nil {
			continue
		}
		fullPath := filepath.Join(absPath, name)
		if strings.HasSuffix(name, ".partial") {
			targetName := strings.TrimSuffix(name, ".partial")
			pItem := PartialFileItem{
				TargetName:   targetName,
				PartialName:  name,
				PartialPath:  fullPath,
				FileSize:     fi.Size(),
				HumanSize:    HumanBytes(fi.Size()),
				ModifiedUnix: fi.ModTime().Unix(),
			}
			crocmapPath := fullPath + ".crocmap"
			if totalChunks, doneChunks, sizeFromMap, ok := parseCrocmapSummary(crocmapPath); ok {
				pItem.HasCrocmap = true
				pItem.TotalChunks = totalChunks
				pItem.DoneChunks = doneChunks
				if sizeFromMap > 0 {
					pItem.FileSize = sizeFromMap
					pItem.HumanSize = HumanBytes(sizeFromMap)
				}
				if totalChunks > 0 {
					pItem.Percent = float64(doneChunks) / float64(totalChunks) * 100.0
				}
			}
			out.Partials = append(out.Partials, pItem)
			continue
		}

		out.RecentFiles = append(out.RecentFiles, ReceivedFileItem{
			Name:         name,
			AbsPath:      fullPath,
			SizeBytes:    fi.Size(),
			HumanSize:    HumanBytes(fi.Size()),
			ModifiedUnix: fi.ModTime().Unix(),
		})
	}

	slices.SortFunc(out.Partials, func(a, b PartialFileItem) int {
		if a.ModifiedUnix != b.ModifiedUnix {
			if a.ModifiedUnix > b.ModifiedUnix {
				return -1
			}
			return 1
		}
		return strings.Compare(a.TargetName, b.TargetName)
	})

	slices.SortFunc(out.RecentFiles, func(a, b ReceivedFileItem) int {
		if a.ModifiedUnix != b.ModifiedUnix {
			if a.ModifiedUnix > b.ModifiedUnix {
				return -1
			}
			return 1
		}
		return strings.Compare(a.Name, b.Name)
	})
	if len(out.RecentFiles) > 30 {
		out.RecentFiles = out.RecentFiles[:30]
	}
	out.PartialCount = len(out.Partials)
	return out
}

// parseCrocmapSummary reads croc's LittleEndian CROCMAP1 sidecar without
// importing or touching croc's internal packages.
func parseCrocmapSummary(path string) (totalChunks int, doneChunks int, fileSize int64, ok bool) {
	raw, err := os.ReadFile(path)
	if err != nil || len(raw) < 32 {
		return 0, 0, 0, false
	}
	if !bytes.Equal(raw[:8], crocMapMagicBytes[:]) {
		return 0, 0, 0, false
	}
	fileSize = int64(binary.LittleEndian.Uint64(raw[8:16]))
	totalChunks = int(binary.LittleEndian.Uint32(raw[24:28]))
	hashLen := int(binary.LittleEndian.Uint32(raw[28:32]))
	if totalChunks < 0 || hashLen < 0 {
		return 0, 0, 0, false
	}
	headerSize := 32 + hashLen
	wordCount := (totalChunks + 63) / 64
	if len(raw) < headerSize+wordCount*8 {
		return 0, 0, 0, false
	}
	offset := headerSize
	for i := 0; i < wordCount; i++ {
		w := binary.LittleEndian.Uint64(raw[offset : offset+8])
		if i == wordCount-1 && totalChunks%64 != 0 {
			validMask := (uint64(1) << uint(totalChunks%64)) - 1
			w &= validMask
		}
		doneChunks += bits.OnesCount64(w)
		offset += 8
	}
	_ = time.Now()
	return totalChunks, doneChunks, fileSize, true
}
