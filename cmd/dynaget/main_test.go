package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wok0088/dynaget/pkg/dynaget"
)

func buildDeterministicBytes(size int) ([]byte, string) {
	data := make([]byte, size)
	for i := range data {
		data[i] = byte((i*31 + 17) % 251)
	}
	sum := sha256.Sum256(data)
	return data, hex.EncodeToString(sum[:])
}

func newRangeHandler(data []byte, etag string, throttle time.Duration) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", etag)
		w.Header().Set("Accept-Ranges", "bytes")
		w.Header().Set("Server", "dynaget-test")

		if throttle > 0 {
			time.Sleep(throttle)
		}
		http.ServeContent(w, r, "payload.bin", time.Unix(1700000000, 0), bytes.NewReader(data))
	}
}

func TestCLIValidationAndVersion(t *testing.T) {
	var out, errBuf bytes.Buffer
	if code := runCLI(context.Background(), []string{"--version"}, &out, &errBuf); code != exitOK {
		t.Fatalf("--version exit=%d, want 0", code)
	}
	if !strings.Contains(out.String(), "dynaget v") {
		t.Fatalf("unexpected version stdout: %q", out.String())
	}

	origVer, origCommit, origDate := version, commit, date
	t.Cleanup(func() { version, commit, date = origVer, origCommit, origDate })
	version = "0.2.3"
	commit = "abc1234"
	date = "2026-12-11T00:00:00Z"
	gotVer := formatVersionOutput()
	wantVer := "dynaget v0.2.3 (commit abc1234, built 2026-12-11T00:00:00Z)"
	if gotVer != wantVer {
		t.Fatalf("formatVersionOutput()=%q, want %q", gotVer, wantVer)
	}

	out.Reset()
	errBuf.Reset()
	if code := runCLI(context.Background(), nil, &out, &errBuf); code != exitErr {
		t.Fatalf("empty args exit=%d, want %d", code, exitErr)
	}
}

func TestParseHelpers(t *testing.T) {
	if got, err := parseByteSize("5M"); err != nil || got != 5*1024*1024 {
		t.Fatalf("parseByteSize(5M)=(%d,%v)", got, err)
	}
	if got, err := parseByteSize("512KiB/s"); err != nil || got != 512*1024 {
		t.Fatalf("parseByteSize(512KiB/s)=(%d,%v)", got, err)
	}
	if got, err := parseByteSize("0"); err != nil || got != 0 {
		t.Fatalf("parseByteSize(0)=(%d,%v)", got, err)
	}
	if _, err := parseByteSize("-1M"); err == nil {
		t.Fatalf("expected error for negative byte size")
	}

	etaCases := map[int64]string{
		0:     "--",
		45:    "45s",
		60:    "1m",
		137:   "2m17s",
		3600:  "1h",
		8262:  "2h17m",
		86400: "1d",
		90061: "1d1h",
	}
	for sec, want := range etaCases {
		if got := formatETASeconds(sec); got != want {
			t.Fatalf("formatETASeconds(%d)=%q, want %q", sec, got, want)
		}
	}

	host, ips, err := parseResolveArg("dl.example.com=1.1.1.1,1.0.0.1")
	if err != nil || host != "dl.example.com" || len(ips) != 2 {
		t.Fatalf("parseResolveArg host=ips failed: host=%q ips=%v err=%v", host, ips, err)
	}
	host2, ips2, err := parseResolveArg("dl.example.com:443:1.0.0.2")
	if err != nil || host2 != "dl.example.com" || len(ips2) != 1 || ips2[0] != "1.0.0.2" {
		t.Fatalf("parseResolveArg host:port:ip failed: host=%q ips=%v err=%v", host2, ips2, err)
	}
	if _, _, err := parseResolveArg("dl.example.com=not-an-ip"); err == nil {
		t.Fatalf("expected error for invalid resolve IP")
	}
}

func TestRunCLIDownloadAndJSON(t *testing.T) {
	payload, wantSHA := buildDeterministicBytes(6 * 1024 * 1024)
	srv := httptest.NewServer(newRangeHandler(payload, `"cli-json-etag"`, 0))
	defer srv.Close()

	dest := filepath.Join(t.TempDir(), "file.bin")
	var stdout, stderr bytes.Buffer
	args := []string{
		"--json",
		"-n", "4",
		"--sha256", wantSHA,
		"-o", dest,
		srv.URL + "/file.bin",
	}

	code := runCLI(context.Background(), args, &stdout, &stderr)
	if code != exitOK {
		t.Fatalf("runCLI exit=%d, stderr=%s", code, stderr.String())
	}

	gotBytes, err := os.ReadFile(dest)
	if err != nil {
		t.Fatalf("read output: %v", err)
	}
	if !bytes.Equal(gotBytes, payload) {
		t.Fatalf("downloaded payload mismatch: got %d bytes, want %d bytes", len(gotBytes), len(payload))
	}

	seen := make(map[string]int)
	scanner := bufio.NewScanner(&stdout)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var ev dynaget.Event
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			t.Fatalf("invalid json line %q: %v", line, err)
		}
		seen[ev.Event]++
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("scan stdout: %v", err)
	}
	if seen["probe"] == 0 || seen["completed"] != 1 {
		t.Fatalf("unexpected json event counts: %+v", seen)
	}
}

func TestRunCLIResolveAndFlagsAfterURL(t *testing.T) {
	t.Setenv("NO_PROXY", "*")
	payload, wantSHA := buildDeterministicBytes(3 * 1024 * 1024)
	srv := httptest.NewServer(newRangeHandler(payload, `"resolve-etag"`, 0))
	defer srv.Close()

	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatalf("parse server url: %v", err)
	}
	_, port, err := net.SplitHostPort(u.Host)
	if err != nil {
		t.Fatalf("split host port: %v", err)
	}

	dest := filepath.Join(t.TempDir(), "resolved.bin")
	fakeURL := fmt.Sprintf("http://virtual.local.test:%s/resolved.bin", port)

	var stdout, stderr bytes.Buffer
	// 将 URL 放在选项之前，验证重排解析和 --resolve 映射生效。
	args := []string{
		fakeURL,
		"--resolve", "virtual.local.test=127.0.0.1",
		"-n", "4",
		"--sha256", wantSHA,
		"-o", dest,
	}
	code := runCLI(context.Background(), args, &stdout, &stderr)
	if code != exitOK {
		t.Fatalf("runCLI with --resolve failed: exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}

	if !strings.Contains(stdout.String(), "[PROBE]") || !strings.Contains(stdout.String(), "[DONE]") {
		t.Fatalf("expected human status lines in stdout, got:\n%s", stdout.String())
	}
	gotBytes, err := os.ReadFile(dest)
	if err != nil {
		t.Fatalf("read resolved output: %v", err)
	}
	if !bytes.Equal(gotBytes, payload) {
		t.Fatalf("resolved payload mismatch")
	}
}

func TestCLISubprocessSIGINTResume(t *testing.T) {
	tmpDir := t.TempDir()
	binPath := filepath.Join(tmpDir, "dynaget-test-bin")

	buildCmd := exec.Command("go", "build", "-o", binPath, ".")
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("build cli binary failed: %v\n%s", err, string(out))
	}

	payload, wantSHA := buildDeterministicBytes(8 * 1024 * 1024)
	var slowMode atomic.Bool
	slowMode.Store(true)

	// 同一服务器先以慢速分片响应触发 Ctrl+C 中断，随后切换全速模式验证同 URL 断点续传。
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", `"sigint-etag"`)
		w.Header().Set("Accept-Ranges", "bytes")
		if !slowMode.Load() {
			http.ServeContent(w, r, "resume.bin", time.Unix(1700000000, 0), bytes.NewReader(payload))
			return
		}
		rangeHdr := r.Header.Get("Range")
		start, end := int64(0), int64(len(payload)-1)
		if strings.HasPrefix(rangeHdr, "bytes=") {
			parts := strings.Split(strings.TrimPrefix(rangeHdr, "bytes="), "-")
			fmt.Sscan(parts[0], &start)
			if len(parts) > 1 && parts[1] != "" {
				fmt.Sscan(parts[1], &end)
			}
			if end >= int64(len(payload)) {
				end = int64(len(payload) - 1)
			}
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(payload)))
			w.Header().Set("Content-Length", fmt.Sprintf("%d", end-start+1))
			w.WriteHeader(http.StatusPartialContent)
		} else {
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(payload)))
			w.WriteHeader(http.StatusOK)
		}
		chunk := 64 * 1024
		for off := start; off <= end; off += int64(chunk) {
			select {
			case <-r.Context().Done():
				return
			default:
			}
			hi := off + int64(chunk)
			if hi > end+1 {
				hi = end + 1
			}
			if _, err := w.Write(payload[off:hi]); err != nil {
				return
			}
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			time.Sleep(25 * time.Millisecond)
		}
	}))
	defer srv.Close()

	dest := filepath.Join(tmpDir, "resume.bin")
	cmd := exec.Command(binPath, "--json", "-n", "4", "-o", dest, srv.URL+"/resume.bin")
	var firstStdout bytes.Buffer
	cmd.Stdout = &firstStdout
	if err := cmd.Start(); err != nil {
		t.Fatalf("start cli process: %v", err)
	}

	partPath := dynaget.PartPath(dest)
	metaPath := dynaget.MetaPath(dest)
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		if info, err := os.Stat(partPath); err == nil && info.Size() > 256*1024 {
			if _, merr := os.Stat(metaPath); merr == nil {
				break
			}
		}
		time.Sleep(30 * time.Millisecond)
	}

	if err := cmd.Process.Signal(os.Interrupt); err != nil {
		t.Fatalf("send SIGINT: %v", err)
	}
	err := cmd.Wait()
	if err == nil {
		t.Fatalf("expected non-zero exit code after SIGINT")
	}
	exitErr, ok := err.(*exec.ExitError)
	if !ok || exitErr.ExitCode() != exitCanceled {
		t.Fatalf("unexpected SIGINT exit status: err=%v code=%d, stdout=%s", err, exitErr.ExitCode(), firstStdout.String())
	}

	if _, err := os.Stat(partPath); err != nil {
		t.Fatalf("expected .part file preserved after SIGINT: %v", err)
	}
	if _, err := os.Stat(metaPath); err != nil {
		t.Fatalf("expected .part.meta file preserved after SIGINT: %v", err)
	}

	// 切换同一服务器为全速模式继续下载，验证零浪费断点续传并校验 SHA-256。
	slowMode.Store(false)

	resumeCmd := exec.Command(binPath, "--json", "-n", "4", "--sha256", wantSHA, "-o", dest, srv.URL+"/resume.bin")
	out, err := resumeCmd.CombinedOutput()
	if err != nil {
		t.Fatalf("resume cli failed: %v\n%s", err, string(out))
	}

	if _, err := os.Stat(partPath); !os.IsNotExist(err) {
		t.Fatalf("expected .part removed after completion, err=%v", err)
	}
	if _, err := os.Stat(metaPath); !os.IsNotExist(err) {
		t.Fatalf("expected .part.meta removed after completion, err=%v", err)
	}

	gotBytes, err := os.ReadFile(dest)
	if err != nil {
		t.Fatalf("read resumed output: %v", err)
	}
	if !bytes.Equal(gotBytes, payload) {
		t.Fatalf("resumed file content mismatch")
	}
}

func stripANSISequences(s string) string {
	var b strings.Builder
	inEsc := false
	for _, r := range s {
		if inEsc {
			if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') {
				inEsc = false
			}
			continue
		}
		if r == '\033' {
			inEsc = true
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

func TestTUIRenderMatchesPrototype(t *testing.T) {
	total := int64(144888537)
	segs := []dynaget.SegmentSnapshot{
		{ID: 1, Start: 0, Current: 18111067, End: 18111067, SpeedBps: 0, State: dynaget.SegmentDone},
		{ID: 2, Start: 18111067, Current: 31000000, End: 36222134, SpeedBps: 3400000, State: dynaget.SegmentActive},
		{ID: 7, Start: 108666402, Current: 110766402, End: 117660160, SpeedBps: 68 << 10, State: dynaget.SegmentActive},
		{ID: 9, Start: 117660160, Current: 122160160, End: 126777469, SpeedBps: 5100000, State: dynaget.SegmentActive, Stolen: true},
	}

	for _, tc := range []struct {
		name      string
		trueColor bool
	}{
		{name: "truecolor", trueColor: true},
		{name: "ansi256", trueColor: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := &tuiState{
				pal:        palette{enabled: true, trueColor: tc.trueColor},
				tuiMode:    true,
				filename:   "app-mac-arm64.dmg",
				host:       "cdn.example.io",
				selectedIP: "104.16.132.229",
				totalBytes: total,
				maxConns:   8,
				status:     "DOWNLOADING",
				hasProgress: true,
				lastProgress: dynaget.Event{
					Event:             "progress",
					DownloadedBytes:   88300000,
					TotalBytes:        total,
					Percent:           60.9,
					SpeedBps:          18600000,
					ActiveConnections: 3,
					MaxConnections:    8,
					ETASec:            3,
					Segments:          segs,
				},
			}

			const boxWidth = 96
			frame := st.buildDashboardString(boxWidth, 32)
			plain := stripANSISequences(frame)

			for _, kw := range []string{
				"app-mac-arm64.dmg",
				"DOWNLOADING",
				"104.16.132.229 (cdn.example.io)",
				"60.9%",
				"全文件分段写入分布",
				"零合并单 .part 实时映射",
				"DONE",
				"ACTIVE",
				"SLOW",
				"STEAL 接管",
				"#9 (接管)",
			} {
				if !strings.Contains(plain, kw) {
					t.Fatalf("missing keyword %q in dashboard:\n%s", kw, plain)
				}
			}

			for idx, line := range strings.Split(frame, "\n") {
				if line == "" {
					continue
				}
				vw := visibleWidth(line)
				if vw > boxWidth {
					t.Fatalf("line %d overflows boxWidth %d (got %d): %q", idx, boxWidth, vw, stripANSISequences(line))
				}
				pl := stripANSISequences(line)
				if strings.HasPrefix(pl, "╭") || strings.HasPrefix(pl, "│") || strings.HasPrefix(pl, "╰") {
					if vw != boxWidth {
						t.Fatalf("box border line %d width mismatch: got %d want %d line=%q", idx, vw, boxWidth, pl)
					}
				}
			}

			// 确保未在普通正文上硬编码近白色文字，而是使用终端自适应加粗 \033[1m。
			if strings.Contains(frame, "38;2;241;245;249") || strings.Contains(frame, "38;5;255m") {
				t.Fatalf("unexpected bright white foreground on text (invisible on light terminals)")
			}
			if !strings.Contains(frame, "\033[1m") {
				t.Fatalf("expected adaptive bold ANSI sequence \\033[1m for primary values")
			}

			// 校验高度受限时自动折叠多余行，防止超过终端高度引发滚动错位。
			var manySegs []dynaget.SegmentSnapshot
			for i := 0; i < 16; i++ {
				manySegs = append(manySegs, dynaget.SegmentSnapshot{
					ID: i + 1, Start: int64(i) * 1000, Current: int64(i)*1000 + 500, End: int64(i+1) * 1000,
					SpeedBps: 1000000, State: dynaget.SegmentActive,
				})
			}
			st.lastProgress.Segments = manySegs
			compactFrame := st.buildDashboardString(92, 20)
			if !strings.Contains(stripANSISequences(compactFrame), "其余") {
				t.Fatalf("expected overflow summary row on small terminal, got:\n%s", stripANSISequences(compactFrame))
			}
			if lines := strings.Count(compactFrame, "\n"); lines > 20 {
				t.Fatalf("dashboard line count %d exceeds terminal rows 20", lines)
			}
		})
	}
}

func TestEventPrinterTUIAndPlainModes(t *testing.T) {
	var stdout, stderr bytes.Buffer
	p := newEventPrinter(&stdout, &stderr, printerConfig{
		targetURL: "https://cdn.example.io/app.dmg",
		outPath:   "/tmp/app.dmg",
		maxConns:  8,
	})
	// 在内存中显式启用彩色 TUI，验证事件流刷新、光标隐藏与恢复。
	p.tui.pal = palette{enabled: true, trueColor: true}
	p.tui.tuiMode = true
	p.tui.sizeProvider = func(_ io.Writer) (int, int) { return 96, 30 }

	p.Handle(dynaget.Event{Event: "probe", Status: 206, TotalBytes: 10 << 20, AcceptRanges: true, Server: "cloudflare", ETag: "abc123", Proxy: "http://127.0.0.1:7890"})
	p.Handle(dynaget.Event{Event: "rate_decay", MaxConnections: 4, Reason: "consecutive_errors"})
	p.Handle(dynaget.Event{Event: "rate_recover", MaxConnections: 5, Reason: "stable_window"})
	p.Handle(dynaget.Event{Event: "prefer_ip", Host: "cdn.example.io", SelectedIP: "104.16.132.229", Reason: "low_initial_speed", ProbeSpeedBps: 12 << 20})
	p.Handle(dynaget.Event{
		Event:             "progress",
		DownloadedBytes:   5 << 20,
		TotalBytes:        10 << 20,
		Percent:           50.0,
		SpeedBps:          4 << 20,
		ActiveConnections: 2,
		MaxConnections:    8,
		ETASec:            1,
		Segments: []dynaget.SegmentSnapshot{
			{ID: 1, Start: 0, Current: 5 << 20, End: 5 << 20, State: dynaget.SegmentDone},
			{ID: 2, Start: 5 << 20, Current: 6 << 20, End: 10 << 20, SpeedBps: 4 << 20, State: dynaget.SegmentActive},
		},
	})
	p.Handle(dynaget.Event{Event: "segment_steal", FromWorker: 2, ToWorker: 1, NewStart: 8 << 20, NewEnd: 10 << 20})
	p.Handle(dynaget.Event{
		Event:           "completed",
		Path:            "/tmp/app.dmg",
		TotalBytes:      10 << 20,
		DownloadedBytes: 10 << 20,
		SHA256:          "0123456789abcdef0123456789abcdef",
		DurationMs:      1200,
	})
	p.Close()

	raw := stdout.String()
	if !strings.Contains(raw, "\033[?25l") || !strings.Contains(raw, "\033[?25h") {
		t.Fatalf("expected cursor hide/restore ANSI sequences in TUI output")
	}
	plain := stripANSISequences(raw)
	for _, want := range []string{"[PROBE]", "Proxy: http://127.0.0.1:7890", "[DECAY]", "[RECOVER]", "[PREFER]", "[STEAL]", "[DONE]", "COMPLETED", "app.dmg"} {
		if !strings.Contains(plain, want) {
			t.Fatalf("expected %q in TUI output:\n%s", want, plain)
		}
	}

	// 验证 --plain --no-color 在真实下载中的简洁输出。
	payload, wantSHA := buildDeterministicBytes(2 << 20)
	srv := httptest.NewServer(newRangeHandler(payload, `"plain-etag"`, 0))
	defer srv.Close()

	stdout.Reset()
	stderr.Reset()
	dest := filepath.Join(t.TempDir(), "plain.bin")
	code := runCLI(context.Background(), []string{"--plain", "--no-color", "-n", "4", "--sha256", wantSHA, "-o", dest, srv.URL + "/plain.bin"}, &stdout, &stderr)
	if code != exitOK {
		t.Fatalf("--plain --no-color exit=%d, stderr=%s", code, stderr.String())
	}
	if strings.Contains(stdout.String(), "\033[") {
		t.Fatalf("expected zero ANSI escapes with --no-color, got: %q", stdout.String())
	}

	// 验证仅传 URL（不传 -o）可直接下载到当前目录。
	workDir := t.TempDir()
	oldWD, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(workDir); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chdir(oldWD) })

	stdout.Reset()
	stderr.Reset()
	if code := runCLI(context.Background(), []string{"--plain", "--no-color", "--sha256", wantSHA, srv.URL + "/app-mac-arm64.dmg?v=1"}, &stdout, &stderr); code != exitOK {
		t.Fatalf("runCLI without -o failed: exit=%d stderr=%s", code, stderr.String())
	}
	if _, err := os.Stat(filepath.Join(workDir, "app-mac-arm64.dmg")); err != nil {
		t.Fatalf("expected auto-derived file app-mac-arm64.dmg in current dir: %v", err)
	}
}

func TestCLISourceIDAndRefreshURLStdin(t *testing.T) {
	// 1. 未开启 --json 时传入 --refresh-url-stdin 应立即报错返回退出码 1。
	var outBuf, errBuf bytes.Buffer
	code := runCLIWithInput(context.Background(), []string{"--refresh-url-stdin", "https://example.com/a.bin"}, strings.NewReader(""), &outBuf, &errBuf)
	if code != exitErr || !strings.Contains(errBuf.String(), "--json") {
		t.Fatalf("期望拒绝缺少 --json 的 --refresh-url-stdin: code=%d stderr=%s", code, errBuf.String())
	}

	// 2. 多连接下载途中遭遇 403，通过 stdout need_url_refresh + stdin 写入新 URL 单飞换链完成，并验证 --source-id 跨签名续传。
	payload, wantSHA := buildDeterministicBytes(4 << 20)
	var activeSig atomic.Value
	activeSig.Store("sig_phase_1")
	var reqCount atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := reqCount.Add(1)
		// 第 3 个并发请求起模拟原签名 sig_phase_1 过期，触发 403 管道换链。
		if n == 3 {
			activeSig.Store("sig_phase_2")
		}
		want, _ := activeSig.Load().(string)
		if r.URL.Query().Get("sig") != want {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		w.Header().Set("ETag", `"cli-stdin-refresh-etag"`)
		w.Header().Set("Accept-Ranges", "bytes")
		time.Sleep(15 * time.Millisecond)
		http.ServeContent(w, r, "installer.dmg", time.Unix(1700000000, 0), bytes.NewReader(payload))
	}))
	defer srv.Close()

	dest := filepath.Join(t.TempDir(), "installer.dmg")
	sourceID := "https://mirror.example.test/agents/installer.dmg"

	stdinR, stdinW := io.Pipe()
	stdoutR, stdoutW := io.Pipe()
	defer stdinR.Close()

	var refreshEventCount atomic.Int32
	var completedSeen atomic.Bool
	scanDone := make(chan error, 1)
	go func() {
		defer stdinW.Close()
		scanner := bufio.NewScanner(stdoutR)
		for scanner.Scan() {
			line := strings.TrimSpace(scanner.Text())
			if line == "" {
				continue
			}
			var ev dynaget.Event
			if err := json.Unmarshal([]byte(line), &ev); err != nil {
				scanDone <- err
				return
			}
			if ev.Event == "need_url_refresh" {
				refreshEventCount.Add(1)
				if ev.SourceID != sourceID {
					scanDone <- fmt.Errorf("expected source_id=%q, got %q", sourceID, ev.SourceID)
					return
				}
				respLine, _ := json.Marshal(map[string]string{
					"url": srv.URL + "/installer.dmg?sig=sig_phase_2",
				})
				_, _ = stdinW.Write(append(respLine, '\n'))
			}
			if ev.Event == "completed" {
				completedSeen.Store(true)
			}
		}
		scanDone <- scanner.Err()
	}()

	var cliStderr bytes.Buffer
	exit := runCLIWithInput(context.Background(), []string{
		"--json",
		"--refresh-url-stdin",
		"--source-id", sourceID,
		"-n", "4",
		"--min-split", "512K",
		"--sha256", wantSHA,
		"-o", dest,
		srv.URL + "/installer.dmg?sig=sig_phase_1",
	}, stdinR, stdoutW, &cliStderr)
	_ = stdoutW.Close()

	if err := <-scanDone; err != nil {
		t.Fatalf("扫描 CLI NDJSON 输出失败: %v", err)
	}
	if exit != exitOK {
		t.Fatalf("期望管道换链后下载成功退出 0，实际=%d stderr=%s", exit, cliStderr.String())
	}
	if refreshEventCount.Load() != 1 || !completedSeen.Load() {
		t.Fatalf("期望触发 1 次单飞 need_url_refresh 并收到 completed，实际 refresh=%d completed=%v", refreshEventCount.Load(), completedSeen.Load())
	}
	got, err := os.ReadFile(dest)
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("下载完成文件内容校验失败: err=%v len=%d", err, len(got))
	}

	// 3. 父进程在收到 need_url_refresh 后返回 error JSON 或 EOF 时，安全失败并保留已有 .part 断点。
	destFail := filepath.Join(t.TempDir(), "partial-keep.dmg")
	activeSig.Store("sig_keep_1")
	reqCount.Store(100) // 不自动过期

	ctxCancel, cancel := context.WithCancel(context.Background())
	var preOut, preErr bytes.Buffer
	pr, pw := io.Pipe()
	go func() {
		sc := bufio.NewScanner(pr)
		for sc.Scan() {
			var ev dynaget.Event
			if json.Unmarshal([]byte(sc.Text()), &ev) == nil && ev.Event == "progress" && ev.DownloadedBytes >= 512<<10 {
				cancel()
			}
			_, _ = preOut.WriteString(sc.Text() + "\n")
		}
	}()
	preCode := runCLIWithInput(ctxCancel, []string{
		"--json",
		"--source-id", sourceID,
		"-n", "2",
		"--min-split", "512K",
		"--limit", "4M",
		"-o", destFail,
		srv.URL + "/installer.dmg?sig=sig_keep_1",
	}, strings.NewReader(""), pw, &preErr)
	_ = pw.Close()
	if preCode != exitCanceled {
		t.Fatalf("期望中断退出码 130，实际=%d", preCode)
	}

	// 随后用已失效签名续传并在 stdin 关闭 EOF，验证失败退出码 1 且仍保留 .part 与 .part.meta。
	var eofOut, eofErr bytes.Buffer
	eofCode := runCLIWithInput(context.Background(), []string{
		"--json",
		"--refresh-url-stdin",
		"--source-id", sourceID,
		"-o", destFail,
		srv.URL + "/installer.dmg?sig=expired_on_resume",
	}, strings.NewReader(""), &eofOut, &eofErr)
	if eofCode != exitErr {
		t.Fatalf("stdin EOF 刷新失败应返回退出码 1，实际=%d", eofCode)
	}
	if _, err := os.Stat(dynaget.PartPath(destFail)); err != nil {
		t.Fatalf("刷新失败时必须保留既有 .part 断点文件: %v", err)
	}
	if _, err := os.Stat(dynaget.MetaPath(destFail)); err != nil {
		t.Fatalf("刷新失败时必须保留既有 .part.meta 断点元数据: %v", err)
	}
}
