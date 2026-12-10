package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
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
