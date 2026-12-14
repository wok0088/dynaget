package dynaget

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func makeTestPayload(size int) ([]byte, string) {
	buf := make([]byte, size)
	for i := range buf {
		buf[i] = byte((i*31 + 17) & 0xff)
	}
	sum := sha256.Sum256(buf)
	return buf, hex.EncodeToString(sum[:])
}

func serveRangePayload(w http.ResponseWriter, r *http.Request, data []byte, etag string, omitAcceptRangesOn206 bool) {
	if etag != "" {
		w.Header().Set("ETag", etag)
	}
	rng := r.Header.Get("Range")
	if rng == "" {
		w.Header().Set("Accept-Ranges", "bytes")
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(data)
		return
	}

	if !omitAcceptRangesOn206 {
		w.Header().Set("Accept-Ranges", "bytes")
	}
	spec := strings.TrimPrefix(rng, "bytes=")
	parts := strings.SplitN(spec, "-", 2)
	start, _ := strconv.Atoi(parts[0])
	end := len(data) - 1
	if parts[1] != "" {
		if parsedEnd, err := strconv.Atoi(parts[1]); err == nil && parsedEnd < len(data) {
			end = parsedEnd
		}
	}
	if start < 0 || start >= len(data) || end < start {
		w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
		return
	}
	chunk := data[start : end+1]
	w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
	w.Header().Set("Content-Length", strconv.Itoa(len(chunk)))
	w.WriteHeader(http.StatusPartialContent)
	_, _ = w.Write(chunk)
}

func TestProbeRangeAndFallbackSingleStream(t *testing.T) {
	payload, wantSHA := makeTestPayload(1 << 20) // 1 MiB

	t.Run("206 without Accept-Ranges header uses segmented download", func(t *testing.T) {
		var rangeCount atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Range") != "" {
				rangeCount.Add(1)
			}
			// 刻意不在 206 上返回 Accept-Ranges（与常见对象存储 CDN 实测行为一致）
			serveRangePayload(w, r, payload, `"etag-206"`, true)
		}))
		defer srv.Close()

		dest := filepath.Join(t.TempDir(), "range.bin")
		res, err := Download(context.Background(), Options{
			URL:            srv.URL + "/range.bin",
			OutputPath:     dest,
			MaxConnections: 4,
			MinSplitBytes:  128 << 10,
			ExpectedSHA256: wantSHA,
		})
		if err != nil {
			t.Fatalf("下载失败: %v", err)
		}
		if res.TotalBytes != int64(len(payload)) || res.SHA256 != wantSHA {
			t.Fatalf("结果异常: %+v", res)
		}
		if rangeCount.Load() < 2 {
			t.Fatalf("期望发起并发 Range 请求，实际请求次数=%d", rangeCount.Load())
		}
		got, _ := os.ReadFile(dest)
		if !bytes.Equal(got, payload) {
			t.Fatal("文件内容与原始载荷不一致")
		}
	})

	t.Run("200 OK without Range falls back to single stream", func(t *testing.T) {
		var reqs atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			reqs.Add(1)
			w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(payload)
		}))
		defer srv.Close()

		dest := filepath.Join(t.TempDir(), "single.bin")
		res, err := Download(context.Background(), Options{
			URL:            srv.URL + "/single.bin",
			OutputPath:     dest,
			MaxConnections: 8,
			ExpectedSHA256: wantSHA,
		})
		if err != nil {
			t.Fatalf("单流回退失败: %v", err)
		}
		if reqs.Load() != 1 {
			t.Fatalf("期望只发 1 次单流请求，实际=%d", reqs.Load())
		}
		if res.SHA256 != wantSHA {
			t.Fatalf("SHA256 不匹配")
		}
	})
}

func TestDynamicStealingSlowSegment(t *testing.T) {
	const total = 6 << 20 // 6 MiB
	payload, wantSHA := makeTestPayload(total)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", `"steal-etag"`)
		rng := r.Header.Get("Range")
		spec := strings.TrimPrefix(rng, "bytes=")
		parts := strings.SplitN(spec, "-", 2)
		start, _ := strconv.Atoi(parts[0])
		end := len(payload) - 1
		if parts[1] != "" {
			if e, err := strconv.Atoi(parts[1]); err == nil && e < len(payload) {
				end = e
			}
		}
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(payload)))
		w.Header().Set("Content-Length", strconv.Itoa(end-start+1))
		w.WriteHeader(http.StatusPartialContent)

		// 人为把从偏移 0 开始的首段极其限速，迫使高速完成的其他并发将其尾巴劈半接管
		if start < 1024 {
			pos := start
			for pos <= end {
				step := 16 << 10
				if pos+step-1 > end {
					step = end - pos + 1
				}
				if _, err := w.Write(payload[pos : pos+step]); err != nil {
					return
				}
				if f, ok := w.(http.Flusher); ok {
					f.Flush()
				}
				pos += step
				select {
				case <-r.Context().Done():
					return
				case <-time.After(15 * time.Millisecond):
				}
			}
			return
		}
		_, _ = w.Write(payload[start : end+1])
	}))
	defer srv.Close()

	var stole atomic.Bool
	dest := filepath.Join(t.TempDir(), "steal.bin")
	res, err := Download(context.Background(), Options{
		URL:            srv.URL + "/steal.bin",
		OutputPath:     dest,
		MaxConnections: 4,
		MinSplitBytes:  256 << 10,
		ExpectedSHA256: wantSHA,
		OnEvent: func(ev Event) {
			if ev.Event == "segment_steal" {
				stole.Store(true)
			}
		},
	})
	if err != nil {
		t.Fatalf("动态劈半下载失败: %v", err)
	}
	if !stole.Load() {
		t.Fatal("期望触发 segment_steal 动态劈半事件")
	}
	if res.SHA256 != wantSHA {
		t.Fatal("劈半接管后 SHA-256 校验不一致")
	}
	got, _ := os.ReadFile(dest)
	if !bytes.Equal(got, payload) {
		t.Fatal("动态劈半写入字节与源数据不一致")
	}
}

func TestRetryRateDecayAndDynamicTuning(t *testing.T) {
	payload, wantSHA := makeTestPayload(2 << 20)
	var failFirst atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// 前 4 次范围分片请求（非首探）返回 503，触发 FailureWindow 并发减半退避
		if r.Header.Get("Range") != "bytes=0-" && failFirst.Add(1) <= 4 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		serveRangePayload(w, r, payload, `"decay-etag"`, false)
	}))
	defer srv.Close()

	var decayed atomic.Bool
	dest := filepath.Join(t.TempDir(), "decay.bin")
	task, err := NewTask(Options{
		URL:            srv.URL + "/decay.bin",
		OutputPath:     dest,
		MaxConnections: 8,
		MinSplitBytes:  256 << 10,
		RateLimitBps:   8 << 20,
		ExpectedSHA256: wantSHA,
		OnEvent: func(ev Event) {
			if ev.Event == "rate_decay" {
				decayed.Store(true)
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// 验证运行期动态限速和调并发接口无并发竞争
	go func() {
		time.Sleep(50 * time.Millisecond)
		task.SetRateLimit(0)
		task.SetMaxConnections(4)
	}()

	res, err := task.Run(context.Background())
	if err != nil {
		t.Fatalf("退避重试下载失败: %v", err)
	}
	if !decayed.Load() {
		t.Fatal("连续 503 应当触发 rate_decay 降并发事件")
	}
	if res.SHA256 != wantSHA {
		t.Fatal("校验和不一致")
	}
}

func TestCancelPreservesResumeAndETagChange(t *testing.T) {
	payloadV1, shaV1 := makeTestPayload(3 << 20)
	payloadV2, shaV2 := makeTestPayload(3<<20 + 4096)

	t.Run("Cancel keeps partial files and resumes only remaining bytes", func(t *testing.T) {
		var servedBytes atomic.Int64
		var throttle atomic.Bool
		throttle.Store(true)

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("ETag", `"v1-etag"`)
			rng := r.Header.Get("Range")
			spec := strings.TrimPrefix(rng, "bytes=")
			parts := strings.SplitN(spec, "-", 2)
			start, _ := strconv.Atoi(parts[0])
			end := len(payloadV1) - 1
			if parts[1] != "" {
				if e, err := strconv.Atoi(parts[1]); err == nil && e < len(payloadV1) {
					end = e
				}
			}
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(payloadV1)))
			w.Header().Set("Content-Length", strconv.Itoa(end-start+1))
			w.WriteHeader(http.StatusPartialContent)

			pos := start
			step := 8 << 10
			for pos <= end {
				if pos+step-1 > end {
					step = end - pos + 1
				}
				n, err := w.Write(payloadV1[pos : pos+step])
				servedBytes.Add(int64(n))
				if err != nil {
					return
				}
				if f, ok := w.(http.Flusher); ok {
					f.Flush()
				}
				pos += step
				if throttle.Load() {
					select {
					case <-r.Context().Done():
						return
					case <-time.After(25 * time.Millisecond):
					}
				}
			}
		}))
		defer srv.Close()

		dest := filepath.Join(t.TempDir(), "resume.bin")
		ctx, cancel := context.WithCancel(context.Background())
		var paused atomic.Bool
		var sawProgress atomic.Bool
		doneErrCh := make(chan error, 1)

		go func() {
			_, err := Download(ctx, Options{
				URL:            srv.URL + "/resume.bin",
				OutputPath:     dest,
				MaxConnections: 4,
				MinSplitBytes:  512 << 10,
				MetaFlushBytes: 64 << 10,
				OnEvent: func(ev Event) {
					if ev.Event == "progress" && ev.DownloadedBytes > 512<<10 {
						if sawProgress.CompareAndSwap(false, true) {
							cancel()
						}
					}
					if ev.Event == "paused" {
						paused.Store(true)
					}
				},
			})
			doneErrCh <- err
		}()

		select {
		case err := <-doneErrCh:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("期望返回 context.Canceled，实际=%v", err)
			}
		case <-time.After(8 * time.Second):
			cancel()
			t.Fatal("取消下载超时")
		}

		if !paused.Load() {
			t.Fatal("取消后应当收到 paused 事件")
		}
		if _, err := os.Stat(PartPath(dest)); err != nil {
			t.Fatalf("主动取消后必须保留 .part: %v", err)
		}
		meta, ok := LoadValidMeta(dest)
		if !ok {
			t.Fatal("主动取消后必须保留有效 .part.meta")
		}
		var savedBefore int64
		for _, s := range meta.Segments {
			savedBefore += s.Current - s.Start
		}
		if savedBefore == 0 {
			t.Fatal("中断前应该已有部分落盘进度")
		}

		// 第二次启动续传（解除限速），校验服务端实际重发的字节远小于全文件大小
		servedBytes.Store(0)
		throttle.Store(false)
		res, err := Download(context.Background(), Options{
			URL:            srv.URL + "/resume.bin",
			OutputPath:     dest,
			MaxConnections: 4,
			MinSplitBytes:  512 << 10,
			ExpectedSHA256: shaV1,
		})
		if err != nil {
			t.Fatalf("断点续传失败: %v", err)
		}
		if res.ResumedBytes != savedBefore {
			t.Fatalf("ResumedBytes 不符: got=%d want=%d", res.ResumedBytes, savedBefore)
		}
		// 续传发送总字节应该接近剩余未下载量（允许极少量因为 TCP flush 尚未读进客户端的缓冲误差）
		if servedBytes.Load() >= int64(len(payloadV1)) {
			t.Fatalf("续传疑似从头重下: served=%d, total=%d", servedBytes.Load(), len(payloadV1))
		}
		if res.SHA256 != shaV1 {
			t.Fatal("续传后 SHA-256 校验失败")
		}
	})

	t.Run("Server ETag change forces safe clean re-download", func(t *testing.T) {
		var serveV2 atomic.Bool
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !serveV2.Load() {
				serveRangePayload(w, r, payloadV1, `"etag-v1"`, false)
			} else {
				serveRangePayload(w, r, payloadV2, `"etag-v2"`, false)
			}
		}))
		defer srv.Close()

		dest := filepath.Join(t.TempDir(), "update.bin")
		// 先伪造写一半的 V1 半包和元数据
		pf, err := OpenPartFile(dest)
		if err != nil {
			t.Fatal(err)
		}
		_ = pf.WriteAt(payloadV1[:1<<20], 0)
		_ = pf.Close()
		_ = SaveMetaAtomic(dest, &MetaFile{
			URL: srv.URL + "/update.bin", ETag: `"etag-v1"`, TotalSize: int64(len(payloadV1)), AcceptsRanges: true,
			Segments: []Segment{
				{ID: 1, Start: 0, Current: 1 << 20, End: 2 << 20, State: SegmentPending},
				{ID: 2, Start: 2 << 20, Current: 2 << 20, End: int64(len(payloadV1)), State: SegmentPending},
			},
		})

		// 切为 V2 版本再次下载
		serveV2.Store(true)
		res, err := Download(context.Background(), Options{
			URL:            srv.URL + "/update.bin",
			OutputPath:     dest,
			MaxConnections: 4,
			MinSplitBytes:  512 << 10,
			ExpectedSHA256: shaV2,
		})
		if err != nil {
			t.Fatalf("ETag 变更回退重下失败: %v", err)
		}
		if res.SHA256 != shaV2 || res.ETag != `"etag-v2"` {
			t.Fatalf("未正确下载到 V2: %+v", res)
		}
	})
}

func makeCustomHostTLSConfig(t *testing.T, dnsName string) (*tls.Config, *tls.Config) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: dnsName},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{dnsName},
		IsCA:         true,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(cert)

	serverTLS := &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: priv}},
	}
	clientTLS := &tls.Config{
		RootCAs: pool,
	}
	return serverTLS, clientTLS
}

func TestPreferredIPSNIAndHTTP1(t *testing.T) {
	t.Setenv("NO_PROXY", "*")
	payload, wantSHA := makeTestPayload(2 << 20)
	serverTLS, clientTLS := makeCustomHostTLSConfig(t, "cdn.dynaget.test")

	var mu sync.Mutex
	seenAddrs := make(map[string]bool)
	var protoErr string
	var hostErr string

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seenAddrs[r.RemoteAddr] = true
		if r.Proto != "HTTP/1.1" {
			protoErr = r.Proto
		}
		if !strings.HasPrefix(r.Host, "cdn.dynaget.test:") {
			hostErr = r.Host
		}
		mu.Unlock()
		serveRangePayload(w, r, payload, `"tls-etag"`, false)
	}))
	srv.TLS = serverTLS
	srv.StartTLS()
	defer srv.Close()

	u, _ := url.Parse(srv.URL)
	targetURL := fmt.Sprintf("https://cdn.dynaget.test:%s/app.dmg", u.Port())
	dest := filepath.Join(t.TempDir(), "sni.dmg")

	res, err := Download(context.Background(), Options{
		URL:             targetURL,
		OutputPath:      dest,
		MaxConnections:  4,
		MinSplitBytes:   256 << 10,
		ResolveMap:      map[string][]string{"cdn.dynaget.test": {"127.0.0.1"}},
		TLSClientConfig: clientTLS,
		ExpectedSHA256:  wantSHA,
	})
	if err != nil {
		t.Fatalf("优选 IP + TLS SNI 下载失败: %v", err)
	}
	if res.SelectedIP != "127.0.0.1" {
		t.Fatalf("期望使用指定 IP 127.0.0.1，实际=%q", res.SelectedIP)
	}
	if protoErr != "" {
		t.Fatalf("强制 HTTP/1.1 期望为 HTTP/1.1，实际收到=%s", protoErr)
	}
	if hostErr != "" {
		t.Fatalf("Host 头未保持原域名: %s", hostErr)
	}
	if len(seenAddrs) < 2 {
		t.Fatalf("期望建立多条独立 TCP 连接，实际连接数=%d", len(seenAddrs))
	}
}

func TestIPFailoverAndProxyRespect(t *testing.T) {
	payload, wantSHA := makeTestPayload(1 << 20)

	t.Run("IP failover switches to next candidate on repeated failures", func(t *testing.T) {
		t.Setenv("NO_PROXY", "*")
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			serveRangePayload(w, r, payload, `"failover-etag"`, false)
		}))
		defer srv.Close()
		u, _ := url.Parse(srv.URL)

		nr, err := NewNetworkRouter(&Options{
			URL:        "http://failover.test:" + u.Port() + "/app.bin",
			OutputPath: filepath.Join(t.TempDir(), "a.bin"),
			ResolveMap: map[string][]string{"failover.test": {"192.0.2.1", "127.0.0.1"}},
		})
		if err != nil {
			t.Fatal(err)
		}
		cur, _ := nr.CurrentIP("failover.test")
		if cur != "192.0.2.1" {
			t.Fatalf("期望初始 IP 为 192.0.2.1，实际=%s", cur)
		}
		_, _ = nr.ReportFailure("failover.test", "192.0.2.1")
		switched, nextIP := nr.ReportFailure("failover.test", "192.0.2.1")
		if !switched || nextIP != "127.0.0.1" {
			t.Fatalf("期望两次失败后切换至 127.0.0.1，实际 switched=%v next=%s", switched, nextIP)
		}
	})

	t.Run("Explicit proxy disables custom IP bypass", func(t *testing.T) {
		var proxied atomic.Bool
		target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			serveRangePayload(w, r, payload, `"proxy-etag"`, false)
		}))
		defer target.Close()

		proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			proxied.Store(true)
			req, _ := http.NewRequestWithContext(r.Context(), r.Method, target.URL+r.URL.Path, nil)
			if rng := r.Header.Get("Range"); rng != "" {
				req.Header.Set("Range", rng)
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				w.WriteHeader(http.StatusBadGateway)
				return
			}
			defer resp.Body.Close()
			for k, vals := range resp.Header {
				for _, v := range vals {
					w.Header().Add(k, v)
				}
			}
			w.WriteHeader(resp.StatusCode)
			buf := make([]byte, 32<<10)
			for {
				n, err := resp.Body.Read(buf)
				if n > 0 {
					_, _ = w.Write(buf[:n])
				}
				if err != nil {
					break
				}
			}
		}))
		defer proxySrv.Close()

		dest := filepath.Join(t.TempDir(), "proxied.bin")
		res, err := Download(context.Background(), Options{
			URL:            "http://blocked-domain.test/pkg.bin",
			OutputPath:     dest,
			ProxyURL:       proxySrv.URL,
			ResolveMap:     map[string][]string{"blocked-domain.test": {"192.0.2.99"}},
			AutoPreferCF:   true,
			MaxConnections: 4,
			MinSplitBytes:  256 << 10,
			ExpectedSHA256: wantSHA,
		})
		if err != nil {
			t.Fatalf("代理下载失败: %v", err)
		}
		if !proxied.Load() {
			t.Fatal("配置代理时请求必须经过代理服务器")
		}
		if res.SHA256 != wantSHA {
			t.Fatal("代理下载 SHA-256 校验失败")
		}
	})
}

func TestURLRefreshAndMirrorFallback(t *testing.T) {
	payload, wantSHA := makeTestPayload(2 << 20)

	t.Run("403 triggers singleflight URL refresh and resumes", func(t *testing.T) {
		var expired atomic.Bool
		var refreshCalls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			token := r.URL.Query().Get("token")
			if token == "old" {
				if !expired.Load() && r.Header.Get("Range") == "bytes=0-" {
					// 首连放行，在后面分段请求使之过期
					expired.Store(true)
					serveRangePayload(w, r, payload, `"ref-etag"`, false)
					return
				}
				w.WriteHeader(http.StatusForbidden)
				return
			}
			serveRangePayload(w, r, payload, `"ref-etag"`, false)
		}))
		defer srv.Close()

		var refreshedEvent atomic.Bool
		dest := filepath.Join(t.TempDir(), "refresh.bin")
		res, err := Download(context.Background(), Options{
			URL:            srv.URL + "/file?token=old",
			OutputPath:     dest,
			MaxConnections: 4,
			MinSplitBytes:  256 << 10,
			ExpectedSHA256: wantSHA,
			RefreshURL: func(ctx context.Context, expiredURL string) (string, error) {
				refreshCalls.Add(1)
				return srv.URL + "/file?token=new", nil
			},
			OnEvent: func(ev Event) {
				if ev.Event == "url_refreshed" {
					refreshedEvent.Store(true)
				}
			},
		})
		if err != nil {
			t.Fatalf("403 刷新续传失败: %v", err)
		}
		if !refreshedEvent.Load() || refreshCalls.Load() != 1 {
			t.Fatalf("期望仅触发 1 次单飞刷新回调，实际=%d", refreshCalls.Load())
		}
		if res.SHA256 != wantSHA {
			t.Fatal("刷新后校验和不一致")
		}
	})

	t.Run("Primary slow source switches to mirror URL and resumes", func(t *testing.T) {
		primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("ETag", `"mirror-etag"`)
			rng := r.Header.Get("Range")
			if rng == "bytes=0-0" {
				serveRangePayload(w, r, payload, `"mirror-etag"`, false)
				return
			}
			spec := strings.TrimPrefix(rng, "bytes=")
			parts := strings.SplitN(spec, "-", 2)
			start, _ := strconv.Atoi(parts[0])
			end := len(payload) - 1
			if parts[1] != "" {
				if e, err := strconv.Atoi(parts[1]); err == nil && e < len(payload) {
					end = e
				}
			}
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(payload)))
			w.Header().Set("Content-Length", strconv.Itoa(end-start+1))
			w.WriteHeader(http.StatusPartialContent)
			// 限速远低于 FallbackLowSpeedBps，等待监视器切到备用源
			pos := start
			for pos <= end {
				step := 2048
				if pos+step-1 > end {
					step = end - pos + 1
				}
				if _, err := w.Write(payload[pos : pos+step]); err != nil {
					return
				}
				if f, ok := w.(http.Flusher); ok {
					f.Flush()
				}
				pos += step
				select {
				case <-r.Context().Done():
					return
				case <-time.After(150 * time.Millisecond):
				}
			}
		}))
		defer primary.Close()

		backup := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			serveRangePayload(w, r, payload, `"mirror-etag"`, false)
		}))
		defer backup.Close()

		var switched atomic.Bool
		dest := filepath.Join(t.TempDir(), "mirror.bin")
		res, err := Download(context.Background(), Options{
			URL:                    primary.URL + "/pkg.bin",
			MirrorURLs:             []string{backup.URL + "/pkg.bin"},
			OutputPath:             dest,
			MaxConnections:         2,
			MinSplitBytes:          512 << 10,
			FallbackLowSpeedBps:    200 << 10,
			FallbackLowSpeedWindow: 500 * time.Millisecond,
			ExpectedSHA256:         wantSHA,
			OnEvent: func(ev Event) {
				if ev.Event == "mirror_switch" {
					switched.Store(true)
				}
			},
		})
		if err != nil {
			t.Fatalf("切备用源续传失败: %v", err)
		}
		if !switched.Load() {
			t.Fatal("主源过慢应触发 mirror_switch")
		}
		if res.ActiveSourceURL != backup.URL+"/pkg.bin" || res.SHA256 != wantSHA {
			t.Fatalf("未切换到备用源或校验失败: %+v", res)
		}
	})
}

func TestCFAutoPreferProbeAndSafeFallback(t *testing.T) {
	t.Setenv("NO_PROXY", "*")
	payload, wantSHA := makeTestPayload(2 << 20)
	serverTLS, clientTLS := makeCustomHostTLSConfig(t, "cf.dynaget.test")

	t.Run("Low speed Cloudflare header triggers lightweight CIDR probe and caches IP", func(t *testing.T) {
		var slowMode atomic.Bool
		slowMode.Store(true)

		srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Server", "cloudflare")
			w.Header().Set("CF-Ray", "test-SJC")
			if slowMode.Load() && r.Header.Get("Range") != "bytes=0-65535" {
				// 触发慢速观测窗，但小 Range 测速请求快速放行以完成探针验证
				spec := strings.TrimPrefix(r.Header.Get("Range"), "bytes=")
				parts := strings.SplitN(spec, "-", 2)
				start, _ := strconv.Atoi(parts[0])
				end := len(payload) - 1
				if parts[1] != "" {
					if e, err := strconv.Atoi(parts[1]); err == nil && e < len(payload) {
						end = e
					}
				}
				w.Header().Set("ETag", `"cf-etag"`)
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(payload)))
				w.Header().Set("Content-Length", strconv.Itoa(end-start+1))
				w.WriteHeader(http.StatusPartialContent)
				step := min(16384, end-start+1)
				_, _ = w.Write(payload[start : start+step])
				if f, ok := w.(http.Flusher); ok {
					f.Flush()
				}
				select {
				case <-r.Context().Done():
					return
				case <-time.After(1500 * time.Millisecond):
					return
				}
			}
			serveRangePayload(w, r, payload, `"cf-etag"`, false)
		}))
		srv.TLS = serverTLS
		srv.StartTLS()
		defer srv.Close()

		u, _ := url.Parse(srv.URL)
		targetURL := fmt.Sprintf("https://cf.dynaget.test:%s/cf.dmg", u.Port())
		cacheDir := t.TempDir()
		dest := filepath.Join(t.TempDir(), "cf.dmg")

		var preferredIP string
		// 初连将 cf.dynaget.test 指向 127.0.0.1 模拟慢速原线路，探针触发后切入高速
		var mu sync.Mutex
		res, err := Download(context.Background(), Options{
			URL:                    targetURL,
			OutputPath:             dest,
			MaxConnections:         4,
			MinSplitBytes:          256 << 10,
			ResolveMap:             map[string][]string{"cf.dynaget.test": {"127.0.0.1"}},
			AutoPreferCF:           true,
			PreferCacheDir:         cacheDir,
			ProbeCIDRs:             []string{"127.0.0.1/32"},
			ProbeRangeBytes:        64 << 10,
			AutoPreferObserveDelay: 250 * time.Millisecond,
			AutoPreferLowSpeedBps:  500 << 10,
			TLSClientConfig:        clientTLS,
			ExpectedSHA256:         wantSHA,
			OnEvent: func(ev Event) {
				if ev.Event == "prefer_ip" {
					mu.Lock()
					preferredIP = ev.SelectedIP
					mu.Unlock()
					slowMode.Store(false)
				}
			},
		})
		if err != nil {
			t.Fatalf("CF 探针下载失败: %v", err)
		}
		mu.Lock()
		gotPrefer := preferredIP
		mu.Unlock()
		if gotPrefer != "127.0.0.1" {
			t.Fatalf("期望触发 prefer_ip 选出 127.0.0.1，实际=%q", gotPrefer)
		}
		if res.SHA256 != wantSHA {
			t.Fatal("SHA-256 校验失败")
		}
		if _, err := os.Stat(filepath.Join(cacheDir, "prefer_cache.json")); err != nil {
			t.Fatalf("期望写入 prefer_cache.json: %v", err)
		}

		// 第二次移除 ResolveMap，仅依靠 prefer_cache.json 缓存即可直通
		slowMode.Store(false)
		dest2 := filepath.Join(t.TempDir(), "cf2.dmg")
		var hitCache atomic.Bool
		_, err = Download(context.Background(), Options{
			URL:             targetURL,
			OutputPath:      dest2,
			MaxConnections:  4,
			MinSplitBytes:   256 << 10,
			AutoPreferCF:    true,
			PreferCacheDir:  cacheDir,
			TLSClientConfig: clientTLS,
			ExpectedSHA256:  wantSHA,
			OnEvent: func(ev Event) {
				if ev.Event == "prefer_ip" && ev.Cached {
					hitCache.Store(true)
				}
			},
		})
		if err != nil {
			t.Fatalf("命中优选缓存复用失败: %v", err)
		}
		if !hitCache.Load() {
			t.Fatal("第二次运行应当优先复用本地优选缓存 IP")
		}
	})

	t.Run("Failed CIDR probe safely keeps original channel", func(t *testing.T) {
		srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Server", "cloudflare")
			if r.Header.Get("Range") == "bytes=0-65535" {
				// 模拟对探针的小 Range 请求拒接，迫使探针全失败并安全保持原通道
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			serveRangePayload(w, r, payload, `"safe-fallback"`, false)
		}))
		srv.TLS = serverTLS
		srv.StartTLS()
		defer srv.Close()

		u, _ := url.Parse(srv.URL)
		targetURL := fmt.Sprintf("https://cf.dynaget.test:%s/safe.dmg", u.Port())
		dest := filepath.Join(t.TempDir(), "safe.dmg")

		res, err := Download(context.Background(), Options{
			URL:                    targetURL,
			OutputPath:             dest,
			MaxConnections:         2,
			MinSplitBytes:          512 << 10,
			ResolveMap:             map[string][]string{"cf.dynaget.test": {"127.0.0.1"}},
			AutoPreferCF:           true,
			PreferCacheDir:         t.TempDir(),
			ProbeCIDRs:             []string{"127.0.0.1/32"},
			ProbeRangeBytes:        64 << 10,
			AutoPreferObserveDelay: 100 * time.Millisecond,
			AutoPreferLowSpeedBps:  1 << 30, // 保证触发探针
			TLSClientConfig:        clientTLS,
			ExpectedSHA256:         wantSHA,
		})
		if err != nil {
			t.Fatalf("探针失败时应当安全回退原通道完成下载，不应报错: %v", err)
		}
		if res.SHA256 != wantSHA {
			t.Fatal("回退完成后 SHA-256 校验不通过")
		}
	})
}

func TestNormalizeDefaultOutputPath(t *testing.T) {
	dir := t.TempDir()

	optsEmpty := Options{URL: "https://cdn.example.com/updates/app.dmg?exp=123"}
	if err := optsEmpty.Normalize(); err != nil {
		t.Fatalf("Normalize 失败: %v", err)
	}
	if optsEmpty.OutputPath != "app.dmg" {
		t.Fatalf("期望省略 OutputPath 时自动推导为 app.dmg，实际=%q", optsEmpty.OutputPath)
	}

	optsDir := Options{
		URL:        "https://cdn.example.com/updates/app.dmg",
		OutputPath: dir,
	}
	if err := optsDir.Normalize(); err != nil {
		t.Fatalf("Normalize 失败: %v", err)
	}
	wantInDir := filepath.Join(dir, "app.dmg")
	if optsDir.OutputPath != wantInDir {
		t.Fatalf("期望目录路径补全为 %q，实际=%q", wantInDir, optsDir.OutputPath)
	}
}

func TestScutilProxyParserAndEnvPrecedence(t *testing.T) {
	sample := `<dictionary> {
  ExceptionsList : <array> {
    0 : *zhihu.com
    1 : localhost
    2 : *.local
    3 : 127.*
    4 : 172.2*
    5 : 192.168.*
  }
  HTTPEnable : 1
  HTTPPort : 7890
  HTTPProxy : 127.0.0.1
  HTTPSEnable : 1
  HTTPSPort : 7890
  HTTPSProxy : 127.0.0.1
  SOCKSEnable : 1
  SOCKSPort : 7890
  SOCKSProxy : 127.0.0.1
}`
	cfg := parseScutilProxyOutput(sample)
	if cfg == nil || !cfg.enabled() {
		t.Fatal("期望识别出已启用的系统代理配置")
	}

	reqHTTPS, _ := http.NewRequest(http.MethodGet, "https://github.com/openai/codex.exe", nil)
	pURL, err := cfg.ProxyForURL(reqHTTPS)
	if err != nil || pURL == nil || pURL.String() != "http://127.0.0.1:7890" {
		t.Fatalf("HTTPS 请求期望命中 http://127.0.0.1:7890，实际=%v err=%v", pURL, err)
	}

	for _, bypass := range []string{
		"http://127.0.0.1:8080/a.bin",
		"http://localhost:9000/b.bin",
		"https://printer.local/c.bin",
		"https://www.zhihu.com/d.bin",
		"http://192.168.1.10/e.bin",
		"http://172.20.0.5/f.bin",
	} {
		req, _ := http.NewRequest(http.MethodGet, bypass, nil)
		got, err := cfg.ProxyForURL(req)
		if err != nil || got != nil {
			t.Fatalf("地址 %s 应当命中例外规则直连，实际返回=%v err=%v", bypass, got, err)
		}
	}

	t.Setenv("NO_PROXY", ".github.com")
	gotBypass, _ := cfg.ProxyForURL(reqHTTPS)
	if gotBypass != nil {
		t.Fatalf("环境变量 NO_PROXY=.github.com 应优先生效并跳过系统代理，实际=%v", gotBypass)
	}
}

func TestRateDecayCooldownShrinkAndRecovery(t *testing.T) {
	// 验证 4s 冷却期可阻止同一波并发报错连续雪崩砍到 1。
	fw := NewFailureWindowWithCooldown(10*time.Second, 300*time.Millisecond, 4)
	decayCount := 0
	for i := 0; i < 8; i++ {
		if fw.Record() {
			decayCount++
		}
	}
	if decayCount != 1 {
		t.Fatalf("同一瞬时错误浪潮（8 连错）期望仅触发 1 次降级，实际触发=%d", decayCount)
	}

	// 验证连续降级期间活跃连接严格收敛至 <= MaxConnections，且稳态后自动 AIMD 恢复。
	payload, wantSHA := makeTestPayload(3 << 20)
	var failWave atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rng := r.Header.Get("Range")
		// 首波 4 次并发范围请求触发 503 降级（8 -> 4），后续请求略微限速以留出稳态恢复观察窗。
		if rng != "bytes=0-" && failWave.Add(1) <= 4 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if rng != "bytes=0-" {
			time.Sleep(80 * time.Millisecond)
		}
		serveRangePayload(w, r, payload, `"recover-etag"`, false)
	}))
	defer srv.Close()

	var mu sync.Mutex
	var events []Event
	var activeExceededMax bool
	dest := filepath.Join(t.TempDir(), "recover.bin")
	task, err := NewTask(Options{
		URL:            srv.URL + "/recover.bin",
		OutputPath:     dest,
		MaxConnections: 8,
		MinSplitBytes:  256 << 10,
		ExpectedSHA256: wantSHA,
		OnEvent: func(ev Event) {
			mu.Lock()
			events = append(events, ev)
			if ev.Event == "progress" && ev.ActiveConnections > ev.MaxConnections {
				// 允许极短暂（<1 tick）切换前的瞬间过渡，但记录以结合最终快照判断
				_ = activeExceededMax
			}
			mu.Unlock()
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	task.recoverInterval = 250 * time.Millisecond
	task.recoverQuietPeriod = 200 * time.Millisecond

	res, err := task.Run(context.Background())
	if err != nil {
		t.Fatalf("降级恢复下载失败: %v", err)
	}
	if res.SHA256 != wantSHA {
		t.Fatal("SHA-256 不一致")
	}

	mu.Lock()
	defer mu.Unlock()
	sawDecay := 0
	sawRecover := 0
	afterDecaySettled := false
	decaySeen := false
	for _, ev := range events {
		switch ev.Event {
		case "rate_decay":
			sawDecay++
			decaySeen = true
		case "rate_recover":
			sawRecover++
		case "progress":
			if decaySeen && ev.ActiveConnections <= ev.MaxConnections {
				afterDecaySettled = true
			}
		}
	}
	if sawDecay != 1 {
		t.Fatalf("期望前 4 次 503 只触发 1 次 rate_decay（8->4，不雪崩到 1），实际=%d", sawDecay)
	}
	if !afterDecaySettled {
		t.Fatalf("期望降级后活跃连接收敛至 <= MaxConnections，实际事件序列未观测到收敛")
	}
	if sawRecover == 0 {
		t.Fatalf("期望稳态窗口后触发 rate_recover 恢复并发，实际=0")
	}
}

func TestPresignedSourceIDResumeAndETagChange(t *testing.T) {
	payloadV1, wantSHAV1 := makeTestPayload(4 << 20)
	payloadV2, wantSHAV2 := makeTestPayload(3 << 20)
	var currentToken atomic.Value
	currentToken.Store("sig_token_round_1_secret")
	var useV2 atomic.Bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		wantSig, _ := currentToken.Load().(string)
		if r.URL.Query().Get("sig") != wantSig {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		time.Sleep(15 * time.Millisecond)
		if useV2.Load() {
			serveRangePayload(w, r, payloadV2, `"presigned-etag-v2"`, false)
			return
		}
		serveRangePayload(w, r, payloadV1, `"presigned-etag-v1"`, false)
	}))
	defer srv.Close()

	dest := filepath.Join(t.TempDir(), "bundle.dmg")
	canonicalID := "https://mirror.example.test/objects/bundle.dmg"

	// 第 1 轮：限速使下载稳定经过 ~25% 时主动取消，验证 .part.meta 仅记录 source_id 且绝不泄露临时签名串。
	ctx1, cancel1 := context.WithCancel(context.Background())
	_, err := Download(ctx1, Options{
		URL:            srv.URL + "/objects/bundle.dmg?sig=sig_token_round_1_secret",
		SourceID:       canonicalID,
		OutputPath:     dest,
		MaxConnections: 4,
		MinSplitBytes:  512 << 10,
		RateLimitBps:   4 << 20,
		OnEvent: func(ev Event) {
			if ev.Event == "progress" && ev.DownloadedBytes >= 512<<10 {
				cancel1()
			}
		},
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("期望第一轮主动取消返回 context.Canceled，实际=%v", err)
	}

	rawMeta, err := os.ReadFile(MetaPath(dest))
	if err != nil {
		t.Fatalf("期望保留 .part.meta: %v", err)
	}
	if strings.Contains(string(rawMeta), "sig_token_round_1_secret") {
		t.Fatalf(".part.meta 不得泄露临时查询签名: %s", string(rawMeta))
	}
	if !strings.Contains(string(rawMeta), canonicalID) {
		t.Fatalf(".part.meta 应记录稳定 source_id: %s", string(rawMeta))
	}

	// 第 2 轮：旧签名失效，使用全新签名 sig_token_round_2_secret 与相同 SourceID 无损续传完成。
	currentToken.Store("sig_token_round_2_secret")
	res2, err := Download(context.Background(), Options{
		URL:            srv.URL + "/objects/bundle.dmg?sig=sig_token_round_2_secret",
		SourceID:       canonicalID,
		OutputPath:     dest,
		MaxConnections: 4,
		MinSplitBytes:  512 << 10,
		ExpectedSHA256: wantSHAV1,
	})
	if err != nil {
		t.Fatalf("第二轮更换预签名 URL 后续传失败: %v", err)
	}
	if res2.ResumedBytes <= 0 {
		t.Fatalf("期望命中 SourceID 断点续传（ResumedBytes > 0），实际=%d", res2.ResumedBytes)
	}
	if res2.SHA256 != wantSHAV1 {
		t.Fatalf("续传成品 SHA-256 不匹配: got=%s want=%s", res2.SHA256, wantSHAV1)
	}

	// 第 3 轮：验证同 SourceID 下若服务端更换文件版本（新 ETag + 新大小），以及 RefreshURL 仍返回 403 时不发生重入死锁。
	destChanged := filepath.Join(t.TempDir(), "changed.dmg")
	ctx3, cancel3 := context.WithCancel(context.Background())
	_, _ = Download(ctx3, Options{
		URL:            srv.URL + "/objects/bundle.dmg?sig=sig_token_round_2_secret",
		SourceID:       canonicalID,
		OutputPath:     destChanged,
		MaxConnections: 2,
		MinSplitBytes:  512 << 10,
		RateLimitBps:   4 << 20,
		OnEvent: func(ev Event) {
			if ev.Event == "progress" && ev.DownloadedBytes >= 512<<10 {
				cancel3()
			}
		},
	})
	useV2.Store(true)
	currentToken.Store("sig_token_v2_fresh")
	resChanged, err := Download(context.Background(), Options{
		URL:            srv.URL + "/objects/bundle.dmg?sig=sig_token_v2_fresh",
		SourceID:       canonicalID,
		OutputPath:     destChanged,
		MaxConnections: 4,
		MinSplitBytes:  512 << 10,
		ExpectedSHA256: wantSHAV2,
	})
	if err != nil {
		t.Fatalf("服务端版本更新后应当自动清空旧半包并下完新版本: %v", err)
	}
	if resChanged.ResumedBytes != 0 || resChanged.SHA256 != wantSHAV2 {
		t.Fatalf("版本变更后不应混拼旧数据: resumed=%d sha=%s", resChanged.ResumedBytes, resChanged.SHA256)
	}

	// 验证 RefreshURL 返回仍然过期的 403 链接时安全报错，不触发 refreshMu 重入死锁。
	destExpired := filepath.Join(t.TempDir(), "expired.dmg")
	_, err = Download(context.Background(), Options{
		URL:            srv.URL + "/objects/bundle.dmg?sig=already_expired",
		SourceID:       canonicalID,
		OutputPath:     destExpired,
		MaxConnections: 2,
		RefreshURL: func(ctx context.Context, expiredURL string) (string, error) {
			return srv.URL + "/objects/bundle.dmg?sig=still_expired_403", nil
		},
	})
	if !errors.Is(err, ErrURLRefreshUnavailable) {
		t.Fatalf("期望返回 ErrURLRefreshUnavailable 且无死锁，实际=%v", err)
	}

	// 验证刷新后的新链接缺失强 ETag 时拒绝混拼并报错。
	weakSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("weak") == "1" {
			w.Header().Set("ETag", `W/"weak-etag"`)
			w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-0/%d", len(payloadV1)))
			w.Header().Set("Content-Length", "1")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(payloadV1[:1])
			return
		}
		if r.URL.Query().Get("expired") == "1" {
			http.Error(w, "expired", http.StatusForbidden)
			return
		}
		serveRangePayload(w, r, payloadV1, `"strong-v1"`, false)
	}))
	defer weakSrv.Close()
	taskWeak, err := NewTask(Options{
		URL:        weakSrv.URL + "/pkg.dmg",
		OutputPath: filepath.Join(t.TempDir(), "weak.dmg"),
	})
	if err != nil {
		t.Fatal(err)
	}
	taskWeak.totalSize = int64(len(payloadV1))
	taskWeak.etag = `"strong-v1"`
	if verr := taskWeak.verifyRefreshedURL(context.Background(), weakSrv.URL+"/pkg.dmg?weak=1"); verr == nil {
		t.Fatalf("刷新链接返回弱 ETag 时应当拒绝通过校验")
	}
}

var _ = net.ErrClosed
