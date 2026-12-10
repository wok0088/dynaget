package dynaget

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestMetaAndPartialFile(t *testing.T) {
	dir := t.TempDir()
	dest := filepath.Join(dir, "installer.dmg")

	// 生成 2 MiB 随机负载并在 8 个 goroutine 上按偏移并发直写
	const total = 2 << 20
	payload := make([]byte, total)
	if _, err := rand.Read(payload); err != nil {
		t.Fatal(err)
	}

	pf, err := OpenPartFile(dest)
	if err != nil {
		t.Fatalf("打开 .part 失败: %v", err)
	}

	const workers = 8
	sliceSize := total / workers
	segs := make([]Segment, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		start := int64(i * sliceSize)
		end := int64((i + 1) * sliceSize)
		if i == workers-1 {
			end = total
		}
		segs[i] = Segment{ID: i + 1, Start: start, Current: start, End: end, State: SegmentActive}
		wg.Add(1)
		go func(idx int, s, e int64) {
			defer wg.Done()
			// 分小块多次写入，模拟真实并发 IO
			for off := s; off < e; off += 16384 {
				n := off + 16384
				if n > e {
					n = e
				}
				if err := pf.WriteAt(payload[off:n], off); err != nil {
					t.Errorf("并发 WriteAt 失败: %v", err)
					return
				}
			}
		}(i, start, end)
	}
	wg.Wait()
	if err := pf.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := pf.Close(); err != nil {
		t.Fatal(err)
	}

	// 验证中间态保存到 .part.meta（保留半包供续传，模拟第 8 段尚未写完的场景）
	for i := range segs {
		if i == workers-1 {
			segs[i].Current = segs[i].End - 1024
		} else {
			segs[i].Current = segs[i].End
		}
	}
	meta := &MetaFile{
		URL:           "https://example.com/installer.dmg",
		ETag:          `"abc123"`,
		TotalSize:     total,
		AcceptsRanges: true,
		Segments:      segs,
	}
	if err := SaveMetaAtomic(dest, meta); err != nil {
		t.Fatalf("保存元数据失败: %v", err)
	}

	loaded, ok := LoadValidMeta(dest)
	if !ok {
		t.Fatalf("有效元数据与 .part 应当加载成功")
	}
	if loaded.Segments[workers-1].State != SegmentPending || loaded.Segments[0].State != SegmentDone {
		t.Fatalf("恢复状态异常: %+v", loaded.Segments)
	}

	// 破坏元数据 JSON 后应当判定无效，安全回退重下
	if err := os.WriteFile(MetaPath(dest), []byte("{broken json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, ok := LoadValidMeta(dest); ok {
		t.Fatalf("损坏元数据不应加载成功")
	}

	// 恢复合法元数据，但若 .part 大小小于断言进度也应拒绝
	if err := SaveMetaAtomic(dest, meta); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(PartPath(dest), total/2); err != nil {
		t.Fatal(err)
	}
	if _, ok := LoadValidMeta(dest); ok {
		t.Fatalf(".part 截断小于已登记偏移时不应加载成功")
	}

	// 重新完整写入并校验数据一字节不差
	pf2, err := OpenPartFile(dest)
	if err != nil {
		t.Fatal(err)
	}
	if err := pf2.WriteAt(payload, 0); err != nil {
		t.Fatal(err)
	}
	_ = pf2.Close()

	got, err := os.ReadFile(PartPath(dest))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("并发写盘内容与原始字节不一致")
	}
}

func TestFinalizeAndSHA256(t *testing.T) {
	dir := t.TempDir()
	dest := filepath.Join(dir, "app.bin")
	content := []byte("hello dynaget checksum test payload")
	sum := sha256.Sum256(content)
	expected := hex.EncodeToString(sum[:])

	pf, err := OpenPartFile(dest)
	if err != nil {
		t.Fatal(err)
	}
	if err := pf.WriteAt(content, 0); err != nil {
		t.Fatal(err)
	}
	_ = pf.Close()
	if err := SaveMetaAtomic(dest, &MetaFile{
		URL: "https://example.com/app.bin", ETag: `"etag1"`, TotalSize: int64(len(content)), AcceptsRanges: true,
		Segments: []Segment{{ID: 1, Start: 0, Current: int64(len(content)), End: int64(len(content)), State: SegmentDone}},
	}); err != nil {
		t.Fatal(err)
	}

	// 错误摘要应拒绝重命名，且不产出目标文件
	if _, err := FinalizeFile(dest, "0000000000000000000000000000000000000000000000000000000000000000"); !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("期望返回 ErrChecksumMismatch，实际: %v", err)
	}
	if _, err := os.Stat(dest); !os.IsNotExist(err) {
		t.Fatalf("校验失败时不应生成目标文件")
	}

	// 正确摘要应成功重命名成品并清理 .part.meta
	gotSum, err := FinalizeFile(dest, expected)
	if err != nil {
		t.Fatalf("正确摘要不应失败: %v", err)
	}
	if gotSum != expected {
		t.Fatalf("返回摘要不匹配: %s != %s", gotSum, expected)
	}
	gotBytes, err := os.ReadFile(dest)
	if err != nil || !bytes.Equal(gotBytes, content) {
		t.Fatalf("最终文件内容不匹配: %v", err)
	}
	if _, err := os.Stat(MetaPath(dest)); !os.IsNotExist(err) {
		t.Fatalf("完成后应已清理 .part.meta")
	}
}

func TestIsStrongETag(t *testing.T) {
	if !IsStrongETag(`"6c9e5ca472bce698c4e62932030062d9"`) {
		t.Fatal("带引号强 ETag 应通过")
	}
	if IsStrongETag(`W/"weak"`) || IsStrongETag(`w/"weak"`) || IsStrongETag("") || IsStrongETag(`""`) {
		t.Fatal("弱 ETag 或空 ETag 应被拒绝")
	}
}
