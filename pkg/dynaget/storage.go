package dynaget

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// PartPath 返回目标文件对应的单一临时分片文件（.part）路径。
func PartPath(dest string) string {
	return dest + ".part"
}

// MetaPath 返回断点元数据文件（.part.meta）路径。
func MetaPath(dest string) string {
	return dest + ".part.meta"
}

// MetaTempPath 返回写入元数据时使用的临时文件名。
func MetaTempPath(dest string) string {
	return dest + ".part.meta.tmp"
}

// IsStrongETag 判断 ETag 是否为不带 W/ 前缀的强实体标签。
func IsStrongETag(etag string) bool {
	etag = strings.TrimSpace(etag)
	if len(etag) < 3 {
		return false
	}
	if strings.HasPrefix(etag, "W/") || strings.HasPrefix(etag, "w/") {
		return false
	}
	return strings.HasPrefix(etag, `"`) && strings.HasSuffix(etag, `"`)
}

// CleanPartAndMeta 清理旧 .part、.part.meta 及临时元数据文件。
func CleanPartAndMeta(dest string) error {
	var firstErr error
	for _, p := range []string{PartPath(dest), MetaPath(dest), MetaTempPath(dest)} {
		if err := os.Remove(p); err != nil && !errors.Is(err, os.ErrNotExist) && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// SaveMetaAtomic 将断点元数据先写入 .tmp 再原子 Rename 覆盖 .part.meta。
func SaveMetaAtomic(dest string, meta *MetaFile) error {
	if meta == nil {
		return errors.New("元数据不能为空")
	}
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		return err
	}
	copyMeta := *meta
	copyMeta.UpdatedAtUnix = time.Now().Unix()
	copyMeta.Segments = append([]Segment(nil), meta.Segments...)

	data, err := json.MarshalIndent(&copyMeta, "", "  ")
	if err != nil {
		return err
	}
	tmp := MetaTempPath(dest)
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, MetaPath(dest))
}

// LoadValidMeta 读取并校验 .part 与 .part.meta 一致性。
// 若不存在有效断点或发现损坏/矛盾，则返回 nil, false（并自动清理损坏元数据）。
func LoadValidMeta(dest string) (*MetaFile, bool) {
	metaBytes, err := os.ReadFile(MetaPath(dest))
	if err != nil {
		return nil, false
	}
	var meta MetaFile
	if err := json.Unmarshal(metaBytes, &meta); err != nil {
		return nil, false
	}
	if meta.TotalSize <= 0 || !meta.AcceptsRanges || !IsStrongETag(meta.ETag) || len(meta.Segments) == 0 {
		return nil, false
	}
	if strings.TrimSpace(meta.SourceID) == "" && strings.TrimSpace(meta.URL) == "" {
		return nil, false
	}
	partInfo, err := os.Stat(PartPath(dest))
	if err != nil || !partInfo.Mode().IsRegular() {
		return nil, false
	}
	if partInfo.Size() > meta.TotalSize {
		return nil, false
	}
	var maxWritten int64
	var prevEnd int64
	for i := range meta.Segments {
		seg := &meta.Segments[i]
		if seg.Start < 0 || seg.Current < seg.Start || seg.End <= seg.Start || seg.Current > seg.End || seg.End > meta.TotalSize {
			return nil, false
		}
		// 分段之间按有序切分校验（允许相邻衔接，不允许重叠）。
		if seg.Start != prevEnd {
			return nil, false
		}
		prevEnd = seg.End
		if seg.Current > seg.Start && seg.Current > maxWritten {
			maxWritten = seg.Current
		}
		if seg.Current >= seg.End {
			seg.State = SegmentDone
		} else {
			seg.State = SegmentPending
		}
	}
	if prevEnd != meta.TotalSize || partInfo.Size() < maxWritten {
		return nil, false
	}
	return &meta, true
}

// PartFile 封装对单一 .part 临时文件的并发安全随机偏移写入。
type PartFile struct {
	mu   sync.Mutex
	file *os.File
}

// OpenPartFile 打开或创建目标 .part 临时文件。
func OpenPartFile(dest string) (*PartFile, error) {
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(PartPath(dest), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	return &PartFile{file: f}, nil
}

// WriteAt 将数据精确写入指定字节偏移，确保并发调用无数据竞争且完整落盘。
func (p *PartFile) WriteAt(data []byte, offset int64) error {
	if len(data) == 0 {
		return nil
	}
	written := 0
	for written < len(data) {
		n, err := p.file.WriteAt(data[written:], offset+int64(written))
		written += n
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}

// Sync 将已写入数据刷新到持久存储。
func (p *PartFile) Sync() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.file == nil {
		return nil
	}
	return p.file.Sync()
}

// Close 关闭临时文件句柄。
func (p *PartFile) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.file == nil {
		return nil
	}
	err := p.file.Close()
	p.file = nil
	return err
}

// ComputeFileSHA256 计算指定文件的十六进制小写 SHA-256 摘要。
func ComputeFileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	buf := make([]byte, 256*1024)
	if _, err := io.CopyBuffer(h, f, buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// FinalizeFile 在全部区间写入完成后校验 SHA-256 并原子重命名 .part 为目标文件。
func FinalizeFile(dest, expectedSHA256 string) (string, error) {
	part := PartPath(dest)
	actual, err := ComputeFileSHA256(part)
	if err != nil {
		return "", err
	}
	expected := strings.ToLower(strings.TrimSpace(expectedSHA256))
	if expected != "" && actual != expected {
		return actual, fmt.Errorf("%w：实际 %s，预期 %s", ErrChecksumMismatch, actual, expected)
	}
	if err := os.Rename(part, dest); err != nil {
		return actual, err
	}
	_ = os.Remove(MetaPath(dest))
	_ = os.Remove(MetaTempPath(dest))
	return actual, nil
}
