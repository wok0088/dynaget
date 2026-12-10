package main

import (
	"bytes"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/wok0088/dynaget/pkg/dynaget"
)

type printerConfig struct {
	jsonMode  bool
	plainMode bool
	noColor   bool
	targetURL string
	outPath   string
	maxConns  int
}

// palette 封装 CLI 终端配色，兼容 TrueColor、256 色与无色回退。
type palette struct {
	enabled   bool
	trueColor bool
}

func detectPalette(isTTY, noColor bool) palette {
	if !isTTY || noColor || os.Getenv("NO_COLOR") != "" || strings.EqualFold(os.Getenv("TERM"), "dumb") {
		return palette{}
	}
	ct := strings.ToLower(os.Getenv("COLORTERM"))
	tc := strings.Contains(ct, "truecolor") || strings.Contains(ct, "24bit")
	return palette{enabled: true, trueColor: tc}
}

func (p palette) reset() string {
	if !p.enabled {
		return ""
	}
	return "\033[0m"
}

func (p palette) fg(rgb [3]int, code256 int, bold bool) string {
	if !p.enabled {
		return ""
	}
	b := ""
	if bold {
		b = "1;"
	}
	if p.trueColor {
		return fmt.Sprintf("\033[%s38;2;%d;%d;%dm", b, rgb[0], rgb[1], rgb[2])
	}
	return fmt.Sprintf("\033[%s38;5;%dm", b, code256)
}

func (p palette) badge(fgRGB [3]int, bgRGB [3]int, fg256, bg256 int, text string) string {
	if !p.enabled {
		return text
	}
	if p.trueColor {
		return fmt.Sprintf("\033[1;38;2;%d;%d;%d;48;2;%d;%d;%dm %s \033[0m",
			fgRGB[0], fgRGB[1], fgRGB[2], bgRGB[0], bgRGB[1], bgRGB[2], text)
	}
	return fmt.Sprintf("\033[1;38;5;%d;48;5;%dm %s \033[0m", fg256, bg256, text)
}

func (p palette) style(rgb [3]int, code256 int, bold bool, text string) string {
	if !p.enabled {
		return text
	}
	return p.fg(rgb, code256, bold) + text + p.reset()
}

// bold 使用终端默认前景色加粗，自动适配深色与浅色背景主题。
func (p palette) bold(text string) string {
	if !p.enabled {
		return text
	}
	return "\033[1m" + text + p.reset()
}

// 预定义色调（兼顾白底浅色与深色终端高对比度可读性）。
var (
	colProbeFG   = [3]int{37, 99, 235}   // #2563eb
	colPreferFG  = [3]int{147, 51, 234}  // #9333ea
	colStealFG   = [3]int{217, 119, 6}   // #d97706
	colWarnFG    = [3]int{220, 38, 38}   // #dc2626
	colDoneFG    = [3]int{22, 163, 74}   // #16a34a
	colActiveFG  = [3]int{37, 99, 235}   // #2563eb
	colSlowSegFG = [3]int{217, 119, 6}   // #d97706
	colStealSeg  = [3]int{147, 51, 234}  // #9333ea
	colDoneSeg   = [3]int{22, 163, 74}   // #16a34a
	colMutedFG   = [3]int{100, 116, 139} // #64748b
	colBorderFG  = [3]int{100, 116, 139} // #64748b
	colDimBarFG  = [3]int{148, 163, 184} // #94a3b8
	colBadgeFG   = [3]int{255, 255, 255} // #ffffff（深色徽章背景配白字）
)

func envTermSize(defCols, defRows int) (int, int) {
	cols, rows := defCols, defRows
	if c, err := strconv.Atoi(os.Getenv("COLUMNS")); err == nil && c > 20 {
		cols = c
	}
	if r, err := strconv.Atoi(os.Getenv("LINES")); err == nil && r > 10 {
		rows = r
	}
	return cols, rows
}

// tuiState 保存彩色多行终端界面所需的最新上下文与重绘行数。
type tuiState struct {
	pal            palette
	tuiMode        bool
	filename       string
	host           string
	proxy          string
	selectedIP     string
	server         string
	etag           string
	totalBytes     int64
	maxConns       int
	status         string // probing, downloading, paused, completed, failed
	lastProgress   dynaget.Event
	hasProgress    bool
	dashLines      int
	cursorHidden   bool
	finalized      bool
	sizeProvider   func(w io.Writer) (int, int)
	speedBaseline  int64
	lastRenderTime time.Time
}

func newTUIState(stdout io.Writer, cfg printerConfig, isTTY bool) *tuiState {
	pal := detectPalette(isTTY, cfg.noColor)
	name := filepath.Base(cfg.outPath)
	if name == "" || name == "." {
		name = dynaget.DefaultOutputFilename(cfg.targetURL)
	}
	host := ""
	if u, err := url.Parse(cfg.targetURL); err == nil {
		host = u.Hostname()
	}
	tuiMode := !cfg.jsonMode && !cfg.plainMode && isTTY && pal.enabled
	maxC := cfg.maxConns
	if maxC <= 0 {
		maxC = dynaget.DefaultMaxConnections
	}
	return &tuiState{
		pal:      pal,
		tuiMode:  tuiMode,
		filename: name,
		host:     host,
		maxConns: maxC,
		status:   "PROBING",
		sizeProvider: func(w io.Writer) (int, int) {
			return getTerminalSize(w)
		},
	}
}

func (t *tuiState) nodeLabel() string {
	if t.selectedIP != "" {
		if t.host != "" {
			return fmt.Sprintf("%s (%s)", t.selectedIP, t.host)
		}
		return t.selectedIP
	}
	if t.proxy != "" {
		proxyHost := t.proxy
		if u, err := url.Parse(t.proxy); err == nil && u.Host != "" {
			proxyHost = u.Host
		}
		if t.host != "" {
			return fmt.Sprintf("proxy %s -> %s", proxyHost, t.host)
		}
		return "proxy " + proxyHost
	}
	if t.host != "" {
		return t.host
	}
	return "-"
}

// clearDashboardLocked 擦除当前已绘制的多行仪表盘，便于在其上方永久追加事件日志。
func (t *tuiState) clearDashboardLocked(out io.Writer) {
	if t.dashLines <= 0 {
		return
	}
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "\r\033[%dA\033[J", t.dashLines)
	_, _ = out.Write(buf.Bytes())
	t.dashLines = 0
}

func (t *tuiState) ensureCursorHiddenLocked(out io.Writer) {
	if t.tuiMode && !t.cursorHidden {
		_, _ = io.WriteString(out, "\033[?25l")
		t.cursorHidden = true
	}
}

func (t *tuiState) restoreCursorLocked(out io.Writer) {
	if t.cursorHidden {
		_, _ = io.WriteString(out, "\033[?25h")
		t.cursorHidden = false
	}
}

// renderDashboardLocked 按 cli-terminal-prototype.html 版式重绘摘要卡片、全文件块图与 Worker 列表。
func (t *tuiState) renderDashboardLocked(out io.Writer) {
	cols, rows := t.sizeProvider(out)
	boxWidth := clampInt(cols-1, 68, 108)
	if cols < 68 && cols > 30 {
		boxWidth = cols - 1
	}

	frame := t.buildDashboardString(boxWidth, rows)
	lineCount := strings.Count(frame, "\n")

	var buf bytes.Buffer
	// 使用同步更新序列减少终端重绘闪烁（不支持的终端会自动忽略该私有模式）。
	buf.WriteString("\033[?2026h")
	if t.dashLines > 0 {
		fmt.Fprintf(&buf, "\r\033[%dA\033[J", t.dashLines)
	}
	buf.WriteString(frame)
	buf.WriteString("\033[?2026l")
	_, _ = out.Write(buf.Bytes())
	t.dashLines = lineCount
	t.lastRenderTime = time.Now()
}

// buildDashboardString 生成完整多行面板字符串，每行严格以 \n 结束且不超出 boxWidth。
func (t *tuiState) buildDashboardString(boxWidth, termRows int) string {
	pal := t.pal
	innerW := boxWidth - 4 // 左右边框 "| " 与 " |"
	if innerW < 24 {
		innerW = 24
	}

	ev := t.lastProgress
	total := t.totalBytes
	if ev.TotalBytes > 0 {
		total = ev.TotalBytes
	}
	downloaded := ev.DownloadedBytes
	pct := ev.Percent
	if t.status == "COMPLETED" && total > 0 {
		downloaded = total
		pct = 100
	}
	if pct < 0 {
		pct = 0
	} else if pct > 100 {
		pct = 100
	}

	maxC := t.maxConns
	if ev.MaxConnections > 0 {
		maxC = ev.MaxConnections
	}
	if maxC <= 0 {
		maxC = dynaget.DefaultMaxConnections
	}

	activeC := ev.ActiveConnections
	if t.status == "COMPLETED" || t.status == "PAUSED" || t.status == "FAILED" {
		activeC = 0
	}

	etaStr := "--"
	if t.status == "COMPLETED" {
		etaStr = "0s"
	} else if ev.ETASec > 0 {
		etaStr = fmt.Sprintf("%ds", ev.ETASec)
	} else if ev.SpeedBps > 0 && total > downloaded {
		etaStr = "<1s"
	}

	speedStr := "0 B/s"
	if ev.SpeedBps > 0 && t.status != "COMPLETED" && t.status != "PAUSED" && t.status != "FAILED" {
		speedStr = formatBytes(ev.SpeedBps) + "/s"
	}

	var b strings.Builder
	b.WriteByte('\n')

	// 1. Summary Card 顶部边框
	border := func(s string) string { return pal.style(colBorderFG, 244, false, s) }
	b.WriteString(border("╭" + strings.Repeat("─", boxWidth-2) + "╮"))
	b.WriteByte('\n')

	// 行 1：文件名 + 状态徽章 | 节点 IP/域名
	statusStyled := t.styleSummaryStatus(t.status)
	leftHead := pal.style(colMutedFG, 244, false, "文件: ") +
		pal.bold(truncateDisplay(t.filename, max(14, innerW/2))) +
		"  " + statusStyled
	maxRight := max(12, innerW-visibleWidth(leftHead)-8)
	rightHead := pal.style(colMutedFG, 244, false, "节点: ") +
		pal.style(colPreferFG, 135, false, truncateDisplay(t.nodeLabel(), maxRight))
	b.WriteString(border("│ "))
	b.WriteString(alignLeftRight(leftHead, rightHead, innerW))
	b.WriteString(border(" │"))
	b.WriteByte('\n')

	// 行 2：彩色大进度条 + 百分比
	pctText := pal.bold(fmt.Sprintf(" %5.1f%%", pct))
	barW := innerW - visibleWidth(pctText)
	if barW < 10 {
		barW = 10
	}
	progressBar := t.renderGradientBar(pct, barW)
	b.WriteString(border("│ "))
	b.WriteString(padRightVisible(progressBar+pctText, innerW))
	b.WriteString(border(" │"))
	b.WriteByte('\n')

	// 行 3：已下 / 速率 / 活跃连接 / ETA
	statsLine := pal.style(colMutedFG, 244, false, "已下: ") +
		pal.bold(fmt.Sprintf("%s / %s", formatBytes(downloaded), formatTotal(total))) +
		pal.style(colMutedFG, 244, false, "   速率: ") +
		pal.style(colDoneFG, 34, true, speedStr) +
		pal.style(colMutedFG, 244, false, "   活跃连接: ") +
		pal.style(colProbeFG, 33, true, fmt.Sprintf("%d/%d", activeC, maxC)) +
		pal.style(colMutedFG, 244, false, "   ETA: ") +
		pal.style(colStealFG, 172, true, etaStr)
	b.WriteString(border("│ "))
	b.WriteString(padRightVisible(truncateANSIDisplay(statsLine, innerW), innerW))
	b.WriteString(border(" │"))
	b.WriteByte('\n')

	b.WriteString(border("╰" + strings.Repeat("─", boxWidth-2) + "╯"))
	b.WriteByte('\n')

	// 2. 全文件分段写入分布 (Block Map)
	mapHeaderLeft := pal.style(colMutedFG, 244, false,
		fmt.Sprintf(" 全文件分段写入分布 (0 .. %s)", formatTotal(total)))
	mapHeaderRight := pal.style(colMutedFG, 244, false, "零合并单 .part 实时映射 ")
	b.WriteString(alignLeftRight(mapHeaderLeft, mapHeaderRight, boxWidth))
	b.WriteByte('\n')

	segs := t.effectiveSegments(total, downloaded)
	avgActiveSpeed := calcAvgActiveSpeed(segs)
	mapW := boxWidth - 4
	if mapW < 16 {
		mapW = 16
	}
	blockMapStr := t.renderColoredBlockMap(total, downloaded, segs, avgActiveSpeed, mapW)
	b.WriteString(" " + border("[") + blockMapStr + border("]"))
	b.WriteByte('\n')

	legend := " " +
		pal.style(colDoneSeg, 34, false, "██") + pal.style(colMutedFG, 244, false, " 已完成段  ") +
		pal.style(colActiveFG, 33, false, "██") + pal.style(colMutedFG, 244, false, " 正常并发  ") +
		pal.style(colSlowSegFG, 172, false, "██") + pal.style(colMutedFG, 244, false, " 慢连接段  ") +
		pal.style(colStealSeg, 135, false, "██") + pal.style(colMutedFG, 244, false, " 空闲接管 (Work Stealing)  ") +
		pal.style(colDimBarFG, 246, false, "░░") + pal.style(colMutedFG, 244, false, " 未下载")
	b.WriteString(truncateANSIDisplay(legend, boxWidth))
	b.WriteByte('\n')

	// 3. Worker 明细表（根据终端高度自动折算可见行数，防滚动错位）
	if len(segs) > 0 {
		b.WriteByte('\n')
		hdr := formatWorkerRowCols(boxWidth,
			pal.style(colMutedFG, 244, false, "Worker"),
			pal.style(colMutedFG, 244, false, "区间 Range"),
			pal.style(colMutedFG, 244, false, "分段进度"),
			pal.style(colMutedFG, 244, false, "速率"),
			pal.style(colMutedFG, 244, false, "状态"),
		)
		b.WriteString(" " + hdr)
		b.WriteByte('\n')
		b.WriteString(" " + border(strings.Repeat("─", boxWidth-2)))
		b.WriteByte('\n')

		// 为日志和 Chrome 预留约 16 行，防止多连接时超过当前终端高度导致 ANSI 上移溢出。
		maxRows := termRows - 16
		if maxRows < 4 {
			maxRows = 4
		}
		visible, omittedDone, omittedPending := selectDisplaySegments(segs, avgActiveSpeed, maxRows)
		for _, s := range visible {
			b.WriteString(" " + t.formatWorkerRow(s, avgActiveSpeed, boxWidth))
			b.WriteByte('\n')
		}
		if omittedDone > 0 || omittedPending > 0 {
			summary := pal.style(colMutedFG, 246, false,
				fmt.Sprintf("... 其余 %d 个分段已折叠（已完成 %d，等待 %d）",
					omittedDone+omittedPending, omittedDone, omittedPending))
			b.WriteString(" " + truncateANSIDisplay(summary, boxWidth-2))
			b.WriteByte('\n')
		}
	}

	return b.String()
}

func (t *tuiState) effectiveSegments(total, downloaded int64) []dynaget.SegmentSnapshot {
	if len(t.lastProgress.Segments) == 0 {
		if total > 0 {
			st := dynaget.SegmentActive
			cur := downloaded
			if t.status == "COMPLETED" {
				st = dynaget.SegmentDone
				cur = total
			}
			return []dynaget.SegmentSnapshot{{
				ID:       1,
				Start:    0,
				Current:  cur,
				End:      total,
				SpeedBps: t.lastProgress.SpeedBps,
				State:    st,
			}}
		}
		return nil
	}

	out := make([]dynaget.SegmentSnapshot, len(t.lastProgress.Segments))
	copy(out, t.lastProgress.Segments)
	if t.status == "COMPLETED" {
		for i := range out {
			out[i].Current = out[i].End
			out[i].SpeedBps = 0
			out[i].State = dynaget.SegmentDone
		}
	}
	return out
}

func (t *tuiState) styleSummaryStatus(status string) string {
	pal := t.pal
	switch status {
	case "COMPLETED":
		return pal.badge(colBadgeFG, [3]int{21, 128, 61}, 255, 28, "COMPLETED")
	case "PAUSED":
		return pal.badge(colBadgeFG, [3]int{180, 83, 9}, 255, 130, "PAUSED")
	case "FAILED":
		return pal.badge(colBadgeFG, [3]int{185, 28, 28}, 255, 124, "FAILED")
	case "PROBING":
		return pal.badge(colBadgeFG, [3]int{126, 34, 206}, 255, 90, "PROBING")
	default:
		return pal.badge(colBadgeFG, [3]int{29, 78, 216}, 255, 26, "DOWNLOADING")
	}
}

func (t *tuiState) renderGradientBar(pct float64, width int) string {
	pal := t.pal
	if width <= 0 {
		return ""
	}
	filled := int((pct / 100.0) * float64(width))
	if pct > 0 && filled == 0 {
		filled = 1
	}
	if filled > width {
		filled = width
	}
	var sb strings.Builder
	for i := 0; i < width; i++ {
		if i < filled {
			switch t.status {
			case "PAUSED":
				// 琥珀渐变
				c := [3]int{180 + (65*i)/max(1, width), 83 + (75*i)/max(1, width), 9 + (2*i)/max(1, width)}
				sb.WriteString(pal.style(c, 214, false, "█"))
			case "FAILED":
				sb.WriteString(pal.style(colWarnFG, 196, false, "█"))
			case "COMPLETED":
				sb.WriteString(pal.style(colDoneSeg, 40, false, "█"))
			default:
				// #2563eb (37,99,235) -> #22c55e (34,197,94) 平滑线性渐变
				r := 37 + ((34-37)*i)/max(1, width)
				g := 99 + ((197-99)*i)/max(1, width)
				bl := 235 + ((94-235)*i)/max(1, width)
				c256 := 33
				if i > width/2 {
					c256 = 35
				}
				if i > (width*3)/4 {
					c256 = 40
				}
				sb.WriteString(pal.style([3]int{r, g, bl}, c256, false, "█"))
			}
		} else {
			sb.WriteString(pal.style(colDimBarFG, 246, false, "░"))
		}
	}
	return sb.String()
}

func (t *tuiState) renderColoredBlockMap(totalBytes, downloaded int64, segments []dynaget.SegmentSnapshot, avgActive int64, width int) string {
	pal := t.pal
	if width <= 0 {
		return ""
	}
	if totalBytes <= 0 {
		half := width / 2
		return pal.style(colActiveFG, 33, false, strings.Repeat("█", half)) +
			pal.style(colDimBarFG, 246, false, strings.Repeat("░", width-half))
	}

	var sb strings.Builder
	for i := 0; i < width; i++ {
		bStart := (int64(i) * totalBytes) / int64(width)
		bEnd := (int64(i+1) * totalBytes) / int64(width)
		if bEnd <= bStart {
			bEnd = bStart + 1
		}

		allDone := true
		hasSlice := false
		hasPartial := false
		hasSteal := false
		hasSlow := false

		for _, seg := range segments {
			if seg.End <= bStart || seg.Start >= bEnd {
				continue
			}
			hasSlice = true
			overlapStart := max64(seg.Start, bStart)
			overlapEnd := min64(seg.End, bEnd)
			if seg.Current < overlapEnd {
				allDone = false
			}
			if seg.Current > overlapStart || seg.State == dynaget.SegmentActive {
				if seg.Current > overlapStart {
					hasPartial = true
				}
				if seg.Stolen && seg.State == dynaget.SegmentActive {
					hasSteal = true
				} else if isSlowSegment(seg, avgActive) {
					hasSlow = true
				}
			}
		}

		switch {
		case hasSlice && allDone:
			sb.WriteString(pal.style(colDoneSeg, 34, false, "█"))
		case hasPartial && hasSteal:
			sb.WriteString(pal.style(colStealSeg, 135, false, "█"))
		case hasPartial && hasSlow:
			sb.WriteString(pal.style(colSlowSegFG, 214, false, "▓"))
		case hasPartial:
			sb.WriteString(pal.style(colActiveFG, 33, false, "█"))
		default:
			sb.WriteString(pal.style(colDimBarFG, 246, false, "░"))
		}
	}
	return sb.String()
}

func (t *tuiState) formatWorkerRow(s dynaget.SegmentSnapshot, avgActive int64, boxWidth int) string {
	pal := t.pal
	wLabel := fmt.Sprintf("#%d", s.ID)
	if s.Stolen {
		wLabel = fmt.Sprintf("#%d (接管)", s.ID)
	}

	rangeStr := fmt.Sprintf("%s .. %s", formatCompactSize(s.Start), formatCompactSize(s.End))

	segLen := max64(1, s.End-s.Start)
	doneLen := clamp64(s.Current-s.Start, 0, segLen)
	segPct := (float64(doneLen) / float64(segLen)) * 100.0
	progStr := fmt.Sprintf("%s / %s (%.0f%%)", formatCompactSize(doneLen), formatCompactSize(segLen), segPct)

	speedStr := "-"
	if s.State == dynaget.SegmentActive && s.SpeedBps > 0 && t.status != "PAUSED" && t.status != "COMPLETED" {
		speedStr = formatBytes(s.SpeedBps) + "/s"
	}

	var statusBadge string
	switch {
	case s.State == dynaget.SegmentDone || s.Current >= s.End || t.status == "COMPLETED":
		statusBadge = pal.badge(colBadgeFG, [3]int{21, 128, 61}, 255, 28, "DONE")
		speedStr = "-"
	case t.status == "PAUSED":
		statusBadge = pal.badge(colBadgeFG, [3]int{71, 85, 105}, 255, 240, "PAUSED")
		speedStr = "-"
	case s.State == dynaget.SegmentActive && s.Stolen:
		statusBadge = pal.badge(colBadgeFG, [3]int{126, 34, 206}, 255, 90, "STEAL 接管")
	case isSlowSegment(s, avgActive):
		statusBadge = pal.badge(colBadgeFG, [3]int{180, 83, 9}, 255, 130, "SLOW")
	case s.State == dynaget.SegmentActive:
		statusBadge = pal.badge(colBadgeFG, [3]int{29, 78, 216}, 255, 26, "ACTIVE")
	default:
		statusBadge = pal.style(colMutedFG, 244, false, "PENDING")
	}

	return formatWorkerRowCols(boxWidth,
		pal.bold(wLabel),
		pal.style(colMutedFG, 244, false, rangeStr),
		progStr,
		speedStr,
		statusBadge,
	)
}

func formatWorkerRowCols(boxWidth int, colW, colR, colP, colS, colSt string) string {
	avail := boxWidth - 2
	if avail < 60 {
		return truncateANSIDisplay(fmt.Sprintf("%s  %s  %s  %s", colW, colP, colS, colSt), avail)
	}
	return truncateANSIDisplay(
		padRightVisible(colW, 12)+" "+
			padRightVisible(colR, 19)+" "+
			padRightVisible(colP, 23)+" "+
			padRightVisible(colS, 12)+" "+
			colSt,
		avail,
	)
}

func calcAvgActiveSpeed(segs []dynaget.SegmentSnapshot) int64 {
	var sum int64
	var cnt int64
	for _, s := range segs {
		if s.State == dynaget.SegmentActive && s.SpeedBps > 0 {
			sum += s.SpeedBps
			cnt++
		}
	}
	if cnt == 0 {
		return 0
	}
	return sum / cnt
}

func isSlowSegment(s dynaget.SegmentSnapshot, avgActive int64) bool {
	if s.State != dynaget.SegmentActive || s.SpeedBps <= 0 {
		return false
	}
	// 速率低于 150 KiB/s 或不足活跃均值 1/4（且均值 > 300 KiB/s）时视为慢连接。
	if s.SpeedBps < 150<<10 {
		return true
	}
	return avgActive > (300<<10) && s.SpeedBps < avgActive/4
}

func selectDisplaySegments(segs []dynaget.SegmentSnapshot, avgActive int64, maxRows int) (visible []dynaget.SegmentSnapshot, omittedDone, omittedPending int) {
	if len(segs) <= maxRows {
		return segs, 0, 0
	}

	// 若需折叠，预留 1 行给汇总提示。
	capRows := max(2, maxRows-1)
	selected := make([]bool, len(segs))
	count := 0

	pick := func(pred func(dynaget.SegmentSnapshot) bool) {
		for i, s := range segs {
			if count >= capRows {
				return
			}
			if !selected[i] && pred(s) {
				selected[i] = true
				count++
			}
		}
	}

	// 优先级：慢段 > 接管段 > 活跃段 > 已完成段 > 等待段。
	pick(func(s dynaget.SegmentSnapshot) bool { return isSlowSegment(s, avgActive) })
	pick(func(s dynaget.SegmentSnapshot) bool { return s.State == dynaget.SegmentActive && s.Stolen })
	pick(func(s dynaget.SegmentSnapshot) bool { return s.State == dynaget.SegmentActive })
	pick(func(s dynaget.SegmentSnapshot) bool { return s.State == dynaget.SegmentDone })
	pick(func(s dynaget.SegmentSnapshot) bool { return true })

	visible = make([]dynaget.SegmentSnapshot, 0, count)
	for i, s := range segs {
		if selected[i] {
			visible = append(visible, s)
			continue
		}
		if s.State == dynaget.SegmentDone {
			omittedDone++
		} else {
			omittedPending++
		}
	}
	return visible, omittedDone, omittedPending
}

func formatCompactSize(b int64) string {
	const (
		kiB = 1024
		miB = 1024 * kiB
		giB = 1024 * miB
	)
	switch {
	case b >= giB:
		return fmt.Sprintf("%.2fG", float64(b)/float64(giB))
	case b >= miB:
		return fmt.Sprintf("%.1fM", float64(b)/float64(miB))
	case b >= kiB:
		return fmt.Sprintf("%.0fK", float64(b)/float64(kiB))
	default:
		return fmt.Sprintf("%dB", b)
	}
}

func clampInt(v, lo, hi int) int {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

func clamp64(v, lo, hi int64) int64 {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

// visibleWidth 计算去除 ANSI CSI 转义序列后的终端可见列宽（CJK 字符按 2 列计）。
func visibleWidth(s string) int {
	w := 0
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
		w += runeDisplayWidth(r)
	}
	return w
}

func runeDisplayWidth(r rune) int {
	if r < 32 {
		return 0
	}
	if r < 0x7F {
		return 1
	}
	// 方块与制表线符号（U+2500..U+259F）在所有等宽终端下均为单列宽度。
	if (r >= 0x2500 && r <= 0x257F) || (r >= 0x2580 && r <= 0x259F) {
		return 1
	}
	if unicode.Is(unicode.Han, r) ||
		unicode.Is(unicode.Hangul, r) ||
		unicode.Is(unicode.Katakana, r) ||
		unicode.Is(unicode.Hiragana, r) ||
		(r >= 0x3000 && r <= 0x303F) ||
		(r >= 0xFF01 && r <= 0xFF60) ||
		(r >= 0xFFE0 && r <= 0xFFE6) {
		return 2
	}
	return 1
}

func padRightVisible(s string, width int) string {
	vw := visibleWidth(s)
	if vw >= width {
		return s
	}
	return s + strings.Repeat(" ", width-vw)
}

func alignLeftRight(left, right string, width int) string {
	lw := visibleWidth(left)
	rw := visibleWidth(right)
	gap := width - lw - rw
	if gap >= 1 {
		return left + strings.Repeat(" ", gap) + right
	}
	return truncateANSIDisplay(left+"  "+right, width)
}

func truncateDisplay(s string, maxW int) string {
	if visibleWidth(s) <= maxW || maxW <= 3 {
		return s
	}
	var sb strings.Builder
	cur := 0
	for _, r := range s {
		rw := runeDisplayWidth(r)
		if cur+rw > maxW-3 {
			sb.WriteString("...")
			break
		}
		sb.WriteRune(r)
		cur += rw
	}
	return sb.String()
}

// truncateANSIDisplay 在不切断 ANSI 转义串的前提下按显示列宽截断，并在末尾闭合 reset。
func truncateANSIDisplay(s string, maxW int) string {
	if visibleWidth(s) <= maxW || maxW <= 0 {
		return s
	}
	var sb strings.Builder
	cur := 0
	inEsc := false
	hasANSI := false
	for _, r := range s {
		if inEsc {
			sb.WriteRune(r)
			if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') {
				inEsc = false
			}
			continue
		}
		if r == '\033' {
			inEsc = true
			hasANSI = true
			sb.WriteRune(r)
			continue
		}
		rw := runeDisplayWidth(r)
		if cur+rw > maxW {
			break
		}
		sb.WriteRune(r)
		cur += rw
	}
	if hasANSI {
		sb.WriteString("\033[0m")
	}
	return sb.String()
}
