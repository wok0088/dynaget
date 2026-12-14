# dynaget

一个纯 Go 标准库实现的高速 HTTP(S) 动态分段下载引擎（`pkg/dynaget` SDK）与命令行工具（`cmd/dynaget`），参考 Neat Download Manager（NDM）的动态分段与断点恢复设计，同时针对跨网慢速节点与工程化嵌入场景做了增强。

## 核心特性

- **动态分段与慢流工作窃取（Dynamic Segmentation）**：首连接复用流接收并在收到 `206`（或 `Accept-Ranges: bytes`）且具强 `ETag` 时并发扩流（默认 8 连接，支持 1–32），空闲连接自动对半切分并接管剩余字节最多的慢连接尾部（最小阈值 `2 MiB`）。
- **单 `.part` 并发偏移直写与断点续传**：全程只维护单个 `.part` 文件并用 `WriteAt` 按偏移直写，零最后合并开销与零双倍磁盘空间；进度实时原子刷盘到 `.part.meta`，Ctrl+C / 异常退出保留断点进度，强 `ETag` 一致即可零浪费续传。
- **跨网与 CDN 节点优选**：
  - 支持 `--resolve` 显式域名 IP 映射及多候选 IP 并发握手测速、失败自动切换，全程保持原 `Host` Header 与 TLS SNI；
  - 默认直连强制 HTTP/1.1 多连接（避免 HTTP/2 把多线程复用到单条 TCP）；
  - 可选 `--auto-prefer`（Cloudflare `server: cloudflare` 识别 + 低速触发轻量 CIDR `Range` 测速 + 24 小时本地缓存，且检测到系统/显式代理时自动退让不绕过）；
  - 支持等效备用镜像 `--mirror` 自动切换、SDK `401`/`403` `singleflight` 链接刷新回调、`--limit` 运行期动态调速与 `--sha256` 完整性校验。
- **双模式 CLI**：既支持带分段块图与耗时预估的终端界面，也支持 `--json` 单行 NDJSON 结构化事件流集成。

## 安装与构建

需要 Go 1.21+（纯标准库，无 CGO 依赖）：

```bash
go install github.com/wok0088/dynaget/cmd/dynaget@latest
```

或从源码构建：

```bash
git clone https://github.com/wok0088/dynaget.git
cd dynaget
go build -o dynaget ./cmd/dynaget
```

## 命令行用法（CLI）

```bash
# 1. 最简用法：直接跟 URL，自动提取文件名保存到当前目录
dynaget https://dl.aiflow.best/updates/releases/0.2.19-xy.beta.16/mac-arm64/xy-0.2.19-xy.beta.16-mac-arm64.dmg

# 2. 16 并发 + 指定优选 IP 列表 + SHA-256 校验
dynaget -n 16 \
  --resolve "dl.aiflow.best=104.16.132.229,172.64.155.1" \
  --sha256 "<expected-sha256>" \
  -o app.dmg \
  https://dl.aiflow.best/example.dmg

# 3. 开启 Cloudflare 慢流自动抽样优选 + 限速 5 MiB/s + 备用镜像
dynaget --auto-prefer --limit 5M --mirror https://backup.example.com/app.dmg -o app.dmg https://primary.example.com/app.dmg

# 4. NDJSON 事件流模式（适合 Electron / Python / Tauri 子进程集成）
dynaget --json -n 8 -o app.dmg https://example.com/app.dmg
```

### 主要参数说明

| 参数 | 说明 | 默认值 |
| --- | --- | --- |
| `-o`, `--output` | 输出文件路径 | 自动从响应头或 URL 推断 |
| `--source-id` | 稳定资源标识（跨限时预签名 URL 变更保留断点续传，且不将临时签名写入 `.part.meta`） | 无（默认使用原始 URL） |
| `-n` | 最大并发连接数（范围 `1`–`32`） | `8` |
| `--min-split` | 动态对半切分最小剩余阈值（支持 `K`/`M`/`G`） | `2M` |
| `--limit` | 带宽限速（如 `5M`、`500K`，`0` 不限速） | `0` |
| `--resolve` | 域名映射指定 IP（`host=ip1,ip2` 或 `host:port:ip`，可重复） | 无 |
| `--mirror` | 等效备用源 URL（可重复） | 无 |
| `--auto-prefer` | 开启 Cloudflare 识别与慢速 CIDR 抽样优选 | `false` |
| `--cache-dir` | 优选 IP 本地缓存目录 | 系统用户缓存目录 |
| `--proxy` | 代理地址（支持 `http`/`https`/`socks5`） | 读取系统环境代理 |
| `--sha256` | 校验目标文件 `SHA-256`，不一致则删除并报错 | 无 |
| `-H`, `--header` | 自定义请求头（`Key: Value`，可重复） | 无 |
| `-A`, `--user-agent` | 自定义 `User-Agent` | 标准浏览器 UA |
| `--no-force-http1` | 不强制直连 HTTP/1.1，允许 HTTP/2 多路复用 | `false` |
| `--force` | 忽略已有 `.part` / `.part.meta` 并从零重新下载 | `false` |
| `--json` | 按行输出 NDJSON `dynaget.Event` 事件流 | `false` |
| `--refresh-url-stdin` | 配合 `--json` 在遇到 `401`/`403` 时输出 `need_url_refresh` 事件并从 `stdin` 单飞读取新链接 | `false` |
| `--plain` | 关闭彩色多行终端仪表盘，改用简洁单行输出 | `false` |
| `--no-color` | 禁用 ANSI 终端颜色（亦自动兼容 `NO_COLOR`） | `false` |
| `-v`, `--version` | 显示版本 | - |

退出码：`0` 下载成功；`130` 收到 `SIGINT`/`SIGTERM` 主动中断（`.part` 与 `.part.meta` 已完整落盘，可直接同路径重启续传）；`1` 参数或下载异常失败。

## Go SDK 快速接入

```go
package main

import (
	"context"
	"fmt"
	"log"

	"github.com/wok0088/dynaget/pkg/dynaget"
)

func main() {
	res, err := dynaget.Download(context.Background(), dynaget.Options{
		URL:            "https://dl.aiflow.best/updates/releases/0.2.19-xy.beta.16/mac-arm64/xy-0.2.19-xy.beta.16-mac-arm64.dmg",
		OutputPath:     "./xy-mac-arm64.dmg",
		MaxConnections: 8,
		OnEvent: func(ev dynaget.Event) {
			if ev.Event == "progress" {
				fmt.Printf("\r%.1f%% (%d B/s)", ev.Percent, ev.SpeedBps)
			}
		},
	})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("\ndone: %s sha256=%s in %s\n", res.OutputPath, res.SHA256, res.Duration)
}
```

需要运行期动态调整并发数、限速或捕获取消时，可使用 `dynaget.NewTask(opts)` 配合 `task.Run(ctx)`、`task.SetMaxConnections(n)` 与 `task.SetRateLimit(bps)`。

## 真实链路实测结果

在本地 macOS 环境针对测试文件 `https://dl.aiflow.best/updates/releases/0.2.19-xy.beta.16/mac-arm64/xy-0.2.19-xy.beta.16-mac-arm64.dmg`（文件大小 `144,888,537` 字节 / `138.2 MiB`，`ETag: "6c9e5ca472bce698c4e62932030062d9"`，`server: cloudflare`）实测结果如下：

| 测试项 | 耗时 | 平均速率 | 输出完整性 / 说明 |
| --- | --- | --- | --- |
| `dynaget -n 8`（默认并发 + 动态窃取） | `8.96s` | `15.4 MiB/s` | 触发 5 次尾部工作窃取，`SHA-256`: `791f8526ea760b4259ab6e55c68a9fa8c64552ecc28b0ee05060e624424abfe8` |
| `curl -fSL`（单线程基线） | `20.09s` | `6.88 MiB/s` | `7,213,641 B/s`，`SHA-256` 与 `dynaget` 完全一致 |
| `dynaget` 真实 `SIGINT` 中断后重启续传 | `8.81s` | - | 中断返回退出码 `130` 并保留 `.part`/`.part.meta`，续传完毕后自动清理临时文件且 `SHA-256` 完全一致 |

## 版本管理与发布

- 版本号以根目录 [VERSION](VERSION) 与语义化 Git Tag（`vX.Y.Z`）为准，变更记录见 [CHANGELOG.md](CHANGELOG.md)。
- 本地带版本信息编译与安装：

```bash
make build      # 注入当前版本、commit 与构建时间编译 ./dynaget
make install    # 安装到 $GOPATH/bin/dynaget
make build-all  # 交叉编译 macOS / Linux / Windows 产物到 dist/ 并生成 checksums.txt
```

- 升级到最新版（已安装 Go 工具链）：

```bash
go install github.com/wok0088/dynaget/cmd/dynaget@latest
```

- 发版打标签流程（推 Tag 将触发 `.github/workflows/release.yml` 自动构建多端包并发布 GitHub Release）：

```bash
make tag V=0.1.1
git push origin main v0.1.1
```

## 架构文档与原型

- 核心规格与设计文档：`openspec/specs/`（及初始设计归档记录 `openspec/changes/archive/`）
- 终端视觉原型：[cli-terminal-prototype.html](docs/prototypes/cli-terminal-prototype.html)

## 开源协议

[MIT](LICENSE)
