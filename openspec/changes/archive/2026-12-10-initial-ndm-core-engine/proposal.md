# Proposal

## Why

当前客户端在面对跨网/弱网环境下载百兆至 GB 级安装包时，存在单连接速度极慢、主动取消下载会丢弃已下载半包导致从零重下、以及常规下载工具不支持为特定域名注入多候选节点 IP 并发择优与过期签名刷新等痛点。因此需要新建一个基于 Go 语言、效果优先且可独立开源的高速 HTTP(S) 动态分段下载核心与 CLI 工具（`dynaget`），先通过本地单元测试与真实下载地址验证稳定性和速度，再开放集成到现有桌面客户端与服务中。

## What Changes

- 初始化独立 Go 模块与命令行仓库 `dynaget`（推荐采用 `MIT` 开源协议）。
- 实现核心动态分段下载引擎：
  - 首连接探测资源长度、强 `ETag` 与 `Accept-Ranges` 能力后，渐进扩展到目标并发数（默认 `8`）。
  - 参考 Neat Download Manager（NDM）的动态分段思路，当快连接先下完当前区间时，动态切分并接管剩余字节最多的慢连接尾部，消除长尾拖慢。
  - 采用单一 `.part` 临时文件并发偏移直写（`WriteAt`），无需最终拼接合并；通过 `.part.meta` 持久化每段精确字节偏移与强 `ETag`，支持主动停止/崩溃后精确续传。
  - 支持链接过期（`401`/`403`）自动刷新回调、多备用源无缝续传、指定域名多候选 IP 内部探测择优（保持原域名 TLS SNI 与 `Host`）、HTTP/1.1 独立连接控制以及连续错误并发退避。
- 提供可直接调用的 `dynaget` CLI（支持可读进度条及 `--json` 结构化进度流），用于独立分发和本地对比测试。

### 不做什么（Out of Scope）

- 不实现 BitTorrent、磁力链、ed2k 等 P2P 协议或后台做种上传。
- 不实现 NAT 打洞、UDP 传输或自有加密封装格式。
- 不开发图形用户界面（GUI）或浏览器嗅探扩展。
- 默认不做全网几十万级 IP 的阻塞式全量盲扫；仅在开启自动优选、未走代理、确认响应头含 `server: cloudflare` 且初始速率过慢时，才执行 2–3 秒级轻量抽样优选。

## Capabilities

### New Capabilities

- `dynamic-segmentation`: 首连接探测、渐进并发调度（默认 8）、基于剩余字节最多的动态对半切分与慢段接管、以及异常降并发与运行期动态调参能力。
- `resumable-transfer`: 单 `.part` 文件并发偏移写入、段级精确断点持久化、主动取消/断网保留进度、服务端 `ETag` 变更保护、过期链接刷新续传及 `SHA-256` 完整性校验。
- `network-routing-and-cli`: 多候选 IP 内部探测择优与拨号（保持 SNI/Host）、慢速 Cloudflare 资源轻量 CIDR 抽样优选与本地缓存、HTTP/1.1 独立多连接与代理兼容、多镜像备用源切换、以及支持 JSON 进度输出的 `dynaget` CLI 接口。

### Modified Capabilities

无（全新独立仓库）。

## Impact

- 新建独立仓库：`/Users/nil/storage/Code/Project/git_repositories/aiflow-best/dynaget`（跨平台支持 macOS / Windows / Linux，效果优先按需引入成熟开源库）。
- 不修改现有 `agent-plantform`、`sub2api-private` 与 `agent-download-service` 代码；待本仓库通过本地测试与真实地址 `https://dl.aiflow.best/updates/releases/0.2.19-xy.beta.16/mac-arm64/xy-0.2.19-xy.beta.16-mac-arm64.dmg` 验证后，再按需决定如何集成。

## 待确认假设（Assumptions）

1. **仓库命名与开源协议**：已确定仓库名为 `dynaget`，采用 `MIT` 协议。
2. **默认并发与切分阈值**：已确认默认最大连接数为 `8`（支持 `1`–`32` 调整及异常降级），动态对半切分最小剩余阈值为 `2 MiB`。
3. **存储与网络策略**：已确认采用单个 `.part` 文件并发偏移写盘；遵循系统或显式代理不私自绕过；当启用自动优选（如 `--auto-prefer`）且识别为慢速 Cloudflare 节点时，执行轻量抽样探测并本地缓存优选 IP。
