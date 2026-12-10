# Design

## Context

- 目标是构建一个名为 `dynaget` 的纯 Go 高速 HTTP(S) 动态分段下载库及 CLI 工具，作为开源项目独立发布，同时作为后续验证和嵌入现有桌面端（`agent-plantform`）或镜像同步服务（`agent-download-service`）的下载核心。
- 本设计参考了 Neat Download Manager（NDM）1.3 的公开特性与设置交互：
  - **借鉴部分**：① 推荐 8 并发上限（支持 1–32 档位调整）；② 首连接先起步确认能力后渐进扩容；③ 动态分段接管慢连接尾部（Work Stealing）；④ 精确到分段的暂停/恢复续传；⑤ 过期下载链接刷新续传；⑥ 运行期动态调整限速与连接数。
  - **差异取舍与原因**：
    1. **单 `.part` 并发偏移直写替代碎片拼接**：NDM 等传统桌面端先落盘多个分段临时文件并在最后拼接（在传统机械硬盘和防大文件瞬间填零卡顿上有优势，但收尾合并需额外占用双倍磁盘空间且在 100% 时卡顿）。`dynaget` 针对现代固态硬盘与百兆至数 GB 级常见分发文件，全程仅维护 1 个 `.part` 文件并用 Go `os.File.WriteAt` 按精确偏移直写（写入前先做分块缓冲以降低磁盘随机碎片），下完即直接原子重命名，零合并耗时与双倍磁盘占用。
    2. **通用的“域名 → 候选 IP 池”探测择优与 HTTP/1.1 多连接开关**：引擎本身不猜测或绑定任何特定 CDN（如不假定对方一定是 Cloudflare 节点），而是面向所有运营商和各类源站提供通用能力：当域名 DNS 返回多个 IP 或调用方通过参数传入一组候选节点 IP 时，引擎内部自动并发探测耗时并择优拨号、失败自动切换下一跳（同时保持原 `Host` 与 TLS SNI 校验），并提供强制 HTTP/1.1 多通道选项避免现代 HTTPS 服务端的 HTTP/2 多路复用把多线程压回单条 TCP 连接。
    3. **支持多等效镜像备用源与 `--json` 结构化输出**：允许传入多条等效下载地址，主源不可用或过慢时自动续传切换；CLI 支持每秒输出一行机器可读的 JSON 进度（`--json`），以便 Electron/Python 等不同语言桌面端直接作为子进程控制并驱动 UI 进度条，无需编写跨语言 C 接口。

## Goals / Non-Goals

- **Goals**：
  - 以实际下载速度和稳定性为最高优先级：基于 Go 实现跨平台下载引擎（Windows / macOS / Linux），核心网络以高性能 Go 网络栈实现，如有需要（如抗特定站点 TLS 指纹拦截、终端进度渲染等）可直接引入成熟开源第三方库，不受“纯标准库”约束。
  - 在任意时候主动取消、断网或退出后保留精细进度，重启零字节浪费续传。
  - 本地通过 `httptest` 严格测试动态劈流、并发写盘不串位、403 刷新链接与异常降并发，并在真实下载地址 `https://dl.aiflow.best/updates/releases/0.2.19-xy.beta.16/mac-arm64/xy-0.2.19-xy.beta.16-mac-arm64.dmg` 上完成速度与完整性实测对比。
- **Non-Goals**：
  - 不做 BT/磁力/P2P 做种、不做 NAT 打洞、不做客户端 GUI、不做阻塞式几十万级全量 IP 扫描。

## Architecture & Flow

```mermaid
flowchart LR
    CLI["CLI / Go 调用方"] -->|"1. Start(URL, Opts)"| Engine["Scheduler 调度器"]
    Engine -->|"2. 检查 .part 与 .part.meta"| Resume{"存在有效断点?"}
    Resume -->|"是: 核对 ETag 与长度"| Restore["恢复未完成 Segment 列表"]
    Resume -->|"否: 首连接 GET Range=0- 探测"| Probe["探测 Content-Length / ETag / Accept-Ranges"]
    Probe -->|"支持 Range"| InitSegs["创建初始活跃段并扩展至 8 并发"]
    Probe -->|"不支持 Range"| Single["回退单流下载"]
    Restore --> Workers["Worker 池 (HTTP/1.1 或代理通道)"]
    InitSegs --> Workers
    Workers -->|"3. WriteAt 偏移写入 .part"| Disk["本地 .part 与周期刷盘 .part.meta"]
    Workers -->|"4. 某 Worker 完成并空闲"| Steal{"存在剩余 > 2MiB 的活跃段?"}
    Steal -->|"是: 缩回对方 End 并劈半"| Workers
    Steal -->|"否: 等待全段结束"| Finish["校验 SHA-256 并原子 Rename"]
    Workers -->|"遇 401/403 或连续慢/失败"| Recover["刷新 URL 回调 / 降并发 / 切换备用源"]
```

## Decisions

### 1. 动态分段状态机与并发控制（Dynamic Segmentation）
- **区间数据结构**：每个分段记录 `{ ID, Start, Current, End, Done }`。其中 `Current` 表示已成功调用 `WriteAt` 落盘的绝对下一字节偏移，`End` 为闭区间或半开区间边界 `[Start, End)`。
- **动态劈半窃取（Work Stealing）**：
  - 调度器维护全局锁保护的分段表。
  - 每条活跃连接在其读取循环中每次读取缓冲（如 `32 KiB`）后，原子或持锁核对当前最新 `End`（防止已经被别的空闲连接劈半缩短），仅写入 `min(readBytes, End - Current)` 并推进 `Current`；一旦 `Current >= End`，该连接立即正常关闭本次响应读取（若为 HTTP/1.1 Keep-Alive 且未提前主动截断则连接直接复用）。
  - 某个 Worker 结束当前段并发现没有待领段时，调度器扫描所有活跃段，找出 `End - Current` 最大的段；若 `End - Current > MinSplitSize`（默认 `2 MiB`），令 `mid = Current + (End - Current)/2`（按 `4 KiB` 对齐），原段 `End` 收缩为 `mid`，新建段 `[mid, mid, oldEnd)` 分配给空闲 Worker 立即发起新的 `Range` 请求。
  - **关键细节**：若原连接的真实流在收缩 `End` 后多读了超过新 `mid` 的部分，Worker 在写入前截断丢弃超界字节并主动退出读取（由于有其他段并行，直接丢弃尾端冗余并退出即可防止数据重叠覆盖）。

### 2. 元数据 `.part.meta` 持久化与零浪费断点
- 文件命名：目标文件路径为 `<dest>`，临时文件为 `<dest>.part`，元数据为 `<dest>.part.meta`。
- 刷盘频率：每个活跃段每累计落盘约 `512 KiB`、或每隔 `1 秒`、以及任何连接正常退出/出错/收到 `ctx.Done()` 时触发一次临时文件 `Flush/Sync` 并原子写入（写 `.part.meta.tmp` 后 `Rename`）.part.meta。
- **取消行为**：当 `ctx` 被取消（主动停止/Ctrl+C/进程退出信号）时，**绝不删除 `.part` 和 `.part.meta`**；下次执行只重新把 `Current < End` 的段加入待下载队列。仅当传入 `--force` 或检测到服务端强 `ETag`/`Content-Length` 改变时才清理重下。

### 3. 候选 IP 并发探测择优、CF 轻量探针与代理/连接控制
- **节点择优与拨号**：引擎通过统一解析与自定义 `DialContext` 工作。若调用方配置了 `ResolveMap[hostname] = []string{ip1, ip2...}`，或系统 DNS 返回多个 IP，引擎可在建立下载池前对候选 IP 发起并发短探测（TLS/TCP 握手或极小首包延迟），挑出可用且延迟最低的 IP 优先拨号，并在单 IP 持续建连失败或低速时切换池内下一个可用 IP。拨号全过程保留原 `Host` 与 `tls.Config.ServerName` 进行证书校验。
- **Cloudflare 轻量自动探针（可选开关 `--auto-prefer`）**：
  1. 仅在**未启用代理**且**已开启 `--auto-prefer`** 时激活；
  2. 先使用本地缓存中最近验证通过的高速 IP（若命中且有效则跳过探测）；
  3. 否则在首连阶段检测：只有当响应头确认包含 `server: cloudflare`（含 `cf-ray`）且初始速率低于阈值（如 `< 500 KiB/s`）时才触发，原本跑得快的用户零额外等待；
  4. 触发后从内置 25 条 CF 公开 IPv4 CIDR（参考 `XIU2/CloudflareSpeedTest` `ip.txt`）中随机抽样约 30–50 个 IP 并发测 TLS 握手（约 1 秒），选延迟最低前 5–8 个 IP，直接拿目标 URL 发 `256 KiB` 小 `Range` 请求实测可用性与吞吐；将最快可用 Top IP 写入本地缓存文件（按本地用户配置目录持久化）并接管并发池；若验证均失败（如不支持跨节点直连的源站），自动保持原通道不阻塞。
- **防 HTTP/2 复用陷阱**：直连配置下增加 `ForceHTTP1` 开关（默认在直连多连接模式开启，通过设置 `Transport.TLSNextProto = make(map[string]func(string, *tls.Conn) http.RoundTripper)` 禁用 ALPN h2 协商），使 `8` 个并发真正在底层拉起 `8` 条独立 HTTP/1.1 TCP 连接。若设置了代理（环境变量或显式 `--proxy`），则自动关闭自定义 IP 拨号与探针并尊重代理通道。

### 4. 异常退避、URL 刷新与备用源切换
- **单段重试**：单个 Worker 发生 `io.EOF`、超时或重置，保留该段 `Current`，采用指数退避（如 500ms / 1s / 2s）最多原地重连数次。
- **连续错误降并发**：滑动窗口（如 10 秒）内累计发生 >= 3 次分段失败或收到 `429`/`503`，将目标并发上限 `activeLimit` 减半（最小降至 1），多余的空闲 Worker 不再领取新段或等待。
- **链接刷新与备用源**：
  - 遇 `401`/`403` 且存在 `RefreshURL` 回调时，加锁单飞（`singleflight` 思想）刷新 URL，校验 `ETag`/`Content-Length` 一致后继续从已有段 `Current` 发起；
  - 若当前主源平均速度连续低于配置阈值（如连续 15 秒 `< 150 KiB/s`）或主源耗时耗尽重试次数且配置了备用源列表，切换至下一个等效 URL 并在确认同一 `ETag` 和长度后接着续传。

## 测试与验收方案

1. **本地确定性测试（`go test -race ./...`）**：
   - 使用 `net/http/httptest` 构建本地可控测试服务器：
     - **动态劈半测试**：第 1 段人为注入限速（如 50 KB/s），其余连接不限速，断言高速连接会在队列空后动态劈走慢连接尾部并加速完成，全文件字节校验 100% 一致；
     - **主动取消断点续传测试**：下到 ~40% 时取消 `Context`，断言 `.part` 与 `.part.meta` 存在，再次启动后服务端记录的请求区间仅包含剩余未落盘字节（`Current..End`），零重复下载已完成段；
     - **ETag 变更/元数据损坏测试**：改服务端 `ETag` 或截断损坏 `.part.meta`，断言安全回退重头下载并校验通过；
     - **403 链接刷新与备用源切换测试**：模拟中途 URL 过期返回 403 触发刷新回调，以及主源连续 503 切备用源续传；
     - **HTTP/1.1 多连接并发与 SHA-256 校验测试**：验证实际建立多条 TCP 连接及错摘要拒产出成品。
2. **真实网络测试**：
   - 靶标地址：`https://dl.aiflow.best/updates/releases/0.2.19-xy.beta.16/mac-arm64/xy-0.2.19-xy.beta.16-mac-arm64.dmg`（已核实 `Content-Length: 144888537`，强 `ETag: "6c9e5ca472bce698c4e62932030062d9"`，`Accept-Ranges: bytes`）。
   - 验证维度：默认 8 并发下载速度、与 `curl` 单线程对比耗时、途中 `Ctrl+C` 中断再恢复续传耗费流量与完整性校验结果、以及指定 CF IP 映射拉取测试。

## Risks / Trade-offs

- **截断活跃连接时少量尾部多读**：由于 HTTP 流按缓冲块持续到达，动态收缩某条慢连接的 `End` 时，老连接可能在关闭瞬间多读入最多一个缓冲块的数据；处理策略是先截断仅写入到新 `End` 为止并丢弃多余缓冲后断开该响应流，保障数据绝不越界覆盖。
- **元数据定期刷盘与异常断电窗口**：每隔 `512 KiB` 或 `1s` 刷盘 `.part.meta` 在极端强制 `kill -9` 或断电情况下最多回退最近 `512 KiB`（相比重下几十上百 MB 几乎可忽略，且避免了每个 32KB 包都写入一次磁盘元数据带来的高 IOPS）。

## Open Questions

1. 请确认是否需要继续审阅或调整 `resumable-transfer` 与 `network-routing-and-cli` 两条规格中的边界细节（如链接刷新回调约定、备用源切换速度门槛）。
2. 待全部规格最终确认后，按 `tasks.md` 启动 Go 代码开发并在真实链接及限制网络下进行对比测试。
