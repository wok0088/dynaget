# Design

## Context

`dynaget v0.1.0` 已实现动态分段与慢流工作窃取、单 `.part` 随机偏移直写及 Go SDK 层的 `Options.RefreshURL` 单飞刷新回调，但在被桌面端或后端作为独立 CLI 子进程调用下载私有对象存储（S3 / R2 / OSS 限时预签名 URL）时存在两处断层：

1. **跨进程重启续传匹配断层**：`MetaFile.URL` 当前直接存储 `t.sources[0]` 并在恢复时用 `samePrimaryOrMirror(loaded.URL)` 做精确字符串相等比对。预签名 URL 每次重新签发都会改变 `?X-Amz-Date=...&X-Amz-Signature=...`，导致用户暂停或重启客户端后再次拉起 `dynaget` 时断点被判定为 URL 不匹配而清空，同时旧签名串还会留在 `.part.meta` 磁盘文件中。
2. **CLI 子进程运行期过期换链断层**：大文件在慢网环境下下载耗时可能超过单次预签名 URL 有效期（收到 `401` 或 `403`），`cmd/dynaget` 目前未将 `Options.RefreshURL` 桥接到进程间通信管道。

## 参考设计与取舍（对比 Neat Download Manager）

- **参考 Neat Download Manager（NDM）之处**：
  - NDM 浏览器扩展捕获到同一下载任务的”更新下载链接（Update Download Address）”时，不清空既有分段表，而是先对新 URL 发 `Range` 探测校验文件总大小与特征一致，再把所有未完成分段切到新链接续传。
- **本项目与 NDM 的差异及取舍原因**：
  - NDM 依赖用户在图形界面手动右键粘贴新链接，且元数据以会话列表维护在 GUI 内部；`dynaget` 面向无界面自动化子进程集成，因此采用显式 `--source-id` 将”资源恒等身份”与”单次临时传输凭证 URL”彻底解耦（不落盘临时签名），并通过父子进程私有的 `stdout` NDJSON 事件 + `stdin` 管道响应自动完成单飞换链，无需人工介入，也不开启任何本地网络端口避免跨用户进程窃听。

## 分段与换链状态流转

```mermaid
sequenceDiagram
  participant Host as 父进程 (如桌面客户端)
  participant CLI as dynaget CLI (--json --refresh-url-stdin)
  participant Engine as Segmented Pool (8 Workers)
  participant Store as 对象存储 / CDN

  Host->>CLI: 启动 (--source-id <固定对象标识> -o pkg.dmg <签名URL_1>)
  CLI->>Engine: LoadValidMeta 核对 SourceID == meta.SourceID
  Engine->>Store: Range 首探核验强 ETag + TotalSize 一致
  Store-->>Engine: 206 Partial Content (复用流 + 并发拉起剩余分段)
  Note over Host,CLI: 用户中途暂停/退出 -> SIGTERM -> 退出码 130 (保留 .part 与仅含 SourceID 的 .part.meta)

  Host->>CLI: 点击继续 (--source-id <同一标识> -o pkg.dmg <签名URL_2>)
  Engine->>Store: 从各分段 Current 偏移并发续传
  Store-->>Engine: 下载中途签名过期返回 403 Forbidden
  Engine->>CLI: refreshMu 单飞触发 Options.RefreshURL
  CLI-->>Host: stdout 输出 {"event":"need_url_refresh","source_id":"..."}
  Host->>CLI: stdin 写入 "<签名URL_3>\n"
  CLI->>Engine: 返回新链接，doHeadOrTinyProbe 校验强 ETag 与 TotalSize 未变
  Engine->>Store: 更新 active source 与 urlGen，各分段无缝继续读写 .part
  Engine-->>CLI: FinalizeFile 校验 SHA-256 并原子 rename 成品
  CLI-->>Host: stdout 输出 {"event":"completed",...} (退出码 0)
```

## 关键实现决策

1. **`MetaFile` 向后兼容设计**：
   - `MetaFile` 新增可选字段 `SourceID string`（`json:"source_id,omitempty"`）。
   - 当 `Options.SourceID != ""` 时：`saveMetaSnapshot` 写入 `MetaFile{SourceID: opts.SourceID, URL: ""}`（刻意清空 `URL` 字段，确保临时签名串绝不写入磁盘）；恢复时要求 `loaded.SourceID == opts.SourceID`。
   - 当 `Options.SourceID == ""` 时：`MetaFile.SourceID` 为空，完全沿用 `loaded.URL` 与 `samePrimaryOrMirror` 的既有逻辑，与 `v0.1.0` 生成的 `.part.meta` 100% 兼容。
2. **`stdin` 换链协议与防死锁保护**：
   - `--refresh-url-stdin` 要求同时开启 `--json`；未开启 `--json` 时在参数解析阶段直接向 `stderr` 报错并返回 `exitErr (1)`。
   - `cmd/dynaget` 初始化单实例 `bufio.Reader` 绑定 `stdin`，在 `RefreshURL(ctx, expiredURL)` 回调中先经 `printer` 线程安全写出 `Event{Event: "need_url_refresh", URL: expiredURL, SourceID: opts.SourceID}`，再在受 `ctx` 与默认 `30s` 超时约束的读取协程中读取一行响应：
     - 支持直接传入 `https://...\n` 纯文本行，或 `{"url":"https://..."}\n`、`{"error":"..."}\n` JSON 行；
     - 若父进程显式返回 `{"error":"..."}`、空行、关闭 `stdin`（`io.EOF`）或满 `30s` 未响应，立即返回 `ErrURLRefreshUnavailable`，引擎在 `finishRun` 中刷盘保存当前最新 `.part.meta` 进度后安全退出，绝不挂死后台僵尸进程。

## 本地测试与实测方案

1. **SDK 与存储层并发单测（`go test -race ./...`）**：
   - 模拟本地 `httptest.Server` 校验查询签名 `sig=v1`：下载至 ~40% 时主动 `cancel()` 中断，断言 `.part.meta` 不含 `sig=v1` 且记录 `source_id`；随后换用 `sig=v2` + 同一 `SourceID` 重启任务，断言 `ResumedBytes > 0`、零重复拉取已完区间且最终 `SHA-256` 一致。
   - 模拟服务端更新文件（新 `ETag`）后携带同一 `SourceID` 续传，断言自动清理旧 `.part` 从 0 下载新文件且不产生拼接坏包。
2. **CLI 子进程管道换链单测**：
   - 在 `cmd/dynaget` 单测中使用 `io.Pipe` 模拟父子进程 `stdin`/`stdout`，让测试服务端在传输过半后令 `sig=v1` 返回 `403`，捕获 `stdout` 的 `need_url_refresh` NDJSON 行后向 `stdin` 写入 `sig=v2` URL，验证单飞仅请求一次换链、最终返回 `exitOK (0)` 且文件字节完整；同步覆盖无 `--json` 参数拒绝、`stdin` EOF 与换链指向不同 `ETag` 时的安全保留断点失败行为。
