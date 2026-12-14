# Proposal

## Why

对象存储（如 S3、Cloudflare R2、OSS）私有桶通常签发带临时查询签名的限时下载 URL：每次暂停后重新发起下载时 URL 查询签名都会变化，现有 `v0.1.0` 按完整原始 URL 字符串比对 `.part.meta` 会误判为资源地址变更而清空已下载的 `.part` 半包；同时引擎已内置的 `401`/`403` 单飞链接刷新回调（`Options.RefreshURL`）尚未在 `cmd/dynaget` CLI 的 `--json` 子进程模式暴露，外部桌面或服务进程无法在多连接下载中途无痕续签过期链接。

## What Changes

- **稳定资源标识跨签名断点续传（`Options.SourceID` / `--source-id`）**：
  - 在 Go SDK `dynaget.Options` 新增可选字段 `SourceID string`，并在 CLI 新增可选参数 `--source-id <标识>`。
  - 当传入非空 `SourceID` 时，`.part.meta` 仅持久化该稳定标识（如去掉临时签名查询串的规范化对象 URL 或业务唯一键），不在磁盘元数据中落盘临时签名参数；恢复下载时按 `SourceID` + 强 `ETag` + `TotalSize` 三重核验无损续传，任一不一致仍安全清空重下。未传 `SourceID` 时 100% 保持既有按原始 URL 匹配的默认行为。
- **CLI `--json` 模式标准输入管道换链握手（`--refresh-url-stdin`）**：
  - 在 `cmd/dynaget` 新增 `--refresh-url-stdin` 选项（需配合 `--json` 使用）：当任意分段遇到 HTTP `401` 或 `403` 触发引擎单飞刷新时，CLI 向 `stdout` 输出单行 NDJSON 事件 `{"event":"need_url_refresh","url":"...","source_id":"..."}`，并从 `stdin` 阻塞读取一行新 URL（支持纯文本 URL 行或 `{"url":"..."}` JSON 行，带默认单次等待超时保护）。
  - 引擎校验新 URL 的强 `ETag` 与 `TotalSize` 与原文件一致后更新活跃源并继续全部分段下载，全程不重启进程、不在命令行参数（`argv`）暴露新签名。
- **不做什么**：
  - 不破坏 `v0.1.0` 任何既有 CLI 参数、退出码（`0` / `1` / `130`）或 Go SDK 公开类型签名；
  - 不在 `dynaget` 内置任何特定业务平台的私有鉴权接口或硬编码私有域名；
  - 不开启外部监听端口或本地 HTTP 服务做换链通信（仅使用父子进程私有的 `stdin`/`stdout` 管道）。
- **AI 提出的假设（供负责人审阅确认）**：
  1. `--refresh-url-stdin` 仅在开启 `--json` 时生效（若未传 `--json` 而单独传 `--refresh-url-stdin`，CLI 直接返回参数错误退出码 `1`，避免交互终端 TUI 与 `stdin` 读行互相干扰）。
  2. 单次等待父进程通过 `stdin` 写入新链接的默认超时设为 `30 秒`（父进程关闭 `stdin` EOF、返回空行或超时均视为无法刷新，保留已有 `.part` 与 `.part.meta` 后以退出码 `1` 失败退出）。

## Capabilities

### New Capabilities
<!-- 本次为既有能力增量扩展，不引入新顶层能力目录 -->

### Modified Capabilities
- `resumable-transfer`: 支持可选稳定资源标识 `SourceID` 跨限时签名变更保留断点续传，并防止临时签名落盘到 `.part.meta`。
- `network-routing-and-cli`: CLI 新增 `--source-id` 与 `--refresh-url-stdin`（配合 `--json` 输出 `need_url_refresh` 事件并从 `stdin` 读取新限时链接）。

## Impact

- 影响仓库与代码：`dynaget`（独立开源仓库，`pkg/dynaget/{types.go,storage.go,engine.go}`、`cmd/dynaget/main.go` 及对应并发竞态单测，完成后发布 `v0.1.1` 供下游客户端按固定版本接入）。
- 依赖变化：无，继续保持纯 Go 标准库零第三方依赖。
