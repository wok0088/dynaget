# 更新日志

所有显著功能更新与版本变更均按语义化版本（SemVer）记录在此文件。

## [v0.1.1] - 2026-12-14

### 新增与改进
- 新增可选稳定资源标识 `Options.SourceID` 与 CLI `--source-id`：支持 S3 / Cloudflare R2 / OSS 等限时预签名 URL 在更换查询签名后跨次保留断点无损续传，且不在磁盘 `.part.meta` 中落盘临时签名参数。
- CLI `--json` 子进程模式新增 `--refresh-url-stdin`：多连接下载中途遇到 `401`/`403` 时向 `stdout` 输出 `need_url_refresh` 事件并从 `stdin` 管道单飞读取新签名链接（核对强 `ETag` 与文件总长一致后无缝续传）。
- 加固 `refreshSourceURL` 新链接探测逻辑，消除新链接仍返回 `401`/`403` 时的互斥锁重入隐患；发布构建补充 `windows/arm64` 目标产物。

## [v0.1.0] - 2026-12-10

### 新增功能
- 纯 Go 标准库动态分段下载核心引擎（`pkg/dynaget`）与命令行工具（`cmd/dynaget`）。
- 探测支持字节范围且具备强 `ETag` 时并发扩流（默认 8 并发，支持 1–32），并在空余连接出现时对半劈分接管慢连接尾部（`Work Stealing`）。
- 单 `.part` 偏移直写与原子 `.part.meta` 持久化，支持 `SIGINT`/`SIGTERM` 无损暂停与重启零浪费续传、服务端 `ETag` 变更安全重下。
- 自定义域名 IP 映射（`--resolve`）、多 IP 并发握手测速与故障切换、Cloudflare `auto-prefer` 轻量 CIDR 抽样优选、强行 HTTP/1.1 多连接、等效备用镜像 `--mirror`、`401`/`403` `singleflight` URL 刷新与 `SHA-256` 校验。
- 自动兼容 macOS 系统代理（`scutil --proxy`）与标准环境代理，`--json` NDJSON 事件流、兼容浅色/深色终端的多行实时仪表盘与自适应时长（`s`/`m`/`h`/`d`）显示。
- 支持 `-ldflags` 与 `runtime/debug.ReadBuildInfo()` 版本注入、`Makefile` 多端构建脚本与 GitHub Actions 自动发版流水线。
