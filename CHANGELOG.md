# 更新日志

所有显著功能更新与版本变更均按语义化版本（SemVer）记录在此文件。

## [v0.1.0] - 2026-12-10

### 新增功能
- 纯 Go 标准库动态分段下载核心引擎（`pkg/dynaget`）与命令行工具（`cmd/dynaget`）。
- 探测支持字节范围且具备强 `ETag` 时并发扩流（默认 8 并发，支持 1–32），并在空余连接出现时对半劈分接管慢连接尾部（`Work Stealing`）。
- 单 `.part` 偏移直写与原子 `.part.meta` 持久化，支持 `SIGINT`/`SIGTERM` 无损暂停与重启零浪费续传、服务端 `ETag` 变更安全重下。
- 自定义域名 IP 映射（`--resolve`）、多 IP 并发握手测速与故障切换、Cloudflare `auto-prefer` 轻量 CIDR 抽样优选、强行 HTTP/1.1 多连接、等效备用镜像 `--mirror`、`401`/`403` `singleflight` URL 刷新与 `SHA-256` 校验。
- 自动兼容 macOS 系统代理（`scutil --proxy`）与标准环境代理，`--json` NDJSON 事件流、兼容浅色/深色终端的多行实时仪表盘与自适应时长（`s`/`m`/`h`/`d`）显示。
- 支持 `-ldflags` 与 `runtime/debug.ReadBuildInfo()` 版本注入、`Makefile` 多端构建脚本与 GitHub Actions 自动发版流水线。
