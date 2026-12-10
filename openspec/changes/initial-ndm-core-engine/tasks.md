# Tasks

> 注意：以下任务清单需在负责人审阅并确认本 OpenSpec 变更（`proposal.md`、`specs/`、`design.md`）后再开始编码实现。

## 1. 仓库初始化与工程骨架

- [ ] 1.1 创建 Go 模块（`go.mod`，Go 1.22+，按效果需要引入必要第三方库）、`MIT` 协议 `LICENSE` 文件、`README.md` 与基础包结构（`pkg/dynaget`、`cmd/dynaget`），运行 `go build ./...` 验证编译通过
- [x] 1.2 补充仓库级规范文档（`.gitignore` 与仓库 `AGENTS.md`）并调整 `LICENSE` 署名为 `wok0088`，运行 `openspec validate --all --strict` 验证仓库规格校验通过

## 2. 断点落盘与元数据管理

- [ ] 2.1 实现 `.part` 并发偏移直写文件封装与 `.part.meta`（强 `ETag`、总长、各段 `[Start, Current, End]`）原子读写，确保主动取消不清理已有半包，并通过 `go test -race ./pkg/dynaget -run TestMetaAndPartialFile` 验证并发写入与异常元数据清理正确
- [ ] 2.2 实现完成态 `SHA-256` 校验与原子重命名逻辑，并通过单元测试验证摘要一致时重命名成品、不一致时报错且不产出成品文件

## 3. 核心动态分段引擎（NDM 算法复刻）

- [ ] 3.1 实现首连接探测（读取 `Content-Length`、强 `ETag`、`Accept-Ranges`）及不支持分段时的单流回退逻辑，通过 `httptest` 单元测试验证 Range 与非 Range 两种源站响应均正确落盘
- [ ] 3.2 实现默认 8 并发渐进调度器与动态对半切分接管逻辑（剩余大于 `2 MiB` 时劈半接管、截断防越界写入），通过人为慢连接模拟单测验证整体耗时明显缩短且 `go test -race` 零数据竞争
- [ ] 3.3 实现单段原地断点重试、10 秒滑动窗口连续失败并发减半退避、以及运行期动态限速与并发上限调整，通过断连/限流模拟单测验证正常降级收敛到 1 并发仍可下完
- [ ] 3.4 实现主动取消与重启动续传验证测试，断言取消保留 `.part`/`.part.meta` 且重启时 `httptest` 服务端收到的 `Range` 请求总字节数严格等于未完成字节数，同时覆盖 `ETag` 变更自动重下逻辑

## 4. 网络路由扩展、刷新回调与多源切换

- [ ] 4.1 实现指定域名多候选 IP 与系统 DNS 多记录的并发探测择优、故障切换 `DialContext`（保留原 `Host` 与 TLS SNI 证书校验）以及直连强制 HTTP/1.1 独立连接策略，并通过本地自签 TLS `httptest` 服务端测试验证 IP 择优、故障切换和 SNI 校验生效
- [ ] 4.2 实现 `401`/`403` 过期 URL 刷新回调（单飞防重复刷新）及多镜像备用源切换续传，通过模拟链接失效和低速切源测试验证不断点续传成功
- [ ] 4.3 实现内置 Cloudflare 25 条公开 CIDR 轻量抽样探针（响应头 `server: cloudflare` 识别 + 低速阈值触发 + 目标 URL 小 `Range` 吞吐筛选 + 本地缓存及全失败回退），通过模拟响应头与不可用候选 IP 回退测试验证逻辑正确

## 5. CLI 工具与实测验证

- [ ] 5.1 实现 `cmd/dynaget` 命令行工具（支持 `-o` 输出路径、`-n` 并发数、`-resolve` 优选 IP 映射、`--proxy`、`--sha256`、`--limit` 限速、`--force` 及 `--json` 事件流），编写 CLI 集成测试验证正常下载、JSON 行格式输出及 Ctrl+C 中断续传退出码
- [ ] 5.2 使用真实目标地址 `https://dl.aiflow.best/updates/releases/0.2.19-xy.beta.16/mac-arm64/xy-0.2.19-xy.beta.16-mac-arm64.dmg` 进行本地下载与断网续传实测，与 `curl` 单线程对比下载速率，校验文件 `ETag` 与完整性并更新 README 实测说明

## Workflow follow-up

- 所有任务完成、本地测试与真实地址验收通过后，使用 `openspec archive initial-ndm-core-engine` 将本次变更归档为主规格。
