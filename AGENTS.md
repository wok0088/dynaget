# dynaget 开发指引

Go 语言实现的高速 HTTP(S) 动态分段下载引擎与 CLI 工具，开源发布于 GitHub（`wok0088/dynaget`），采用 MIT 协议。

## 基本规则

- 规格驱动开发：变更需求与技术方案位于本仓库 `openspec/`；提交文档或规格改动前须运行 `openspec validate --all --strict` 验证通过。
- 本仓库说明文件仅保留这一份 `AGENTS.md`，不新增 `CLAUDE.md` 或 `CLAUDE.local.md`。
- 不擅自开始未确认阶段的开发任务；方案改动先更新 OpenSpec 并经负责人验收确认后再动代码。

## Git 身份与提交规范

- 本仓库的 GitHub 提交作者、版权署名与推送身份固定使用 **`wok0088`**。
- 推送或修改远端前须确认 `.git/config` 中的局部 `user.name`、`user.email` 与凭据隔离配置指向 `wok0088`，不因全局 `gh auth switch` 混用其他账号。
- 不向仓库提交私人邮箱、密钥、Token、私有内网配置或系统生成文件（如 `.DS_Store`）。
- 代码注释使用简体中文（UTF-8），不要在代码中写入 emoji。

## 构建与测试

```sh
# 规格严格校验（需 OpenSpec CLI）
openspec validate --all --strict

# 单元测试与并发数据竞争检测（代码阶段启用）
go test -race ./...

# 编译 CLI 二进制（代码阶段启用）
go build ./cmd/dynaget
```

## 本仓库的规矩与工程红线

1. **禁止主动取消删除断点**：无论是用户输入暂停/取消、`Ctrl+C` 还是进程退出，都必须保留 `.part` 和 `.part.meta`；只允许在 `--force`、服务端强 `ETag`/长度变更或本地元数据损坏时清理重下。
2. **禁止直连复用单条 HTTP/2 连接**：启用多连接直连加速时须禁用 ALPN `h2` 协商，确保每条并发流建立独立 HTTP/1.1 TCP 连接；若配置了代理则尊重代理链路。
3. **探测不可强求 `206` 带 `Accept-Ranges`**：如果首连发出带 `Range` 的探测请求并返回 `206 Partial Content` 与合法 `Content-Range` 总长，直接认定支持范围请求。
4. **动态劈半防覆盖**：调度器缩小活跃分段的 `End` 边界后，原连接在读取循环中必须校验最新 `End` 截断超界字节并立即退出，防止多协程重叠覆盖写盘。
5. **优选 IP 仅在确认适用时生效**：禁止默认对任意域名盲扫特定厂商 IP 段；开启 `--auto-prefer` 时也只应在低速且响应头包含 `server: cloudflare` 且经小 `Range` 校验可用的情况下切换，验证失败必须无阻塞回退原连接。
