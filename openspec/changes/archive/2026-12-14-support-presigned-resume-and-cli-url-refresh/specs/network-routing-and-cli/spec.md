## MODIFIED Requirements

### Requirement: CLI 命令行与结构化进度输出
系统 MUST 提供独立可执行的 `dynaget` CLI 工具，支持常用下载参数、`--source-id` 稳定断点标识、机器可读的 `--json` NDJSON 事件流输出，以及配合 `--json` 使用的 `--refresh-url-stdin` 标准输入管道换链握手，以便外部进程安全集成限时签名资源下载。

#### Scenario: 交互终端执行默认并发下载
- **WHEN** 用户执行 `dynaget` 并传入有效 HTTPS 下载地址及输出路径
- **THEN** 终端使用默认 8 并发执行动态分段下载，实时刷新总进度、当前速度与剩余时间，并在完成后以退出码 0 退出

#### Scenario: 启用 JSON 事件输出模式供外部进程消费
- **WHEN** 调用方以 `--json` 参数启动 `dynaget`
- **THEN** 工具向标准输出持续输出包含下载字节数、总字节数、实时速率、活跃连接数与最终结果状态（完成/失败/取消）的 JSON 行记录

#### Scenario: JSON 子进程模式通过标准输入管道刷新过期签名链接
- **WHEN** 调用方以 `--json --refresh-url-stdin`（及可选 `--source-id`）启动 `dynaget`，且下载中途多个并发分段收到 HTTP `401` 或 `403`
- **THEN** `dynaget` 单飞合并刷新请求，向 `stdout` 输出一行 `need_url_refresh` JSON 事件并从 `stdin` 读取一行新签名 URL，核对强 `ETag` 与总大小未变后切换活跃源继续下载至完成并以退出码 `0` 退出

#### Scenario: 参数组合非法或管道未提供有效新链接时的安全失败
- **WHEN** 调用方未开启 `--json` 却传入 `--refresh-url-stdin`，或在收到 `need_url_refresh` 后关闭 `stdin`、超时未响应、返回指向不同文件的新链接
- **THEN** 非法参数组合立即以退出码 `1` 报错拒绝启动；运行期换链失败时系统保留已落盘的有效 `.part` 与 `.part.meta` 进度，输出 `failed` 事件并以退出码 `1` 退出
