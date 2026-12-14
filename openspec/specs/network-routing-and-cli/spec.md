# network-routing-and-cli Specification

## Purpose

定义下载引擎的自定义优选节点 IP 解析、HTTP/1.1 独立连接与系统代理兼容、多等效源自动降级切换、以及供本地测试和上层桌面软件嵌入使用的 CLI 命令行与结构化输出规范。

## Requirements

### Requirement: 候选节点 IP 探测择优、故障切换与证书校验
系统 SHALL 支持基于系统 DNS 返回的多 IP 记录或调用方传入的候选节点 IP 列表，在内部并发探测可用性与延迟并择优建立连接，同时保持原始 HTTP `Host` 头与 TLS SNI 证书校验；当某个节点 IP 建连失败或持续低速时 SHALL 自动切换池内其他候选 IP。

#### Scenario: 多候选 IP 探测择优并校验原域名证书
- **WHEN** 调用方为目标域名配置了一个或多个候选 IP，或域名 DNS 返回多个可用 IP
- **THEN** 系统内部并发探测候选 IP 并选择最快可用 IP 发起连接，同时使用原始域名作为 TLS ServerName 校验服务端证书并携带原 `Host` 头

### Requirement: 单节点 IP 异常故障切换
当选定的候选节点 IP 连续失败或出现异常时，系统 SHALL 自动从候选 IP 池切换至其他可用节点继续传输。

#### Scenario: 单节点 IP 异常时自动切换下一候选 IP
- **WHEN** 当前选定的候选 IP 在运行中连续发生连接超时或失败，且候选池中存在其他可用 IP
- **THEN** 系统自动剔除异常 IP 并切换至下一候选 IP 继续发起分段请求

### Requirement: 慢速 Cloudflare 资源自动轻量优选与本地缓存
当启用自动节点优选且处于直连模式时，系统 SHALL 仅在响应头确认为 Cloudflare 节点且初始下载速度低于预设阈值时，触发轻量公开 CIDR 抽样优选并将可用 IP 缓存到本地。

#### Scenario: 初始高速或非 Cloudflare 资源不触发额外抽样
- **WHEN** 启用自动节点优选但首连/初始下载速度达到正常阈值，或服务端响应头不包含 `server: cloudflare`
- **THEN** 系统不执行额外的 CIDR 抽样探测，零延迟直接按当前通道继续并发下载

#### Scenario: 慢速 Cloudflare 资源触发轻量抽样并缓存复用
- **WHEN** 启用自动节点优选且未启用代理，服务端响应头包含 `server: cloudflare` 且初始速率低于阈值（如 500 KiB/s）
- **THEN** 系统从内置公开网段随机抽样并发测握手、选取延迟最低的前数个 IP 向目标 URL 发送小 `Range` 探测实际吞吐，切换至最快可用 IP 继续下载并将结果写入本地缓存供后续任务优先使用

#### Scenario: 抽样节点小 Range 探测均不可用时安全回退
- **WHEN** 抽样筛选出的候选 IP 对目标 URL 发送小 `Range` 验证请求全部失败（如非代理可覆盖的专用存储端点）
- **THEN** 系统自动放弃该次节点替换并保持原有连接继续下载，不中断或报错退出

### Requirement: 独立连接控制与代理路径尊重
系统 SHALL 在直连模式支持强制独立 HTTP/1.1 连接以避免多并发请求被 HTTP/2 复用为单条连接，并在用户或调用方指定代理时走代理链路。

#### Scenario: 直连模式启用独立多连接
- **WHEN** 未配置代理且启用独立多连接策略发起并发下载
- **THEN** 系统禁止复用单条 HTTP/2 连接，为多个活跃分段各自建立独立 HTTP/1.1 TCP 通道传输

#### Scenario: 配置显式代理或遵循环境代理
- **WHEN** 调用方配置了 HTTP/SOCKS 代理地址或启用系统代理模式
- **THEN** 系统通过代理发送下载请求而不私自绕过代理直连目标 IP

### Requirement: 备用源降级续传
系统 SHALL 支持传入多个指向同一资源的等效镜像 URL，并在主源不可用或持续过慢时无缝切换至备用源继续断点续传。

#### Scenario: 主源持续低于速度阈值时切换备用源
- **WHEN** 主下载地址全部候选连接持续报错，或平均下行速率在宽限时间内持续低于配置的速度下限，且调用方配置了备用源 URL
- **THEN** 系统切换至备用源 URL，在核对 `Content-Length` 与强 `ETag` 一致后沿用既有断点继续下载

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
