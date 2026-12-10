# dynaget

一个使用 Go 实现的高速 HTTP(S) 动态分段下载引擎与命令行工具，参考 Neat Download Manager（NDM）的动态分段与断点恢复设计，同时针对跨网慢速节点与工程化嵌入场景做了增强。

> 当前状态：已完成 OpenSpec 核心规格设计、架构图谱与终端视觉原型（见 `openspec/changes/initial-ndm-core-engine/` 与 [终端交互原型](docs/prototypes/cli-terminal-prototype.html)），待验收确认后进入编码开发阶段。

## 规划核心特性

- **动态分段与慢流接管（Dynamic Segmentation）**：首连接探测后扩展并发（默认 8 连接），空闲连接自动对半切分并接管剩余字节最多的慢连接尾部。
- **单 `.part` 并发偏移直写与精细断点**：零最后合并开销；按每段精确字节偏移持久化，主动停止或异常中止均保留半包进度，重启零浪费续传。
- **工程与网络增强**：
  - 域名多候选 IP 并发探测择优与失败切换（保留原 `Host` 与 TLS SNI）；
  - 可选 Cloudflare 节点识别（基于响应头 `server: cloudflare`）与慢速轻量 CIDR 抽样优选、本地缓存；
  - 独立 HTTP/1.1 多连接开关、系统代理兼容、`401`/`403` 过期签名链接刷新回调、多等效镜像备用源切换与 `SHA-256` 校验；
  - `--json` 结构化进度流输出，便于跨语言客户端子进程集成。

## 开源协议

[MIT](LICENSE)
