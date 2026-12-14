# Tasks

## 1. 引擎与元数据层稳定资源标识（`pkg/dynaget`）

- [x] 1.1 在 `pkg/dynaget/types.go`、`storage.go` 与 `engine.go` 中新增可选 `Options.SourceID`、`MetaFile.SourceID` 与 `Event.SourceID`：指定 `SourceID` 时 `.part.meta` 仅落盘 `source_id` 而不写入带临时签名的 `url`，恢复时按 `SourceID` + 强 `ETag` + `TotalSize` 校验续传（未指定时保持原 `URL` 匹配兼容），运行 `go test -race ./pkg/dynaget/...` 通过
- [x] 1.2 在 `pkg/dynaget/engine_test.go` 新增预签名 URL 变更查询串跨次续传、`.part.meta` 零签名泄露断言以及同 `SourceID` 下服务端 `ETag` 变更自动重下测试，运行 `go test -race -v -run TestPresigned ./pkg/dynaget` 通过

## 2. CLI `--source-id` 与 `--refresh-url-stdin` 管道换链（`cmd/dynaget`）

- [x] 2.1 在 `cmd/dynaget/main.go` 新增 `--source-id` 与 `--refresh-url-stdin` 参数（强制校验 `--refresh-url-stdin` 必须搭配 `--json`），实现 `need_url_refresh` NDJSON 事件输出与带 `30s` 超时 / `ctx` 取消响应的 `stdin` 单行新 URL（支持纯文本或 `{"url":"..."}` / `{"error":"..."}`）读取桥接，并同步更新 `README.md` 与 `CHANGELOG.md`
- [x] 2.2 新增 `cmd/dynaget` 管道换链与参数边界单元测试（覆盖多连接并发 `403` 单飞换链成功、缺少 `--json` 报错、`stdin` EOF/错误中断保留 `.part` 断点），运行 `go test -race ./...` 全量通过

## 3. 规格校验、归档与 `v0.1.1` 发版

- [x] 3.1 运行 `openspec validate --all --strict` 校验通过，完成独立复核后合并增量规格并归档本变更，按仓库规范使用 `wok0088` 身份更新 `VERSION` 为 `0.1.1`、提交并推送 `main` 与 `v0.1.1` 标签
