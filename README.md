# KeymasterAPIProtocol

Keymaster 后台业务 API v1 的独立协议项目：现行消息规范与 Go／TypeScript 双 SDK。不绑定 CLI、数据库或私钥实现；不含后台业务、消息总线实现、Session 与三级回退。

- Go module：`github.com/bsv8/KeymasterAPIProtocol`，包 `kmapi`
  （`go test ./...`）
- npm 包：`keymaster-api-protocol`（`typescript/`，
  `pnpm run typecheck && pnpm run build && pnpm test`）
- 真值：`spec/protocol.yaml`；DTO、方法映射与协议常量由 `tools/gen` 派生
  （`kmapi/types.gen.go`、`kmapi/methods.gen.go`、`typescript/src/types.gen.ts`、`typescript/src/methods.gen.ts`，禁止手工修改）
- 规范正文见 `docs/协议.md`
  （快照+序号+实例 ID，重连即重取快照，不承诺历史重放）。
- 跨语言固定向量在工程仓 `parity/KeymasterAPIProtocol/`，
  命令为 `parity:keymaster-api-protocol`

当前双语言版本为 `0.4.0`，Go 标签为 `v0.4.0`，npm 包为 `keymaster-api-protocol@0.4.0`。

`0.4.0` 新增链上供应商设置：`Settings.chainRoutes`／`SettingsUpdate.chainRoutes` 双网每行供应商选择，`settings.chain.list` 能力目录，`settings.chain.probeRow` 单行测速（只测一行、daemon 出口、不改变已选供应商）。

`0.3.0` 新增 `sell.sessions.list` 售卖会话历史：只读按会话返回会话内交付（免费池外交付、付费待付款、付费已收款）与 Kind1 报价金额（种子价／块价／末项价，解析失败为空串），池金额由开池资金交易中池输出得出（无池时为空）；仅返回根目录相对路径。

`0.2.0` 硬切换：删除 `connect.market.*`、`connect.deployment.*` 与
`connect.directory.*`（钱包不再同步市场目录、不再为 Files 应用启动
loopback HTTP 站点）；新增 `connect.launcher.list/remove` 启动历史与
`connect.files.prepare/chunk/finish/abort` 沙箱实例文件传输。
`connect.launch.issue` 去除 `deploymentId`，仅服务 URL 钱包主动启动。Go 与 TypeScript 由同一 `spec/protocol.yaml` 生成，产品应精确引用同一正式版本。

`0.1.8` 移除直播发布 `width`／`height`：单媒体节目单以 fMP4 为准，不再传输分辨率。

`0.1.7` 新增 Aunel 直播发布方法 `live.publish.begin`／`append`／`finish`／`abort`：`begin` 从解锁的发布钱包创建并广播直播节目，`cover` 附件为封面；`append` 按顺序写入 fMP4，`media` 附件为输入字节；`finish` 关闭输入、写入 END 并登记可售归档；`abort` 中止媒体输入并释放会话。

`wallet.import` 为无密码导入，只接收 `keyMaterial` 和 `network`；源格式解析、标签和重新加密留给 Web，后续解锁使用已有方法。TS 便利方法为 `walletImport(keyMaterial, network)`。

CLI Web 的全局应用打开方式通过 `Settings.applicationOpenMode` / `SettingsUpdate.applicationOpenMode` 传递（`iframe` / `popup`）。

## 布局

```text
spec/protocol.yaml      契约真值（v1 消息外壳/方法/参数/结果/错误/事件/限制）
docs/协议.md            订阅恢复与传输规范正文
tools/gen/              生成器（spec 子集 → Go + TS 类型/方法/常量，可重复运行）
kmapi/                  Go SDK（生成类型/方法 + 手写传输/编解码/校验/客户端）
typescript/src/         TS SDK（生成类型/方法 + 手写传输/编解码/校验/客户端）
```

## 生成

```sh
cd tools/gen && go run . ../../spec/protocol.yaml ../../kmapi/types.gen.go ../../typescript/src/types.gen.ts
```

## Go

```sh
go test ./...
```

`kmapi.NewWS(url)`：外部后台走 WebSocket（`/api/ws`），内嵌后台由产品注入进程内 transport，共用同一分派器语义。订阅只恢复原地址，不执行三级回退。有副作用的调用发送后失去响应结果未知，SDK 不自动重发。

## TypeScript

```sh
cd typescript && pnpm install
pnpm run typecheck && pnpm run build && pnpm test
```

TS 经 WebSocket 工作，不依赖 React；单读取循环、串行写入、并发请求关联、超时/取消/关闭清理。

## Go 二进制调用

WS、进程内与 `UnifiedClient` 均提供 `CallWithBinary(ctx, method, params, attachments)`；返回 `CallResult{Result, Attachments}`。WS 连接读取上限按 `BinarySingleMaxBytes + 64 KiB` 设置，控制消息仍逐条受 `JSONControlMaxBytes` 限制。连接关闭信号由连接级共享 channel 一次性关闭，请求等待不创建轮询 goroutine。
