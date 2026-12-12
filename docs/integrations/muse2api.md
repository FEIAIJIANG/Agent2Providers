# Muse2API 原生 Provider 接入方案

状态：源码盘点完成；设计基线已校正；尚未实现 Provider、尚未编译或真实账号验收。

目标分支：`feat/muse-native-provider`

上游：
- Agent2Providers：`ProvidersPlugin/Agent2Providers`（本仓库 Fork）。
- Muse2API：`czg86389-hub/muse2api`。

## 1. 已核实的宿主架构（重要更正）

本仓库当前的插件不是 WASM。它是一个独立原生可执行文件，由 Agent2API 启动，通过 stdin/stdout 的 JSON 行 RPC 通信。实现入口是 `crates/providers/src/main.rs`，Provider 契约位于 `crates/provider-sdk/src/provider.rs`，账号与宿主回调位于 `crates/provider-sdk/src/ctx.rs`。

新增提供商的常规改动范围：
1. `crates/providers/src/providers/muse/` 新增 Rust 实现；
2. `crates/providers/src/providers/mod.rs` 注册模块与实例；
3. `crates/providers/Cargo.toml` 增加 feature；
4. `pack.json` 增加 provider 元数据；
5. 为新能力补充测试与平台构建验证。

Provider SDK 已提供：
- `Provider::conversation` / `build_chat`：聊天与 SSE；
- `supports_image_generation` / `build_image` / `build_image_edit`：图片入口；
- `normalize_account`、`account_view`、`account_identity`、登录回调；
- `PluginCtx::store_get/store_list/store_update`：宿主管理的账号凭证存储；
- `settings_schema`、`admin_action`、`native_helpers/native_call`；
- `shutdown`：进程退出前清理自有资源。

不能把旧方案中的 `wasm.json`、WASM SDK 或 WASM 宿主 ABI 当作本仓库的实现前提。

## 2. Muse2API 源码盘点

Muse2API 当前为 Python 服务，核心文件与职责：
- `app.py`：FastAPI 路由、OpenAI Chat / Responses / Anthropic Messages、Images、Videos、媒体路由、管理 API、账号轮转与后台保活。
- `engine.py`：Muse 网页交互、CDP、浏览器上下文隔离、素材上传、生成流程、Session 续期与 VM 唤醒。
- `cdp.py`：Chrome DevTools Protocol WebSocket 客户端。
- `store.py`：JSON 账号、任务存储，账号启停/轮转/标签/代理/健康信息。
- `config.py`、`proxy.py`：运行配置、账号代理和 SOCKS5 支持。
- `admin.html`、`web/`：管理页面、任务与媒体 UI。
- `extension/`：Chrome Cookie 导入扩展。
- `thumbnails.py`：媒体缩略图处理。

Muse 并非普通 HTTP API 代理。核心生成流程会启动/连接 Chromium，建立 CDP WebSocket，创建独立 BrowserContext，注入账号 Cookie，在网页中操作并上传素材；账号间必须保持浏览器上下文和 Cookie 隔离。

Muse README 还明确说明：
- Chat Completions、Responses、Anthropic Messages 目前是纯文本兼容；Anthropic / Responses 不提供结构化工具调用闭环。
- Images generations / edits 支持参考素材。
- Videos 是异步任务：创建任务、轮询状态、下载内容。
- Session 检查、Cookie 轮换、VM 唤醒是不同状态；只能保存上游真实返回的新 Cookie，不得凭检查成功虚增有效期。
- 账号代理失败不能静默回退直连。
- 媒体资源有独立持久化、下载与缩略图流程。

## 3. 目标实现架构

### 3.1 原生 Rust Provider

先以独立 `muse` provider 接入现有 SDK。建议初始能力只申报有真实实现的部分：
- 账号凭证规范化、稳定身份、脱敏账号视图；
- 会话式聊天与 SSE；
- 通过 `PluginCtx` 读写账号凭证，并使用 compare-and-set 语义避免并发刷新覆盖；
- 明确区分网络失败、代理失败、上游认证失败、工作区未分配和生成过载。

不能在未实现前申报图片、视频、自动续期、余额、签到等能力。

### 3.2 Chromium / CDP Runtime

由于 Muse 的核心流程依赖 Chromium，Rust Provider 需要一个进程内受控 Runtime，或经评估后采用随包分发的辅助可执行文件。它至少要负责：
- 浏览器发现/启动、CDP 连接和进程回收；
- 每账号独立 BrowserContext，按任务隔离页面与下载目录；
- Cookie 注入前清空上下文旧 Cookie，结束后销毁 BrowserContext；
- 账号代理与浏览器流量一致；代理不可用时失败关闭；
- WebSocket、页面操作、素材上传/下载、任务取消与超时；
- `shutdown` 时关闭页面、上下文和浏览器子进程。

SDK 的 `native_helpers/native_call` 是宿主注册的辅助能力通道，不能未经核实就假定它等于任意 Chromium 管理 API。第一阶段应优先在 Provider 自己的原生进程中实现 Runtime，并核对 Agent2API 对插件进程的运行、数据目录和子进程生命周期约束。

跨平台重点：
- Windows：Chrome/Edge 可执行文件发现、进程树清理、路径与权限；
- macOS：应用包路径、签名/隔离属性、Apple Silicon 与 Intel；
- Linux：系统 Chromium/Chrome 路径、无头依赖与沙箱参数；
- Docker：浏览器二进制、字体、共享库、sandbox 与非 root 运行配置。

不得假设目标机器已安装浏览器；必须提供清晰的检测与安装/配置错误，不得静默下载并执行未经验证的浏览器二进制。

### 3.3 协议能力缺口

现有 Provider trait 有聊天和图片入口，但从当前 SDK 契约未发现与 Muse 完整异步视频 API 对等的标准任务创建/查询/取消/内容下载接口，也没有直接等价于 Muse 管理后台的通用页面系统。

因此：
- Chat：可先通过 `conversation` 实现；
- Images：可评估通过 `build_image/build_image_edit` 接入，但需先确认请求/响应资源形状与媒体持久化语义；
- Videos：需要先检查 Agent2API 网关 HTTP 路由和协议是否已有可复用的异步任务契约；若没有，必须先设计网关与 Provider SDK 的兼容扩展，不能把任务轮询伪装成同步聊天；
- Muse 管理功能：优先映射到通用账号管理、Provider settings 和受控 `admin_action`。无法表达的任务/媒体 UI 需要单独提出跨端 UI 契约，不能把旧 FastAPI 管理服务器原样嵌进插件。

## 4. Muse 功能迁移矩阵

| Muse 能力 | 目标位置 | 状态 |
|---|---|---|
| 多账号、标签、启停、删除 | Agent2API 通用账号与 Provider secret/public | 待实现 |
| Cookie / 过期时间 | 加密 secret、脱敏 public view、CAS 更新 | 待实现 |
| 账号亲和、轮转、并发锁 | Provider Runtime 与网关账号调度协作 | 待设计 |
| Session 检查、Cookie 轮换、VM 唤醒 | 原生 Runtime；严格按真实响应写回 | 待实现 |
| Chat Completions / Responses | conversation / SSE | 待实现 |
| Anthropic Messages | 先保持 Muse 现有纯文本边界 | 待实现 |
| 图片生成 / 编辑 | Provider image hooks 与宿主资源 | 待实现 |
| 视频任务 / 取片 | 需确认并扩展网关异步任务契约 | 阻塞 |
| 媒体库、MP4 / WebP、缩略图 | 宿主资源存储与跨端媒体 UI | 待设计 |
| HTTP / SOCKS5 账号代理 | 网关解析代理 + Runtime 同路由 | 待实现 |
| Chrome 一键导号 | 授权的桌面导入/扩展兼容流程 | 待设计 |
| Muse 管理页、任务页、调试页 | 通用账号/settings/admin action 或新增 UI 契约 | 待设计 |
| Muse 自更新 | 不迁移任意远程代码更新；使用 Agent2API 插件发布机制 | 不迁移 |

## 5. 安全与数据原则

1. Cookie、Session、代理密码只进入 secret；日志、错误、账号 public view 不得泄露。
2. Cookie 轮换与 Session 健康确认分开处理；只有上游实际返回的新值才可写入。
3. 更新凭证必须比较原值，防止并发任务覆盖较新的 Cookie。
4. 代理失败必须失败关闭；不得静默直连。
5. 参考素材 URL 下载需要防 SSRF；默认拒绝 localhost、私网、链路本地和云元数据地址，并逐跳验证重定向。
6. 上传素材必须校验文件签名、MIME、大小、总量与视频时长。
7. 任务需具备幂等标识、取消、超时、并发限制、结果清理；未知结果不得盲目重放副作用操作。
8. 保留 Muse MIT 版权与许可证声明；Agent2Providers 为 AGPL-3.0。整合分发前核对依赖与衍生作品的许可证义务。

## 6. 实施顺序

### Phase 0 — 证据与接口盘点（当前阶段）
- 阅读 Muse app / engine / CDP / store / config / proxy / tests。
- 对照 Provider SDK 与 Agent2API 网关，确定真实可复用的请求、账号、代理、资源、管理契约。
- 建立 Chromium Runtime 生命周期与跨平台依赖清单。
- 确认视频任务协议缺口及媒体资源 UI 方案。

### Phase 1 — 最小可用 Provider
- 增加 `muse` 模块、feature、registry、pack 元数据。
- 实现账号导入、身份去重、脱敏视图和 CAS 凭证更新。
- 完成 Chromium Runtime 的最小启动/隔离/关闭测试。
- 先接通一个可验证的文本对话链路；不虚报未完成能力。

### Phase 2 — 图片与素材
- 接通素材上传、图片生成/编辑、结果资源持久化。
- 增加文件类型、安全边界、限额和清理测试。

### Phase 3 — 视频与管理功能
- 完成异步视频任务协议（必要时先改网关与 SDK）。
- 接通任务状态、取消、取片和媒体 UI。
- 迁移账号代理管理、健康检查、保活与桌面 Cookie 导入。

### Phase 4 — 跨平台验收
- Windows、Linux、macOS、Docker 分别构建和运行。
- 覆盖浏览器发现、CDP、进程回收、账号隔离、代理失败关闭、取消、重启恢复。
- 使用明确授权的测试账号验收；未执行的测试必须标为未验收。

## 7. 当前状态

- Fork 可访问且已确认 push 权限。
- 工作分支 `feat/muse-native-provider` 已创建。
- 已完成 Agent2Providers SDK 与 Muse2API 关键源码的初步盘点。
- 本文档是实施方案，不代表 Provider 代码、浏览器 Runtime、图片/视频功能已实现。
