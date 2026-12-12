# Muse2API WASM Provider + 受控浏览器 Runtime 接入方案

状态：Phase 0 源码盘点已完成；WASM 账号导入骨架已提交；账号单元测试与 wasm32 编译检查已通过 CI（run 48926203349）。Chromium、聊天、图片和视频尚未实现。

工作分支：`feat/muse-native-provider`

上游：
- Agent2Providers：`ProvidersPlugin/Agent2Providers`
- Muse2API：`czg86389-hub/muse2api`

## 1. 架构结论

Agent2Providers 仓库同时包含两类实现：
- `crates/providers`：旧的原生 Provider 进程包，使用 stdin/stdout JSON-RPC 和 `agent2api-provider-sdk`；
- `wasm/<provider>`：Agent2API 当前正式提供商插件形态，目标为 `wasm32-unknown-unknown`，由 `agent2api-wasm-sdk` 和宿主能力清单控制。

Agent2API 的 `docs/provider-plugins.md` 与本仓库 `docs/writing-provider-plugin.md` 明确规定新 Provider 使用独立 WASM 包。WASM 无 WASI，不能直接启动 Chromium、读本机文件或任意建立套接字。

因此目标结构确定为：

1. **WASM Muse Provider**：账号规范化、Cookie secret/public 投影、模型/聊天/图片/视频协议适配。
2. **受控原生浏览器辅助能力**：管理 Chromium、CDP、BrowserContext、Cookie 注入、网页操作和媒体下载。
3. **Agent2API 宿主任务与资源接口**：持久化视频任务状态、取消任务、保存并分块交付媒体结果。

### 1.1 已核实的原生辅助程序调用契约

当前宿主代码与 SDK 已有这条调用链，不需要另造 IPC 协议：
- Muse WASM 的 `wasm.json` 声明 `requires: ["native.helpers.v1"]`，并通过 `helpers` 字段声明 `muse.browser.v1`。
- 原生辅助执行体是实现 `agent2api-provider-sdk::Provider` 的独立进程 Provider；通过 `native_helpers()` 声明 helper ID 和 operation 白名单，再由 `native_call()` 执行具体操作。
- 宿主先核对调用方包摘要，再要求用户明确授权；授权记录固定辅助包版本、摘要和获准 operation。任一包内容或版本变化都需要重新授权。
- 每次调用还会核对 helper 的实时声明和 operation 白名单；单次请求/响应受 256 KiB 限制，不能在这里传输图片或视频字节。

实施决定：浏览器执行体先作为现有原生 Provider 包中的独立 `muse-runtime` Provider 加入，避免新增第二套原生包分发与跨平台构建流程。它只提供 `muse.browser.v1`，不提供聊天、账号登录或模型能力；Muse WASM 仍是唯一面向用户的 Muse Provider。后续若 UI 暴露内部 helper Provider 造成混淆，再将 helper-only 包隐藏能力作为宿主改动单独处理。

不把 Python FastAPI 服务作为运行时依赖，也不把 Chromium 塞进 WASM。

## 2. Muse 源码事实

Muse2API 是网页自动化服务，而非普通 HTTP 反代：
- `app.py`：OpenAI Chat / Responses / Anthropic Messages、Images、Videos、管理路由、账号轮转与后台任务。
- `engine.py`：Chromium/CDP、独立 BrowserContext、Cookie 注入与读取、素材上传、生成流程、Session 续期和 VM 唤醒。
- `cdp.py`：CDP WebSocket 客户端。
- `store.py`：JSON 账号和任务存储。
- `proxy.py`：HTTP / SOCKS5 代理与认证转发。
- `web/`、`admin.html`：管理页面、任务和媒体 UI。
- `extension/`：Chrome Cookie 导入扩展。
- `thumbnails.py`：媒体缩略图处理。

已核实的关键规则：
- Muse 的必要会话 Cookie 是 `hatch_sess`。
- 账号代理与 Cookie 健康是两种状态；HTTP 407 / 代理断连不能判为 Cookie 失效。
- BrowserContext 按账号隔离，切换账号不能复用带有上一账号 Cookie 的共享上下文。
- 代理失败不得静默直连。
- Cookie 轮换只保存上游真实返回的新 Cookie；Session 检查成功不能虚增 Cookie 有效期。
- Chat / Responses / Anthropic 当前主要是纯文本兼容，不宣称结构化工具调用闭环。
- 图片生成 / 编辑支持参考素材。
- 视频是异步任务：提交、轮询、取回内容；Muse 还提供任务结果下载路由。

## 3. 浏览器 Runtime 的实现选择与宿主阻塞

**最新源码核对后的重要修正：目前不能直接把 `native.helpers.v1` 当作已向第三方 Muse 插件开放的接口。**

已核实的事实：
- Agent2Providers 的 `crates/providers` 是旧式独立原生 Provider 进程包，使用 `agent2api-provider-sdk` 的 `Provider` trait 和 stdin/stdout JSON-RPC；它不是 WASM 插件可调用的 Native Helper 服务。
- 该 SDK 的 `PluginCtx` 暴露账号、代理、设置和台账回调，但 `Provider` trait / SDK 当前没有 `native_helpers()` 或 `native_call()` 这样的 helper 注册与调用入口。
- Agent2API 的第三方 Provider 插件指南将 Provider 定义为 `wasm32-unknown-unknown` 沙箱包，并明确将部分本机凭据、Cookie 文件和官方 CLI 桥接能力列为官方保留能力。不能仅凭文档里出现 Native Helper 概念，就推断社区插件已获准使用。
- 因此，单独在 `crates/providers` 增加一个 `muse-runtime` 原生 Provider，并不能让 `wasm/muse` 自动调用它；这样做会制造两个无法互通的插件入口。

### 必须先补齐的宿主契约

正确路径是先为 Agent2API 增加一项**明确向第三方开放、可用户授权的受限 Native Helper 宿主能力**，再实现 Muse Runtime。建议能力名暂定 `native.helpers.v1`，helper ID 固定为 `muse.browser.v1`。

宿主能力的最低要求：
- WASM 清单声明固定 helper ID；宿主安装/启用时显示权限说明，由用户明确授权。
- helper 绑定包 ID、版本、内容 digest 与允许的调用方 provider，不能被其他插件借用。
- 只允许结构化 operation：检测浏览器、启动/停止运行时、创建/销毁账号 BrowserContext、执行固定 Muse 页面流程、读取任务状态、取消任务、分块读取媒体。
- 不提供 shell、任意文件路径、任意 JavaScript、任意 URL 或任意进程启动接口。
- 宿主向 helper 提供最小化的账号 secret 与已解析代理；helper 不得自行枚举其他 provider 的账号。
- 账号上下文、Cookie jar、下载目录、代理出口严格隔离；代理失败必须失败关闭。
- 支持取消、超时、并发限制、崩溃回收、日志脱敏和宿主重启后的资源清理。
- 大文件走宿主资源句柄/分块接口，不能依赖一次 JSON helper 调用承载媒体字节。

在宿主能力正式开放前，**不实现一个无法被 WASM 调用的孤立原生进程，也不把 Muse 降级为普通 HTTP Provider**。先提交宿主协议提案和测试要求；待宿主 API 可用后，再在本仓库实现 helper 与 WASM 适配。

Runtime 必须做到：
- 每账号独立 BrowserContext、下载目录和代理出口；
- Cookie 注入前清空上下文 Cookie；结束时销毁 context 和页面；
- 账号代理解析失败或认证失败时失败关闭；
- 浏览器进程、CDP 连接、代理 relay 均可取消和回收；
- 日志与错误不得包含 Cookie、代理密码、完整媒体 URL 或敏感页面内容；
- 浏览器版本发现、启动参数、进程回收在 Windows / macOS / Linux / Docker 上有一致契约。

大媒体不能通过一次普通 `native_call` 返回（宿主 helper 请求/响应有 256 KiB 限制）。图片/视频需要分块媒体资源通道或宿主资源句柄，不能把 Base64 大文件塞进 JSON。

## 4. 视频任务接口判断

已检查 Agent2API 当前代码：
- `/api/plugin-tasks` 和 `tasks.v1` 是 WASM 插件声明的周期后台任务（签到、维护等），不是用户发起的生成任务 API。
- `/api/task-jobs` 管理的是定时任务实例和运行记录，也不是 OpenAI Videos 的任务状态接口。
- `core/upstream/image_tasks.rs` 是图片上游异步轮询逻辑，不是通用视频任务服务。
- `http.managed-task.v1` / `managed_task.rs` 是受固定声明约束的 MonkeyCode 对话任务生命周期（创建、观察、读取、状态、关闭），不是任意 Provider 的视频任务接口。
- 当前 WASM SDK 有 `tasks.v1`，但没有与 Muse `POST /v1/videos`、`GET /v1/videos/{id}`、`GET /content` 等价的 Provider 级异步视频任务契约。

结论：**Agent2API 目前没有可直接复用的 Provider 视频任务 API。** 不能把 `tasks.v1` 误当成视频任务系统。

需要设计新增的宿主契约（暂定 `provider.media-tasks.v1`）：
1. 提交任务并生成宿主任务 ID；
2. 持久化 provider、账号、上游 task ID、状态、创建时间和幂等键；
3. 查询状态不重复提交上游生成；
4. 支持取消与明确的终态；
5. 结果通过宿主资源句柄/Range 下载提供，不把视频字节放进 WASM 消息；
6. 宿主重启后任务状态可恢复；未知上游状态不得盲目重放有副作用的提交请求。

## 5. 当前已提交的代码

新增 WASM 包目录：`wasm/muse/`
- `Cargo.toml`、`pack.json`、`wasm.json`、`assets/logo.svg`
- `src/lib.rs`：Provider 入口，明确关闭 chat / images / videos 能力；
- `src/account.rs`：本地 Cookie 字符串 / JSON / Base64 文本导入，要求 `hatch_sess`，限制大小与数量，公开视图不回显 Cookie。

账号导入只做格式检查，不访问 Muse，不代表 Cookie 已经有效。没有稳定 Muse 用户 ID 时不伪造稳定身份。桌面一键导号、在线验证和 Cookie 自动轮换仍未实现。

## 6. 功能迁移矩阵

| Muse 功能 | 目标实现 | 状态 |
|---|---|---|
| Cookie 手工 / 文件导入 | WASM account.normalize | 已通过单元测试与 wasm32 编译检查；尚未端到端验收 |
| Cookie secret 与脱敏 public | Agent2API 加密账号存储 | 已接入接口形态，未运行验收 |
| 多账号与标签、启停、删除 | Agent2API 通用账号 UI | 可复用，待端到端验证 |
| 每账号 BrowserContext | 原生 `muse.browser.v1` helper | 待实现 |
| 每账号 HTTP / SOCKS5 代理 | helper 从宿主账号记录取代理；失败关闭 | 待实现 |
| Chat / SSE | WASM conversation + helper 分块流 | 待实现 |
| Images / edits | Images capability + 媒体资源句柄 | 待实现 |
| Videos / 状态 / 取消 / 取片 | 新增 `provider.media-tasks.v1` | 宿主协议阻塞 |
| Session 检查 / Cookie 轮换 / VM 唤醒 | helper 真实执行并 CAS 写回 | 待实现 |
| Chrome Cookie 导入扩展 | 授权桌面流程或跨端粘贴导入 | 待设计 |
| 媒体库 / 缩略图 / 任务页 | 宿主资源与跨端 UI | 待设计 |
| Muse 自更新 | Agent2API 插件发布机制 | 不迁移 |

## 7. 实施顺序

### Phase 0 — 源码和协议盘点（已完成）
- 对照 Muse app / engine / CDP / store / proxy / tests。
- 对照 Agent2API WASM、native helper、scheduled task 和图片任务接口。
- 确认视频任务缺少 Provider 级 API。

### Phase 1 — 账号导入与 Runtime 宿主契约
- 编译、测试并修复 `wasm/muse` 账号导入。
- 先在 Agent2API 提交并评审第三方可授权的 Native Helper 宿主能力；在接口未合入前，不创建无法互通的原生 helper 空壳。
- 宿主接口合入后，再实现固定的 Chromium 检测、启动、账号上下文隔离、代理、Cookie 注入/读取与失败关闭测试。

### Phase 2 — 最小文本聊天
- 固定 Muse 网页操作协议和取消语义。
- helper 提供有界分块输出，WASM 转成 OpenAI Chat SSE。
- 完成首字节、结束标记、超时、取消和账号隔离测试。

### Phase 3 — 图片与视频
- 先完成宿主资源句柄，再接图片生成/编辑和素材上传。
- 设计并实现 `provider.media-tasks.v1`，再接视频提交、轮询、取消和 Range 取片。

### Phase 4 — 管理与跨平台
- 迁移 Session 检查、真实 Cookie 轮换、VM 唤醒、任务/媒体管理。
- Windows、macOS、Linux、Docker 分别构建和运行验收。

## 8. 许可证与验收纪律

Muse2API 是 MIT；Agent2Providers WASM 包按本仓库现行 AGPL-3.0-only 许可。保留 Muse 原版权声明，并在分发前复核衍生作品和依赖的许可证义务。

`wasm.json` 的 `verified` 保持 false。没有实际运行的测试不能标记通过；没有明确授权的 Muse 账号不能用于真实上游验收。
