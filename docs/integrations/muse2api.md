# Muse2API WASM Provider + 受控浏览器 Runtime 接入方案

状态：Phase 0 源码盘点已完成；WASM 账号导入骨架已提交。Phase 1 原生 `muse-runtime` Helper 已实现本机 CDP WebSocket 命令通道、按宿主账号创建/复用/销毁 BrowserContext，以及受限的 `context.set_cookies`：Cookie 按 `.muse.ai` 域作用域注入，导入的 `cookies_exp` 会保留，过期的 `hatch_sess` 会被拒绝。新增真实 Chrome CI：成功启动系统 Chrome，创建两个 BrowserContext，分别注入不同 `hatch_sess`，再通过 CDP 读取并验证 Cookie jar 不串号；真实 Chrome 双账号 Cookie 隔离、单账号 Cookie 刷新清理、目标页面 CDP 命令和代理路由测试，以及完整原生 Provider 包编译均通过（run 48935690632）。Agent2API 宿主账号绑定代码和 helper 的 `host_account_id` 契约已提交到两个集成分支。已新增受限 `session.verify` 操作：在宿主绑定的账号 BrowserContext 中打开固定的 `https://muse.ai/thread/new`，通过页面初始化状态、聊天输入框和登录提示返回 authenticated / logged_out / indeterminate；该操作不回传 Cookie 或页面正文。新增 `session.refresh` 管理动作：在账号锁内读取当前 secret、注入 Cookie、验证 Muse 登录态、从同一 BrowserContext 读取可能轮换的 Cookie，并用 `account.update` 的 `expect`/`secret`/`public` 执行 CAS 写回；登录失效、状态不确定或 CAS 冲突均不覆盖旧 Cookie。真实 Muse 账号登录仍未在 CI 中验收。聊天、图片和视频仍未完成；Agent2API 宿主账号绑定定向测试和 Ubuntu/Windows/macOS 服务端测试均通过（run 48935054854、48935054843）；登录检测代码、WASM 编译、真实 Chrome/CDP 与完整原生 Provider 编译均已通过（run 48935690601、48935690632）。新增真实 Chrome 按 BrowserContext 代理路由测试和完整 Provider 编译均通过（run 48932949210）。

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

## 3. 浏览器 Runtime 与现有宿主能力

**重要修正：Agent2API 已实现 `native.helpers.v1`，第三方 WASM Provider 可以通过现有受控桥接调用独立原生 Provider Helper。** 不需要重新设计一套通用 helper IPC。

已核实的调用契约：
- WASM manifest 声明 `requires: ["native.helpers.v1"]` 和固定 `helpers` ID。
- 原生 Provider SDK 的 `Provider::native_helpers()` 声明 helper ID 与 operation 白名单。
- `Provider::native_call()` 实现固定操作。
- Agent2API 宿主在显式用户授权后，按 caller/helper 包版本和 digest 绑定 grant，并在每次调用时复核 operation 白名单。
- `native.call` 是有界 JSON RPC，当前请求/响应限制为 256 KiB；不能用于传输视频或大图片字节。

因此，浏览器执行体可以直接作为 Agent2Providers 原生 Provider 包中的 helper-only Provider 实现，Muse WASM 是唯一面向用户的 Muse API Provider。无需新增孤立的、WASM 无法调用的原生进程。

**当前真正的缺口：**
- 宿主账号绑定已落地并通过 Agent2API 定向测试：helper bridge 会覆盖并注入宿主本次调用实际选中的账号 ID，`context.ensure` 还会注入宿主选定的代理出口；Muse helper 不接受 WASM 自报的账号 ID。
- Cookie 由 Muse WASM 从当前账号 secret 中取出并传给受限 helper；已实现账号锁保护的 Cookie 轮换检测与 CAS 写回代码，需等待最新 CI 和真实 Muse 账号验收。
- helper 必须自己实现 Chromium 发现/启动、BrowserContext 生命周期、CDP 会话和资源清理。
- 大媒体需要宿主资源句柄/分块读取，不能塞进 256 KiB JSON。
- 视频需要 Provider 级持久化异步任务契约；现有周期任务和 MonkeyCode managed task 不能替代。

Helper ID 固定为 `muse.browser.v1`。当前只开放 `runtime.check`、`browser.start`、`browser.stop`、`context.ensure`、`context.dispose`、`context.set_cookies`、`session.verify` 等严格 schema 操作；Cookie 刷新前只清理目标 BrowserContext 的 Cookie jar，避免旧 Cookie 残留且不影响其他账号；`session.verify` 只导航到固定 Muse 聊天页并执行内置只读状态检查；禁止任意 shell、任意 CDP method、调用方自定义 `page.evaluate`、任意路径或任意 URL。CDP 方法在 helper 内固定，WASM 不能传入任意 CDP method。

账号安全要求：
- 每个 Muse 账号独立 BrowserContext、Cookie/storage、下载目录和代理出口；
- 代理失败必须失败关闭，不能静默直连；
- 不得跨账号复用上下文；
- 只写回真实观察到的 Cookie 更新，采用 CAS；
- Cookie、代理密码、Authorization 和 CDP websocket token 不得进入日志。

Runtime 必须做到：
- 每账号独立 BrowserContext、下载目录和代理出口；
- Cookie 注入前确保上下文干净；结束时销毁 context 和页面；
- 账号代理解析失败或认证失败时失败关闭；
- 浏览器进程、CDP 连接、代理 relay 均可取消和回收；
- 日志与错误不得包含 Cookie、代理密码、完整媒体 URL 或敏感页面内容；
- 浏览器版本发现、启动参数、进程回收在 Windows / macOS / Linux / Docker 上有一致契约。

详细宿主边界和实施顺序见 Agent2API 的 `docs/architecture/native-helper-capability-v1.md`。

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

新增原生 Helper：`crates/providers/src/providers/muse_runtime/`。它以 helper-only Provider 注册 `muse.browser.v1`，并由 `wasm/muse/wasm.json` 声明 `native.helpers.v1`。当前实现 `runtime.check`（PATH 中 Chromium/Chrome 可执行文件探测）、`browser.start`（headless Chromium、独立临时 profile、DevTools 绑定 loopback、随机端口）、`browser.stop`、`context.ensure` / `context.dispose`（按宿主账号绑定管理 BrowserContext），以及 `context.set_cookies`（只接受 Cookie map，强制 `hatch_sess`，将 Cookie 设置到对应 BrowserContext 的 `https://muse.ai/` URL scope）。Cookie 值不会出现在返回值中。WASM 的 `admin.action` 可经 `native_call` 调用这些操作。Helper 不接受自定义启动参数，也不回传本机完整路径。Agent2API 集成分支现已增加宿主侧账号注入：对 context 操作移除插件传入的 account_key，改用宿主调用上下文的 account ID；Agent2Providers helper 只接受 host_account_id。此改动尚待宿主编译/测试和真实 Chromium + Muse 登录验收。代理配置仍未接入。

原生 Helper 首个版本的单元测试和全量 Provider 包编译已通过 CI：run 48928508699。Chromium 生命周期扩展测试与全量原生 Provider 包编译通过 run 48928806039；WASM capability/action 检查通过 run 48928777102。

## 6. 功能迁移矩阵

| Muse 功能 | 目标实现 | 状态 |
|---|---|---|
| Cookie 手工 / 文件导入 | WASM account.normalize | 已通过单元测试与 wasm32 编译检查；尚未端到端验收 |
| Cookie secret 与脱敏 public | Agent2API 加密账号存储 | 已接入接口形态，未运行验收 |
| 多账号与标签、启停、删除 | Agent2API 通用账号 UI | 可复用，待端到端验证 |
| Helper 发现 / 授权调用 / Chromium PATH 探测 | 原生 `muse.browser.v1` helper | 已通过 CI（run 48928508699） |
| Chromium 受监督启动 / 停止 | 原生 `muse.browser.v1` helper | 已通过 CI（run 48928806039） |
| 每账号 BrowserContext + Cookie jar | 原生 `muse.browser.v1` helper | 真实 Chrome 双账号 Cookie 隔离通过（run 48932328074）；宿主账号绑定代码已提交，宿主 CI 待验收 |
| 每账号 Cookie 注入 | `context.set_cookies` + `Storage.setCookies` | `.muse.ai` 域作用域、过期时间保留、过期 hatch_sess 拒绝；真实 Chrome 双账号 Cookie jar 隔离测试通过（run 48933882811）；Muse 登录态尚未验证 |
| 每账号 HTTP / SOCKS5 代理 | 宿主代理投影 + CDP `proxyServer` | 真实 Chrome 本地代理路由测试通过（run 48932949210）；目前仅无认证 HTTP/SOCKS5 和显式直连；认证/系统代理 fail-closed 待补齐 |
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

### Phase 1 — 账号导入与 Runtime
- `wasm/muse` 账号导入已有单元测试与 wasm32 编译通过记录。
- 复用 Agent2API 已有 `native.helpers.v1`，原生 `muse-runtime` Helper 已接入发现/授权/调用。
- 已实现 Chromium PATH 探测、受监督启动/停止、loopback CDP 命令通道、BrowserContext 生命周期和受限 Cookie 注入；下一步把 account_key 绑定到宿主账号记录，接入每账号代理与 fail-closed 路由，并用真实 Chromium 验证上下文和 Cookie 不串号。
- 真实 Chrome 双账号 BrowserContext/Cookie jar 隔离及按 BrowserContext 代理路由测试已通过；宿主账号绑定仍待 Agent2API host CI/集成验收。认证代理、系统代理、代理失败关闭、进程树清理和崩溃恢复仍待验证，完成后才启用真实 Muse Session 探测。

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
