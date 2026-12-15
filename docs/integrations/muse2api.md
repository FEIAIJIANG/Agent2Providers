# Muse2API WASM Provider + 受控浏览器 Runtime 接入方案

状态：已实现 WASM Cookie 导入、受控 Chromium Runtime、宿主账号绑定、按账号 BrowserContext/代理隔离、Cookie 注入/读取、固定 Muse 页面会话检测，以及账号锁保护的 `session.refresh` CAS 写回。新增 `tasks.v1` 管理面板入口：手动检查 Chromium Runtime、手动检查 Muse 登录状态、手动刷新 Cookie 会话，三项默认不自动执行；WASM/wasm32 管理任务检查通过（run 48944811040）。真实 Muse 账号登录与 Cookie 轮换仍未验收；聊天、图片、视频能力仍受真实账号端到端验收和视频任务协议限制。当前阶段优先完善管理功能，跨平台打包与交付暂不纳入目标。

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
- Cookie 由 Muse WASM 从当前账号 secret 中取出并传给受限 helper；`session.refresh` 已实现账号锁保护、登录状态确认、BrowserContext Cookie 读取及 `account.update` CAS 写回。WASM 编译已通过，真实 Muse 账号轮换验收仍待进行。
- helper 必须自己实现 Chromium 发现/启动、BrowserContext 生命周期、CDP 会话和资源清理。
- 大媒体需要宿主资源句柄/分块读取，不能塞进 256 KiB JSON。
- 视频需要 Provider 级持久化异步任务契约；现有周期任务和 MonkeyCode managed task 不能替代。

Helper ID 固定为 `muse.browser.v1`。当前只开放 `runtime.check`、`browser.start`、`browser.stop`、`context.ensure`、`context.dispose`、`context.set_cookies`、`session.verify`、`context.get_cookies` 等严格 schema 操作；Cookie 刷新前只清理目标 BrowserContext 的 Cookie jar，避免旧 Cookie 残留且不影响其他账号；`session.verify` 只导航到固定 Muse 聊天页并执行内置只读状态检查；禁止任意 shell、任意 CDP method、调用方自定义 `page.evaluate`、任意路径或任意 URL。CDP 方法在 helper 内固定，WASM 不能传入任意 CDP method。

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

账号导入只做格式检查，不访问 Muse，不代表 Cookie 已经有效。没有稳定 Muse 用户 ID 时不伪造稳定身份。桌面一键导号尚未实现；在线会话验证与 Cookie 自动轮换/CAS 写回代码已实现。Provider 已声明 `refresh=true` 并提供 `token.refresh`；`token.expiring` 对无可靠过期时间的 Cookie 返回 false，避免后台反复刷新。仍需确认 Agent2API 账号页的刷新入口能触发该方法，并完成真实 Muse 账号验收。

新增原生 Helper：`crates/providers/src/providers/muse_runtime/`。它以 helper-only Provider 注册 `muse.browser.v1`，并由 `wasm/muse/wasm.json` 声明 `native.helpers.v1`。当前实现 `runtime.check`（PATH 中 Chromium/Chrome 可执行文件探测）、`browser.start`（headless Chromium、独立临时 profile、DevTools 绑定 loopback、随机端口）、`browser.stop`、`context.ensure` / `context.dispose`（按宿主账号绑定管理 BrowserContext），以及 `context.set_cookies`（只接受 Cookie map，强制 `hatch_sess`，将 Cookie 设置到对应 BrowserContext 的 `https://muse.ai/` URL scope）、`session.verify`、`context.get_cookies`。Cookie 值不会出现在普通诊断返回值中。新增 `chat.send` 原生操作：只在已验证的账号页面中，使用固定 Muse 页面和固定 DOM 选择器提交文本，等待新 assistant bubble 稳定后返回有界文本；不接受任意 URL、任意 CDP 方法或任意 JavaScript。新增受限图片生成 helper `media.generate_image`：记录本次前的附件来源，向当前账号 Muse 页面提交图片提示词，等待助手回答结束并确认出现本次新图片附件，再建立媒体句柄。结果读取使用 `media.prepare_latest_image`（只接受当前页面助手附件，限制 blob 或 muse.ai HTTPS 子域来源、MIME 白名单和 32 MiB 大小）、`media.read_chunk`（每块最多 48 KiB）及 `media.clear`。另新增 `media.generate_video` 原生浏览器执行原语：只在当前账号助手消息中寻找新 `<video>` 附件，要求视频 readyState、尺寸、来源域名、视频 MIME、MP4/WebM 文件签名均通过校验，单个视频上限 512 MiB，输出仍通过 48 KiB 分块句柄读取。该原语目前只在 Native Runtime 层注册，**尚未接入 WASM 用户动作、宿主持久化视频任务队列、`/v1/videos` 状态/取消/Range 内容路由或重启恢复**，因此没有广告视频生成能力，也不代表视频链路已完成。这些操作均由宿主强制绑定当前账号。已接入 Agent2API 的 `images.generate` 方法：WASM 逐块从浏览器读取图片，同时写入宿主 `provider.media-assets.v1` 持久化媒体库和本次响应的 `resources.v1` 资源句柄，响应由宿主 Images 管线归一化；单次 `n=1`，编辑仍关闭。真实 Muse 图片生成尚未验收，不能把模拟 Chromium 测试当作真实上游验收。WASM 已新增 `conversation` 适配器：把 system/developer/user/assistant 文本消息整理为单次 Muse 页面提示，调用受限 helper 后输出 OpenAI Chat Completions SSE 外壳。当前回复先在浏览器端完整生成，再以 SSE 分块回传，**不是上游实时 token streaming**；工具调用、多模态、跨请求会话状态均未支持。`chat=false` 仍保持关闭，直到真实 Muse 账号端到端验收和宿主流式协议验证完成。Agent2API 集成分支对 context 与 chat 操作移除插件传入的 account_key，改用宿主调用上下文的 account ID；Agent2Providers helper 只接受 host_account_id。宿主和 Provider 的 chat helper 新增测试正在 CI 验证。代理配置已接入宿主投影与 BrowserContext 代理路由；认证代理与系统代理出口仍 fail-closed。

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
| 每账号 HTTP / SOCKS5 代理 | 宿主代理投影 + CDP `proxyServer` | 真实 Chrome 本地代理路由测试通过；目前仅无认证 HTTP/SOCKS5 和显式直连；认证/系统代理 fail-closed |
| Muse 页面文本提交/回复读取 | 原生 `chat.send` 固定 CDP 流程 | 已实现受限 helper；真实 Muse 登录验收待完成 |
| OpenAI Images 生成 | `images.generate` + `images.v1` | 已接入宿主 Images 管线；逻辑模型 `muse-image`；当前仅 `n=1`；真实 Muse 账号验收待做 |\n| OpenAI Images 编辑 | `images.edit` + `media.upload_*` | 已实现 1–16 张参考图上传、MIME/大小/签名校验、账号隔离临时文件和 CDP 附加；真实 Muse 账号验收待做 |\n| 图片结果传输 | `media.prepare_latest_image` + `media.read_chunk` + `media.clear` + `provider.media-assets.v1` + `resources.v1` | 浏览器 Blob 每块 48 KiB，同时写入持久化宿主媒体库和响应资源句柄，单图上限 32 MiB；真实 Muse 验收待做 |\n| 图片编辑 / 参考素材上传 | Muse 页面素材上传流程 + 宿主资源 API | 待实现 |
| Videos / 状态 / 取消 / 取片 | `media.generate_video` 原生提取原语 + 新增 `provider.media-tasks.v1` | 原生浏览器生成/安全提取原语已实现；异步任务、宿主持久化、API 路由、取消与恢复尚未接通 |
| Session 检查 / Cookie 轮换 / VM 唤醒 | helper 真实执行并 CAS 写回 | Session 检查与 CAS 写回代码已实现；显式刷新能力已声明，仍待宿主 UI 实际触发与真实 Muse 账号验收；VM 唤醒未实现 |
| Chrome Cookie 导入扩展 | 授权桌面流程或跨端粘贴导入 | 待设计 |
| 媒体库 / 下载 / 历史索引 | 宿主持久化媒体存储、`media.history.list` | 已有账号隔离的文件存储、分块读写、SHA-256 封存和媒体历史 ID；缩略图/完整任务 UI 待开发 |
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
- 真实 Chrome 双账号 BrowserContext/Cookie jar 隔离、Cookie refresh/readback 和按 BrowserContext 代理路由测试已通过；宿主账号绑定定向测试已通过。当前新增 `chat.send` 的宿主账号绑定测试与原生 helper 编译/运行检查正在更新后的 CI 中复核。认证代理、系统代理、代理失败关闭、进程树清理和崩溃恢复仍待验证。

### Phase 2 — 最小文本聊天
- 固定 Muse 网页操作协议和取消语义。
- helper 提供有界分块输出，WASM 转成 OpenAI Chat SSE。
- 完成首字节、结束标记、超时、取消和账号隔离测试。

### Phase 3 — 图片与视频
- 已接入 OpenAI Images 生成与参考图编辑路由，使用 `images.v1`、`resources.v1` 和隔离 CDP 文件上传；下一步完成 CI、真实 Muse 账号验收，并校准尺寸/质量/风格参数与 Muse 页面实际行为。
- 设计并实现 `provider.media-tasks.v1`，再接视频提交、轮询、取消和 Range 取片。

### Phase 4 — 管理功能（当前优先）
- 完善账号管理、Session 检查与 Cookie 刷新、代理/浏览器状态诊断。
- 增加生成任务历史、媒体资源管理和可追踪错误信息。
- 跨平台打包与交付暂不作为当前阶段目标。

## 8. 管理面板功能（当前开发重点）

当前开发优先级已调整为管理能力，不以跨平台安装包和发布交付为阶段目标。

Muse 图片生成和编辑现在会向当前账号的加密 secret 写入一份有界活动历史：最多保留最近 50 条，记录时间、生成/编辑类型、完成状态、提示词前 240 个字符、MIME、字节数和宿主持久化 asset ID；不保存 Cookie，也不在账号 secret 中保存图片字节。WASM 通过 `provider.media-assets.v1` 调用 Agent2API 宿主固定操作，宿主使用当前 provider/account 上下文创建任务和资源，按 48 KiB 分块写入，封存时计算 SHA-256，并仅向同一账号返回资源列表/读取/删除结果。`media.history.list` 返回脱敏历史和持久化资源元数据；`media.history.clear` 仍只清除活动索引，不删除媒体文件。宿主管理 API `/api/media/assets` 提供受保护的列表、HEAD、Range 下载和删除入口。当前已有持久化图片库底座，但完整的 UI 缩略图、筛选、批量清理和视频任务页仍待开发。\n\nMuse Provider 现提供两个受宿主账号上下文约束的管理动作：`account.summary` 返回当前账号启用状态、脱敏账号投影和 hatch_sess 是否存在（不返回 Cookie 值）；`account.rename` 只重命名当前 Muse 账号，并使用账号锁与 `account.update` CAS 同步写入 secret/public。名称限制为 1–64 个可见字符。该动作不提供跨账号枚举或批量修改；批量启停仍由 Agent2API 通用账号管理界面负责，避免 WASM 插件绕过宿主账号选择边界。\n\nMuse Provider 新增 `tasks.v1` 维护任务声明：
- `检查 Muse 浏览器运行环境`：只读检查 Chromium 是否可发现、浏览器进程是否运行、当前账号是否已有隔离上下文、账号代理模式（proxy/direct/not_configured；不泄露代理地址/凭据），以及临时上传/媒体句柄是否残留。
- `刷新 Muse Cookie 会话`：同样出现在插件管理面板，可手动刷新并 CAS 写回 Muse 实际返回的 Cookie。
- 两项任务默认关闭自动执行，用户可以手动点「立即执行」；也可以自行启用每日维护。
- 检查前确认 Chromium Runtime 可用，再在宿主绑定的账号上下文中注入当前账号 Cookie，并访问固定 Muse 页面检查登录态。
- 状态检查只更新账号的 `session_status` 状态，不轮换、不覆盖 Cookie；并通过账号 secret CAS 防止并发导入被覆盖。
- 结果区分登录有效、已退出和无法确认；运行时不可用或代理失败不会被误判为 Cookie 失效。

账号页已有 Cookie 导入与显式刷新入口；刷新流程只在确认登录有效后读取 Muse 实际返回的 Cookie，并通过 CAS 写回。后续管理切片继续补齐账号批量操作、代理/浏览器状态诊断、生成任务历史与媒体管理。不得把周期维护任务当成用户生成视频任务。

### 媒体文件清理管理

插件维护任务新增手动任务“清理 Muse 持久化媒体文件”，默认关闭。它只删除当前 Muse 账号拥有的宿主媒体文件，单次最多 1,000 个；返回删除的资源 ID，并同步移除对应历史索引。超过单次上限时明确报告剩余文件，可再次手动运行。它与“清理 Muse 图片历史索引”分开，后者只清元数据、不删除文件。

## 8. 宿主持久化图片媒体库（已接入，待 CI/真实账号验收）

- `wasm.json` 现在要求 `provider.media-assets.v1`。
- `agent2api.media-assets.v1` 是宿主内置操作，不会调用 Chromium helper，也不接受 WASM 传入账号 ID 或文件系统路径；宿主从当前调用上下文获取 provider/account，并通过账号库再次核验归属。
- 图片生成时，WASM 从 Chromium helper 逐块读取最多 48 KiB 的数据，分别写入临时 API 响应资源与宿主持久化媒体库。宿主对写入偏移、MIME、文件长度、SHA-256 和账号归属进行校验。
- 媒体历史记录保存宿主 asset ID；管理历史接口同时返回 sealed assets。资源可通过宿主受保护的 `/api/media/assets` 路由做 HEAD、Range 下载和删除。
- 当前只打通图片持久化。Muse 视频异步任务提交、轮询、取消、重启恢复和 `/v1/videos` 仍未实现，不会把现有维护任务或图片资源接口包装成视频任务 API。
## 8.1 视频提交能力边界与通用 Worker 兼容性

Muse 的 `media.generate_video` 管理动作接收可选幂等键，并通过宿主
`provider.media-tasks.v1` 创建账号隔离的持久任务；该动作返回的是宿主任务
ID，而不是独立上游服务的 upstream task ID。实际生成仍由 Muse 账号专属的
Chromium Worker 执行。

因此 `muse-video` 目前只声明 `supports_video_generation: true`，不会声明
`supports_video_task_submission` 或 `supports_video_task_polling`。这不是功能
遗漏，而是有意的 fail-closed 边界：通用宿主提交 Worker 要求 Provider 对宿主
task ID 提供跨重启稳定的上游任务绑定，并返回 upstream task ID；Muse 当前
网页流程没有可证明满足该协议的独立上游任务句柄。不能把宿主任务 ID 冒充
上游 ID，也不能让通用 Worker 再次创建一条嵌套宿主任务。

新增回归测试锁定这一能力边界。只有在 Muse Runtime 能持久化
host-task-ID 到真实上游任务的映射、重复提交返回同一上游 ID，并完成取消、
轮询和恢复验收后，才可打开通用 submission/polling 能力位。当前 Muse 视频
仍走原有账号级 Worker；公共视频 API 保持关闭，直到完整验收通过。

## 9. 许可证与验收纪律

Muse2API 是 MIT；Agent2Providers WASM 包按本仓库现行 AGPL-3.0-only 许可。保留 Muse 原版权声明，并在分发前复核衍生作品和依赖的许可证义务。

`wasm.json` 的 `verified` 保持 false。没有实际运行的测试不能标记通过；没有明确授权的 Muse 账号不能用于真实上游验收。


Muse2API 是 MIT；Agent2Providers WASM 包按本仓库现行 AGPL-3.0-only 许可。保留 Muse 原版权声明，并在分发前复核衍生作品和依赖的许可证义务。

`wasm.json` 的 `verified` 保持 false。没有实际运行的测试不能标记通过；没有明确授权的 Muse 账号不能用于真实上游验收。
