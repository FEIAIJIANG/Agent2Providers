//! `serve()`：插件的进程主循环。
//!
//! ── 结构（改之前务必读完）────────────────────────────────────
//! ```text
//! ┌── 读循环（stdin）───────────────────────────────┐
//! │ 读到请求 → 起一个 task 处理（不等它）            │
//! │ 读到应答 → 唤醒对应的 oneshot（回调的返回）      │
//! │ EOF      → 退出                                  │
//! └──────────────────────────────────────────────────┘
//!           │ 业务 task 需要写 stdout
//!           ▼
//! ┌── 写队列（一把 tokio Mutex 包住 stdout）────────┐
//! │ 每帧写完立即 flush；同一条流的帧顺序天然保持     │
//! └──────────────────────────────────────────────────┘
//! ```
//!
//! ── 为什么读循环绝不在里面 await 业务 ────────────────────────
//! 业务代码会回调网关（`store.get`）。那条回调的应答必须由读循环派发；
//! 若读循环正卡在等业务完成，应答永远读不到 —— 自己把自己锁死。
//! 所以读循环只做「分类 + 投递」，一条业务 await 都没有。
//!
//! ── 背压为什么在这里实现 ────────────────────────────────────
//! 作者用 `sink.send(bytes).await` 推数据。这个 await 在窗口用完时挂起，
//! 直到网关回 `credit`。于是：客户端读得慢 → 网关不还额度 → 作者停在
//! `send` → 上游 TCP 窗口收缩。整条链路不需要任何一处主动轮询。

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use agent2api_provider_protocol as proto;
use serde_json::Value;
use tokio::sync::{oneshot, Mutex, RwLock, Semaphore};

use crate::ctx::{CallGateway, PluginCtx, StoreError};
pub use crate::errors::{control_error_with_sign_in, control_error_with_timing};
use crate::provider::{BoxProvider, ConversationSink, Provider, SinkInner};
pub use crate::serve_options::{serve_blocking, serve_blocking_with, ServeOptions};

/// 关闭时等待在途请求结束的默认宽限（见 [`ServeOptions::shutdown_grace`]）。
const DEFAULT_SHUTDOWN_GRACE: Duration = Duration::from_secs(5);

/// 全局宿主句柄（供 `log_info!` 这类宏在任意位置打日志）。
static HOST: OnceLock<Arc<Serve>> = OnceLock::new();

/// 启动插件主循环（在 tokio 运行时里调用）。
///
/// 正常退出（stdin EOF 或收到 `shutdown`）返回 `Ok(())`。
pub async fn serve(providers: Vec<BoxProvider>) -> std::io::Result<()> {
    serve_with(providers, ServeOptions::default()).await
}

pub async fn serve_with(providers: Vec<BoxProvider>, options: ServeOptions) -> std::io::Result<()> {
    let host = Arc::new(Serve::new(providers, options));
    let _ = HOST.set(host.clone());
    host.run().await
}

/// 打一条日志到网关（由 `log_info!` 等宏调用）。
pub fn emit_log(level: &str, message: String) {
    let Some(host) = HOST.get() else {
        // 还没启动：stderr 是唯一通道（正常不会走到这里）
        eprintln!("[{level}] {message}");
        return;
    };
    let host = host.clone();
    let level = level.to_string();
    let context = crate::log_context::current();
    // 不等待：日志是旁路，阻塞业务不值得。写失败也无所谓。
    tokio::spawn(async move {
        let frame = proto::Frame {
            id: 0,
            event: Some("log".into()),
            level: Some(level),
            message: Some(message),
            params: Some(context),
            ..Default::default()
        };
        host.write(frame).await.ok();
    });
}

/// 一条流式调用的取消信号。
///
/// ── 为什么需要它 ────────────────────────────────────────────
/// 客户端断开时网关发 `abort`。作者的 `conversation` 可能正卡在读上游，
/// 而不是卡在 `sink.send`。只让 `send` 返回错误的话，一个安静的上游能
/// 让这条调用多活几十秒。所以给作者一个可 select 的句柄
/// （`tokio::select! { _ = cancel.cancelled() => …, r = upstream.read() => … }`）。
#[derive(Debug, Default)]
pub struct Cancel {
    flag: AtomicBool,
    notify: tokio::sync::Notify,
}

impl Cancel {
    pub fn is_cancelled(&self) -> bool {
        self.flag.load(Ordering::Acquire)
    }

    fn cancel(&self) {
        self.flag.store(true, Ordering::Release);
        self.notify.notify_waiters();
    }

    /// 等到被取消（已经取消时立刻返回）。
    pub async fn cancelled(&self) {
        // 先登记等待者再读 flag，避免 notify_waiters 在两者之间发生而丢失唤醒。
        let notified = self.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if self.is_cancelled() {
            return;
        }
        notified.await;
    }
}

/// 插件宿主本体。
pub(crate) struct Serve {
    /// 所有 provider（`Arc` 是为了让派发出去的 task 能持有）。
    providers: Vec<Arc<dyn Provider>>,
    /// 网关的写端。
    ///
    /// ── 为什么是 `Box<dyn AsyncWrite>` 而不是 `Stdout` ─────────────
    /// 收尾顺序（排空 → 关闭 → 静默屏障 → 退出）是这个文件里最容易写错的
    /// 一块，而它恰恰是唯一没法用 `Stdout` 测的部分：测试既读不到真实
    /// stdout，也不该在断言失败时把测试进程带走。抽成 trait 对象后，测试
    /// 用一条 `tokio::io::duplex` 管道就能确定性地观察每一帧与每一个时序。
    out: Mutex<Box<dyn tokio::io::AsyncWrite + Unpin + Send>>,
    /// 回调的应答等待者。
    pending: Mutex<HashMap<i64, oneshot::Sender<Result<Value, proto::WireError>>>>,
    /// 下一个请求 id（0 保留给通知）。
    next_id: AtomicI64,
    /// 运行环境（`init` 时填）。
    env: RwLock<Option<proto::HostEnv>>,
    options: ServeOptions,
    /// 在途的流式调用：id → (取消信号, 额度池)。
    running: Mutex<HashMap<i64, Running>>,
    /// 正在关闭（不再接受新请求）。
    closing: AtomicBool,
    /// 派发闸门：把「判 `closing`」与「计入在途」做成一个原子动作。
    ///
    /// ── 为什么必须是同一把锁 ──────────────────────────────────
    /// 两者分开做会留下一个致命的窗口：读循环刚判断「还没关闭」、
    /// 收尾线程随即置位 `closing` 并读到 `inflight == 0` 开始拆 provider，
    /// 那条请求这才登记（或根本没登记）并跑起来 —— 于是资源在它手里被拆掉。
    /// 临界区只有几行、绝不跨 await，所以用 `std::sync::Mutex` 而不是
    /// 异步锁：`dispatch` 的这段判断不需要让出执行权。
    gate: std::sync::Mutex<()>,
    cleanup: Mutex<Option<Result<(), String>>>,
    /// 在途请求数：已派发、还没结束的业务 task。
    ///
    /// ── 为什么必须有它 ────────────────────────────────────────
    /// `dispatch` 把每条请求 `tokio::spawn` 出去就不管了。没有计数时，
    /// `shutdown_providers()` 根本不知道还有 `native_call` 正跑在 provider
    /// 上，会直接 `provider.shutdown()` —— 浏览器与连接池在别人手里被拆掉，
    /// 而那条请求最后可能连一帧应答都发不出去。
    inflight: AtomicUsize,
    /// 在途归零的通知（收尾方据此等待排空）。
    drained: tokio::sync::Notify,
    /// 已进入「准备退出进程」阶段：此后拒绝任何新的写出。
    ///
    /// ── 它防的是什么 ──────────────────────────────────────────
    /// `process::exit` 不走析构、不等任何 task。若此刻另一个 task 正停在
    /// `write_frame` 的 `write_all` 中途，管道里就留下半行 JSON，而网关的
    /// 读侧会从那一行起**永久错位**（后续每一帧都被拼到残行后面）。
    exiting: AtomicBool,
    /// 关闭时等排空的宽限。
    shutdown_grace: Duration,
}

/// 一条在途流式调用的状态。
struct Running {
    cancel: Arc<Cancel>,
    credit: Arc<Semaphore>,
}

/// 在途请求计数守卫。
///
/// 无论正常返回、报错还是 panic 展开，`Drop` 都会把计数减回去并在归零时
/// 唤醒收尾方。把「减一」交给 Drop 而不是写在 task 末尾，是因为业务代码
/// panic 时末尾那行不会执行 —— 那样关闭会一直等到宽限耗尽。
struct InflightGuard {
    host: Arc<Serve>,
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        if self.host.inflight.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.host.drained.notify_waiters();
        }
    }
}

impl Serve {
    fn new(providers: Vec<BoxProvider>, options: ServeOptions) -> Self {
        Self::with_output(providers, options, Box::new(tokio::io::stdout()))
    }

    fn with_output(
        providers: Vec<BoxProvider>,
        options: ServeOptions,
        out: Box<dyn tokio::io::AsyncWrite + Unpin + Send>,
    ) -> Self {
        Self {
            providers: providers.into_iter().map(Arc::from).collect(),
            out: Mutex::new(out),
            pending: Mutex::new(HashMap::new()),
            next_id: AtomicI64::new(1),
            env: RwLock::new(None),
            shutdown_grace: options.shutdown_grace.unwrap_or(DEFAULT_SHUTDOWN_GRACE),
            options,
            running: Mutex::new(HashMap::new()),
            closing: AtomicBool::new(false),
            gate: std::sync::Mutex::new(()),
            cleanup: Mutex::new(None),
            inflight: AtomicUsize::new(0),
            drained: tokio::sync::Notify::new(),
            exiting: AtomicBool::new(false),
        }
    }

    async fn write(&self, frame: proto::Frame) -> std::io::Result<()> {
        let mut out = self.out.lock().await;
        // 退出阶段拒绝新帧：此后进程随时可能消失，写一半就等于在管道里
        // 留半行 JSON。已经在锁内开始的帧不受影响 —— 它整帧写完才释放锁，
        // 而 `quiesce_output` 正是靠这把锁等它写完。
        if self.exiting.load(Ordering::Acquire) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "插件宿主正在退出，不再写出",
            ));
        }
        proto::write_frame(&mut *out, &frame).await
    }

    async fn write_stream_frame(
        self: &Arc<Self>, frame: proto::Frame, cancel: Arc<Cancel>,
    ) -> std::io::Result<()> {
        // 取消前已开始的帧写完；尚未开始的帧跳过，不能迟到在 ABORTED 后面。
        let host = self.clone();
        tokio::spawn(async move {
            let mut out = host.out.lock().await;
            if host.exiting.load(Ordering::Acquire) {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "插件宿主正在退出，不再写出",
                ));
            }
            if cancel.is_cancelled() {
                return Err(std::io::Error::new(std::io::ErrorKind::Interrupted, "调用已被取消"));
            }
            proto::write_frame(&mut *out, &frame).await
        }).await.map_err(std::io::Error::other)?
    }

    /// 回一个成功应答。
    ///
    /// ── 写失败为什么要降级成 error 帧再试一次 ────────────────────
    /// 原先这里 `let _ = self.write(frame).await;` 把错误整个丢掉，于是
    /// 「结果帧太大写不出去」在插件侧完全静默 —— 网关等不到应答，最后
    /// 表现为一条超时，与真正的原因（帧超限）毫无关系（issue #15 的排查
    /// 成本主要就花在这上面）。
    ///
    /// 现在分两步：写成功就结束；写失败时**换一条 error 帧重试** —— 错误
    /// 帧只有一个短文案，体积恒定，几乎不可能再超限，于是网关能收到一句
    /// 「为什么失败」而不是干等到超时。两次都失败（管道真的断了）就只能
    /// 放弃：那种情况下对端已经不在了，再试也没有接收方。
    async fn reply(&self, id: i64, result: Value) {
        let frame = proto::Frame { id, result: Some(result), ..Default::default() };
        if let Err(error) = self.write(frame).await {
            let fallback = proto::Frame {
                id,
                error: Some(proto::WireError::with_code(
                    format!("插件无法回写应答：{error}"),
                    proto::WireError::INTERNAL,
                )),
                ..Default::default()
            };
            let _ = self.write(fallback).await;
        }
    }

    async fn reply_err(&self, id: i64, error: proto::WireError) {
        let frame = proto::Frame { id, error: Some(error), ..Default::default() };
        let _ = self.write(frame).await;
    }

    /// 为一条业务请求登记在途；关闭已开始则返回 `None`（调用方应回错误帧）。
    ///
    /// 与 [`Serve::begin_closing`] 共用同一把闸门，因此不存在「判完关闭才
    /// 开始跑」的漏网请求：要么它先登记（收尾方一定能等到它），要么收尾方
    /// 先关闸（它被拒绝，根本不会碰 provider）。
    fn admit(self: &Arc<Self>) -> Option<InflightGuard> {
        let _gate = self.gate.lock().unwrap_or_else(|poison| poison.into_inner());
        if self.closing.load(Ordering::Acquire) {
            return None;
        }
        self.inflight.fetch_add(1, Ordering::AcqRel);
        Some(InflightGuard { host: self.clone() })
    }

    /// 关闸：此后不再登记新的在途请求。
    fn begin_closing(&self) {
        let _gate = self.gate.lock().unwrap_or_else(|poison| poison.into_inner());
        self.closing.store(true, Ordering::Release);
    }

    /// 收尾：停止收新请求 → 取消流式 → 叫醒回调等待者 → 等在途结束 →
    /// 关 provider。**重复调用安全**（第二次直接复用第一次的结果）。
    ///
    /// ── 顺序为什么是这个顺序（改之前读完）────────────────────────
    /// 1. 关闸与在途登记互斥（[`Serve::begin_closing`]）：读循环不再能派发，
    ///    且此后不存在「没被计入又真的跑起来」的请求。
    /// 2. 取消所有在途流式调用：它们本就设计成可取消，会在下一个 await 点
    ///    收尾并回 ABORTED，写帧本身是独立 task，取消不会留半行 JSON。
    /// 3. `fail_pending`：这是让「在途控制面请求」自己结束的关键。它们是
    ///    `native_call` 这类不可抢占的调用，正卡在等网关回调（`store.get`）。
    ///    不 abort 它，而是让它等的那条 oneshot 立刻返回错误 —— 业务代码
    ///    沿正常路径 unwind，然后照常回一帧错误应答。
    /// 4. 等在途计数归零：先用 `shutdown_grace` 安静地等，到期还没归零就
    ///    转入**延迟收尾**（继续等，无上限，期间定时打诊断）。
    ///    **归零是关 provider 的唯一前提**，没有第二条路。
    /// 5. 归零之后才 `provider.shutdown()`，最后才允许调用方退出进程 ——
    ///    所以不存在「请求还在用、资源已被拆」，也不存在「提前 process::exit
    ///    跳过 Drop、把 Chromium 留下」。
    async fn shutdown_providers(&self) -> Result<(), String> {
        let mut cleanup = self.cleanup.lock().await;
        if let Some(result) = cleanup.as_ref() {
            // 已经收过尾：直接复用结果。持锁等待的第二个调用者走到这里时，
            // 资源早已释放完，不会重复释放、也不会重复调 provider.shutdown。
            return result.clone();
        }
        // 关闸与在途登记互斥，之后 `drain_inflight` 读到的就是最终计数。
        self.begin_closing();
        for running in self.running.lock().await.values() {
            running.cancel.cancel();
        }
        self.fail_pending("插件宿主正在关闭，未收到网关应答").await;

        // ── 宽限到期：转入「延迟收尾」，不是放弃 ────────────────────
        // 走到这里说明仍有请求在跑，它们可能正握着浏览器 / 连接池。
        // 此刻既不能 `provider.shutdown()`（把资源从它们手里抽走），也不能
        // 从这里返回让调用方 `process::exit` —— 那条路不跑 Drop，
        // `kill_on_drop` 形同虚设，Chromium 会被真的留下。
        //
        // 所以继续等，把它变成一次**可完成的延迟收尾**：
        //   · 没有上限：一直等到在途归零；期间每 30 秒打一条诊断，
        //     「进程停在半路却没有任何日志」是不允许出现的状态。
        //   · 不做无条件 abort：Tokio 的取消只在 await 点生效（卡在
        //     `spawn_blocking` 里的业务收不到），而 drop 掉 Future 只等于
        //     没人再 poll，不等于 provider 放掉了浏览器 —— 把「已取消」
        //     当成「已释放」会把并发拆资源的 bug 原样重建出来。
        //   · 调用方要等本函数返回才会退出进程，因此真正的
        //     `provider.shutdown()` 一定发生在在途归零之后、退出之前。
        if !self.drain_inflight().await {
            let stuck = self.inflight.load(Ordering::Acquire);
            eprintln!(
                "provider host: 关闭宽限 {:?} 到期，仍有 {stuck} 个在途请求未结束；\
                 已转入延迟收尾（在它们结束前不关闭 provider、也不退出）",
                self.shutdown_grace,
            );
            self.drain_inflight_forever().await;
        }

        // 此刻在途为 0（且不会再增加），可以安全地关掉 provider。
        let mut failures: Vec<String> = Vec::new();
        for provider in &self.providers {
            if let Err(error) = provider.shutdown().await {
                // 逐个收集而不是「只留第一个」：一个 provider 关闭失败不该
                // 让后面几个的失败原因消失 —— 那些原因正是排障要看的。
                failures.push(error);
            }
        }
        let result = if failures.is_empty() { Ok(()) } else { Err(failures.join("；")) };
        *cleanup = Some(result.clone());
        result
    }

    /// 让所有还在等网关应答的回调等待者立刻拿到错误。
    ///
    /// 不做这件事的话，一条卡在 `store.get` 的 `native_call` 会一直挂着：
    /// 它的 JoinHandle 没人持有，只能等到进程退出时被静默丢弃 —— 期间
    /// `shutdown` 要么干等整个宽限，要么在它还在用浏览器时把浏览器拆掉。
    async fn fail_pending(&self, message: &str) {
        let mut pending = self.pending.lock().await;
        if pending.is_empty() { return; }
        let error = proto::WireError::with_code(message, proto::WireError::ABORTED);
        for (_, waiter) in pending.drain() {
            // 接收端可能已经被取消（调用方 Future 先 drop 了）——那正是它
            // 自己的清理路径，这里发送失败属于正常。
            let _ = waiter.send(Err(error.clone()));
        }
    }

    /// 等在途请求全部结束；宽限内没等到就返回 `false`。
    async fn drain_inflight(&self) -> bool {
        if self.inflight.load(Ordering::Acquire) == 0 { return true; }
        let deadline = tokio::time::Instant::now() + self.shutdown_grace;
        loop {
            // 与 `Cancel::cancelled` 同样的登记顺序：先登记等待者再复查计数，
            // 避免「计数刚好归零」恰好发生在登记之前而丢掉这次唤醒。
            let notified = self.drained.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.inflight.load(Ordering::Acquire) == 0 { return true; }
            match tokio::time::timeout_at(deadline, notified).await {
                Ok(()) => continue,
                Err(_) => return self.inflight.load(Ordering::Acquire) == 0,
            }
        }
    }

    /// 等在途请求归零，**没有上限**（延迟收尾专用）。
    ///
    /// 每 30 秒打一条诊断：一个永不结束的请求会让这里停住，而
    /// 「进程既不退出、也没有任何日志」是最难排查的状态。诊断本身就是
    /// 这条路径的可观测性来源，不要为了「干净」把它删掉。
    async fn drain_inflight_forever(&self) {
        let mut stalled: u32 = 0;
        loop {
            // 与 `drain_inflight` 同样的登记顺序：先登记再复查计数。
            let notified = self.drained.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let pending = self.inflight.load(Ordering::Acquire);
            if pending == 0 {
                return;
            }
            match tokio::time::timeout(Duration::from_secs(30), notified).await {
                Ok(()) => {}
                Err(_) => {
                    stalled = stalled.saturating_add(1);
                    eprintln!(
                        "provider host: 延迟收尾仍在等待 {pending} 个在途请求（第 {stalled} 次诊断）"
                    );
                }
            }
        }
    }

    /// 进入「准备退出进程」阶段：此后 [`Serve::write`] 拒绝任何新帧。
    fn block_new_writes(&self) {
        self.exiting.store(true, Ordering::Release);
    }

    /// 写静默屏障：拿到写锁再立刻释放。
    ///
    /// `write_frame` 在持锁期间完成整帧的 `write_all` + `flush`，所以能拿到
    /// 这把锁就等于「此刻没有任何 task 停在帧的中间」。做完这一步再退出
    /// 进程，管道里就不会留下半行 JSON。
    async fn quiesce_output(&self) {
        drop(self.out.lock().await);
    }

    /// 收尾之后退出进程。
    ///
    /// ── 调用时机是硬约束 ──────────────────────────────────────
    /// 只有 [`Serve::shutdown_providers`] 返回之后才允许走到这里 —— 它已经
    /// 保证「在途归零 → provider.shutdown() 跑完」。反过来，任何在收尾完成
    /// 之前调 `process::exit` 的写法都会跳过 Drop：`kill_on_drop` 不执行，
    /// Chromium 子进程会真的留在机器上。
    ///
    /// 顺序是「先静默、再退出」：`std::process::exit` 不等任何 task，
    /// 直接退会把正在写的帧截断。测试通过 [`ServeOptions::exit_process`]
    /// 换成不杀进程的钩子，否则一次 `shutdown` 会带走测试进程本身。
    async fn exit_process(&self, code: i32) {
        self.block_new_writes();
        self.quiesce_output().await;
        match self.options.exit_process {
            Some(hook) => hook(code),
            None => std::process::exit(code),
        }
    }

    async fn run(self: &Arc<Self>) -> std::io::Result<()> {
        let stdin = tokio::io::stdin();
        let reader = proto::frame::buffered(stdin);
        self.run_with_reader(reader).await
    }

    /// 主循环 + 统一收尾（抽出来是为了让测试能注入可控的 stdin）。
    async fn run_with_reader<R>(self: &Arc<Self>, mut reader: R) -> std::io::Result<()>
    where
        R: tokio::io::AsyncBufRead + Unpin,
    {
        let outcome = self.read_loop(&mut reader).await;

        // ── 统一退出漏斗 ────────────────────────────────────────
        // 无论是 EOF 还是协议错误，都必须走完「收尾 → 静默 → 才允许退出」。
        // 两条路径的调用方（`serve_blocking_with`）随后都会 `process::exit`，
        // 少了静默屏障就会把半行 JSON 留在管道里。
        //
        // ── 为什么收尾是内联 await，不能 spawn 出去 ────────────────
        // 本函数返回就等于 `block_on` 结束，`serve_blocking_with` 随后返回、
        // runtime 被丢弃 —— 那时挂在上面的 task 会被直接 abort，延迟收尾
        // 就永远执行不到，Chromium 也跟着留下。所以「等在途归零」这件事必须
        // 发生在这个 await 里，而不是交给某个后台 task。
        let closed = self.shutdown_providers().await.map_err(std::io::Error::other);
        self.block_new_writes();
        self.quiesce_output().await;

        match outcome {
            // 协议/IO 错误优先上报：它才是「为什么退出」的真因，
            // provider 关闭失败只是收尾阶段的次生结果。
            Err(error) => Err(error),
            Ok(()) => closed,
        }
    }

    /// 读 stdin 并派发，直到 EOF 或协议错误。
    async fn read_loop<R>(self: &Arc<Self>, reader: &mut R) -> std::io::Result<()>
    where
        R: tokio::io::AsyncBufRead + Unpin,
    {
        loop {
            match proto::read_frame(reader).await {
                Ok(Some(frame)) => match frame.kind() {
                    proto::FrameKind::Request => {
                        // ── SHUTDOWN 必须在这一行就关闸，不能等异步 task ──────
                        // `dispatch` 只是把处理挪到 task 里，真正调用
                        // `shutdown_providers()` 还要等它被调度。这段窗口里
                        // 读循环会继续收帧，夹在中间的普通请求照样能通过
                        // admission —— 于是「收到 SHUTDOWN 之后到达的请求
                        // 一律被拒绝」就不成立了。关闸是同步的（std 互斥锁，
                        // 不跨 await），所以在这里直接做掉。
                        if frame.method.as_deref() == Some(proto::methods::gateway::SHUTDOWN) {
                            self.begin_closing();
                        }
                        // 关闭判定本身仍在 `dispatch` 里与「计入在途」一起完成，
                        // 见 `Serve::admit`。
                        self.dispatch(frame).await
                    }
                    proto::FrameKind::Reply | proto::FrameKind::Error => self.settle(frame).await,
                    // 网关不会给插件发流式中间帧；忽略而不是报错，
                    // 免得一个多余的帧把整个宿主判死。
                    proto::FrameKind::Event | proto::FrameKind::Unknown => {}
                },
                Ok(None) => return Ok(()), // EOF：网关关了 stdin，正常退出
                Err(e) => {
                    if e.kind() == std::io::ErrorKind::InvalidData {
                        // 帧坏了：不能信任后续字节边界，退出让网关重启我们
                        eprintln!("provider host: 帧格式错误，退出: {e}");
                    }
                    return Err(e);
                }
            }
        }
    }

    /// 派发一个请求到独立 task。
    ///
    /// 返回前一定会完成「关闭判定 + 在途登记」这一对动作（见 [`Serve::admit`]），
    /// 所以调用方不必、也不该再自己判一次 `closing` —— 两处判断之间的窗口
    /// 正是「请求已经跑起来、但没被计入在途」的来源。
    async fn dispatch(self: &Arc<Self>, frame: proto::Frame) {
        let Some(method) = frame.method.clone() else { return };
        let id = frame.id;
        let params = frame.params.clone().unwrap_or(Value::Null);

        // ── SHUTDOWN 为什么既不计数也不被闸门拒绝 ────────────────
        // 它是收尾的发起者：计入在途的话，「等排空」就成了自己等自己。
        // 关闭进行中再收到一条 shutdown 也必须能走通 —— 它会把已缓存的
        // 结果（含失败原因）回给网关，而不是被一句「正在关闭」盖掉。
        let tracked = method != proto::methods::gateway::SHUTDOWN;
        let guard = if tracked {
            match self.admit() {
                Some(guard) => Some(guard),
                None => {
                    self.reply_err(
                        id,
                        proto::WireError::with_code("正在关闭", proto::WireError::INTERNAL),
                    )
                    .await;
                    return;
                }
            }
        } else {
            None
        };

        let host = self.clone();

        // `abort` 与 `credit` 必须**立刻**处理，不能排队：
        // 它们的作用就是让正在跑的 task 让路，排队等于失效。
        if method == proto::methods::gateway::ABORT {
            tokio::spawn(async move {
                let target = params.get("id").and_then(Value::as_i64).unwrap_or(0);
                if let Some(running) = host.running.lock().await.get(&target) {
                    running.cancel.cancel();
                }
                host.reply(id, Value::Null).await;
            });
            return;
        }
        if method == proto::methods::gateway::CREDIT {
            tokio::spawn(async move {
                let target = params.get("id").and_then(Value::as_i64).unwrap_or(0);
                let n = params.get("n").and_then(Value::as_u64).unwrap_or(0) as usize;
                if let Some(running) = host.running.lock().await.get(&target) {
                    running.credit.add_permits(n);
                }
                host.reply(id, Value::Null).await;
            });
            return;
        }

        let context = crate::log_context::capture(id, &method, &params);
        let timeouts = serde_json::from_value::<crate::timeouts::Timeouts>(
            params.get("timeouts").cloned().unwrap_or(Value::Null),
        ).unwrap_or_default();

        // ── SHUTDOWN 不计入在途 ────────────────────────────────
        // 它正是收尾的发起者。若把自己也计进去，「等排空」就变成自己等
        // 自己 —— 只能靠宽限超时才继续，白白多等一整个宽限。
        // （`guard` 已在函数开头由 `admit` 给出。）

        tokio::spawn(async move {
            // 守卫留在这一层：内层业务 task 即使 panic 展开，计数仍会归零，
            // 关闭不会因为一次 panic 而等满整个宽限。
            let _guard = guard;
            let worker = tokio::spawn({
                let host = host.clone();
                async move {
                    crate::timeouts::scope(
                        timeouts,
                        crate::log_context::scope(context, host.handle(id, &method, params)),
                    ).await;
                }
            });
            // ── 为什么再套一层 task ────────────────────────────
            // 作者代码 panic 会让内层 task 直接消失，那条请求就永远没有
            // 应答，网关只能干等到超时。接住 JoinError 回一帧明确错误；
            // 其它请求与其它 provider 完全不受影响（panic 不跨 task）。
            if let Err(error) = worker.await {
                if error.is_panic() {
                    host.reply_err(
                        id,
                        proto::WireError::with_code(
                            "提供商处理器 panic，本次请求已中止",
                            proto::WireError::INTERNAL,
                        ),
                    )
                    .await;
                }
            }
        });
    }

    /// 处理一个请求（在独立 task 里）。
    async fn handle(self: &Arc<Self>, id: i64, method: &str, params: Value) {
        match method {
            proto::methods::gateway::INIT => self.handle_init(id, params).await,
            proto::methods::gateway::PING => self.reply(id, Value::Null).await,
            proto::methods::gateway::SHUTDOWN => {
                match self.shutdown_providers().await {
                    Ok(()) => {
                        // 先把自己这帧应答完整写出，再做静默屏障、最后才退出。
                        // 原先这里 reply 完直接 `process::exit(0)`：若另一条
                        // task 正停在 write_all 中途，进程消失就把那帧截断在
                        // 管道里，网关读侧会从半行 JSON 起永久错位。
                        self.reply(id, Value::Null).await;
                        self.exit_process(0).await;
                    }
                    Err(message) => self.reply_err(id, crate::errors::to_wire_error(message)).await,
                }
            }
            proto::methods::gateway::CONVERSATION => self.handle_conversation(id, params).await,
            other => self.handle_control(id, other, params).await,
        }
    }

    async fn handle_init(self: &Arc<Self>, id: i64, params: Value) {
        let env = match serde_json::from_value::<proto::HostEnv>(
            params.get("env").cloned().unwrap_or(Value::Null),
        ) {
            Ok(env) => env,
            Err(e) => {
                self.reply_err(
                    id,
                    proto::WireError::with_code(
                        format!("init 的 env 无法解析: {e}"),
                        proto::WireError::BAD_PARAMS,
                    ),
                )
                .await;
                return;
            }
        };
        if let Some(on_init) = self.options.on_init {
            let initialized = tokio::task::spawn_blocking({
                let env = env.clone();
                move || on_init(&env)
            }).await;
            let error = match initialized {
                Ok(Ok(())) => None,
                Ok(Err(error)) => Some(error.to_string()),
                Err(error) => Some(error.to_string()),
            };
            if let Some(error) = error {
                self.reply_err(id, proto::WireError::with_code(
                    format!("插件运行环境初始化失败: {error}"), proto::WireError::INTERNAL,
                )).await;
                return;
            }
        }
        *self.env.write().await = Some(env);
        let infos: Vec<proto::ProviderInfo> = self
            .providers
            .iter()
            .map(|provider| {
                let meta = provider.meta();
                // 拒绝标记在握手时一并申报（网关在每条流式响应上都要判，
                // 不能每次走 RPC —— 见协议里 ProviderInfo 的说明）。
                let (refusal_finishes, refusal_markers) = provider.refusal_markers();
                proto::ProviderInfo {
                    id: proto::ProviderId::new(meta.id),
                    label: meta.label,
                    order: meta.order,
                    capabilities: meta.capabilities,
                    login_methods: meta.login_methods,
                    default_models: meta.default_models,
                    needs_proxy: false,
                    refusal_finishes,
                    refusal_markers,
                    admin_panels: meta.admin_panels,
                    account_features: meta.account_features,
                    checkin: meta.checkin,
                    error_classifications: Vec::new(),
                    error_rules: Vec::new(),
                }
            })
            .collect();
        match serde_json::to_value(&infos) {
            Ok(mut value) => {
                if let Some(infos) = value.as_array_mut() {
                    for (info, provider) in infos.iter_mut().zip(&self.providers) {
                        if let Some(schema) = provider.settings_schema() {
                            match serde_json::to_value(schema) {
                                Ok(schema) => info["settings_schema"] = schema,
                                Err(_) => {
                                    self.reply_err(id, proto::WireError::with_code("插件设置声明无法序列化", proto::WireError::INTERNAL)).await;
                                    return;
                                }
                            }
                            if let Some(group) = provider.settings_group() {
                                match serde_json::to_value(group) {
                                    Ok(group) => info["settings_group"] = group,
                                    Err(_) => {
                                        self.reply_err(id, proto::WireError::with_code("插件设置分组无法序列化", proto::WireError::INTERNAL)).await;
                                        return;
                                    }
                                }
                            }
                        }
                    }
                }
                self.reply(id, value).await;
            }
            Err(e) => {
                self.reply_err(
                    id,
                    proto::WireError::with_code(
                        format!("provider 描述无法序列化: {e}"),
                        proto::WireError::INTERNAL,
                    ),
                )
                .await;
            }
        }
    }

    /// 控制面方法（全部一问一答）。
    async fn handle_control(self: &Arc<Self>, id: i64, method: &str, params: Value) {
        let Some(provider) = self.provider_of(&params) else {
            self.handle_control_scoped(id, method, params).await;
            return;
        };
        let ctx = self.ctx(&provider.provider_id());
        match crate::egress::for_request(&ctx, method, &params).await {
            Ok(route) => crate::egress::scope(route, self.handle_control_scoped(id, method, params)).await,
            Err(message) => self.reply_err(id, crate::errors::to_wire_error(message)).await,
        }
    }

    async fn handle_control_scoped(self: &Arc<Self>, id: i64, method: &str, params: Value) {
        let Some(provider) = self.provider_of(&params) else {
            self.reply_err(
                id,
                proto::WireError::with_code(
                    "params.provider 缺失或未知",
                    proto::WireError::BAD_PARAMS,
                ),
            )
            .await;
            return;
        };
        let ctx = self.ctx(&provider.provider_id());
        let account = params.get("account").and_then(Value::as_str).unwrap_or("").to_string();

        let outcome: Result<Value, String> = match method {
            crate::settings::OVERRIDES_METHOD => Ok(provider.settings_overrides()),
            "native.helpers" => Ok(Value::Array(provider.native_helpers())),
            "native.call" => provider.native_call(&ctx, params["caller"].as_str().unwrap_or(""),
                params["helper"].as_str().unwrap_or(""), params["operation"].as_str().unwrap_or(""), &params["payload"]).await,
            crate::provider::SCHEDULES_LIST_METHOD => {
                serde_json::to_value(provider.schedules())
                    .map_err(|error| format!("排程申报无法序列化: {error}"))
            }
            proto::methods::gateway::CHAT => {
                match serde_json::from_value::<proto::ChatRequest>(params.clone()) {
                    Ok(req) => match crate::extensions::with_direct_proxy_override(
                        params.get("proxy_override").and_then(Value::as_bool) == Some(true),
                        provider.build_chat(&ctx, req),
                    ).await {
                        Ok(plan) => {
                            let reasoning = provider.outbound_reasoning(&plan.body);
                            let policy = provider.chat_policy(&plan.body);
                            let mut value = serde_json::json!({
                                "url": plan.url,
                                "headers": plan.headers,
                                "body": plan.body,
                                "upstream": plan.upstream,
                            });
                            if let Some(reasoning) = reasoning {
                                value["reasoning"] = serde_json::json!(reasoning);
                            }
                            if !policy.is_null() {
                                value["policy"] = policy;
                            }
                            Ok(value)
                        }
                        Err(e) => Err(e),
                    },
                    Err(e) => Err(format!("chat 参数无法解析: {e}")),
                }
            }
            crate::images::CAPABILITIES_METHOD => {
                Ok(serde_json::json!({
                    "generation": provider.supports_image_generation(),
                    "editing": provider.supports_image_editing(),
                }))
            }
            crate::images::GENERATE_METHOD | crate::images::EDIT_METHOD => {
                match serde_json::from_value::<crate::images::ImageRequest>(params.clone()) {
                    Ok(req) => {
                        let result = if method == crate::images::EDIT_METHOD {
                            provider.build_image_edit(&ctx, req).await
                        } else {
                            provider.build_image(&ctx, req).await
                        };
                        result.and_then(|plan| serde_json::to_value(plan)
                            .map_err(|error| format!("图片请求计划无法序列化: {error}")))
                    }
                    Err(error) => Err(crate::control_error(
                        400, format!("图片请求参数无法解析: {error}"), None, None,
                    )),
                }
            }
            proto::methods::gateway::CLASSIFY => {
                let status = params.get("status").and_then(Value::as_u64).unwrap_or(0) as u16;
                let body = params.get("body").cloned().unwrap_or(Value::Null);
                serde_json::to_value(provider.classify(status, &body))
                    .map_err(|e| format!("分类结果无法序列化: {e}"))
            }
            crate::extensions::ERROR_POLICY_METHOD => {
                let status = params.get("status").and_then(Value::as_u64).unwrap_or(0) as u16;
                let body = params.get("body").cloned().unwrap_or(Value::Null);
                Ok(provider.error_policy(status, &body))
            }
            proto::methods::gateway::IS_ERROR_RESPONSE => {
                let status = params.get("status").and_then(Value::as_u64).unwrap_or(0) as u16;
                let headers: std::collections::BTreeMap<String, String> = params
                    .get("headers")
                    .and_then(|v| serde_json::from_value(v.clone()).ok())
                    .unwrap_or_default();
                Ok(Value::Bool(provider.is_error_response(status, &headers)))
            }
            proto::methods::gateway::REFUSAL_MARKERS => {
                let (finishes, markers) = provider.refusal_markers();
                Ok(serde_json::json!({ "finishes": finishes, "markers": markers }))
            }
            crate::retry::RETRY_DECISION_METHOD => {
                let status = params.get("status").and_then(Value::as_u64).unwrap_or(0) as u16;
                let body = params.get("body").cloned().unwrap_or(Value::Null);
                let attempt = params.get("attempt").and_then(Value::as_u64).unwrap_or(0) as usize;
                let budget = params.get("budget").and_then(Value::as_u64).unwrap_or(0) as usize;
                serde_json::to_value(provider.retry_decision(status, &body, attempt, budget))
                    .map_err(|error| format!("重试决定无法序列化: {error}"))
            }
            proto::methods::gateway::RETRY_ADVICE => {
                let body = params.get("body").cloned().unwrap_or(Value::Null);
                let attempt = params.get("attempt").and_then(Value::as_u64).unwrap_or(0) as usize;
                let budget = params.get("budget").and_then(Value::as_u64).unwrap_or(0) as usize;
                match provider.retry_advice(&body, attempt, budget) {
                    Some(advice) => serde_json::to_value(advice)
                        .map_err(|e| format!("退避建议无法序列化: {e}")),
                    None => Ok(Value::Null),
                }
            }
            proto::methods::gateway::REASONING_PATCH => {
                let level = params.get("level").and_then(Value::as_str).unwrap_or("");
                let model = params.get("model").and_then(Value::as_str).unwrap_or("");
                let body = params.get("body").cloned().unwrap_or(Value::Null);
                provider.reasoning_patch_async(&ctx, level, model, &body).await
                    .and_then(|patch| serde_json::to_value(patch)
                        .map_err(|e| format!("档位结果无法序列化: {e}")))
            }
            proto::methods::gateway::COOLDOWN_MODELS => {
                let wire = params.get("wire_model").and_then(Value::as_str).unwrap_or("");
                serde_json::to_value(provider.cooldown_models(&account, wire))
                    .map_err(|e| format!("冷却结果无法序列化: {e}"))
            }
            proto::methods::gateway::TOKEN_ENSURE => {
                provider.ensure_token(&ctx, &account).await.map(Value::String)
            }
            proto::methods::gateway::TOKEN_REFRESH => {
                provider.refresh_token(&ctx, &account).await.map(Value::String)
            }
            proto::methods::gateway::TOKEN_EXPIRING => {
                provider.token_expiring(&ctx, &account).await.map(Value::Bool)
            }
            proto::methods::gateway::MODELS_LIST => provider.models(&ctx, &account).await.and_then(
                |list| serde_json::to_value(list).map_err(|e| format!("清单无法序列化: {e}")),
            ),
            proto::methods::gateway::MODELS_REFRESH => {
                let force = params.get("force").and_then(Value::as_bool).unwrap_or(false);
                provider.refresh_models_snapshot(&ctx, &account, force).await
            }
            proto::methods::gateway::USAGE_QUERY => provider.usage(&ctx, &account).await.map(|mut report| {
                let sources = provider.quota_sources(&report);
                if let Some(object) = report.as_object_mut() {
                    object.insert("quotaSources".to_string(), Value::Array(sources));
                }
                report
            }),
            proto::methods::gateway::CHECKIN_CLAIM => {
                let manual = params.get("manual").and_then(Value::as_bool).unwrap_or(false);
                crate::checkin::run(provider.as_ref(), &ctx, &account, manual).await.and_then(
                    |report| serde_json::to_value(report).map_err(|e| format!("签到结果无法序列化: {e}")),
                )
            }
            proto::methods::gateway::CLAIM => {
                let claim = params.get("claim").and_then(Value::as_str).unwrap_or("");
                provider.claim(&ctx, &account, claim).await
            }
            proto::methods::gateway::CLAIM_STATUS => {
                let refresh = params.get("refresh").and_then(Value::as_bool).unwrap_or(false);
                provider.claim_status(&ctx, &account, refresh).await
            }
            proto::methods::gateway::ADMIN_ACTION => {
                let action = params.get("action").and_then(Value::as_str).unwrap_or("");
                if action == "network.user-agent" && self.options.account_user_agent.is_some() {
                    Ok(serde_json::json!({ "accountWide": self.options.account_user_agent
                        .is_some_and(|supports| supports(&provider.provider_id())) }))
                } else if action.trim().is_empty() {
                    Err("admin.action 缺少 action".to_string())
                } else {
                    let payload = params.get("payload").cloned().unwrap_or(Value::Null);
                    provider.admin_action(&ctx, &account, action, &payload).await
                }
            }
            proto::methods::gateway::ACCOUNT_NORMALIZE => {
                match serde_json::from_value::<proto::NormalizeInput>(params.clone()) {
                    Ok(input) => provider.normalize_account(&ctx, input).await.and_then(|account| {
                        serde_json::to_value(account).map_err(|e| format!("账号无法序列化: {e}"))
                    }),
                    Err(e) => Err(format!("normalize 参数无法解析: {e}")),
                }
            }
            proto::methods::gateway::ACCOUNT_VIEW => {
                let secret = params.get("secret").cloned().unwrap_or(Value::Null);
                provider.account_view(&secret)
            }
            proto::methods::gateway::ACCOUNT_IDENTITY => {
                let secret = params.get("secret").cloned().unwrap_or(Value::Null);
                provider.account_identity(&secret).map(Value::String)
            }
            proto::methods::gateway::LOGIN_START => {
                let method_name = params.get("method").and_then(Value::as_str).unwrap_or("");
                let payload = params.get("payload").cloned().unwrap_or(Value::Null);
                provider.login_start(&ctx, method_name, &payload).await.and_then(|start| {
                    serde_json::to_value(start).map_err(|e| format!("登录启动无法序列化: {e}"))
                })
            }
            proto::methods::gateway::LOGIN_POLL => {
                let flow = params.get("flow").and_then(Value::as_str).unwrap_or("");
                provider.login_poll(&ctx, flow).await.and_then(|poll| {
                    serde_json::to_value(poll).map_err(|e| format!("登录轮询无法序列化: {e}"))
                })
            }
            proto::methods::gateway::LOGIN_CALLBACK => {
                match serde_json::from_value::<proto::LoginCallback>(params.clone()) {
                    Ok(callback) => provider.login_callback_result(&ctx, callback).await.and_then(|poll| {
                        serde_json::to_value(poll).map_err(|e| format!("登录回调无法序列化: {e}"))
                    }),
                    Err(e) => Err(format!("callback 参数无法解析: {e}")),
                }
            }
            proto::methods::gateway::LOGIN_CANCEL => {
                let flow = params.get("flow").and_then(Value::as_str).unwrap_or("");
                provider.login_cancel(&ctx, flow).await.map(|()| Value::Null)
            }
            _ => {
                self.reply_err(
                    id,
                    proto::WireError::with_code(
                        format!("不认识的方法 {method}"),
                        proto::WireError::NO_METHOD,
                    ),
                )
                .await;
                return;
            }
        };

        match outcome {
            Ok(value) => self.reply(id, value).await,
            Err(message) => self.reply_err(id, crate::errors::to_wire_error(message)).await,
        }
    }

    /// 流式转发（唯一会发多帧的方法）。
    async fn handle_conversation(self: &Arc<Self>, id: i64, params: Value) {
        let Some(provider) = self.provider_of(&params) else {
            self.reply_err(
                id,
                proto::WireError::with_code(
                    "params.provider 缺失或未知",
                    proto::WireError::BAD_PARAMS,
                ),
            )
            .await;
            return;
        };
        let ctx = self.ctx(&provider.provider_id());
        let req = match serde_json::from_value::<proto::ConversationRequest>(params.clone()) {
            Ok(req) => req,
            Err(e) => {
                self.reply_err(
                    id,
                    proto::WireError::with_code(
                        format!("conversation 参数无法解析: {e}"),
                        proto::WireError::BAD_PARAMS,
                    ),
                )
                .await;
                return;
            }
        };

        let cancel = Arc::new(Cancel::default());
        let credit = Arc::new(Semaphore::new(proto::DEFAULT_WINDOW_BYTES));
        self.running
            .lock()
            .await
            .insert(id, Running { cancel: cancel.clone(), credit: credit.clone() });
        // ── 为什么登记完还要再查一次关闭 ─────────────────────────
        // 这条流可能在 `closing` 置位**之前**就被派发出来了，于是 shutdown
        // 扫 `running` 的时候它还没登记，会被漏掉：「取消所有在途流」对它
        // 失效，它要么跑到上游超时，要么拖满整个宽限。补一次就地取消，
        // 把「登记」与「扫表」之间的这个窗口封掉。
        if self.closing.load(Ordering::Acquire) {
            cancel.cancel();
        }

        let mut sink = StreamSink {
            host: self.clone(),
            id,
            credit,
            cancel: cancel.clone(),
            head_sent: false,
        };
        let result = {
            let view = ConversationSink::new(&mut sink);
            // 不依赖 provider 自觉观察取消：drop Future 后清 running 与回调等待者。
            tokio::select! {
                biased;
                _ = cancel.cancelled() => Err("调用已被取消".to_string()),
                result = async {
                    let route = crate::egress::for_request(&ctx, proto::methods::gateway::CONVERSATION, &params).await?;
                    crate::egress::scope(route, provider.conversation(&ctx, req, view)).await
                } => result,
            }
        };

        self.running.lock().await.remove(&id);
        match result {
            _ if cancel.is_cancelled() => {
                self.reply_err(id, proto::WireError::with_code(
                    "调用已被取消", proto::WireError::ABORTED,
                )).await;
            }
            Ok(()) => self.reply(id, Value::Null).await,
            Err(message) => self.reply_err(id, crate::errors::to_wire_error(message)).await,
        }
    }

    /// 按 `params.provider` 找 provider。
    ///
    /// ── 为什么线性扫而不是建索引 ────────────────────────────────
    /// provider 数量很小（一个包最多几十家），而索引需要在 `init` 前后维护
    /// 两套状态（未 init 时索引为空、但 `chat` 可能在 init 之前到达 ——
    /// 网关不会那样做，但协议不禁止）。线性扫没有这个时序问题，代价是
    /// 每次几十次字符串比较，可以忽略。
    fn provider_of(&self, params: &Value) -> Option<Arc<dyn Provider>> {
        let id = params.get("provider").and_then(Value::as_str)?;
        self.providers.iter().find(|p| p.provider_id() == id).cloned()
    }

    fn ctx(self: &Arc<Self>, provider: &str) -> PluginCtx {
        let env = self.env.try_read().ok().and_then(|guard| guard.clone()).unwrap_or_else(|| {
            proto::HostEnv {
                data_dir: String::new(),
                host_version: String::new(),
                target: String::new(),
                proxy: String::new(),
                debug_traffic: false,
                loopback_port: 0,
            }
        });
        PluginCtx { env, call: Arc::new(CallHandle { host: Some(self.clone()), provider: provider.to_string() }) }
    }

    /// 收下一条回调应答。
    async fn settle(&self, frame: proto::Frame) {
        let waiter = self.pending.lock().await.remove(&frame.id);
        if let Some(tx) = waiter {
            let outcome = match frame.error {
                Some(err) => Err(err),
                None => Ok(frame.result.unwrap_or(Value::Null)),
            };
            let _ = tx.send(outcome);
        }
    }
}

/// 在调用方取消回调 Future 时也清理 pending，避免子进程 abort 留下等待者。
struct CallbackWaitGuard {
    host: Arc<Serve>,
    id: i64,
}

impl Drop for CallbackWaitGuard {
    fn drop(&mut self) {
        if let Ok(mut pending) = self.host.pending.try_lock() {
            pending.remove(&self.id);
        } else if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let host = self.host.clone();
            let id = self.id;
            runtime.spawn(async move { host.pending.lock().await.remove(&id); });
        }
    }
}

/// 回调发送端：`PluginCtx` 用它把请求发给网关并等应答。
struct CallHandle {
    host: Option<Arc<Serve>>,
    provider: String,
}

impl CallGateway for CallHandle {
    fn call<'a>(
        &'a self,
        method: &'a str,
        mut params: Value,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, StoreError>> + Send + 'a>,
    > {
        Box::pin(async move {
            let Some(host) = &self.host else {
                return Err(StoreError::Unavailable("插件宿主尚未启动".into()));
            };
            if method == proto::methods::plugin::STORE_UPDATE {
                let next = params.get("secret").cloned().unwrap_or(Value::Null);
                if let Some(adapter) = host.provider_of(&serde_json::json!({ "provider": self.provider })) {
                    if let Ok(public) = adapter.account_view(&next) {
                        if let Some(fields) = params.as_object_mut() {
                            fields.insert("public".to_string(), public);
                        }
                    }
                }
            }
            let id = host.next_id.fetch_add(1, Ordering::Relaxed);
            let (tx, rx) = oneshot::channel();
            {
                let mut pending = host.pending.lock().await;
                // ── 为什么在持锁状态里复查关闭标记 ──────────────────
                // shutdown 的 `fail_pending` 也要拿这把锁，所以「登记」与
                // 「清空」不会交错：要么它先清空、我们这里看见 closing 直接
                // 放弃登记；要么我们先登记、它随后把这条一起清掉。
                // 少了这一步，关闭期间新登记的回调会永远没人应答 —— 整条
                // 请求挂在那里，直到进程退出才被静默丢弃。
                if host.closing.load(Ordering::Acquire) {
                    return Err(StoreError::Unavailable("插件宿主正在关闭".into()));
                }
                pending.insert(id, tx);
            }
            let _waiter = CallbackWaitGuard { host: host.clone(), id };
            let frame = proto::Frame {
                id,
                method: Some(method.to_string()),
                params: Some(params),
                ..Default::default()
            };
            // 回调 Future 可能被取消；实际写帧独立完成，不能留下半行 JSON。
            let writing = {
                let host = host.clone();
                tokio::spawn(async move { host.write(frame).await })
            };
            match writing.await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    return Err(StoreError::Unavailable(format!("写网关失败: {error}")));
                }
                Err(_) => return Err(StoreError::Unavailable("写网关任务退出".into())),
            }
            match rx.await {
                Ok(Ok(value)) => Ok(value),
                Ok(Err(err)) => {
                    if err.code.as_deref() == Some("not_found") {
                        Err(StoreError::NotFound)
                    } else {
                        Err(StoreError::Rejected(err.message))
                    }
                }
                Err(_) => Err(StoreError::Unavailable("网关没有应答".into())),
            }
        })
    }
}

/// 流式输出的实现。
struct StreamSink {
    host: Arc<Serve>,
    id: i64,
    credit: Arc<Semaphore>,
    cancel: Arc<Cancel>,
    head_sent: bool,
}

impl SinkInner for StreamSink {
    fn cancellation(&self) -> Arc<Cancel> {
        self.cancel.clone()
    }

    fn send_head<'a>(&'a mut self, head: proto::StreamHead) -> crate::provider::SendFuture<'a, ()> {
        Box::pin(async move {
            if self.cancel.is_cancelled() {
                return Err("调用已被取消".to_string());
            }
            if self.head_sent {
                return Err("head 只能发一次".to_string());
            }
            self.head_sent = true;
            let mut headers = std::collections::BTreeMap::new();
            for (k, v) in head.headers {
                headers.insert(k.to_ascii_lowercase(), v);
            }
            let upstream = match serde_json::to_value(head.upstream) {
                Ok(Value::String(name)) => Some(name),
                _ => None,
            };
            let frame = proto::Frame {
                id: self.id,
                event: Some("head".into()),
                status: Some(head.status),
                headers: Some(headers),
                upstream,
                ..Default::default()
            };
            // 写帧不能中途取消，否则半行 JSON 会破坏其它请求的管道边界。
            self.host.write_stream_frame(frame, self.cancel.clone()).await.map_err(|e| format!("写 head 失败: {e}"))
        })
    }

    fn send_chunk<'a>(&'a mut self, bytes: &'a [u8]) -> crate::provider::SendFuture<'a, ()> {
        Box::pin(async move {
            if !self.head_sent {
                return Err("必须先发 head 再发 chunk".to_string());
            }
            // ── 为什么要切片 ─────────────────────────────────────
            // 额度窗口按「载荷 + 帧开销」计费，而一次 `send` 的载荷可能远大于
            // 窗口（作者直接丢进来一整段）。不切的话 `acquire_many` 会永远
            // 等不到那么多额度 —— 表现为流卡死，而不是报错。
            // 切成 MAX_CHUNK_BYTES 之后，单帧成本恒小于初始窗口。
            for piece in bytes.chunks(proto::MAX_CHUNK_BYTES) {
                if self.cancel.is_cancelled() {
                    return Err("调用已被取消".to_string());
                }
                let cost = piece.len() + proto::FRAME_OVERHEAD_BYTES;
                let permit = tokio::select! {
                    biased;
                    _ = self.cancel.cancelled() => return Err("调用已被取消".to_string()),
                    acquired = self.credit.clone().acquire_many_owned(cost as u32) => {
                        acquired.map_err(|_| "调用已被取消".to_string())?
                    }
                };
                // ── 为什么是 `forget()` 而不是 drop ─────────────────
                // drop 会把额度**立刻还回信号量**，于是窗口永远是满的 ——
                // 背压完全失效（实测：不还 credit 时插件照样把 4 MiB 全推
                // 完）。协议语义是「已发未还」：额度只有网关发 `credit{n}`
                // 时才该补回，那件事发生在 `dispatch` 里（`add_permits`）。
                // `forget()` 让这份 permit 永久消耗，正是要的语义。
                permit.forget();
                let frame = proto::Frame {
                    id: self.id,
                    event: Some("chunk".into()),
                    data: Some(proto::encode_chunk(piece)),
                    ..Default::default()
                };
                self.host.write_stream_frame(frame, self.cancel.clone()).await.map_err(|e| format!("写 chunk 失败: {e}"))?;
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    //! 关闭顺序的确定性回归。
    //!
    //! ── 为什么不依赖真实 Muse ──────────────────────────────────
    //! 这里要验的是「关闭与在途请求的时序」，与账号、Cookie、网络都无关。
    //! 用一条 `tokio::io::duplex` 冒充 stdin/stdout 之后，测试既能逐帧看到
    //! 插件写出了什么，也能精确控制业务什么时候结束 —— 每个断言都是确定的。
    //!
    //! ── 这些用例在修什么 ──────────────────────────────────────
    //! 改动前：`dispatch` 把请求 spawn 出去就不再管，`shutdown_providers`
    //! 直接 `provider.shutdown()`，于是
    //!   1. provider 会在 `native_call` 还在用浏览器时被拆掉；
    //!   2. 等网关回调的请求永远等不到应答（没有人清 `pending`）；
    //!   3. `process::exit` 可能把某帧截断在管道里。
    //! 每条用例都对应其中一个，且都是「旧实现必然失败」的形态。

    use super::*;
    use crate::provider::{ProviderMeta, SendFuture};
    use serde_json::json;
    use tokio::sync::Notify;

    /// 假 provider 的可控状态：测试通过它决定业务何时开始、何时结束。
    #[derive(Default)]
    struct FakeState {
        /// 业务正在执行（`provider.shutdown()` 据此判定是否发生了并发）。
        busy: AtomicBool,
        /// 闸门是否已经放开。
        gate_open: AtomicBool,
        /// `shutdown()` 被调用的次数。
        shutdowns: AtomicUsize,
        /// 是否观察到「在业务仍忙时调用了 shutdown」。
        shutdown_while_busy: AtomicBool,
        /// 业务进入的通知。
        entered: Notify,
        /// 放开闸门的通知。
        gate: Notify,
        /// 业务退出的通知（`wait_idle` 用）。
        idle: Notify,
        /// 置位后 `shutdown()` 返回错误，用来验证错误不被吞掉。
        shutdown_fails: AtomicBool,
    }

    impl FakeState {
        fn open_gate(&self) {
            self.gate_open.store(true, Ordering::Release);
            self.gate.notify_waiters();
        }

        /// 等到业务真的进入。
        ///
        /// 先登记等待者再复查标志，与 [`Cancel::cancelled`] 同一个写法：
        /// 少了这一步，通知恰好发生在登记之前就会丢唤醒，测试变成偶发挂起。
        async fn wait_entered(&self) {
            loop {
                let notified = self.entered.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if self.busy.load(Ordering::Acquire) { return; }
                notified.await;
            }
        }

        async fn wait_gate(&self) {
            loop {
                let notified = self.gate.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if self.gate_open.load(Ordering::Acquire) { return; }
                notified.await;
            }
        }

        /// 等到业务退出（`busy` 归 false）。
        async fn wait_idle(&self) {
            loop {
                let notified = self.idle.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if !self.busy.load(Ordering::Acquire) { return; }
                notified.await;
            }
        }
    }

    struct FakeProvider {
        id: String,
        state: Arc<FakeState>,
    }

    impl FakeProvider {
        fn new(id: &str) -> (Self, Arc<FakeState>) {
            let state = Arc::new(FakeState::default());
            (Self { id: id.to_string(), state: state.clone() }, state)
        }
    }

    impl Provider for FakeProvider {
        fn meta(&self) -> ProviderMeta {
            ProviderMeta::new(self.id.clone(), "fake")
        }

        fn shutdown<'a>(&'a self) -> SendFuture<'a, ()> {
            Box::pin(async move {
                self.state.shutdowns.fetch_add(1, Ordering::AcqRel);
                if self.state.busy.load(Ordering::Acquire) {
                    self.state.shutdown_while_busy.store(true, Ordering::Release);
                }
                if self.state.shutdown_fails.load(Ordering::Acquire) {
                    return Err("fake provider 关闭失败".to_string());
                }
                Ok(())
            })
        }

        fn native_call<'a>(
            &'a self, ctx: &'a PluginCtx, caller: &'a str, _helper: &'a str,
            operation: &'a str, _payload: &'a Value,
        ) -> SendFuture<'a, Value> {
            Box::pin(async move {
                match operation {
                    // 卡在闸门上：让「关闭」撞上一条还在跑的请求。
                    "hold" => {
                        self.state.busy.store(true, Ordering::Release);
                        self.state.entered.notify_waiters();
                        self.state.wait_gate().await;
                        self.state.busy.store(false, Ordering::Release);
                        self.state.idle.notify_waiters();
                        Ok(json!({ "operation": "hold" }))
                    }
                    // 真走一次网关回调：没有 fail_pending 时它会永久挂起。
                    "callback" => match ctx.store_get(&self.id, "").await {
                        Ok(_) => Ok(json!({ "operation": "callback" })),
                        Err(error) => Err(error.to_string()),
                    },
                    "panic" => panic!("fake provider 故意 panic"),
                    other => Ok(json!({ "operation": other, "caller": caller })),
                }
            })
        }
    }

    fn boxed(provider: FakeProvider) -> BoxProvider {
        Box::new(provider)
    }

    /// 默认宽限取得比测试里的人为延迟短很多，用例才跑得快；
    /// 唯一需要「等得到」的用例（在途请求）用的是 50ms 延迟，仍远小于它。
    fn options() -> ServeOptions {
        ServeOptions { shutdown_grace: Some(Duration::from_millis(500)), ..Default::default() }
    }

    struct Harness {
        host: Arc<Serve>,
        /// 网关 → 插件的写端；`None` 表示已经 EOF。
        stdin: Option<tokio::io::DuplexStream>,
        /// 插件 → 网关的读端。
        stdout: tokio::io::BufReader<tokio::io::DuplexStream>,
        runner: tokio::task::JoinHandle<std::io::Result<()>>,
    }

    fn harness(providers: Vec<BoxProvider>, options: ServeOptions) -> Harness {
        let (from_gateway, to_helper) = tokio::io::duplex(1 << 16);
        let (from_helper, to_gateway) = tokio::io::duplex(1 << 16);
        let host = Arc::new(Serve::with_output(providers, options, Box::new(from_helper)));
        let runner = {
            let host = host.clone();
            tokio::spawn(async move { host.run_with_reader(proto::frame::buffered(to_helper)).await })
        };
        Harness {
            host,
            stdin: Some(from_gateway),
            stdout: proto::frame::buffered(to_gateway),
            runner,
        }
    }

    impl Harness {
        async fn send(&mut self, id: i64, method: &str, params: Value) {
            let frame = proto::Frame {
                id,
                method: Some(method.to_string()),
                params: Some(params),
                ..Default::default()
            };
            let stdin = self.stdin.as_mut().expect("stdin 应仍然打开");
            proto::write_frame(stdin, &frame).await.expect("请求帧应能写入");
        }

        async fn recv(&mut self) -> proto::Frame {
            tokio::time::timeout(Duration::from_secs(5), proto::read_frame(&mut self.stdout))
                .await
                .expect("应答必须在超时前到达（否则就是关闭路径挂住了）")
                .expect("帧应可读")
                .expect("stdout 不应在应答前关闭")
        }

        fn close_stdin(&mut self) {
            self.stdin = None;
        }

        async fn wait_runner(&mut self) -> std::io::Result<()> {
            (&mut self.runner).await.expect("主循环 task 不应 panic")
        }
    }

    /// 关闭撞上「正在执行的 native_call」：必须等它结束再关 provider。
    ///
    /// 旧实现里 `shutdown_providers` 不知道有在途请求，会立刻
    /// `provider.shutdown()` —— 浏览器就这样在别人手里被拆掉。
    #[tokio::test]
    async fn shutdown_waits_for_in_flight_native_call_before_closing_provider() {
        let (fake, state) = FakeProvider::new("fake");
        let mut h = harness(vec![boxed(fake)], options());

        h.send(1, "native.call", json!({ "provider": "fake", "operation": "hold" })).await;
        state.wait_entered().await;
        assert!(state.busy.load(Ordering::Acquire), "业务应已在执行中");

        h.close_stdin(); // stdin EOF：触发收尾
        tokio::time::sleep(Duration::from_millis(50)).await;
        state.open_gate();

        let reply = h.recv().await;
        assert_eq!(reply.id, 1);
        assert!(reply.error.is_none(), "在途请求应正常完成：{:?}", reply.error);

        h.wait_runner().await.expect("EOF 收尾应成功");
        assert_eq!(state.shutdowns.load(Ordering::Acquire), 1, "provider.shutdown 应被调用一次");
        assert!(
            !state.shutdown_while_busy.load(Ordering::Acquire),
            "provider.shutdown 不得与仍在执行的请求并发"
        );
    }

    /// 一条正等网关回调的请求，在宿主关闭时必须被唤醒并收到明确错误。
    ///
    /// 旧实现没有人清 `pending`：这条请求会一直挂着，直到进程退出才被
    /// 静默丢弃 —— 网关侧表现为一条毫无线索的超时。
    #[tokio::test]
    async fn shutdown_releases_pending_callback_waiters() {
        let (fake, _state) = FakeProvider::new("fake");
        let mut h = harness(vec![boxed(fake)], options());

        h.send(5, "native.call", json!({ "provider": "fake", "operation": "callback" })).await;

        // 先读到 provider 发出的回调请求 —— 说明它此刻正卡在等应答。
        let callback = h.recv().await;
        assert_eq!(callback.kind(), proto::FrameKind::Request);
        assert_eq!(callback.method.as_deref(), Some(proto::methods::plugin::STORE_GET));
        assert_eq!(h.host.pending.lock().await.len(), 1, "此刻应有一个等待中的回调");

        h.close_stdin(); // 网关不再应答，直接 EOF

        let reply = h.recv().await;
        assert_eq!(reply.id, 5, "原请求必须收到明确结局，不能永久挂起");
        assert!(reply.error.is_some(), "回调因宿主关闭而失败，请求应回错误帧");

        h.wait_runner().await.expect("收尾应成功");
        assert!(h.host.pending.lock().await.is_empty(), "关闭后不得残留 pending 等待者");
    }

    /// 关闭开始后到达的请求必须被明确拒绝，不得再派发执行。
    #[tokio::test]
    async fn requests_arriving_after_shutdown_start_are_rejected() {
        let (fake, state) = FakeProvider::new("fake");
        let mut h = harness(vec![boxed(fake)], options());

        // stdin 仍开着，只把宿主推进收尾：模拟「关闭已开始，读循环还能读到帧」。
        h.host.shutdown_providers().await.expect("收尾应成功");

        h.send(2, "native.call", json!({ "provider": "fake", "operation": "hold" })).await;
        let reply = h.recv().await;
        assert_eq!(reply.id, 2);
        let error = reply.error.expect("关闭中的请求必须收到明确错误");
        assert!(error.message.contains("正在关闭"), "实际错误：{error}");
        assert!(!state.busy.load(Ordering::Acquire), "关闭中的请求不得被派发执行");
    }

    /// 重复 shutdown 安全：provider 只释放一次，第二次直接复用结果。
    #[tokio::test]
    async fn repeated_shutdown_releases_resources_once() {
        let (fake, state) = FakeProvider::new("fake");
        let h = harness(vec![boxed(fake)], options());

        h.host.shutdown_providers().await.expect("第一次收尾应成功");
        h.host.shutdown_providers().await.expect("重复收尾应复用结果");
        assert_eq!(state.shutdowns.load(Ordering::Acquire), 1, "provider.shutdown 只应调用一次");
    }

    /// 请求正常完成时写出的是一帧完整应答（不因新加的写静默而截断）。
    #[tokio::test]
    async fn completed_request_writes_one_complete_frame() {
        let (fake, _state) = FakeProvider::new("fake");
        let mut h = harness(vec![boxed(fake)], options());

        h.send(7, "native.call", json!({ "provider": "fake", "operation": "quick" })).await;
        let reply = h.recv().await;
        assert_eq!(reply.id, 7);
        assert_eq!(reply.kind(), proto::FrameKind::Reply, "必须是一帧完整应答");
        assert_eq!(reply.result.as_ref().expect("reply 应带 result")["operation"], json!("quick"));

        h.close_stdin();
        h.wait_runner().await.expect("正常 EOF 应干净退出");
    }

    /// 一个请求 panic 不得影响其它 provider 的请求，且它自己要有明确结局。
    #[tokio::test]
    async fn panicking_request_does_not_break_other_providers() {
        let (boom, _) = FakeProvider::new("boom");
        let (ok, _) = FakeProvider::new("ok");
        let mut h = harness(vec![boxed(boom), boxed(ok)], options());

        h.send(1, "native.call", json!({ "provider": "boom", "operation": "panic" })).await;
        h.send(2, "native.call", json!({ "provider": "ok", "operation": "quick" })).await;

        for _ in 0..2 {
            let frame = h.recv().await;
            match frame.id {
                1 => assert!(frame.error.is_some(), "panic 的请求必须收到明确错误帧"),
                2 => assert!(frame.error.is_none(), "另一个 provider 必须不受影响：{:?}", frame.error),
                other => panic!("收到意外 id {other}"),
            }
        }

        h.close_stdin();
        let _ = h.wait_runner().await;
    }

    /// 协议错误（坏帧）同样要走完整收尾：provider 必须被关掉，且主循环以
    /// 错误结束（让网关重启我们，而不是当成正常退出）。
    #[tokio::test]
    async fn protocol_error_still_drains_and_closes_providers() {
        use tokio::io::AsyncWriteExt;

        let (fake, state) = FakeProvider::new("fake");
        let mut h = harness(vec![boxed(fake)], options());

        {
            let stdin = h.stdin.as_mut().expect("stdin 应仍然打开");
            stdin.write_all(b"not-a-frame\n").await.expect("坏帧应能写入");
            stdin.flush().await.expect("应能 flush");
        }

        let error = h.wait_runner().await.expect_err("协议错误必须让主循环以错误收尾");
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
        assert_eq!(state.shutdowns.load(Ordering::Acquire), 1, "协议错误也必须关掉 provider");
    }

    /// `shutdown` 请求：应答必须先完整写出，退出动作才被触发。
    ///
    /// 这里装的退出钩子不杀进程 —— 否则这条测试会把它自己带走。能读到应答
    /// 本身就证明「退出发生在应答之后」：若退出先行，`write` 会被 exiting
    /// 拒掉，测试只能读到 EOF。
    #[tokio::test]
    async fn shutdown_request_replies_before_process_exit() {
        fn do_not_exit(_code: i32) {}

        let (fake, state) = FakeProvider::new("fake");
        let mut h = harness(
            vec![boxed(fake)],
            ServeOptions { exit_process: Some(do_not_exit), ..options() },
        );

        h.send(9, proto::methods::gateway::SHUTDOWN, json!({})).await;
        let reply = h.recv().await;
        assert_eq!(reply.id, 9);
        assert!(reply.error.is_none(), "shutdown 应答应成功：{:?}", reply.error);
        assert_eq!(state.shutdowns.load(Ordering::Acquire), 1);

        h.close_stdin();
        let _ = h.wait_runner().await;
    }

    // ── 宽限期边界：这一组是「绝不并发关 provider」的核心回归 ─────────

    /// 宽限期内必须处于「等待」，不得提前关 provider。
    #[tokio::test]
    async fn grace_period_does_not_close_provider_early() {
        let (fake, state) = FakeProvider::new("fake");
        let mut h = harness(vec![boxed(fake)], options());

        h.send(1, "native.call", json!({ "provider": "fake", "operation": "hold" })).await;
        state.wait_entered().await;
        h.close_stdin();

        // 宽限才刚开始：应该是「等」而不是「已经关了」。
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(
            state.shutdowns.load(Ordering::Acquire),
            0,
            "宽限期内不得提前关闭 provider"
        );

        state.open_gate();
        let reply = h.recv().await;
        assert!(reply.error.is_none(), "在途请求应正常完成：{:?}", reply.error);

        h.wait_runner().await.expect("收尾应成功");
        assert_eq!(state.shutdowns.load(Ordering::Acquire), 1);
        assert!(!state.shutdown_while_busy.load(Ordering::Acquire));
    }

    /// 宽限到期不算完：请求结束后必须**补完**真正的 provider.shutdown()。
    ///
    /// 两个断言缺一不可 ——「延迟期间不得关」和「最终必须关」。只验前者会
    /// 得到一个永远不释放资源的实现，只验后者会得到一个并发拆资源的实现。
    #[tokio::test]
    async fn grace_expiry_defers_shutdown_until_in_flight_finishes() {
        let (fake, state) = FakeProvider::new("fake");
        let h = harness(
            vec![boxed(fake)],
            ServeOptions {
                shutdown_grace: Some(Duration::from_millis(60)),
                ..Default::default()
            },
        );

        // 用一条在途请求把收尾卡住（不经 stdin：这里只关心收尾本身）。
        let state2 = state.clone();
        let stuck = tokio::spawn({
            let host = h.host.clone();
            async move {
                let guard = host.admit().expect("关闭前应能登记");
                state2.busy.store(true, Ordering::Release);
                state2.entered.notify_waiters();
                state2.wait_gate().await;
                state2.busy.store(false, Ordering::Release);
                state2.idle.notify_waiters();
                drop(guard);
            }
        });
        state.wait_entered().await;

        let finalize = tokio::spawn({
            let host = h.host.clone();
            async move { host.shutdown_providers().await }
        });

        // 已过宽限：仍在延迟收尾，既不能关 provider，也不能声称完成。
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(!finalize.is_finished(), "在途请求未结束，延迟收尾不得完成");
        assert_eq!(
            state.shutdowns.load(Ordering::Acquire),
            0,
            "延迟期间绝不能关闭 provider"
        );
        assert!(!state.shutdown_while_busy.load(Ordering::Acquire));

        // 请求结束后，延迟收尾必须自己走完。
        state.open_gate();
        finalize
            .await
            .expect("收尾任务不应 panic")
            .expect("请求结束后延迟收尾应成功");
        assert_eq!(state.shutdowns.load(Ordering::Acquire), 1, "延迟收尾必须真的关掉 provider");
        assert!(
            !state.shutdown_while_busy.load(Ordering::Acquire),
            "关闭发生时请求应已结束"
        );
        let _ = stuck.await;
    }

    /// 永不结束的请求：既不并发关闭，也不谎报清理完成。
    ///
    /// 「谎报」有两种形态，这条用例两种都堵：一是 `shutdown_providers()`
    /// 提前返回 Ok，二是它提前把 provider.shutdown() 调掉。
    #[tokio::test]
    async fn never_ending_request_never_triggers_concurrent_shutdown() {
        let (fake, state) = FakeProvider::new("fake");
        let h = harness(
            vec![boxed(fake)],
            ServeOptions {
                shutdown_grace: Some(Duration::from_millis(50)),
                ..Default::default()
            },
        );

        // 一条永不结束的在途请求（闸门一直不放）。
        let state2 = state.clone();
        let stuck = tokio::spawn({
            let host = h.host.clone();
            async move {
                let guard = host.admit().expect("关闭前应能登记");
                state2.busy.store(true, Ordering::Release);
                state2.entered.notify_waiters();
                state2.wait_gate().await;
                // 与 FakeProvider 的 `hold` 操作一样，手工模拟的在途请求在退出时
                // 必须复位 busy 并唤醒 wait_idle。此前只 drop(guard)，令
                // wait_idle() 永远等不到 busy=false，测试必挂（与关闭逻辑无关）。
                state2.busy.store(false, Ordering::Release);
                state2.idle.notify_waiters();
                drop(guard);
            }
        });
        state.wait_entered().await;

        let finalize = tokio::spawn({
            let host = h.host.clone();
            async move { host.shutdown_providers().await }
        });

        // 远超宽限：不许关 provider，也不许把收尾说成完成。
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(
            state.shutdowns.load(Ordering::Acquire),
            0,
            "永不结束的请求不得触发并发关闭"
        );
        assert!(!state.shutdown_while_busy.load(Ordering::Acquire));
        assert!(
            !finalize.is_finished(),
            "收尾不得谎报完成：请求还在跑，资源也还在它手里"
        );

        // 放行之后必须自己走完，而不是停在半路。
        state.open_gate();
        state.wait_idle().await; // 确认请求真的退出了，而不只是放开了闸门
        finalize
            .await
            .expect("收尾任务不应 panic")
            .expect("请求结束后应完成真实清理");
        assert_eq!(state.shutdowns.load(Ordering::Acquire), 1);
        assert!(!state.shutdown_while_busy.load(Ordering::Acquire));
        let _ = stuck.await;
    }

    /// shutdown 失败必须把原始错误交给调用方，且不重复关闭。
    #[tokio::test]
    async fn shutdown_failure_keeps_the_original_error() {
        let (fake, state) = FakeProvider::new("fake");
        state.shutdown_fails.store(true, Ordering::Release);
        let h = harness(vec![boxed(fake)], options());

        let error = h.host.shutdown_providers().await.expect_err("provider 关闭失败必须上报");
        assert!(
            error.contains("fake provider 关闭失败"),
            "原始错误不得被吞：{error}"
        );

        let again = h.host.shutdown_providers().await.expect_err("重复调用应复用同一结果");
        assert!(again.contains("fake provider 关闭失败"), "重复调用丢掉了错误原因：{again}");
        assert_eq!(
            state.shutdowns.load(Ordering::Acquire),
            1,
            "失败结果同样幂等：不得重复调用 provider.shutdown"
        );
    }

    /// 协议错误入口：宽限到期也不得提前退出，必须等请求结束再真正清理。
    #[tokio::test]
    async fn protocol_error_timeout_still_completes_deferred_cleanup() {
        use tokio::io::AsyncWriteExt;

        let (fake, state) = FakeProvider::new("fake");
        let mut h = harness(
            vec![boxed(fake)],
            ServeOptions {
                shutdown_grace: Some(Duration::from_millis(60)),
                ..Default::default()
            },
        );

        h.send(1, "native.call", json!({ "provider": "fake", "operation": "hold" })).await;
        state.wait_entered().await;

        {
            let stdin = h.stdin.as_mut().expect("stdin 应仍然打开");
            stdin.write_all(b"not-a-frame\n").await.expect("坏帧应能写入");
            stdin.flush().await.expect("应能 flush");
        }

        // 已过宽限：主循环必须还活着 —— 一旦在这里返回，runtime 收起来就会
        // 把延迟收尾一起丢掉，Chromium 就没人关了。
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(!h.runner.is_finished(), "协议错误也不得在在途请求结束前退出");
        assert_eq!(
            state.shutdowns.load(Ordering::Acquire),
            0,
            "延迟期间绝不能关闭 provider"
        );

        state.open_gate();
        let error = h.wait_runner().await.expect_err("协议错误仍应以错误收尾");
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
        assert_eq!(state.shutdowns.load(Ordering::Acquire), 1, "延迟收尾必须真的关掉 provider");
        assert!(!state.shutdown_while_busy.load(Ordering::Acquire));
    }

    /// EOF 入口：宽限到期后不得提前结束主循环并留下 Provider 资源。
    #[tokio::test]
    async fn eof_timeout_does_not_exit_before_provider_cleanup() {
        let (fake, state) = FakeProvider::new("fake");
        let mut h = harness(
            vec![boxed(fake)],
            ServeOptions {
                shutdown_grace: Some(Duration::from_millis(60)),
                ..Default::default()
            },
        );

        h.send(1, "native.call", json!({ "provider": "fake", "operation": "hold" })).await;
        state.wait_entered().await;
        h.close_stdin(); // EOF 入口

        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(!h.runner.is_finished(), "宽限到期后主循环不得提前返回");
        assert_eq!(
            state.shutdowns.load(Ordering::Acquire),
            0,
            "在途未结束不得关闭 provider"
        );

        state.open_gate();
        h.wait_runner().await.expect("在途结束后收尾应成功");
        assert_eq!(state.shutdowns.load(Ordering::Acquire), 1);
        assert!(!state.shutdown_while_busy.load(Ordering::Acquire));
    }

    /// SHUTDOWN 帧必须**在派发前**就关闸：之后到达的普通请求一律被拒绝。
    ///
    /// 这条用一条在途请求把真正的收尾卡在宽限里，因此「关闸」与「跑完收尾」
    /// 在时间上被分开：若关闸发生在异步 task 里，紧接着发的普通请求就会被
    /// 正常受理 —— 那正是要防的窗口。
    #[tokio::test]
    async fn shutdown_frame_closes_gate_before_dispatch() {
        fn do_not_exit(_code: i32) {}

        let (fake, state) = FakeProvider::new("fake");
        let mut h = harness(
            vec![boxed(fake)],
            ServeOptions { exit_process: Some(do_not_exit), ..options() },
        );

        h.send(1, "native.call", json!({ "provider": "fake", "operation": "hold" })).await;
        state.wait_entered().await;

        h.send(2, proto::methods::gateway::SHUTDOWN, json!({})).await;
        // 紧接着（不等任何调度）发一条普通请求。
        h.send(3, "native.call", json!({ "provider": "fake", "operation": "quick" })).await;

        let rejected = h.recv().await;
        assert_eq!(rejected.id, 3, "先到的应是被拒绝的那条普通请求");
        let error = rejected.error.expect("SHUTDOWN 之后到达的普通请求必须被拒绝");
        assert!(error.message.contains("正在关闭"), "实际错误：{error}");

        // 放行门闩：关闭收尾正在等这条在途 hold 请求结束。测试此前只发了
        // hold 却从未 open_gate，导致 id=1 与 id=2 的应答永远不到、recv 5 秒
        // 超时（serve.rs:1513）。这里放开后，顺序断言才真正可验证。
        state.open_gate();
        state.wait_idle().await;

        // 在途请求的应答先于 SHUTDOWN 的应答（收尾要等它结束）。
        let finished = h.recv().await;
        assert_eq!(finished.id, 1, "在途请求应先正常完成");
        assert!(finished.error.is_none(), "在途请求不得被关闭过程破坏：{:?}", finished.error);

        let shutdown_reply = h.recv().await;
        assert_eq!(shutdown_reply.id, 2, "SHUTDOWN 应答最后到");
        assert!(shutdown_reply.error.is_none(), "{:?}", shutdown_reply.error);

        h.close_stdin();
        let _ = h.wait_runner().await;
    }

    /// 重复 SHUTDOWN：provider 只关闭一次，且错误响应保持一致。
    #[tokio::test]
    async fn repeated_shutdown_frame_does_not_close_twice() {
        fn do_not_exit(_code: i32) {}

        let (fake, state) = FakeProvider::new("fake");
        let mut h = harness(
            vec![boxed(fake)],
            ServeOptions { exit_process: Some(do_not_exit), ..options() },
        );

        h.send(1, proto::methods::gateway::SHUTDOWN, json!({})).await;
        h.send(2, proto::methods::gateway::SHUTDOWN, json!({})).await;

        let first = h.recv().await;
        assert!(first.error.is_none(), "第一条 SHUTDOWN 应答应成功：{:?}", first.error);

        // 第二条可能被 exiting 拒掉（那是对的：进程已在退出中），
        // 但无论回没回，provider 都只能被关一次。
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            state.shutdowns.load(Ordering::Acquire),
            1,
            "重复 SHUTDOWN 不得重复关闭 provider"
        );

        h.close_stdin();
        let _ = h.wait_runner().await;
    }
}

