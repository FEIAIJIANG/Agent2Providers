//! Muse 专用原生辅助 Provider。
//!
//! 该 Provider 不提供模型或账号能力，只向已授权的 Muse WASM Provider
//! 暴露严格受限的本机 Chromium Runtime 操作。

mod chat;
mod media;
mod process_tree;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use agent2api_provider_sdk::{PluginCtx, Provider, ProviderMeta, SendFuture};
use futures::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tokio::process::{Child, Command};
use tokio::sync::Mutex;

use process_tree::{
    settle_process_tree, NoTree, PendingTree, ProcessTree, ProcessTreeControl, TreeOutcome,
};

pub const ID: &str = "muse-runtime";
pub const HELPER_ID: &str = "muse.browser.v1";
const CALLER_ID: &str = "muse";
const OP_RUNTIME_CHECK: &str = "runtime.check";
const OP_RUNTIME_STATUS: &str = "runtime.status";
const OP_BROWSER_START: &str = "browser.start";
const OP_BROWSER_STOP: &str = "browser.stop";
const OP_CONTEXT_ENSURE: &str = "context.ensure";
const OP_CONTEXT_DISPOSE: &str = "context.dispose";
const OP_CONTEXT_SET_COOKIES: &str = "context.set_cookies";
const OP_SESSION_VERIFY: &str = "session.verify";
const OP_CONTEXT_GET_COOKIES: &str = "context.get_cookies";
const OP_CHAT_SEND: &str = "chat.send";
const OP_MEDIA_GENERATE_IMAGE: &str = "media.generate_image";
const OP_MEDIA_GENERATE_VIDEO: &str = "media.generate_video";
const OP_MEDIA_CANCEL_VIDEO: &str = "media.cancel_video_generation";
const OP_MEDIA_PREPARE_IMAGE: &str = "media.prepare_latest_image";
const OP_MEDIA_READ_CHUNK: &str = "media.read_chunk";
const OP_MEDIA_CLEAR: &str = "media.clear";
const OP_MEDIA_UPLOAD_BEGIN: &str = "media.upload_begin";
const OP_MEDIA_UPLOAD_CHUNK: &str = "media.upload_chunk";
const OP_MEDIA_UPLOAD_ATTACH: &str = "media.upload_attach";
const OP_MEDIA_CLEAR_UPLOADS: &str = "media.clear_uploads";

#[cfg(test)]
static CHROMIUM_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
const STARTUP_TIMEOUT: Duration = Duration::from_secs(12);

#[derive(Default)]
pub struct MuseRuntimeProvider {
    browser: Mutex<Option<BrowserRuntime>>,
}

struct BrowserRuntime {
    child: Child,
    /// 本 Runtime 专属的进程树边界（Windows: 独立 Job；Ubuntu: 独立进程组）。
    /// 生命周期与 Runtime 一致：只在确认整棵树退出且 profile 已清理后才释放。
    tree: ProcessTree,
    profile_dir: PathBuf,
    port: u16,
    contexts: HashMap<String, BrowserContext>,
}
struct BrowserContext {
    id: String,
    proxy_server: Option<String>,
    target_id: Option<String>,
    media: Option<media::MediaHandle>,
    uploads: HashMap<String, media::UploadHandle>,
    active_video_task: Option<String>,
    cancel_video_task: Option<String>,
}

/// 单次 CDP WebSocket 发送的上限。
///
/// 发送阶段是唯一会让整个 Runtime 永久卡住的地方：对端不读、网络栈不 flush 时
/// `SinkExt::send` 可以无限等待。所有发送都必须走这个上限，超时即失败。
const CDP_SEND_TIMEOUT: Duration = Duration::from_secs(5);
/// 关闭 CDP WebSocket 的上限。
///
/// `SinkExt::close` 同样可能永远等不到对端。关闭只是**尽力而为**：超时就直接丢弃
/// socket，让底层 TCP 连接随 drop 释放，不能让它阻塞 Runtime 关闭流程。
const CDP_CLOSE_TIMEOUT: Duration = Duration::from_secs(2);
/// 等待 Runtime Mutex 的上限。
///
/// 需要大于一次 `verify_session` 的总期限（20 秒），否则正常的会话校验期间
/// 并发的 status/stop 会被误判成"锁卡死"。超时只返回错误，**不碰槽位**。
const RUNTIME_LOCK_TIMEOUT: Duration = Duration::from_secs(30);
/// `verify_session` 的总期限：覆盖其中的 HTTP、连接、发送、接收与关闭。
const VERIFY_SESSION_BUDGET: Duration = Duration::from_secs(20);

/// CDP `Browser.close` 的往返宽限（本机回环，正常在毫秒级）。
const CDP_CLOSE_GRACE: Duration = Duration::from_secs(5);
/// 进程退出宽限：`Browser.close` 之后 Chromium 需要时间回收渲染/GPU 子进程。
const PROCESS_EXIT_GRACE: Duration = Duration::from_secs(5);
/// 进程树清理宽限：launcher 已退出但树里仍有存活子进程时，定向终止后
/// 轮询确认树清空的上限。超时即报错并保留 runtime 与 profile。
const TREE_EXIT_GRACE: Duration = Duration::from_secs(5);
/// 临时 profile 目录删除的重试次数与间隔。
///
/// Windows 上文件句柄的释放略晚于 `wait()` 返回，一次删不掉不代表永久删不掉；
/// 重试是**有限**的，最终仍失败会作为错误上报，不会伪装成清理成功。
const PROFILE_DIR_REMOVE_ATTEMPTS: u32 = 3;
const PROFILE_DIR_REMOVE_PAUSE: Duration = Duration::from_millis(50);

/// Chromium 进程这次是怎么结束的。
///
/// 区分它们是因为对运维的含义完全不同：`CdpClosed` 说明 CDP 通路健康，
/// `Signalled` 说明每次关闭都要靠终止信号兜底（值得排查），
/// `SignalFailedButExited` 说明只是撞上了「刚退出」的竞态。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExitPath {
    /// 调用前进程已退出（重复 stop / shutdown 走这里）。
    AlreadyExited,
    /// CDP `Browser.close` 生效，进程自行退出。
    CdpClosed,
    /// CDP 失败或超时，由终止信号兜底，随后有界等待回收。
    Signalled,
    /// 终止信号发送失败，但复查确认进程已退出（多为刚退出的竞态，Unix 上是 ESRCH）。
    SignalFailedButExited,
}

impl ExitPath {
    fn as_str(self) -> &'static str {
        match self {
            Self::AlreadyExited => "already_exited",
            Self::CdpClosed => "cdp_closed",
            Self::Signalled => "signalled",
            Self::SignalFailedButExited => "signal_failed_but_exited",
        }
    }
}

/// 一次关闭过程的结论。
///
/// `warnings` 收集「没走最理想路径但结果仍可接受」的诊断（CDP 不可达、
/// `Browser.close` 超时等）。它们必须原样上报，不能吞掉 —— 那是判断
/// 「Chromium 是不是每次都得靠 kill」的唯一线索。
#[derive(Debug)]
struct BrowserStopReport {
    exit_path: ExitPath,
    /// launcher 退出后进程树里仍有存活子进程，且已对**本 Runtime 的**树定向
    /// 终止并确认清空。为 `false` 表示树在 launcher 退出时已自然清空。
    tree_terminated: bool,
    warnings: Vec<String>,
}

impl BrowserStopReport {
    fn summary(&self) -> String {
        if self.warnings.is_empty() {
            self.exit_path.as_str().to_string()
        } else {
            format!("{}：{}", self.exit_path.as_str(), self.warnings.join("；"))
        }
    }
}

/// 可注入的进程控制。
///
/// 真实实现是 [`tokio::process::Child`]；测试换成可编程替身，就能在不启动
/// Chromium 的前提下确定性覆盖「CDP 不可达 / 终止信号失败 / 等待超时」这些
/// 在真实浏览器上几乎无法复现的路径。
///
/// 这里刻意把「发信号」与「等退出」拆成两个方法：**发送阶段不许等待**。
/// `Child::kill()` 是 `start_kill()` + `wait()`，直接用它会让关闭流程在
/// 有界等待之前就无限阻塞 —— 这正是要避免的形态。
trait BrowserProcess {
    /// 进程是否已退出（非阻塞，不回收）。
    fn has_exited(&mut self) -> Result<bool, String>;
    /// 有界等待进程退出并回收；`Err` = 等待失败或超时。
    fn wait_exit<'a>(&'a mut self, limit: Duration) -> SendFuture<'a, ()>;
    /// 只发送终止信号，**不等进程退出**；`Err` = 信号没能发出。
    ///
    /// 是同步方法而不是 future：让「发送阶段阻塞」在类型层面就写不出来。
    fn signal_terminate(&mut self) -> Result<(), String>;
}

impl BrowserProcess for Child {
    fn has_exited(&mut self) -> Result<bool, String> {
        Child::try_wait(self)
            .map(|status| status.is_some())
            .map_err(|error| format!("无法查询 Chromium 进程状态: {error}"))
    }

    fn wait_exit<'a>(&'a mut self, limit: Duration) -> SendFuture<'a, ()> {
        Box::pin(async move {
            // `Child::wait` 在 Windows 上是 WaitForSingleObject + 取退出码，
            // 在 Ubuntu 上是 waitpid；两者都真正回收直接子进程。
            match tokio::time::timeout(limit, Child::wait(self)).await {
                Ok(Ok(_status)) => Ok(()),
                Ok(Err(error)) => Err(format!("等待 Chromium 进程退出失败: {error}")),
                Err(_) => Err(format!("等待 Chromium 进程退出超时（{}ms）", limit.as_millis())),
            }
        })
    }

    fn signal_terminate(&mut self) -> Result<(), String> {
        // `start_kill` 只投递信号（Windows: TerminateProcess，Ubuntu: SIGKILL），
        // 不等待、不回收；回收统一交给有界的 `wait_exit`。
        // 只针对我们启动的那个直接子进程，不按进程名做全局清理。
        Child::start_kill(self).map_err(|error| format!("发送 Chromium 终止信号失败: {error}"))
    }
}

fn describe(warnings: &[String]) -> String {
    if warnings.is_empty() {
        "无额外诊断".to_string()
    } else {
        warnings.join("；")
    }
}

/// Ask Chromium to close itself before signalling the launcher process.
///
/// `start_kill()` only terminates the browser launcher, and it does not wait:
/// renderer and GPU helpers are separate processes, so on Windows they can
/// survive the launcher and keep the temporary profile locked. `Browser.close`
/// is a fixed, allowlisted CDP operation that makes Chromium shut down its
/// whole process tree on both Windows and Ubuntu. The final signal is only a
/// fallback for a browser that no longer answers CDP, and the reap that
/// follows it is bounded by `exit_grace`.
///
/// 返回 `Err` 的唯一含义是**进程没能确认退出**（终止信号发不出去且仍在运行，
/// 或信号发出后仍等不到退出）。这种情况绝不能当成清理成功。
async fn terminate_browser<P>(
    process: &mut P,
    close: SendFuture<'_, Value>,
    cdp_grace: Duration,
    exit_grace: Duration,
) -> Result<BrowserStopReport, String>
where
    P: BrowserProcess + ?Sized,
{
    let mut warnings = Vec::new();

    match process.has_exited() {
        // 已经退出：不碰 CDP、不重复发信号 —— 重复 stop / shutdown 必须幂等。
        Ok(true) => return Ok(BrowserStopReport {
            exit_path: ExitPath::AlreadyExited,
            tree_terminated: false,
            warnings,
        }),
        Ok(false) => {}
        // 状态未知：按「可能还活着」处理，继续走关闭流程。
        Err(message) => warnings.push(message),
    }

    let mut cdp_closed = false;
    match tokio::time::timeout(cdp_grace, close).await {
        Ok(Ok(_)) => cdp_closed = true,
        Ok(Err(message)) => {
            warnings.push(format!("CDP Browser.close 失败，改用终止信号兜底: {message}"));
        }
        Err(_) => warnings.push(format!(
            "CDP Browser.close 在 {}ms 内未返回，改用终止信号兜底",
            cdp_grace.as_millis()
        )),
    }

    if cdp_closed {
        match process.wait_exit(exit_grace).await {
            Ok(()) => return Ok(BrowserStopReport {
                exit_path: ExitPath::CdpClosed,
                tree_terminated: false,
                warnings,
            }),
            // Browser.close 已应答但进程没退：不能在这里死等，转终止信号兜底。
            Err(message) => {
                warnings.push(format!("Browser.close 已返回但进程未退出: {message}"));
            }
        }
    }

    // 发送阶段只投递信号，不等待：`Child::kill()` 那种「发信号 + 无界 wait」
    // 会让整个关闭流程在下面的有界等待之前就无限阻塞。
    if let Err(message) = process.signal_terminate() {
        // 信号发不出去最常见的原因是进程恰好已经退出（Unix 上是 ESRCH）。
        // 先复查再定性，否则会把「正常结束」误报成「终止失败」。
        return match process.has_exited() {
            Ok(true) => {
                warnings.push(format!("{message}（复查确认进程已退出）"));
                Ok(BrowserStopReport {
                    exit_path: ExitPath::SignalFailedButExited,
                    tree_terminated: false,
                    warnings,
                })
            }
            Ok(false) => Err(format!(
                "{message}；Chromium 仍在运行，其占用的资源尚未释放。诊断: {}",
                describe(&warnings)
            )),
            Err(status_error) => Err(format!(
                "{message}；且无法确认进程状态（{status_error}），不能认定资源已释放。诊断: {}",
                describe(&warnings)
            )),
        };
    }

    match process.wait_exit(exit_grace).await {
        Ok(()) => Ok(BrowserStopReport {
            exit_path: ExitPath::Signalled,
            tree_terminated: false,
            warnings,
        }),
        Err(message) => Err(format!(
            "已发出终止信号，但进程未在 {}ms 内回收: {message}。诊断: {}",
            exit_grace.as_millis(),
            describe(&warnings)
        )),
    }
}

/// 删除临时 profile 目录。
///
/// **调用方必须先确认 Chromium 进程已退出**：Windows 上目录被存活进程锁住时
/// 删除必然失败，而失败不等于「没有残留」。
async fn remove_profile_dir(path: &Path) -> Result<(), String> {
    let mut last_error = None;
    for attempt in 0..PROFILE_DIR_REMOVE_ATTEMPTS {
        match std::fs::remove_dir_all(path) {
            Ok(()) => return Ok(()),
            // 已经不在了（重复 stop / 已被别处清掉）视为成功。
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(error) => last_error = Some(error),
        }
        if attempt + 1 < PROFILE_DIR_REMOVE_ATTEMPTS {
            tokio::time::sleep(PROFILE_DIR_REMOVE_PAUSE).await;
        }
    }
    Err(format!(
        "Chromium 已退出，但临时配置目录删除失败（{} 次尝试）: {}；目录: {}",
        PROFILE_DIR_REMOVE_ATTEMPTS,
        last_error.map_or_else(|| "未知原因".to_string(), |error| error.to_string()),
        path.display()
    ))
}

/// 关闭一台浏览器并清理它的临时 profile。
///
/// 顺序是硬约束：
/// 1. 确认 launcher 退出（CDP 优先，信号兜底 —— 见 [`terminate_browser`]）；
/// 2. 确认**进程树**清空（renderer/GPU 可能比 launcher 活得久）：仍有存活
///    成员就对本 Runtime 的 Job / 进程组定向终止，并轮询到清空或超时；
/// 3. 只有树确认清空才删 profile 目录（Windows 上被存活子进程锁住必失败）；
/// 4. 只有 profile 删掉才释放进程树边界句柄。
///
/// 任何一步失败都返回 `Err`，调用方保留 runtime 与 profile（见
/// [`release_after_stop`]），不谎报清理成功。
async fn shutdown_browser<P, T>(
    process: &mut P,
    tree: &mut T,
    profile_dir: &Path,
    close: SendFuture<'_, Value>,
    cdp_grace: Duration,
    exit_grace: Duration,
    tree_grace: Duration,
) -> Result<BrowserStopReport, String>
where
    P: BrowserProcess + ?Sized,
    T: ProcessTreeControl + ?Sized,
{
    let mut report = terminate_browser(process, close, cdp_grace, exit_grace).await?;
    match settle_process_tree(tree, tree_grace).await? {
        TreeOutcome::AlreadyEmpty => {}
        TreeOutcome::Terminated => {
            report.tree_terminated = true;
            report.warnings.push(format!(
                "Chromium launcher 已退出但仍有子进程存活，已定向终止本实例进程树（{}）",
                tree.describe()
            ));
        }
    }
    remove_profile_dir(profile_dir).await?;
    tree.release();
    Ok(report)
}

/// 启动失败时回收半启动的浏览器：终止信号兜底 → 有界等待 → 确认退出与
/// 进程树清空后才删目录。返回值是给调用方拼错误串用的，附带清理是否成功。
///
/// 与正常关闭共用 [`shutdown_browser`]，因此同样是「发送不等待、等待有上限」。
async fn abandon_failed_launch<P, T>(
    child: &mut P, tree: &mut T, profile_dir: &Path, reason: &str,
) -> String
where
    P: BrowserProcess + ?Sized,
    T: ProcessTreeControl + ?Sized,
{
    // 启动阶段拿不到 CDP 端口（DevToolsActivePort 还没写出来），用一个必然
    // 失败的 close 让统一收尾走终止信号兜底，避免复制第二份清理逻辑。
    let close: SendFuture<'_, Value> = Box::pin(async { Err("启动阶段尚无 CDP 端点".to_string()) });
    match shutdown_browser(
        child,
        tree,
        profile_dir,
        close,
        CDP_CLOSE_GRACE,
        PROCESS_EXIT_GRACE,
        TREE_EXIT_GRACE,
    )
    .await
    {
        Ok(report) => format!("{reason}（进程已回收: {}）", report.summary()),
        Err(message) => format!("{reason}；清理未完成: {message}"),
    }
}

/// 关闭成功才从槽位释放 runtime；失败必须保留句柄。
///
/// 丢掉句柄就再也没法重试：进程可能变孤儿，profile 目录也会永久残留。
/// 因此「成功才 `take`」是一条硬规则，而不是散落在各个提前 return 里。
fn release_after_stop<T>(
    slot: &mut Option<T>, outcome: Result<BrowserStopReport, String>,
) -> Result<BrowserStopReport, String> {
    if outcome.is_ok() {
        let _ = slot.take();
    }
    outcome
}

impl BrowserRuntime {
    /// 关闭浏览器并回收 profile 目录。
    ///
    /// 返回 `Err` 表示资源**未确认释放**（进程仍在、进程树未清空，或目录没
    /// 删掉）。调用方必须保留 runtime 以便重试，不得把它当成已清理。
    async fn stop(&mut self) -> Result<BrowserStopReport, String> {
        let port = self.port;
        let close: SendFuture<'_, Value> = Box::pin(async move {
            cdp_command(port, "Browser.close", json!({})).await
        });
        shutdown_browser(
            &mut self.child,
            &mut self.tree,
            &self.profile_dir,
            close,
            CDP_CLOSE_GRACE,
            PROCESS_EXIT_GRACE,
            TREE_EXIT_GRACE,
        )
        .await
    }

    async fn is_running(&mut self) -> bool {
        matches!(self.child.try_wait(), Ok(None))
    }
}

fn executable_names() -> &'static [&'static str] {
    if cfg!(target_os = "windows") {
        &["chrome.exe", "chromium.exe", "chromium-browser.exe", "msedge.exe"]
    } else if cfg!(target_os = "macos") {
        &["Google Chrome", "Chromium", "chrome", "chromium"]
    } else {
        &["google-chrome", "google-chrome-stable", "chromium", "chromium-browser", "chrome"]
    }
}

fn is_executable_file(path: &PathBuf) -> bool {
    if !path.is_file() { return false; }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        return std::fs::metadata(path).is_ok_and(|metadata| metadata.permissions().mode() & 0o111 != 0);
    }
    #[cfg(not(unix))]
    { true }
}

fn find_executable_in(paths: &[PathBuf], names: &[&str]) -> Option<PathBuf> {
    // Prefer the named browser families in order across PATH; otherwise a generic
    // Chromium snapshot earlier in PATH can shadow a sandbox-capable Chrome install.
    for name in names {
        for directory in paths {
            let candidate = directory.join(name);
            if is_executable_file(&candidate) {
                return Some(candidate);
            }
        }
    }
    None
}

fn find_chromium() -> Option<PathBuf> {
    let paths: Vec<PathBuf> = std::env::var_os("PATH")
        .map(|value| std::env::split_paths(&value).collect())
        .unwrap_or_default();
    find_executable_in(&paths, executable_names())
}

fn runtime_report() -> Value {
    let executable = find_chromium();
    json!({
        "helper": HELPER_ID,
        "runtime": "chromium",
        "available": executable.is_some(),
        "executable_found": executable.is_some(),
        "discovery": if executable.is_some() { "PATH" } else { "not_found" },
        "platform": std::env::consts::OS,
        "architecture": std::env::consts::ARCH,
        "launch_supported": true,
    })
}

async fn runtime_status(
    browser: &Mutex<Option<BrowserRuntime>>,
    account_key: &str,
) -> Result<Value, String> {
    let mut slot = lock_runtime(browser).await?;
    let Some(runtime) = slot.as_mut() else {
        return Ok(json!({"running":false,"context_count":0,"account_context":false,
            "account_proxy_configured":false,"pending_uploads":0,"media_active":false,"video_generation_active":false}));
    };
    let running = runtime.is_running().await;
    let context = runtime.contexts.get(account_key);
    Ok(json!({
        "running":running,
        "context_count":runtime.contexts.len(),
        "account_context":context.is_some(),
        "account_proxy_configured":context.and_then(|item| item.proxy_server.as_ref()).is_some(),
        "proxy_mode":match context { None => "not_configured", Some(item) if item.proxy_server.is_some() => "proxy", Some(_) => "direct" },
        "pending_uploads":context.map(|item| item.uploads.len()).unwrap_or(0),
        "media_active":context.is_some_and(|item| item.media.is_some() || item.active_video_task.is_some()),
        "video_generation_active":context.is_some_and(|item| item.active_video_task.is_some())
    }))
}

fn new_profile_dir() -> Result<PathBuf, String> {
    let stamp = SystemTime::now().duration_since(UNIX_EPOCH)
        .map_err(|_| "系统时钟不可用".to_string())?.as_nanos();
    let path = std::env::temp_dir().join(format!("agent2api-muse-{}-{stamp}", std::process::id()));
    std::fs::create_dir(&path).map_err(|_| "无法创建隔离的 Chromium 临时配置目录".to_string())?;
    Ok(path)
}

async fn start_browser(browser: &Mutex<Option<BrowserRuntime>>) -> Result<Value, String> {
    let mut slot = lock_runtime(browser).await?;
    if let Some(existing) = slot.as_mut() {
        if existing.is_running().await {
            return Ok(json!({ "running": true, "reused": true }));
        }
    }
    // 上一轮没关干净的实例：必须先彻底关掉再启动新的，否则两个 Chromium
    // 会争同一个 profile 目录（Windows 上直接锁死）。
    if let Some(mut stale) = slot.take() {
        // 先取结果再分支：`match stale.stop().await` 的临时 future 会活到
        // 整个 match 结束，那时再移动 `stale` 会与它的可变借用冲突。
        let outcome = stale.stop().await;
        match outcome {
            Ok(report) => {
                if !report.warnings.is_empty() {
                    eprintln!("muse runtime: 旧 Chromium 实例关闭完成（{}）", report.summary());
                }
            }
            Err(message) => {
                // 放回槽位：清理没完成，下一次调用还能重试，也避免丢掉句柄。
                *slot = Some(stale);
                return Err(format!(
                    "上一轮 Chromium 未能安全关闭，拒绝启动新的浏览器实例: {message}"
                ));
            }
        }
    }

    let executable = find_chromium().ok_or_else(|| "未在 PATH 中找到 Chromium/Chrome；请先安装浏览器并配置 PATH".to_string())?;
    let profile_dir = new_profile_dir()?;
    let mut command = Command::new(executable);
    command
        .arg("--headless=new")
        .arg("--disable-gpu")
        .arg("--no-first-run")
        .arg("--no-default-browser-check")
        .arg("--disable-background-networking")
        .arg("--disable-extensions")
        .arg("--disable-sync")
        .arg("--disable-component-update")
        .arg("--remote-debugging-address=127.0.0.1")
        .arg("--remote-debugging-port=0")
        .arg(format!("--user-data-dir={}", profile_dir.display()))
        .arg("about:blank")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true);

    // 进程树边界必须在 spawn **之前**准备好（Windows 上先建 Job；Unix 上先
    // 设置独立进程组）。失败就不启动，避免一个没有边界、之后清不掉的浏览器。
    let pending_tree = match PendingTree::prepare(&mut command) {
        Ok(pending) => pending,
        Err(message) => {
            let cleanup = remove_profile_dir(&profile_dir).await
                .err()
                .map(|error| format!("；{error}"))
                .unwrap_or_default();
            return Err(format!("{message}{cleanup}"));
        }
    };

    let mut child = match command.spawn() {
        Ok(child) => child,
        Err(_) => {
            // `pending_tree` 在此 drop（Windows 会关闭 Job 句柄，不留泄漏）。
            // 进程没起来，目录里没有活着的句柄；但仍不谎报清理结果。
            let cleanup = remove_profile_dir(&profile_dir).await
                .err()
                .map(|message| format!("；{message}"))
                .unwrap_or_default();
            return Err(format!(
                "Chromium 启动失败；请检查浏览器安装和运行环境{cleanup}"
            ));
        }
    };

    // spawn 之后立刻把 launcher 纳入边界。注意：Windows 上是「先 spawn 再
    // 分配」，理论上存在 launcher 在分配前派生子进程的极短窗口（见
    // `process_tree` 模块头部的限制说明），这里不宣称原子覆盖。
    let mut tree = match pending_tree.attach(&child) {
        Ok(tree) => tree,
        Err(message) => {
            // 边界建不起来就不假装有保证：按启动失败回收（此路径退化为
            // 仅对 launcher 收尾，错误串里写明原因）。
            let mut detached = NoTree;
            return Err(
                abandon_failed_launch(&mut child, &mut detached, &profile_dir, &message).await
            );
        }
    };

    let active_port = profile_dir.join("DevToolsActivePort");
    let deadline = tokio::time::Instant::now() + STARTUP_TIMEOUT;
    loop {
        if let Ok(contents) = std::fs::read_to_string(&active_port) {
            if let Some(port) = contents.lines().next().and_then(|line| line.parse::<u16>().ok())
                .filter(|port| *port > 0)
            {
                *slot = Some(BrowserRuntime { child, tree, profile_dir, port, contexts: HashMap::new() });
                return Ok(json!({ "running": true, "reused": false }));
            }
        }
        if !matches!(child.try_wait(), Ok(None)) {
            return Err(
                abandon_failed_launch(&mut child, &mut tree, &profile_dir, "Chromium 已启动但未能建立 DevTools 端点").await
            );
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(
                abandon_failed_launch(&mut child, &mut tree, &profile_dir, "等待 Chromium 启动超时").await
            );
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}


fn valid_account_key(value: &str) -> bool {
    !value.is_empty() && value.len() <= 128
        && value.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

fn valid_video_task_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value.trim() == value
        && !value.bytes().any(|byte| byte.is_ascii_control())
}

fn proxy_server_from_host(
    proxy: &Value,
    direct_override: bool,
    system_proxy_when_unset: bool,
) -> Result<Option<String>, String> {
    if direct_override {
        return Ok(Some("direct://".to_string()));
    }
    if system_proxy_when_unset {
        return Err("当前账号使用系统代理，但宿主尚未提供可绑定的系统代理出口；已拒绝静默直连".to_string());
    }
    let fields = proxy.as_object().ok_or_else(|| "宿主未提供有效的账号代理配置；已拒绝直连".to_string())?;
    let protocol = fields.get("protocol").and_then(Value::as_str)
        .ok_or_else(|| "宿主代理协议缺失".to_string())?;
    if !matches!(protocol, "http" | "socks5") {
        return Err("Muse 浏览器代理目前只支持 HTTP 或 SOCKS5".to_string());
    }
    let host = fields.get("host").and_then(Value::as_str)
        .ok_or_else(|| "宿主代理主机缺失".to_string())?;
    let host = url::Host::parse(host).map_err(|_| "宿主代理主机无效".to_string())?;
    let port = fields.get("port").and_then(Value::as_u64)
        .filter(|port| (1..=65535).contains(port))
        .ok_or_else(|| "宿主代理端口无效".to_string())?;
    let username = fields.get("username").and_then(Value::as_str).unwrap_or("");
    let password = fields.get("password").and_then(Value::as_str).unwrap_or("");
    if !username.is_empty() || !password.is_empty() {
        return Err("该代理需要认证；浏览器代理认证处理尚未接入，已拒绝改走直连".to_string());
    }
    Ok(Some(format!("{protocol}://{host}:{port}")))
}

/// 有界地获取 Runtime 锁。
///
/// 超时返回**错误**而不是构造一个空槽位：空槽位会被上层读成"没有浏览器在跑"，
/// 那等于假报 Runtime 已停止，还会让调用方以为 profile 可以删。
async fn lock_bounded<'a, T>(
    mutex: &'a Mutex<T>,
    limit: Duration,
) -> Result<tokio::sync::MutexGuard<'a, T>, String> {
    match tokio::time::timeout(limit, mutex.lock()).await {
        Ok(guard) => Ok(guard),
        Err(_) => Err(format!(
            "等待 Chromium Runtime 锁超时（{}ms）；Runtime 句柄与 profile 保持不变，请稍后重试",
            limit.as_millis()
        )),
    }
}

/// 生产路径统一使用的 Runtime 锁等待期限。
async fn lock_runtime<'a>(
    browser: &'a Mutex<Option<BrowserRuntime>>,
) -> Result<tokio::sync::MutexGuard<'a, Option<BrowserRuntime>>, String> {
    lock_bounded(browser, RUNTIME_LOCK_TIMEOUT).await
}

/// 有界发送一条 CDP 消息。
///
/// 超时后调用方必须丢弃 socket（返回 `Err` 即让它在栈上 drop）。这里不假装
/// "发送成功但响应丢了"：发送超时意味着无法确认 Chromium 是否收到命令，
/// 后续判断必须按失败处理。
async fn send_cdp_message<S>(
    socket: &mut S,
    command: &Value,
    limit: Duration,
) -> Result<(), String>
where
    S: futures::Sink<Message> + Unpin,
    S::Error: std::fmt::Display,
{
    match tokio::time::timeout(limit, socket.send(Message::Text(command.to_string().into()))).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(error)) => Err(format!("发送 CDP 命令失败: {error}")),
        Err(_) => Err(format!(
            "发送 CDP 命令超时（{}ms），已放弃该连接",
            limit.as_millis()
        )),
    }
}

/// 尽力关闭 CDP WebSocket，**绝不**无限等待。
///
/// 返回值只用于测试与诊断；调用方无论成功与否都应继续，socket 会在作用域结束时
/// 被丢弃并释放底层连接。
async fn close_cdp_socket<S>(socket: &mut S, limit: Duration) -> bool
where
    S: futures::Sink<Message> + Unpin,
    S::Error: std::fmt::Display,
{
    matches!(
        tokio::time::timeout(limit, socket.close()).await,
        Ok(Ok(()))
    )
}

/// 发送失败时先尽力关闭再上抛，确保不会留下一个"半开"的 WebSocket。
async fn send_or_close<S>(
    socket: &mut S,
    command: &Value,
    send_limit: Duration,
    close_limit: Duration,
) -> Result<(), String>
where
    S: futures::Sink<Message> + Unpin,
    S::Error: std::fmt::Display,
{
    match send_cdp_message(socket, command, send_limit).await {
        Ok(()) => Ok(()),
        Err(message) => {
            let _ = close_cdp_socket(socket, close_limit).await;
            Err(message)
        }
    }
}

async fn cdp_command(port: u16, method: &str, params: Value) -> Result<Value, String> {
    cdp_command_inner(port, method, params, None).await
}

async fn cdp_command_inner(
    port: u16, method: &str, params: Value, session_id: Option<&str>,
) -> Result<Value, String> {
    let client = reqwest::Client::builder().no_proxy()
        .timeout(Duration::from_secs(4)).build()
        .map_err(|_| "无法创建本机 CDP 客户端".to_string())?;
    let version: Value = client.get(format!("http://127.0.0.1:{port}/json/version"))
        .send().await.map_err(|_| "无法连接本机 Chromium DevTools".to_string())?
        .error_for_status().map_err(|_| "Chromium DevTools 返回错误状态".to_string())?
        .json().await.map_err(|_| "无法解析 Chromium DevTools 信息".to_string())?;
    let endpoint = version["webSocketDebuggerUrl"].as_str()
        .ok_or_else(|| "Chromium 未提供浏览器级 CDP WebSocket".to_string())?;
    if !endpoint.starts_with(&format!("ws://127.0.0.1:{port}/")) {
        return Err("拒绝连接非本机 Chromium DevTools 地址".to_string());
    }
    let (mut socket, _) = tokio::time::timeout(Duration::from_secs(4), connect_async(endpoint))
        .await.map_err(|_| "连接 Chromium CDP 超时".to_string())?
        .map_err(|_| "无法建立 Chromium CDP 通道".to_string())?;
    let mut command = json!({"id":1,"method":method,"params":params});
    if let Some(session_id) = session_id { command["sessionId"] = json!(session_id); }
    send_or_close(&mut socket, &command, CDP_SEND_TIMEOUT, CDP_CLOSE_TIMEOUT).await?;
    let response = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(message) = socket.next().await {
            if let Message::Text(text) = message.map_err(|_| "读取 CDP 响应失败".to_string())? {
                let value: Value = serde_json::from_str(&text).map_err(|_| "CDP 响应格式无效".to_string())?;
                if value["id"].as_u64() == Some(1) { return Ok(value); }
            }
        }
        Err("CDP 通道提前关闭".to_string())
    }).await.map_err(|_| "等待 CDP 响应超时".to_string())??;
    let _ = close_cdp_socket(&mut socket, CDP_CLOSE_TIMEOUT).await;
    if !response["error"].is_null() { return Err("Chromium 拒绝了 CDP 命令".to_string()); }
    Ok(response["result"].clone())
}

async fn cdp_command_for_target(
    port: u16, target_id: &str, method: &str, params: Value,
) -> Result<Value, String> {
    let client = reqwest::Client::builder().no_proxy().timeout(Duration::from_secs(4)).build()
        .map_err(|_| "无法创建本机 CDP 客户端".to_string())?;
    let version: Value = client.get(format!("http://127.0.0.1:{port}/json/version"))
        .send().await.map_err(|_| "无法连接本机 Chromium DevTools".to_string())?
        .error_for_status().map_err(|_| "Chromium DevTools 返回错误状态".to_string())?
        .json().await.map_err(|_| "无法解析 Chromium DevTools 信息".to_string())?;
    let endpoint = version["webSocketDebuggerUrl"].as_str()
        .ok_or_else(|| "Chromium 未提供浏览器级 CDP WebSocket".to_string())?;
    if !endpoint.starts_with(&format!("ws://127.0.0.1:{port}/")) {
        return Err("拒绝连接非本机 Chromium DevTools 地址".to_string());
    }
    let (mut socket, _) = tokio::time::timeout(Duration::from_secs(4), connect_async(endpoint))
        .await.map_err(|_| "连接 Chromium CDP 超时".to_string())?
        .map_err(|_| "无法建立 Chromium CDP 通道".to_string())?;
    send_or_close(
        &mut socket,
        &json!({"id":1,"method":"Target.attachToTarget",
            "params":{"targetId":target_id,"flatten":true}}),
        CDP_SEND_TIMEOUT,
        CDP_CLOSE_TIMEOUT,
    ).await.map_err(|message| format!("附加 Muse 页面失败: {message}"))?;
    let attached = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(message) = socket.next().await {
            if let Message::Text(text) = message.map_err(|_| "读取 CDP 响应失败".to_string())? {
                let value: Value = serde_json::from_str(&text).map_err(|_| "CDP 响应格式无效".to_string())?;
                if value["id"].as_u64() == Some(1) { return Ok(value); }
            }
        }
        Err("CDP 通道提前关闭".to_string())
    }).await.map_err(|_| "等待 CDP 附加响应超时".to_string())??;
    if !attached["error"].is_null() { return Err("Chromium 拒绝附加 Muse 页面".to_string()); }
    let session_id = attached["result"]["sessionId"].as_str()
        .ok_or_else(|| "Chromium 未返回 Muse 页面会话".to_string())?;
    send_or_close(
        &mut socket,
        &json!({"id":2,"sessionId":session_id,"method":method,"params":params}),
        CDP_SEND_TIMEOUT,
        CDP_CLOSE_TIMEOUT,
    ).await.map_err(|message| format!("发送 Muse 页面命令失败: {message}"))?;
    let response = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(message) = socket.next().await {
            if let Message::Text(text) = message.map_err(|_| "读取 CDP 响应失败".to_string())? {
                let value: Value = serde_json::from_str(&text).map_err(|_| "CDP 响应格式无效".to_string())?;
                if value["id"].as_u64() == Some(2) { return Ok(value); }
            }
        }
        Err("CDP 通道提前关闭".to_string())
    }).await.map_err(|_| "等待 Muse 页面响应超时".to_string())??;
    let _ = close_cdp_socket(&mut socket, CDP_CLOSE_TIMEOUT).await;
    if !response["error"].is_null() { return Err("Chromium 拒绝了 Muse 页面命令".to_string()); }
    Ok(response["result"].clone())
}

async fn cdp_set_file_input(
    port: u16,
    target_id: &str,
    path: &std::path::Path,
) -> Result<(), String> {
    let client = reqwest::Client::builder().no_proxy().timeout(Duration::from_secs(4)).build()
        .map_err(|_| "无法创建本机 CDP 客户端".to_string())?;
    let version: Value = client.get(format!("http://127.0.0.1:{port}/json/version"))
        .send().await.map_err(|_| "无法连接本机 Chromium DevTools".to_string())?
        .error_for_status().map_err(|_| "Chromium DevTools 返回错误状态".to_string())?
        .json().await.map_err(|_| "无法解析 Chromium DevTools 信息".to_string())?;
    let endpoint = version["webSocketDebuggerUrl"].as_str()
        .ok_or_else(|| "Chromium 未提供浏览器级 CDP WebSocket".to_string())?;
    if !endpoint.starts_with(&format!("ws://127.0.0.1:{port}/")) {
        return Err("拒绝连接非本机 Chromium DevTools 地址".to_string());
    }
    let (mut socket, _) = tokio::time::timeout(Duration::from_secs(4), connect_async(endpoint))
        .await.map_err(|_| "连接 Chromium CDP 超时".to_string())?
        .map_err(|_| "无法建立 Chromium CDP 通道".to_string())?;
    send_or_close(
        &mut socket,
        &json!({"id":1,"method":"Target.attachToTarget",
            "params":{"targetId":target_id,"flatten":true}}),
        CDP_SEND_TIMEOUT,
        CDP_CLOSE_TIMEOUT,
    ).await.map_err(|message| format!("附加 Muse 页面失败: {message}"))?;
    let attached = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(message) = socket.next().await {
            if let Message::Text(text) = message.map_err(|_| "读取 CDP 响应失败".to_string())? {
                let value: Value = serde_json::from_str(&text).map_err(|_| "CDP 响应格式无效".to_string())?;
                if value["id"].as_u64() == Some(1) { return Ok(value); }
            }
        }
        Err("CDP 通道提前关闭".to_string())
    }).await.map_err(|_| "等待 CDP 附加响应超时".to_string())??;
    if !attached["error"].is_null() { return Err("Chromium 拒绝附加 Muse 页面".to_string()); }
    let session_id = attached["result"]["sessionId"].as_str()
        .ok_or_else(|| "Chromium 未返回 Muse 页面会话".to_string())?.to_string();

    send_or_close(
        &mut socket,
        &json!({"id":2,"sessionId":session_id,"method":"DOM.enable","params":{}}),
        CDP_SEND_TIMEOUT,
        CDP_CLOSE_TIMEOUT,
    ).await.map_err(|message| format!("启用 Muse DOM 域失败: {message}"))?;
    let enabled = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(message) = socket.next().await {
            if let Message::Text(text) = message.map_err(|_| "读取 CDP 响应失败".to_string())? {
                let value: Value = serde_json::from_str(&text).map_err(|_| "CDP 响应格式无效".to_string())?;
                if value["id"].as_u64() == Some(2) { return Ok(value); }
            }
        }
        Err("CDP 通道提前关闭".to_string())
    }).await.map_err(|_| "等待 DOM.enable 超时".to_string())??;
    if !enabled["error"].is_null() { return Err("Chromium 拒绝启用 Muse DOM 域".to_string()); }

    const FIND_INPUT: &str = r#"(() => {
        const roots = (() => {
            const overlay = document.querySelector('[data-testid="hatch-composer-placeholder-overlay"]');
            const legacy = overlay ? (overlay.closest('form') || overlay.parentElement?.parentElement?.parentElement) : null;
            if (legacy) return [legacy];
            const textarea = document.querySelector('textarea');
            if (!textarea) return [];
            const form = textarea.closest('form');
            if (form) return [form];
            const out = []; let node = textarea.parentElement;
            for (let i=0;i<4 && node && node!==document.body;i++,node=node.parentElement) out.push(node);
            return out;
        })();
        const inputs = [...document.querySelectorAll('input[type="file"]')];
        for (const root of roots) {
            const input = inputs.find(candidate => root.contains(candidate));
            if (input) return input;
        }
        return null;
    })()"#;
    send_or_close(
        &mut socket,
        &json!({"id":3,"sessionId":session_id,"method":"Runtime.evaluate",
            "params":{"expression":FIND_INPUT,"returnByValue":false}}),
        CDP_SEND_TIMEOUT,
        CDP_CLOSE_TIMEOUT,
    ).await.map_err(|message| format!("查找 Muse 上传控件失败: {message}"))?;
    let evaluated = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(message) = socket.next().await {
            if let Message::Text(text) = message.map_err(|_| "读取 CDP 响应失败".to_string())? {
                let value: Value = serde_json::from_str(&text).map_err(|_| "CDP 响应格式无效".to_string())?;
                if value["id"].as_u64() == Some(3) { return Ok(value); }
            }
        }
        Err("CDP 通道提前关闭".to_string())
    }).await.map_err(|_| "等待上传控件查询超时".to_string())??;
    if !evaluated["error"].is_null() { return Err("Chromium 无法查询 Muse 上传控件".to_string()); }
    let object_id = evaluated["result"]["result"]["objectId"].as_str()
        .ok_or_else(|| "Muse 页面找不到参考素材上传控件".to_string())?;

    send_or_close(
        &mut socket,
        &json!({"id":4,"sessionId":session_id,"method":"DOM.setFileInputFiles",
            "params":{"files":[path.to_string_lossy()],"objectId":object_id}}),
        CDP_SEND_TIMEOUT,
        CDP_CLOSE_TIMEOUT,
    ).await.map_err(|message| format!("设置 Muse 参考素材失败: {message}"))?;
    let set = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(message) = socket.next().await {
            if let Message::Text(text) = message.map_err(|_| "读取 CDP 响应失败".to_string())? {
                let value: Value = serde_json::from_str(&text).map_err(|_| "CDP 响应格式无效".to_string())?;
                if value["id"].as_u64() == Some(4) { return Ok(value); }
            }
        }
        Err("CDP 通道提前关闭".to_string())
    }).await.map_err(|_| "等待文件选择完成超时".to_string())??;
    let _ = close_cdp_socket(&mut socket, CDP_CLOSE_TIMEOUT).await;
    if !set["error"].is_null() { return Err("Chromium 未能设置 Muse 参考素材文件".to_string()); }
    Ok(())
}

async fn ensure_context(
    browser: &Mutex<Option<BrowserRuntime>>,
    account_key: &str,
    proxy_server: Option<String>,
) -> Result<Value, String> {
    if !valid_account_key(account_key) { return Err("账号标识格式无效".to_string()); }
    let mut slot = lock_runtime(browser).await?;
    let runtime = slot.as_mut().ok_or_else(|| "Chromium Runtime 尚未启动".to_string())?;
    if !runtime.is_running().await { return Err("Chromium Runtime 已停止".to_string()); }
    if let Some(existing) = runtime.contexts.get(account_key) {
        if existing.proxy_server == proxy_server {
            return Ok(json!({"ready":true,"reused":true}));
        }
        return Err("该账号的代理配置已变化；请先销毁旧 BrowserContext 再重建".to_string());
    }
    let mut params = json!({"disposeOnDetach":false});
    if let Some(server) = &proxy_server {
        params["proxyServer"] = json!(server);
    }
    let result = cdp_command(runtime.port, "Target.createBrowserContext", params).await?;
    let id = result["browserContextId"].as_str()
        .ok_or_else(|| "Chromium 未返回 BrowserContext 标识".to_string())?.to_string();
    runtime.contexts.insert(account_key.to_string(), BrowserContext {
        id, proxy_server, target_id: None, media: None, uploads: HashMap::new(),
        active_video_task: None, cancel_video_task: None,
    });
    Ok(json!({"ready":true,"reused":false}))
}


fn validate_cookie_map(value: &Value, expires: Option<&Value>) -> Result<Vec<Value>, String> {
    let map = value.as_object().ok_or_else(|| "Cookie 必须是名称和值组成的对象".to_string())?;
    if map.is_empty() || map.len() > 128 { return Err("Cookie 数量超出允许范围".to_string()); }
    let expiry_map = expires.and_then(Value::as_object);
    if expiry_map.is_some_and(|items| items.len() > 128) {
        return Err("Cookie 过期时间数量超出允许范围".to_string());
    }
    let now = SystemTime::now().duration_since(UNIX_EPOCH)
        .map_err(|_| "系统时间无效，无法校验 Cookie 过期时间".to_string())?.as_secs() as i64;
    let mut cookies = Vec::with_capacity(map.len());
    let mut has_session = false;
    for (name, raw) in map {
        let value = raw.as_str().ok_or_else(|| "Cookie 值必须是字符串".to_string())?;
        let valid_name = !name.is_empty() && name.len() <= 256
            && name.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'));
        if !valid_name || value.is_empty() || value.len() > 16 * 1024
            || value.bytes().any(|b| b.is_ascii_control() || b == b';') {
            return Err("Cookie 名称或值不符合安全限制".to_string());
        }
        let expiry = expiry_map.and_then(|items| items.get(name)).and_then(Value::as_i64);
        if expiry.is_some_and(|value| value <= now + 60) {
            if name == "hatch_sess" {
                return Err("必需的 hatch_sess Cookie 已过期".to_string());
            }
            continue;
        }
        if expiry.is_some_and(|value| value > now + 10 * 365 * 24 * 60 * 60) {
            return Err("Cookie 过期时间超出允许范围".to_string());
        }
        if name == "hatch_sess" { has_session = true; }
        let mut cookie = json!({
            "name": name,
            "value": value,
            "domain": ".muse.ai",
            "path": "/",
            "secure": true,
            "httpOnly": true
        });
        if let Some(expiry) = expiry {
            cookie["expires"] = json!(expiry);
        }
        cookies.push(cookie);
    }
    if !has_session { return Err("Cookie 缺少必需的有效 hatch_sess".to_string()); }
    Ok(cookies)
}

async fn set_context_cookies(
    browser: &Mutex<Option<BrowserRuntime>>,
    account_key: &str,
    cookie_value: &Value,
    expires: Option<&Value>,
) -> Result<Value, String> {
    if !valid_account_key(account_key) { return Err("账号标识格式无效".to_string()); }
    let cookies = validate_cookie_map(cookie_value, expires)?;
    let count = cookies.len();
    let mut slot = lock_runtime(browser).await?;
    let runtime = slot.as_mut().ok_or_else(|| "Chromium Runtime 尚未启动".to_string())?;
    if !runtime.is_running().await { return Err("Chromium Runtime 已停止".to_string()); }
    let context_id = runtime.contexts.get(account_key)
        .ok_or_else(|| "请先为该账号创建独立 BrowserContext".to_string())?.id.clone();
    // Clear only this BrowserContext; never use Network.clearBrowserCookies,
    // which would clear every account's cookies in the shared Chromium process.
    cdp_command(runtime.port, "Storage.clearCookies", json!({
        "browserContextId": context_id
    })).await?;
    cdp_command(runtime.port, "Storage.setCookies", json!({
        "cookies": cookies,
        "browserContextId": context_id
    })).await?;
    Ok(json!({ "applied": true, "cookieCount": count }))
}

async fn get_context_cookies(
    browser: &Mutex<Option<BrowserRuntime>>,
    account_key: &str,
) -> Result<Value, String> {
    if !valid_account_key(account_key) { return Err("账号标识格式无效".to_string()); }
    let mut slot = lock_runtime(browser).await?;
    let runtime = slot.as_mut().ok_or_else(|| "Chromium Runtime 尚未启动".to_string())?;
    if !runtime.is_running().await { return Err("Chromium Runtime 已停止".to_string()); }
    let context_id = runtime.contexts.get(account_key)
        .ok_or_else(|| "请先创建账号 BrowserContext".to_string())?.id.clone();
    let result = cdp_command(runtime.port, "Storage.getCookies", json!({
        "browserContextId": context_id
    })).await?;
    let items = result["cookies"].as_array()
        .ok_or_else(|| "Chromium Cookie 响应格式无效".to_string())?;
    if items.len() > 128 { return Err("Muse Cookie 数量超出允许范围".to_string()); }
    let mut cookies = serde_json::Map::new();
    let mut expires = serde_json::Map::new();
    for item in items {
        let domain = item["domain"].as_str().unwrap_or("");
        if domain != ".muse.ai" && domain != "muse.ai" { continue; }
        let name = item["name"].as_str().unwrap_or("");
        let value = item["value"].as_str().unwrap_or("");
        if name.is_empty() || name.len() > 256 || value.len() > 16 * 1024
            || !name.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
            || value.bytes().any(|b| b.is_ascii_control() || b == b';') {
            return Err("Muse 返回的 Cookie 不符合安全限制".to_string());
        }
        cookies.insert(name.to_string(), json!(value));
        if let Some(expiry) = item["expires"].as_f64().filter(|value| value.is_finite() && *value > 0.0) {
            let expiry = expiry.floor();
            if expiry > i64::MAX as f64 { return Err("Muse Cookie 过期时间无效".to_string()); }
            expires.insert(name.to_string(), json!(expiry as i64));
        }
    }
    if !cookies.contains_key("hatch_sess") {
        return Err("Muse 会话未返回必需的 hatch_sess Cookie".to_string());
    }
    Ok(json!({ "cookies": cookies, "expires": expires }))
}

/// 会话校验使用的 CDP 通道。
///
/// 抽成 trait 是为了让"发送卡住"能在单元测试里确定性复现：真实通道是
/// [`LiveSessionCdp`]，测试可以注入一个永不返回的实现，验证总期限真的生效。
trait SessionCdp {
    fn command<'a>(
        &'a self,
        port: u16,
        target_id: &'a str,
        method: &'a str,
        params: Value,
    ) -> SendFuture<'a, Value>;
}

struct LiveSessionCdp;

impl SessionCdp for LiveSessionCdp {
    fn command<'a>(
        &'a self,
        port: u16,
        target_id: &'a str,
        method: &'a str,
        params: Value,
    ) -> SendFuture<'a, Value> {
        Box::pin(async move { cdp_command_for_target(port, target_id, method, params).await })
    }
}

fn session_indeterminate(connecting: bool) -> Value {
    json!({
        "status":"indeterminate",
        "authenticated":false,
        "pageReady":false,
        "connecting":connecting
    })
}

async fn verify_session(
    browser: &Mutex<Option<BrowserRuntime>>,
    account_key: &str,
) -> Result<Value, String> {
    verify_session_with(browser, account_key, &LiveSessionCdp, VERIFY_SESSION_BUDGET).await
}

/// 会话校验的实际实现。
///
/// `deadline` 从**进入函数**就开始计时，并且包住锁等待、HTTP、连接、发送、
/// 接收与关闭：只给外层循环设期限，内层一个卡住的 `send` 仍然能让它永久挂起。
async fn verify_session_with<C: SessionCdp + ?Sized>(
    browser: &Mutex<Option<BrowserRuntime>>,
    account_key: &str,
    cdp: &C,
    budget: Duration,
) -> Result<Value, String> {
    if !valid_account_key(account_key) { return Err("账号标识格式无效".to_string()); }
    let deadline = tokio::time::Instant::now() + budget;
    let mut slot = match tokio::time::timeout_at(deadline, browser.lock()).await {
        Ok(guard) => guard,
        Err(_) => return Ok(session_indeterminate(false)),
    };
    let runtime = slot.as_mut().ok_or_else(|| "Chromium Runtime 尚未启动".to_string())?;
    if !runtime.is_running().await { return Err("Chromium Runtime 已停止".to_string()); }
    let port = runtime.port;
    let context = runtime.contexts.get_mut(account_key)
        .ok_or_else(|| "请先创建账号 BrowserContext 并注入 Cookie".to_string())?;
    verify_context_session(port, context, cdp, deadline).await
}

/// 只负责"在一个已存在的 BrowserContext 上验证会话"。
///
/// 与锁和 Runtime 解耦，测试因此可以直接构造 [`BrowserContext`] 和假 CDP 通道，
/// 不需要启动真实 Chromium。`deadline` 是绝对时刻，内部所有网络操作都受它约束。
async fn verify_context_session<C: SessionCdp + ?Sized>(
    port: u16,
    context: &mut BrowserContext,
    cdp: &C,
    deadline: tokio::time::Instant,
) -> Result<Value, String> {
    let outcome = tokio::time::timeout_at(deadline, async {
        let target_id = match &context.target_id {
            Some(target) => target.clone(),
            None => {
                let created = cdp_command(port, "Target.createTarget", json!({
                    "url": "https://muse.ai/thread/new",
                    "browserContextId": context.id,
                    "background": false
                })).await?;
                let target = created["targetId"].as_str()
                    .ok_or_else(|| "Chromium 未创建 Muse 页面".to_string())?.to_string();
                context.target_id = Some(target.clone());
                target
            }
        };
        cdp.command(port, &target_id, "Page.enable", json!({})).await?;
        cdp.command(port, &target_id, "Runtime.enable", json!({})).await?;
        cdp.command(port, &target_id, "Page.navigate", json!({
            "url": "https://muse.ai/thread/new"
        })).await?;

        const INSPECT: &str = r#"(() => {
            const body = (document.body?.innerText || '').toLowerCase();
            const hydration = document.querySelector('[data-hatch-shell-hydration-state]');
            const hydrated = !hydration || hydration.getAttribute('data-hatch-shell-hydration-state') === 'hydrated';
            const composer = document.querySelector('textarea');
            const visible = e => e.getClientRects().length > 0 && getComputedStyle(e).visibility !== 'hidden';
            const loginForm = !!document.querySelector('input[type="email"],input[name*="email" i],form[action*="login" i]');
            const loginAction = [...document.querySelectorAll('a,button,[role="button"]')].some(e =>
                visible(e) && /^(log in|sign in|登录|use another account)$/.test(
                    (e.getAttribute('aria-label') || e.innerText || e.textContent || '').trim().toLowerCase()));
            const login = !composer && (loginForm || loginAction || body.includes('create an account'));
            const connecting = body.includes('connecting...');
            const ready = document.readyState === 'complete' && !!composer && !composer.disabled && hydrated && !connecting;
            return JSON.stringify({ready, login, connecting, hasComposer: !!composer, hydrated});
        })()"#;
        loop {
            let evaluated = match cdp.command(port, &target_id, "Runtime.evaluate", json!({
                "expression": INSPECT,
                "returnByValue": true,
                "awaitPromise": true
            })).await {
                Ok(value) => value,
                Err(_) if tokio::time::Instant::now() < deadline => {
                    let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                    tokio::time::sleep(remaining.min(Duration::from_millis(350))).await;
                    continue;
                }
                Err(_) => return Ok(session_indeterminate(false)),
            };
            let raw = evaluated["result"]["value"].as_str().unwrap_or("{}");
            let state: Value = serde_json::from_str(raw).unwrap_or_else(|_| json!({}));
            if state["ready"].as_bool() == Some(true) {
                return Ok(json!({"status":"authenticated","authenticated":true,"pageReady":true}));
            }
            if state["login"].as_bool() == Some(true) {
                return Ok(json!({"status":"logged_out","authenticated":false,"pageReady":true}));
            }
            if tokio::time::Instant::now() >= deadline {
                return Ok(json!({
                    "status":"indeterminate",
                    "authenticated":false,
                    "pageReady":false,
                    "connecting":state["connecting"].as_bool().unwrap_or(false)
                }));
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            tokio::time::sleep(remaining.min(Duration::from_millis(350))).await;
        }
    }).await;

    match outcome {
        Ok(result) => result,
        // 总期限到了：不再等任何未完成的网络操作，直接给出"不确定"。
        Err(_) => Ok(session_indeterminate(false)),
    }
}

async fn dispose_context(browser: &Mutex<Option<BrowserRuntime>>, account_key: &str) -> Result<Value, String> {
    if !valid_account_key(account_key) { return Err("账号标识格式无效".to_string()); }
    let _ = media::clear_uploads(browser, account_key).await;
    let mut slot = lock_runtime(browser).await?;
    let runtime = slot.as_mut().ok_or_else(|| "Chromium Runtime 尚未启动".to_string())?;
    let Some(context) = runtime.contexts.get(account_key) else { return Ok(json!({"disposed":false})); };
    let id = context.id.clone();
    cdp_command(runtime.port, "Target.disposeBrowserContext", json!({"browserContextId":id})).await?;
    runtime.contexts.remove(account_key);
    Ok(json!({"disposed":true}))
}

/// 关闭浏览器，并把「没走最理想路径」的诊断一起交给调用方。
///
/// 返回 `Err` 表示清理**未完成**；此时 runtime 留在槽位里，下一次
/// stop / shutdown 会继续尝试（重复调用因此是幂等的）。
async fn stop_browser(browser: &Mutex<Option<BrowserRuntime>>) -> Result<Value, String> {
    stop_browser_with_lock_limit(browser, RUNTIME_LOCK_TIMEOUT).await
}

/// 与 [`stop_browser`] 相同，但锁等待期限可注入。
///
/// 测试用它验证"锁被占用时有界失败、且不触碰 Runtime 句柄与 profile"。
async fn stop_browser_with_lock_limit(
    browser: &Mutex<Option<BrowserRuntime>>,
    lock_limit: Duration,
) -> Result<Value, String> {
    let mut slot = lock_bounded(browser, lock_limit).await?;
    // 借用只在求值这一句里；`release_after_stop` 还要可变借用槽位。
    let outcome = match slot.as_mut() {
        Some(runtime) => runtime.stop().await,
        None => return Ok(json!({ "running": false, "stopped": false })),
    };
    let report = match release_after_stop(&mut slot, outcome) {
        Ok(report) => report,
        Err(message) => {
            eprintln!("muse runtime: Chromium 未能确认关闭，保留 runtime 以便重试: {message}");
            return Err(message);
        }
    };
    if !report.warnings.is_empty() {
        eprintln!("muse runtime: Chromium 已关闭但需关注（{}）", report.summary());
    }
    Ok(json!({
        "running": false,
        "stopped": true,
        "exit_path": report.exit_path.as_str(),
        "tree_terminated": report.tree_terminated,
        "warnings": report.warnings,
    }))
}

impl Provider for MuseRuntimeProvider {
    fn meta(&self) -> ProviderMeta {
        ProviderMeta::new(ID, "Muse Runtime（内部辅助程序）")
    }

    fn native_helpers(&self) -> Vec<Value> {
        vec![json!({
            "id": HELPER_ID,
            "operations": [OP_RUNTIME_CHECK, OP_RUNTIME_STATUS, OP_BROWSER_START, OP_BROWSER_STOP, OP_CONTEXT_ENSURE, OP_CONTEXT_DISPOSE, OP_CONTEXT_SET_COOKIES, OP_SESSION_VERIFY, OP_CONTEXT_GET_COOKIES, OP_CHAT_SEND, OP_MEDIA_GENERATE_IMAGE, OP_MEDIA_GENERATE_VIDEO, OP_MEDIA_CANCEL_VIDEO, OP_MEDIA_PREPARE_IMAGE, OP_MEDIA_READ_CHUNK, OP_MEDIA_CLEAR, OP_MEDIA_UPLOAD_BEGIN, OP_MEDIA_UPLOAD_CHUNK, OP_MEDIA_UPLOAD_ATTACH, OP_MEDIA_CLEAR_UPLOADS],
        })]
    }

    fn native_call<'a>(
        &'a self,
        _ctx: &'a PluginCtx,
        caller: &'a str,
        helper: &'a str,
        operation: &'a str,
        payload: &'a Value,
    ) -> SendFuture<'a, Value> {
        Box::pin(async move {
            if caller != CALLER_ID {
                return Err("Muse Runtime 只允许 Muse Provider 调用".to_string());
            }
            if helper != HELPER_ID {
                return Err("未知的 Muse Runtime Helper".to_string());
            }
            match operation {
                OP_RUNTIME_CHECK | OP_BROWSER_START | OP_BROWSER_STOP => {
                    if !payload.is_object() || payload.as_object().is_some_and(|fields| !fields.is_empty()) {
                        return Err("该 Muse Runtime 操作不接受参数".to_string());
                    }
                    match operation {
                        OP_RUNTIME_CHECK => Ok(runtime_report()),
                        OP_BROWSER_START => start_browser(&self.browser).await,
                        OP_BROWSER_STOP => stop_browser(&self.browser).await,
                        _ => Err("无效操作".to_string()),
                    }
                }
                OP_RUNTIME_STATUS => {
                    let fields = payload.as_object().ok_or_else(|| "缺少宿主账号绑定".to_string())?;
                    if fields.len() != 1 { return Err("运行状态检查只接受宿主账号绑定".to_string()); }
                    let key = fields.get("host_account_id").and_then(Value::as_str)
                        .filter(|value| valid_account_key(value))
                        .ok_or_else(|| "宿主账号绑定无效".to_string())?;
                    runtime_status(&self.browser, key).await
                }
                OP_CONTEXT_ENSURE => {
                    let fields = payload.as_object().ok_or_else(|| "缺少宿主账号绑定".to_string())?;
                    if fields.len() != 4 { return Err("上下文操作只接受宿主账号和代理配置".to_string()); }
                    let key = fields.get("host_account_id").and_then(Value::as_str)
                        .filter(|value| valid_account_key(value))
                        .ok_or_else(|| "宿主账号绑定无效".to_string())?;
                    let proxy_server = proxy_server_from_host(
                        &fields["host_proxy"],
                        fields["host_proxy_direct_override"].as_bool().unwrap_or(false),
                        fields["host_system_proxy_when_unset"].as_bool().unwrap_or(false),
                    )?;
                    ensure_context(&self.browser, key, proxy_server).await
                }
                OP_CONTEXT_DISPOSE => {
                    let fields = payload.as_object().ok_or_else(|| "缺少宿主账号绑定".to_string())?;
                    if fields.len() != 1 { return Err("上下文销毁只接受宿主账号绑定".to_string()); }
                    let key = fields.get("host_account_id").and_then(Value::as_str)
                        .filter(|value| valid_account_key(value))
                        .ok_or_else(|| "宿主账号绑定无效".to_string())?;
                    dispose_context(&self.browser, key).await
                }
                OP_MEDIA_UPLOAD_BEGIN => {
                    let fields = payload.as_object().ok_or_else(|| "参考素材上传参数无效".to_string())?;
                    if fields.len() != 4 { return Err("参考素材上传开始只接受账号、句柄、MIME 和长度".to_string()); }
                    let key = fields.get("host_account_id").and_then(Value::as_str)
                        .filter(|value| valid_account_key(value))
                        .ok_or_else(|| "宿主账号绑定无效".to_string())?;
                    let upload_id = fields.get("upload_id").and_then(Value::as_str)
                        .ok_or_else(|| "参考素材上传句柄无效".to_string())?;
                    let mime = fields.get("mime").and_then(Value::as_str)
                        .ok_or_else(|| "参考素材 MIME 无效".to_string())?;
                    let size = fields.get("size").and_then(Value::as_u64)
                        .ok_or_else(|| "参考素材长度无效".to_string())?;
                    media::begin_upload(&self.browser, key, upload_id, mime, size).await
                }
                OP_MEDIA_UPLOAD_CHUNK => {
                    let fields = payload.as_object().ok_or_else(|| "参考素材分块参数无效".to_string())?;
                    if fields.len() != 4 { return Err("参考素材分块只接受账号、句柄、偏移和数据".to_string()); }
                    let key = fields.get("host_account_id").and_then(Value::as_str)
                        .filter(|value| valid_account_key(value))
                        .ok_or_else(|| "宿主账号绑定无效".to_string())?;
                    let upload_id = fields.get("upload_id").and_then(Value::as_str)
                        .ok_or_else(|| "参考素材上传句柄无效".to_string())?;
                    let offset = fields.get("offset").and_then(Value::as_u64)
                        .ok_or_else(|| "参考素材偏移无效".to_string())?;
                    let data = fields.get("data").and_then(Value::as_str)
                        .ok_or_else(|| "参考素材分块数据无效".to_string())?;
                    media::write_upload_chunk(&self.browser, key, upload_id, offset, data).await
                }
                OP_MEDIA_UPLOAD_ATTACH => {
                    let fields = payload.as_object().ok_or_else(|| "参考素材附加参数无效".to_string())?;
                    if fields.len() != 2 { return Err("参考素材附加只接受账号和句柄".to_string()); }
                    let key = fields.get("host_account_id").and_then(Value::as_str)
                        .filter(|value| valid_account_key(value))
                        .ok_or_else(|| "宿主账号绑定无效".to_string())?;
                    let upload_id = fields.get("upload_id").and_then(Value::as_str)
                        .ok_or_else(|| "参考素材上传句柄无效".to_string())?;
                    media::attach_upload(&self.browser, key, upload_id).await
                }
                OP_MEDIA_CLEAR_UPLOADS => {
                    let fields = payload.as_object().ok_or_else(|| "参考素材清理参数无效".to_string())?;
                    if fields.len() != 1 { return Err("参考素材清理只接受宿主账号绑定".to_string()); }
                    let key = fields.get("host_account_id").and_then(Value::as_str)
                        .filter(|value| valid_account_key(value))
                        .ok_or_else(|| "宿主账号绑定无效".to_string())?;
                    media::clear_uploads(&self.browser, key).await
                }
                OP_MEDIA_GENERATE_IMAGE => {
                    let fields = payload.as_object().ok_or_else(|| "图片生成参数无效".to_string())?;
                    if fields.len() != 2 { return Err("图片生成只接受宿主账号绑定和提示词".to_string()); }
                    let key = fields.get("host_account_id").and_then(Value::as_str)
                        .filter(|value| valid_account_key(value))
                        .ok_or_else(|| "宿主账号绑定无效".to_string())?;
                    let prompt = fields.get("prompt").and_then(Value::as_str)
                        .ok_or_else(|| "图片提示词必须是文本".to_string())?;
                    media::generate_image(&self.browser, key, prompt).await
                }
                OP_MEDIA_GENERATE_VIDEO => {
                    let fields = payload.as_object().ok_or_else(|| "视频生成参数无效".to_string())?;
                    if fields.len() != 5 { return Err("视频生成只接受宿主账号、任务 ID、提示词、时长和宽高比".to_string()); }
                    let key = fields.get("host_account_id").and_then(Value::as_str)
                        .filter(|value| valid_account_key(value))
                        .ok_or_else(|| "宿主账号绑定无效".to_string())?;
                    let task_id = fields.get("task_id").and_then(Value::as_str)
                        .filter(|value| valid_video_task_id(value))
                        .ok_or_else(|| "视频任务 ID 无效".to_string())?;
                    let prompt = fields.get("prompt").and_then(Value::as_str)
                        .ok_or_else(|| "视频提示词必须是文本".to_string())?;
                    let duration = fields.get("duration_seconds").and_then(Value::as_u64)
                        .ok_or_else(|| "视频时长无效".to_string())?;
                    let aspect = fields.get("aspect_ratio").and_then(Value::as_str)
                        .ok_or_else(|| "视频宽高比无效".to_string())?;
                    media::generate_video(&self.browser, key, task_id, prompt, duration, aspect).await
                }
                OP_MEDIA_CANCEL_VIDEO => {
                    let fields = payload.as_object().ok_or_else(|| "视频取消参数无效".to_string())?;
                    if fields.len() != 2 { return Err("视频取消只接受宿主账号绑定和任务 ID".to_string()); }
                    let key = fields.get("host_account_id").and_then(Value::as_str)
                        .filter(|value| valid_account_key(value))
                        .ok_or_else(|| "宿主账号绑定无效".to_string())?;
                    let task_id = fields.get("task_id").and_then(Value::as_str)
                        .filter(|value| valid_video_task_id(value))
                        .ok_or_else(|| "视频任务 ID 无效".to_string())?;
                    media::cancel_video_generation(&self.browser, key, task_id).await
                }
                OP_MEDIA_PREPARE_IMAGE => {
                    let fields = payload.as_object().ok_or_else(|| "图片资源参数无效".to_string())?;
                    if fields.len() != 1 { return Err("图片资源准备只接受宿主账号绑定".to_string()); }
                    let key = fields.get("host_account_id").and_then(Value::as_str)
                        .filter(|value| valid_account_key(value))
                        .ok_or_else(|| "宿主账号绑定无效".to_string())?;
                    media::prepare_latest_image(&self.browser, key).await
                }
                OP_MEDIA_READ_CHUNK => {
                    let fields = payload.as_object().ok_or_else(|| "媒体分块参数无效".to_string())?;
                    if fields.len() != 4 { return Err("媒体分块只接受账号、句柄、偏移和长度".to_string()); }
                    let key = fields.get("host_account_id").and_then(Value::as_str)
                        .filter(|value| valid_account_key(value))
                        .ok_or_else(|| "宿主账号绑定无效".to_string())?;
                    let id = fields.get("media_id").and_then(Value::as_str)
                        .ok_or_else(|| "媒体句柄无效".to_string())?;
                    let offset = fields.get("offset").and_then(Value::as_u64)
                        .ok_or_else(|| "媒体偏移无效".to_string())?;
                    let length = fields.get("length").and_then(Value::as_u64)
                        .ok_or_else(|| "媒体分块长度无效".to_string())?;
                    media::read_chunk(&self.browser, key, id, offset, length).await
                }
                OP_MEDIA_CLEAR => {
                    let fields = payload.as_object().ok_or_else(|| "媒体清理参数无效".to_string())?;
                    if fields.len() != 2 { return Err("媒体清理只接受账号和句柄".to_string()); }
                    let key = fields.get("host_account_id").and_then(Value::as_str)
                        .filter(|value| valid_account_key(value))
                        .ok_or_else(|| "宿主账号绑定无效".to_string())?;
                    let id = fields.get("media_id").and_then(Value::as_str)
                        .ok_or_else(|| "媒体句柄无效".to_string())?;
                    media::clear(&self.browser, key, id).await
                }
                OP_CHAT_SEND => {
                    let fields = payload.as_object().ok_or_else(|| "聊天参数无效".to_string())?;
                    if fields.len() != 2 { return Err("聊天操作只接受宿主账号绑定和消息文本".to_string()); }
                    let key = fields.get("host_account_id").and_then(Value::as_str)
                        .filter(|value| valid_account_key(value))
                        .ok_or_else(|| "宿主账号绑定无效".to_string())?;
                    let message = fields.get("message").and_then(Value::as_str)
                        .ok_or_else(|| "聊天消息必须是文本".to_string())?;
                    chat::send(&self.browser, key, message).await
                }
                OP_SESSION_VERIFY => {
                    let fields = payload.as_object().ok_or_else(|| "缺少宿主账号绑定".to_string())?;
                    if fields.len() != 1 { return Err("登录验证只接受宿主账号绑定".to_string()); }
                    let key = fields.get("host_account_id").and_then(Value::as_str)
                        .filter(|value| valid_account_key(value))
                        .ok_or_else(|| "宿主账号绑定无效".to_string())?;
                    verify_session(&self.browser, key).await
                }
                OP_CONTEXT_GET_COOKIES => {
                    let fields = payload.as_object().ok_or_else(|| "缺少宿主账号绑定".to_string())?;
                    if fields.len() != 1 { return Err("Cookie 读取只接受宿主账号绑定".to_string()); }
                    let key = fields.get("host_account_id").and_then(Value::as_str)
                        .filter(|value| valid_account_key(value))
                        .ok_or_else(|| "宿主账号绑定无效".to_string())?;
                    get_context_cookies(&self.browser, key).await
                }
                OP_CONTEXT_SET_COOKIES => {
                    let fields = payload.as_object().ok_or_else(|| "Cookie 参数无效".to_string())?;
                    if fields.len() != 3 { return Err("Cookie 操作只接受宿主账号绑定、cookies 和 expires".to_string()); }
                    let key = fields.get("host_account_id").and_then(Value::as_str)
                        .filter(|value| valid_account_key(value))
                        .ok_or_else(|| "宿主账号绑定无效".to_string())?;
                    let cookies = fields.get("cookies").ok_or_else(|| "缺少 Cookie".to_string())?;
                    let expires = fields.get("expires").ok_or_else(|| "缺少 Cookie 过期时间映射".to_string())?;
                    set_context_cookies(&self.browser, key, cookies, Some(expires)).await
                }
                _ => Err(format!("不支持的 Muse Runtime 操作：{operation}")),
            }
        })
    }

    fn shutdown<'a>(&'a self) -> SendFuture<'a, ()> {
        Box::pin(async move {
            // 不吞错误：SDK 用它判断「资源是否真的回收了」。这里失败说明
            // Chromium 仍在运行或 profile 目录没删掉，必须上抛而不是 Ok(())。
            stop_browser(&self.browser).await.map(|_| ()).map_err(|message| {
                eprintln!("muse runtime: Provider 关闭时 Chromium 清理失败: {message}");
                message
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    #[test]
    fn discovers_only_named_executables_in_path_directories() {
        let root = std::env::temp_dir().join(format!("muse-runtime-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).expect("test directory should be created");
        let binary = root.join("chromium");
        std::fs::write(&binary, b"test").expect("test executable marker should be created");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mut permissions = std::fs::metadata(&binary).expect("test file metadata").permissions();
            permissions.set_mode(0o755);
            std::fs::set_permissions(&binary, permissions).expect("test file should be executable");
        }

        let found = find_executable_in(&[root.clone()], &["chromium"]);
        assert_eq!(found.as_deref(), Some(Path::new(&binary)));

        let missing = find_executable_in(&[root.clone()], &["google-chrome"]);
        assert!(missing.is_none());

        std::fs::remove_dir_all(root).expect("test directory should be removed");
    }

    #[test]
    fn executable_search_prefers_secure_named_browser_over_generic_chrome() {
        let root = std::env::temp_dir().join(format!("muse-runtime-path-order-{}", std::process::id()));
        let first = root.join("first");
        let second = root.join("second");
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&first).expect("first test directory");
        std::fs::create_dir_all(&second).expect("second test directory");
        let generic = first.join("chrome");
        let stable = second.join("google-chrome");
        std::fs::write(&generic, b"generic").expect("generic executable marker");
        std::fs::write(&stable, b"stable").expect("stable executable marker");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            for path in [&generic, &stable] {
                let mut permissions = std::fs::metadata(path).expect("test file metadata").permissions();
                permissions.set_mode(0o755);
                std::fs::set_permissions(path, permissions).expect("test file executable");
            }
        }
        let found = find_executable_in(&[first, second], &["google-chrome", "chrome"]);
        assert_eq!(found.as_deref(), Some(Path::new(&stable)));
        std::fs::remove_dir_all(root).expect("test directory cleanup");
    }

    #[test]
    fn account_keys_are_bounded_and_unambiguous() {
        assert!(valid_account_key("account_123-A"));
        assert!(!valid_account_key(""));
        assert!(!valid_account_key("../other-account"));
        assert!(!valid_account_key("account key"));
        assert!(!valid_account_key(&"a".repeat(129)));
    }

    #[test]
    fn cookie_injection_requires_hatch_session_and_rejects_controls() {
        let missing = validate_cookie_map(&json!({"theme":"dark"}), None);
        assert!(missing.is_err());
        let invalid = validate_cookie_map(&json!({"hatch_sess":"session\nforged"}), None);
        assert!(invalid.is_err());
        let valid = validate_cookie_map(&json!({"hatch_sess":"secret-value","theme":"dark"}), None);
        assert!(valid.is_ok());
        if let Ok(cookies) = valid {
            assert_eq!(cookies.len(), 2);
            assert_eq!(cookies[0]["domain"], ".muse.ai");
            assert_eq!(cookies[0]["path"], "/");
        }
    }

    #[tokio::test]
    async fn real_chromium_keeps_two_account_cookie_jars_isolated() {
        let _test_guard = CHROMIUM_TEST_LOCK.lock().await;
        if find_chromium().is_none() {
            assert!(std::env::var_os("MUSE_REQUIRE_CHROMIUM_TEST").is_none(),
                "CI requested a real Chromium test but no supported browser executable was found");
            return;
        }

        let browser = Mutex::new(None);
        start_browser(&browser).await.expect("real Chromium should start");
        ensure_context(&browser, "account-a", Some("direct://".to_string())).await.expect("first BrowserContext should be created");
        ensure_context(&browser, "account-b", Some("direct://".to_string())).await.expect("second BrowserContext should be created");
        set_context_cookies(&browser, "account-a", &json!({"hatch_sess":"session-a","stale_cookie":"remove-me"}), None)
            .await.expect("first account initial Cookies should be applied");
        set_context_cookies(&browser, "account-b", &json!({"hatch_sess":"session-b"}), None)
            .await.expect("second account Cookie should be applied");
        set_context_cookies(&browser, "account-a", &json!({"hatch_sess":"session-a-updated"}), None)
            .await.expect("first account Cookie refresh should clear stale entries");

        let readback = get_context_cookies(&browser, "account-a").await
            .expect("host-scoped Cookie readback should succeed");
        assert_eq!(readback["cookies"]["hatch_sess"], "session-a-updated");
        assert!(readback["cookies"].get("stale_cookie").is_none());

        let (port, first_id, second_id) = {
            let slot = browser.lock().await;
            let runtime = slot.as_ref().expect("Chromium runtime should remain active");
            (runtime.port, runtime.contexts["account-a"].id.clone(), runtime.contexts["account-b"].id.clone())
        };
        let target = cdp_command(port, "Target.createTarget", json!({
            "url":"about:blank", "browserContextId":first_id
        })).await.expect("a page should be created inside the first account context");
        let target_id = target["targetId"].as_str().expect("target id").to_string();
        cdp_command_for_target(port, &target_id, "Page.enable", json!({}))
            .await.expect("target-scoped Page.enable should work");
        cdp_command_for_target(port, &target_id, "Runtime.enable", json!({}))
            .await.expect("target-scoped Runtime.enable should work");
        let evaluated = cdp_command_for_target(port, &target_id, "Runtime.evaluate", json!({
            "expression":"document.readyState", "returnByValue":true
        })).await.expect("target-scoped Runtime.evaluate should work");
        assert_eq!(evaluated["result"]["value"], "complete");

        let first = cdp_command(port, "Storage.getCookies", json!({"browserContextId":first_id}))
            .await.expect("first account Cookie jar should be readable");
        let second = cdp_command(port, "Storage.getCookies", json!({"browserContextId":second_id}))
            .await.expect("second account Cookie jar should be readable");
        let first_cookie = first["cookies"].as_array().and_then(|items|
            items.iter().find(|item| item["name"] == "hatch_sess"));
        let second_cookie = second["cookies"].as_array().and_then(|items|
            items.iter().find(|item| item["name"] == "hatch_sess"));
        let first_value = first_cookie.and_then(|item| item["value"].as_str()).unwrap_or("");
        let second_value = second_cookie.and_then(|item| item["value"].as_str()).unwrap_or("");
        let domain_scoped = first_cookie.and_then(|item| item["domain"].as_str())
            .is_some_and(|domain| domain.ends_with("muse.ai"))
            && second_cookie.and_then(|item| item["domain"].as_str())
                .is_some_and(|domain| domain.ends_with("muse.ai"));
        let stale_removed = first["cookies"].as_array().is_some_and(|items|
            !items.iter().any(|item| item["name"] == "stale_cookie"));
        let isolated = first_value == "session-a-updated" && second_value == "session-b" && domain_scoped && stale_removed;

        let profile_dir = {
            let slot = browser.lock().await;
            slot.as_ref().expect("Chromium runtime should remain active").profile_dir.clone()
        };
        let _ = dispose_context(&browser, "account-a").await;
        let _ = dispose_context(&browser, "account-b").await;
        let _ = stop_browser(&browser).await;

        assert!(isolated, "Chromium BrowserContexts must not share Muse session Cookies");
        assert!(
            !profile_dir.exists(),
            "browser shutdown must remove the isolated temporary profile directory"
        );
    }

    #[test]
    fn cookie_expirations_are_preserved_and_expired_session_is_rejected() {
        let future = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs() as i64 + 86400;
        let expires = json!({"hatch_sess":future});
        let cookies = validate_cookie_map(&json!({"hatch_sess":"session-value"}), Some(&expires))
            .expect("future expiry should be preserved");
        assert_eq!(cookies[0]["domain"], ".muse.ai");
        assert_eq!(cookies[0]["expires"], future);

        let expired = json!({"hatch_sess":1});
        assert!(validate_cookie_map(&json!({"hatch_sess":"session-value"}), Some(&expired)).is_err());
    }

    #[test]
    fn host_proxy_policy_fails_closed_for_unsupported_auth_and_system_proxy() {
        assert_eq!(
            proxy_server_from_host(&Value::Null, true, false).expect("explicit direct"),
            Some("direct://".to_string())
        );
        let proxy = json!({"protocol":"http","host":"127.0.0.1","port":3128,"username":"","password":""});
        assert_eq!(
            proxy_server_from_host(&proxy, false, false).expect("unauthenticated proxy"),
            Some("http://127.0.0.1:3128".to_string())
        );
        let authenticated = json!({"protocol":"http","host":"127.0.0.1","port":3128,"username":"user","password":"pass"});
        assert!(proxy_server_from_host(&authenticated, false, false).is_err());
        assert!(proxy_server_from_host(&Value::Null, false, true).is_err());
    }

    #[tokio::test]
    async fn real_chromium_routes_context_through_its_host_selected_proxy() {
        let _test_guard = CHROMIUM_TEST_LOCK.lock().await;
        if find_chromium().is_none() {
            assert!(std::env::var_os("MUSE_REQUIRE_CHROMIUM_TEST").is_none(),
                "CI requested a real Chromium proxy test but no supported browser executable was found");
            return;
        }

        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await
            .expect("local test proxy should bind");
        let proxy_port = listener.local_addr().expect("proxy address").port();
        let (request_tx, request_rx) = tokio::sync::oneshot::channel::<String>();
        tokio::spawn(async move {
            for _ in 0..8 {
                let Ok(Ok((mut socket, _))) = tokio::time::timeout(
                    Duration::from_secs(2), listener.accept()
                ).await else { break; };
                let mut bytes = vec![0_u8; 8192];
                // 客户端连上却不发请求时不能让测试代理任务永久挂起。
                let size = read_test_http_request(&mut socket, &mut bytes, Duration::from_secs(10)).await;
                let request = String::from_utf8_lossy(&bytes[..size]).to_string();
                if request.starts_with("GET http://muse-proxy-test.invalid/") {
                    let _ = request_tx.send(request);
                    let _ = tokio::io::AsyncWriteExt::write_all(
                        &mut socket,
                        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nOK",
                    ).await;
                    break;
                }
                let _ = tokio::io::AsyncWriteExt::write_all(
                    &mut socket,
                    b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                ).await;
            }
        });

        let browser = Mutex::new(None);
        start_browser(&browser).await.expect("real Chromium should start");
        let proxy = format!("http://127.0.0.1:{proxy_port}");
        ensure_context(&browser, "proxy-account", Some(proxy))
            .await.expect("proxy-bound BrowserContext should be created");
        let context_id = {
            let slot = browser.lock().await;
            slot.as_ref().expect("Chromium runtime").contexts["proxy-account"].id.clone()
        };
        let port = browser.lock().await.as_ref().expect("Chromium runtime").port;
        let target = cdp_command(port, "Target.createTarget",
            json!({"url":"about:blank","browserContextId":context_id}))
            .await.expect("page should be created inside proxy-bound context");
        let target_id = target["targetId"].as_str().expect("target id");
        cdp_command_for_target(port, target_id, "Page.enable", json!({}))
            .await.expect("proxy test page should enable navigation");
        cdp_command_for_target(port, target_id, "Page.navigate",
            json!({"url":"http://muse-proxy-test.invalid/"}))
            .await.expect("proxy test page should navigate through its account context");
        let request = tokio::time::timeout(Duration::from_secs(12), request_rx)
            .await.expect("Chrome should reach the selected proxy")
            .expect("proxy should receive a request");
        let _ = dispose_context(&browser, "proxy-account").await;
        let _ = stop_browser(&browser).await;
        assert!(request.starts_with("GET http://muse-proxy-test.invalid/"),
            "browser traffic must use the account-selected proxy, got: {request}");
    }

    #[test]
    fn media_boundary_rejects_malformed_account_and_video_task_ids() {
        for account in ["", " account-1", "account-1 ", "account/1", "account\n1"] {
            assert!(!valid_account_key(account), "invalid account key must be rejected");
        }
        assert!(!valid_account_key(&"a".repeat(129)));
        assert!(valid_account_key("account-1_2"));

        for task in ["", " task-1", "task-1 ", "task\n1", "task\0id"] {
            assert!(!valid_video_task_id(task), "invalid video task id must be rejected");
        }
        assert!(!valid_video_task_id(&"a".repeat(129)));
        assert!(valid_video_task_id("task-1_2"));
    }

    #[test]
    fn helper_advertises_only_allowlisted_runtime_operations() {
        let helpers = MuseRuntimeProvider::default().native_helpers();
        assert_eq!(helpers.len(), 1);
        assert_eq!(helpers[0]["id"], HELPER_ID);
        assert_eq!(helpers[0]["operations"], json!([OP_RUNTIME_CHECK, OP_RUNTIME_STATUS, OP_BROWSER_START, OP_BROWSER_STOP, OP_CONTEXT_ENSURE, OP_CONTEXT_DISPOSE, OP_CONTEXT_SET_COOKIES, OP_SESSION_VERIFY, OP_CONTEXT_GET_COOKIES, OP_CHAT_SEND, OP_MEDIA_GENERATE_IMAGE, OP_MEDIA_GENERATE_VIDEO, OP_MEDIA_CANCEL_VIDEO, OP_MEDIA_PREPARE_IMAGE, OP_MEDIA_READ_CHUNK, OP_MEDIA_CLEAR, OP_MEDIA_UPLOAD_BEGIN, OP_MEDIA_UPLOAD_CHUNK, OP_MEDIA_UPLOAD_ATTACH, OP_MEDIA_CLEAR_UPLOADS]));
    }

    // ── 关闭路径的确定性测试 ────────────────────────────────────
    //
    // 这些用例完全不启动浏览器：进程控制走 `FakeProcess`，CDP 关闭是一个
    // 注入的 future。因此「CDP 不可达」「终止信号失败」「等待超时」这些在真实
    // Chromium 上无法稳定复现的路径都能确定性覆盖。

    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    /// 测试用的关闭宽限：足够覆盖正常路径，又不至于让失败用例拖时间。
    const TEST_GRACE: Duration = Duration::from_millis(50);

    /// 带超时读取测试代理请求；无数据/超时返回 0，让任务继续走下一个连接。
    async fn read_test_http_request<R>(reader: &mut R, buffer: &mut [u8], limit: Duration) -> usize
    where
        R: tokio::io::AsyncRead + Unpin,
    {
        match tokio::time::timeout(limit, tokio::io::AsyncReadExt::read(reader, buffer)).await {
            Ok(Ok(size)) => size,
            _ => 0,
        }
    }

    /// 发送/关闭永远不完成的 Sink，用来验证 CDP 发送有界。
    struct HangingSink {
        close_attempted: Arc<AtomicBool>,
    }

    impl futures::Sink<Message> for HangingSink {
        type Error = std::io::Error;

        fn poll_ready(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Ready(Ok(()))
        }

        fn start_send(self: std::pin::Pin<&mut Self>, _item: Message) -> Result<(), Self::Error> {
            Ok(())
        }

        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Pending
        }

        fn poll_close(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            self.close_attempted.store(true, Ordering::SeqCst);
            std::task::Poll::Pending
        }
    }

    /// 永远不返回的 CDP 通道：模拟"发送卡住"。
    struct HangingCdp;

    impl SessionCdp for HangingCdp {
        fn command<'a>(
            &'a self,
            _port: u16,
            _target_id: &'a str,
            _method: &'a str,
            _params: Value,
        ) -> SendFuture<'a, Value> {
            Box::pin(async {
                tokio::time::sleep(Duration::from_secs(30)).await;
                Err("CDP 永不返回（测试）".to_string())
            })
        }
    }

    fn test_context() -> BrowserContext {
        BrowserContext {
            id: "test-context".to_string(),
            proxy_server: None,
            target_id: Some("test-target".to_string()),
            media: None,
            uploads: HashMap::new(),
            active_video_task: None,
            cancel_video_task: None,
        }
    }


    /// 脚本化的进程替身。
    ///
    /// 「发信号」与「等退出」刻意分开计数：`signals` 只会被
    /// [`BrowserProcess::signal_terminate`] 增加，`waits` 只会被
    /// [`BrowserProcess::wait_exit`] 增加，因此测试可以直接断言
    /// 「发送阶段从不等待」这条约束。
    #[derive(Default)]
    struct FakeProcess {
        exited: bool,
        /// 终止信号是否发送失败。
        signal_fails: bool,
        /// 信号发送失败但进程其实已经退出（模拟「恰好刚退」的竞态）。
        exit_when_signal_fails: bool,
        /// 前 N 次 `wait_exit` 返回超时。
        wait_timeouts: u32,
        /// `has_exited` 是否失败（模拟无法查询进程状态）。
        status_fails: bool,
        signals: u32,
        waits: u32,
    }

    impl FakeProcess {
        fn running() -> Self {
            Self::default()
        }

        fn exited() -> Self {
            Self {
                exited: true,
                ..Self::default()
            }
        }
    }

    impl BrowserProcess for FakeProcess {
        fn has_exited(&mut self) -> Result<bool, String> {
            if self.status_fails {
                return Err("无法查询 Chromium 进程状态（测试）".to_string());
            }
            Ok(self.exited)
        }

        fn wait_exit<'a>(&'a mut self, _limit: Duration) -> SendFuture<'a, ()> {
            Box::pin(async move {
                self.waits += 1;
                if self.wait_timeouts > 0 {
                    self.wait_timeouts -= 1;
                    return Err("等待 Chromium 进程退出超时（测试）".to_string());
                }
                self.exited = true;
                Ok(())
            })
        }

        fn signal_terminate(&mut self) -> Result<(), String> {
            self.signals += 1;
            if self.signal_fails {
                if self.exit_when_signal_fails { self.exited = true; }
                return Err("发送 Chromium 终止信号失败（测试）".to_string());
            }
            // 与真实实现一致：只投递信号，退出要等 `wait_exit` 观察。
            Ok(())
        }
    }

    /// 一次性临时 profile 目录（drop 时清理，避免残留污染后续用例）。
    struct TempProfile(PathBuf);

    impl TempProfile {
        fn new(tag: &str) -> Self {
            let path = std::env::temp_dir()
                .join(format!("muse-runtime-stop-{}-{tag}", std::process::id()));
            let _ = std::fs::remove_dir_all(&path);
            std::fs::create_dir_all(path.join("Default")).expect("临时 profile 目录应能创建");
            std::fs::write(path.join("Default").join("Preferences"), b"{}").expect("profile 文件应能写入");
            Self(path)
        }
    }

    impl Drop for TempProfile {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// 进程树替身：与 `FakeProcess` 同一思路，驱动「launcher 已退出但子进程
    /// 仍存活 / 树清不掉 / 状态查不到」这些路径，不启动任何真实进程。
    #[derive(Default)]
    struct FakeTree {
        /// 当前存活成员数（launcher 之外）。
        survivors: u32,
        /// 定向终止后仍剩下的成员数（默认 0 = 终止即清空）。
        survivors_after_terminate: u32,
        terminations: u32,
        queries: u32,
        released: bool,
        fail_query: bool,
        fail_terminate: bool,
    }

    impl FakeTree {
        /// 有残留子进程的树（launcher 已退出后幸存 renderer 的形态）。
        fn with_survivors(count: u32) -> Self {
            Self { survivors: count, ..Self::default() }
        }
    }

    impl ProcessTreeControl for FakeTree {
        fn has_survivors(&mut self) -> Result<bool, String> {
            self.queries += 1;
            if self.fail_query {
                return Err("无法查询进程树状态（测试）".to_string());
            }
            Ok(self.survivors > 0)
        }

        fn terminate(&mut self) -> Result<(), String> {
            self.terminations += 1;
            if self.fail_terminate {
                return Err("定向终止进程树失败（测试）".to_string());
            }
            self.survivors = self.survivors_after_terminate;
            Ok(())
        }

        fn release(&mut self) {
            self.released = true;
        }

        fn describe(&self) -> String {
            format!("fake-tree survivors={}", self.survivors)
        }
    }

    /// 「没有残留子进程」的进程树 + 固定宽限包装：多数用例只关心 launcher
    /// 的退出路径。
    async fn shutdown_with_empty_tree(
        process: &mut FakeProcess,
        profile_dir: &Path,
        close: SendFuture<'_, Value>,
        cdp_grace: Duration,
        exit_grace: Duration,
    ) -> Result<BrowserStopReport, String> {
        let mut tree = FakeTree::default();
        shutdown_browser(process, &mut tree, profile_dir, close, cdp_grace, exit_grace, TEST_GRACE).await
    }

    #[tokio::test]
    async fn cdp_close_reclaims_process_without_a_signal() {
        let profile = TempProfile::new("cdp-ok");
        let mut process = FakeProcess::running();
        let report = shutdown_with_empty_tree(
            &mut process,
            &profile.0,
            Box::pin(async { Ok(json!({})) }),
            TEST_GRACE,
            TEST_GRACE,
        ).await.expect("Browser.close 正常时必须成功");

        assert_eq!(report.exit_path, ExitPath::CdpClosed);
        assert_eq!(process.signals, 0, "CDP 已经关掉浏览器时不该再发终止信号");
        assert_eq!(process.waits, 1, "CDP 关闭后仍要有界等待确认退出");
        assert!(report.warnings.is_empty(), "正常路径不该有告警：{:?}", report.warnings);
        assert!(!profile.0.exists(), "确认进程退出后必须删除临时 profile");
    }

    /// CDP 失败 → 发终止信号 → 有界等待成功回收。
    ///
    /// 同时覆盖「信号发送成功、进程在期限内退出」这条必测路径。
    #[tokio::test]
    async fn cdp_failure_falls_back_to_signal() {
        let profile = TempProfile::new("cdp-fail");
        let mut process = FakeProcess::running();
        let report = shutdown_with_empty_tree(
            &mut process,
            &profile.0,
            Box::pin(async { Err("无法连接本机 Chromium DevTools".to_string()) }),
            TEST_GRACE,
            TEST_GRACE,
        ).await.expect("CDP 失败应转终止信号兜底并成功回收");

        assert_eq!(report.exit_path, ExitPath::Signalled);
        assert_eq!(process.signals, 1, "CDP 失败必须落到终止信号兜底");
        assert_eq!(process.waits, 1, "发信号之后必须只有一次有界等待");
        assert!(
            report.warnings.iter().any(|item| item.contains("CDP Browser.close 失败")),
            "CDP 失败原因必须留在诊断里：{:?}", report.warnings
        );
        assert!(!profile.0.exists());
    }

    #[tokio::test]
    async fn cdp_timeout_falls_back_to_signal() {
        let profile = TempProfile::new("cdp-timeout");
        let mut process = FakeProcess::running();
        let report = shutdown_with_empty_tree(
            &mut process,
            &profile.0,
            // 永不返回的 CDP：由宽限超时打断，而不是让关闭无限挂住。
            Box::pin(async {
                tokio::time::sleep(Duration::from_secs(30)).await;
                Ok(json!({}))
            }),
            Duration::from_millis(20),
            TEST_GRACE,
        ).await.expect("CDP 超时应转终止信号兜底");

        assert_eq!(report.exit_path, ExitPath::Signalled);
        assert_eq!(process.signals, 1);
        assert!(
            report.warnings.iter().any(|item| item.contains("未返回")),
            "CDP 超时必须在诊断里可见：{:?}", report.warnings
        );
    }

    #[tokio::test]
    async fn browser_close_reply_without_exit_is_escalated_to_signal() {
        let profile = TempProfile::new("cdp-no-exit");
        let mut process = FakeProcess::running();
        // 第一次等待（Browser.close 之后）超时，第二次（发信号之后）成功。
        process.wait_timeouts = 1;
        let report = shutdown_with_empty_tree(
            &mut process,
            &profile.0,
            Box::pin(async { Ok(json!({})) }),
            TEST_GRACE,
            TEST_GRACE,
        ).await.expect("Browser.close 应答但进程不退时必须由终止信号收尾");

        assert_eq!(report.exit_path, ExitPath::Signalled);
        assert_eq!(process.signals, 1);
        assert_eq!(process.waits, 2, "一次给 Browser.close，一次给终止信号，都必须有界");
        assert!(
            report.warnings.iter().any(|item| item.contains("Browser.close 已返回但进程未退出")),
            "「应答了但没退」必须与「CDP 失败」区分开：{:?}", report.warnings
        );
    }

    /// 信号发送失败 + 进程仍在运行 → 明确错误，绝不报清理成功。
    #[tokio::test]
    async fn signal_failure_while_process_runs_is_reported_and_keeps_profile() {
        let profile = TempProfile::new("signal-fail");
        let mut process = FakeProcess::running();
        process.signal_fails = true;
        let error = shutdown_with_empty_tree(
            &mut process,
            &profile.0,
            Box::pin(async { Err("无法连接本机 Chromium DevTools".to_string()) }),
            TEST_GRACE,
            TEST_GRACE,
        ).await.expect_err("信号失败且进程仍在时必须报错，不能报清理成功");

        assert!(error.contains("仍在运行"), "错误应说明进程仍在运行：{error}");
        assert_eq!(process.signals, 1);
        assert_eq!(process.waits, 0, "信号没发出去就不该再去等退出");
        assert!(
            profile.0.exists(),
            "进程未确认退出时不能删 profile（Windows 上会失败并留下半删目录）"
        );
    }

    /// 信号发送失败但进程其实已经退出：复查后按「已退出」处理，不误报失败。
    #[tokio::test]
    async fn signal_failure_after_self_exit_is_not_a_failure() {
        let profile = TempProfile::new("signal-race");
        let mut process = FakeProcess::running();
        process.signal_fails = true;
        process.exit_when_signal_fails = true;
        let report = shutdown_with_empty_tree(
            &mut process,
            &profile.0,
            Box::pin(async { Err("CDP 不可达".to_string()) }),
            TEST_GRACE,
            TEST_GRACE,
        ).await.expect("信号报错但进程已退出时不应误报失败");

        assert_eq!(report.exit_path, ExitPath::SignalFailedButExited);
        assert!(!profile.0.exists(), "进程确实已退出，profile 应被清掉");
    }

    /// 信号发送成功但进程在期限内没退出：报错 + 保留 profile，且**必须按时返回**。
    #[tokio::test]
    async fn signal_sent_but_exit_wait_times_out_is_reported_and_keeps_profile() {
        let profile = TempProfile::new("wait-timeout");
        let mut process = FakeProcess::running();
        process.wait_timeouts = 1;
        let started = tokio::time::Instant::now();
        let error = shutdown_with_empty_tree(
            &mut process,
            &profile.0,
            Box::pin(async { Err("CDP 不可达".to_string()) }),
            TEST_GRACE,
            TEST_GRACE,
        ).await.expect_err("发出信号后等不到退出必须报错");
        let elapsed = started.elapsed();

        assert!(error.contains("未在"), "错误应说明回收超时：{error}");
        assert_eq!(process.signals, 1);
        assert_eq!(process.waits, 1);
        assert!(profile.0.exists(), "回收未确认时不能删 profile");
        assert!(
            elapsed < Duration::from_secs(2),
            "等待必须有界；实际耗时 {elapsed:?}"
        );
    }

    #[tokio::test]
    async fn already_exited_process_skips_cdp_and_signal_and_stays_idempotent() {
        let profile = TempProfile::new("idempotent");
        let mut process = FakeProcess::exited();
        let polled = Arc::new(AtomicBool::new(false));
        let flag = polled.clone();

        let report = shutdown_with_empty_tree(
            &mut process,
            &profile.0,
            Box::pin(async move {
                flag.store(true, Ordering::SeqCst);
                Ok(json!({}))
            }),
            TEST_GRACE,
            TEST_GRACE,
        ).await.expect("已退出的进程必须走 AlreadyExited 成功路径");

        assert_eq!(report.exit_path, ExitPath::AlreadyExited);
        assert!(!polled.load(Ordering::SeqCst), "进程已退出时不该再去碰 CDP");
        assert_eq!(process.signals, 0, "进程已退出时不该再发终止信号");
        assert!(!profile.0.exists());

        // 第二次 stop：目录已不存在，也必须成功（不能因重复清理而报错）。
        let second = shutdown_with_empty_tree(
            &mut process,
            &profile.0,
            Box::pin(async { Ok(json!({})) }),
            TEST_GRACE,
            TEST_GRACE,
        ).await.expect("重复 stop 必须幂等");
        assert_eq!(second.exit_path, ExitPath::AlreadyExited);
        assert_eq!(process.signals, 0);
    }

    #[tokio::test]
    async fn profile_removal_failure_is_reported_instead_of_success() {
        // 用「一个普通文件当路径」构造确定性删除失败：remove_dir_all 必然报错，
        // 且不依赖平台权限设置。
        let path = std::env::temp_dir()
            .join(format!("muse-runtime-not-a-dir-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        let _ = std::fs::remove_file(&path);
        std::fs::write(&path, b"not a directory").expect("占位文件应能创建");

        let mut process = FakeProcess::exited();
        let error = shutdown_with_empty_tree(
            &mut process,
            &path,
            Box::pin(async { Ok(json!({})) }),
            TEST_GRACE,
            TEST_GRACE,
        ).await.expect_err("profile 删除失败必须报错，不能报清理成功");

        assert!(
            error.contains("临时配置目录删除失败"),
            "错误应指明删除失败：{error}"
        );
        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn stopping_when_no_browser_is_running_is_a_noop() {
        let browser = Mutex::new(None);
        for _ in 0..2 {
            let value = stop_browser(&browser).await.expect("空槽位的 stop 必须成功");
            assert_eq!(value["stopped"], false);
            assert_eq!(value["running"], false);
        }
        let provider = MuseRuntimeProvider::default();
        provider.shutdown().await.expect("没有浏览器在跑时 Provider shutdown 必须成功");
    }

    /// CDP 挂住 + 进程也不退：整条关闭流程仍必须在宽限内返回。
    ///
    /// 这是本轮的核心回归 —— 旧的 `Child::kill().await` 会在发送阶段无界等待，
    /// 后面那个有界 `wait_exit` 根本轮不到执行。
    #[tokio::test]
    async fn shutdown_returns_within_grace_when_nothing_cooperates() {
        let profile = TempProfile::new("bounded");
        let mut process = FakeProcess::running();
        process.wait_timeouts = u32::MAX; // 永远等不到退出

        let started = tokio::time::Instant::now();
        let error = shutdown_with_empty_tree(
            &mut process,
            &profile.0,
            Box::pin(async {
                tokio::time::sleep(Duration::from_secs(30)).await;
                Ok(json!({}))
            }),
            Duration::from_millis(20),
            TEST_GRACE,
        ).await.expect_err("什么资源都不配合时必须报错");
        let elapsed = started.elapsed();

        assert!(error.contains("未在"), "错误应说明回收超时：{error}");
        assert_eq!(process.signals, 1);
        assert!(
            elapsed < Duration::from_secs(2),
            "整条关闭流程必须有界；实际耗时 {elapsed:?}"
        );
        assert!(profile.0.exists(), "未确认退出时不能删 profile");
    }

    /// 启动失败清理与正常关闭共用同一套有界终止：成功路径要回收进程并删目录。
    #[tokio::test]
    async fn launch_failure_cleanup_is_bounded_and_removes_profile() {
        let profile = TempProfile::new("launch-cleanup");
        let mut process = FakeProcess::running();

        let mut tree = FakeTree::default();
        let started = tokio::time::Instant::now();
        let message = abandon_failed_launch(&mut process, &mut tree, &profile.0, "等待 Chromium 启动超时").await;
        let elapsed = started.elapsed();

        assert!(message.contains("进程已回收"), "成功清理必须如实说明：{message}");
        assert!(message.contains(ExitPath::Signalled.as_str()), "应记录走了终止信号兜底：{message}");
        assert_eq!(process.signals, 1, "启动失败清理也要发终止信号");
        assert_eq!(process.waits, 1, "启动失败清理也必须有界等待");
        assert!(!profile.0.exists(), "确认退出后才删目录");
        assert!(elapsed < Duration::from_secs(2), "启动失败清理同样必须有界：{elapsed:?}");
    }

    /// 启动失败清理同样不能谎报：进程不退时保留目录并写明未完成。
    #[tokio::test]
    async fn launch_failure_cleanup_reports_incomplete_instead_of_success() {
        let profile = TempProfile::new("launch-cleanup-fail");
        let mut process = FakeProcess::running();
        process.wait_timeouts = u32::MAX;

        let mut tree = FakeTree::default();
        let started = tokio::time::Instant::now();
        let message = abandon_failed_launch(&mut process, &mut tree, &profile.0, "Chromium 已启动但未能建立 DevTools 端点").await;
        let elapsed = started.elapsed();

        assert!(message.contains("清理未完成"), "必须说明清理未完成：{message}");
        assert!(!message.contains("进程已回收"), "不得同时声称已回收：{message}");
        assert!(profile.0.exists(), "进程未确认退出时目录必须保留");
        assert!(elapsed < Duration::from_secs(2), "即使失败也必须有界返回：{elapsed:?}");
    }

    /// 无法确认进程状态时必须保守报错，不得假定已退出。
    #[tokio::test]
    async fn unknown_process_status_is_reported_conservatively() {
        let profile = TempProfile::new("status-unknown");
        let mut process = FakeProcess::running();
        process.signal_fails = true;
        process.status_fails = true;
        let error = shutdown_with_empty_tree(
            &mut process,
            &profile.0,
            Box::pin(async { Err("CDP 不可达".to_string()) }),
            TEST_GRACE,
            TEST_GRACE,
        ).await.expect_err("进程状态未知时不能认定资源已释放");

        assert!(error.contains("无法确认进程状态"), "错误应说明状态未知：{error}");
        assert_eq!(process.signals, 1);
        assert_eq!(process.waits, 0, "状态都确认不了就不该再等");
        assert!(profile.0.exists(), "状态未知时不能删 profile");
    }

    /// 关闭失败时不得丢弃 runtime 句柄：丢掉了就再也没法重试。
    #[tokio::test]
    async fn failed_shutdown_keeps_the_runtime_handle() {
        let mut slot = Some(FakeProcess::running());

        let error = release_after_stop(&mut slot, Err("发送 Chromium 终止信号失败".to_string()))
            .expect_err("失败结果必须原样上抛");
        assert!(error.contains("终止信号"));
        assert!(slot.is_some(), "关闭失败时必须保留 runtime 句柄以便重试");

        let report = release_after_stop(
            &mut slot,
            Ok(BrowserStopReport {
                exit_path: ExitPath::Signalled,
                tree_terminated: false,
                warnings: Vec::new(),
            }),
        ).expect("成功结果应原样返回");
        assert_eq!(report.exit_path, ExitPath::Signalled);
        assert!(slot.is_none(), "只有确认关闭后才允许清空槽位");
    }

    // ── 等待边界的确定性测试 ────────────────────────────────────
    //
    // 这些用例不启动 Chromium：发送走假 Sink，CDP 通道走假实现，
    // 断言的是"多久返回"和"返回后资源怎么处理"，而不是某个错误文案。

    /// 发送卡住：必须返回明确错误，并且**尝试**关闭连接后放弃它。
    #[tokio::test]
    async fn cdp_send_timeout_returns_error_and_attempts_close() {
        let close_attempted = Arc::new(AtomicBool::new(false));
        let mut sink = HangingSink {
            close_attempted: close_attempted.clone(),
        };
        let started = tokio::time::Instant::now();
        let error = send_or_close(
            &mut sink,
            &json!({"id":1,"method":"Runtime.evaluate","params":{}}),
            Duration::from_millis(30),
            Duration::from_millis(30),
        )
        .await
        .expect_err("发送卡住时必须报错，不能假装成功");

        assert!(error.contains("超时"), "错误应说明发送超时：{error}");
        assert!(
            close_attempted.load(Ordering::SeqCst),
            "发送超时后必须尝试关闭连接，再让它随作用域释放"
        );
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "发送与关闭都必须有界；实际耗时 {:?}",
            started.elapsed()
        );
    }

    /// 关闭卡住：`close_cdp_socket` 必须按时返回 false，不能阻塞 Runtime 关闭。
    #[tokio::test]
    async fn cdp_close_timeout_returns_instead_of_hanging() {
        let mut sink = HangingSink {
            close_attempted: Arc::new(AtomicBool::new(false)),
        };
        let started = tokio::time::Instant::now();
        let closed = close_cdp_socket(&mut sink, Duration::from_millis(30)).await;

        assert!(!closed, "对端不配合时关闭不能报成功");
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "关闭必须有界；实际耗时 {:?}",
            started.elapsed()
        );
    }

    /// Runtime 锁被占用：stop 必须**有界失败**，而不是无限等待。
    #[tokio::test]
    async fn stop_browser_lock_timeout_is_bounded() {
        let browser = Mutex::new(None);
        let guard = browser.lock().await;
        let started = tokio::time::Instant::now();
        let error = stop_browser_with_lock_limit(&browser, Duration::from_millis(30))
            .await
            .expect_err("锁被占用时 stop 必须失败而不是挂住");

        assert!(error.contains("锁超时"), "错误应指明锁等待超时：{error}");
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "等待锁必须有界；实际耗时 {:?}",
            started.elapsed()
        );
        drop(guard);
        // 超时路径不碰槽位：空槽位仍然是空的，不会伪造出"已停止"的状态
        assert!(browser.lock().await.is_none());
    }

    /// 锁超时不得改动槽位里的句柄：丢了就再也没法重试关闭或清理 profile。
    #[tokio::test]
    async fn runtime_lock_timeout_keeps_existing_handle() {
        let slot: Mutex<Option<u32>> = Mutex::new(Some(42));
        let guard = slot.lock().await;
        let error = lock_bounded(&slot, Duration::from_millis(30))
            .await
            .expect_err("锁被占用时必须超时");

        assert!(error.contains("锁超时"), "错误应指明锁等待超时：{error}");
        drop(guard);
        assert_eq!(
            *slot.lock().await,
            Some(42),
            "锁等待超时不能清空或替换仍然有效的句柄"
        );
    }

    /// CDP 请求内部卡住时，verify_session 的总期限仍然生效。
    #[tokio::test]
    async fn verify_session_total_deadline_covers_hanging_cdp() {
        let mut context = test_context();
        let budget = Duration::from_millis(200);
        let deadline = tokio::time::Instant::now() + budget;
        let started = tokio::time::Instant::now();
        let value = verify_context_session(1, &mut context, &HangingCdp, deadline)
            .await
            .expect("总期限到点时应返回不确定，而不是报错或挂住");

        assert_eq!(value["status"], "indeterminate");
        assert_eq!(value["authenticated"], false);
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "总期限必须覆盖内部发送；实际耗时 {:?}",
            started.elapsed()
        );
    }

    /// 测试代理遇到连上但不发请求的客户端时，读取必须超时退出。
    #[tokio::test]
    async fn test_proxy_read_times_out_for_silent_client() {
        let (client, mut server) = tokio::io::duplex(64);
        let mut buffer = [0_u8; 16];
        let started = tokio::time::Instant::now();
        let size =
            read_test_http_request(&mut server, &mut buffer, Duration::from_millis(30)).await;

        assert_eq!(size, 0, "没有数据时应返回 0，让代理任务继续处理下一个连接");
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "读取必须有界；实际耗时 {:?}",
            started.elapsed()
        );
        drop(client);
    }

    // ── 进程树边界（fake，跨平台）────────────────────────────────

    /// 只清理自己的进程树：A 的关闭不得查询/终止/释放 B 的树与 profile。
    #[tokio::test]
    async fn runtime_tree_cleanup_only_touches_its_own_tree() {
        let profile_a = TempProfile::new("tree-iso-a");
        let profile_b = TempProfile::new("tree-iso-b");
        let mut process_a = FakeProcess::running();
        let mut tree_a = FakeTree::with_survivors(2);
        let mut tree_b = FakeTree::with_survivors(2);

        let report = shutdown_browser(
            &mut process_a,
            &mut tree_a,
            &profile_a.0,
            Box::pin(async { Ok(json!({})) }),
            TEST_GRACE,
            TEST_GRACE,
            TEST_GRACE,
        ).await.expect("A 应能独立关闭");

        assert!(report.tree_terminated);
        assert_eq!(tree_a.terminations, 1);
        assert_eq!(tree_b.terminations, 0, "清理 A 不得终止 B 的进程树");
        assert_eq!(tree_b.queries, 0, "连查询都不该触碰 B 的进程树");
        assert_eq!(tree_b.survivors, 2, "B 的进程树必须原样存活");
        assert!(!tree_b.released, "B 的边界句柄不得被释放");
        assert!(profile_b.0.exists(), "B 的 profile 不得被删除");
    }

    /// CDP 正常关闭且树已空：不得触发强制终止，直接释放边界并删目录。
    #[tokio::test]
    async fn cdp_close_with_empty_tree_never_forces_termination() {
        let profile = TempProfile::new("tree-clean");
        let mut process = FakeProcess::running();
        let mut tree = FakeTree::default();

        let report = shutdown_browser(
            &mut process,
            &mut tree,
            &profile.0,
            Box::pin(async { Ok(json!({})) }),
            TEST_GRACE,
            TEST_GRACE,
            TEST_GRACE,
        ).await.expect("CDP 正常关闭应成功");

        assert_eq!(report.exit_path, ExitPath::CdpClosed);
        assert!(!report.tree_terminated, "CDP 正常关闭不触发强制终止");
        assert_eq!(tree.terminations, 0);
        assert_eq!(tree.queries, 1, "只做一次「树是否为空」确认");
        assert!(tree.released, "确认清空并删完目录后才释放边界");
        assert!(!profile.0.exists());
    }

    /// launcher 退出后子进程仍存活：必须识别、定向终止、确认清空后才删目录。
    #[tokio::test]
    async fn surviving_children_are_detected_and_terminated_before_profile_removal() {
        let profile = TempProfile::new("tree-survivors");
        let mut process = FakeProcess::running();
        let mut tree = FakeTree::with_survivors(2);

        let report = shutdown_browser(
            &mut process,
            &mut tree,
            &profile.0,
            Box::pin(async { Ok(json!({})) }),
            TEST_GRACE,
            TEST_GRACE,
            TEST_GRACE,
        ).await.expect("残留子进程应被定向终止并成功收尾");

        assert_eq!(report.exit_path, ExitPath::CdpClosed);
        assert!(report.tree_terminated, "必须标明走了进程树强制清理");
        assert_eq!(tree.terminations, 1, "只终止一次本 Runtime 的进程树");
        assert_eq!(tree.queries, 2, "终止前探测一次、终止后确认一次");
        assert!(
            report.warnings.iter().any(|item| item.contains("子进程存活")),
            "残留子进程必须留在诊断里：{:?}", report.warnings
        );
        assert!(tree.released);
        assert!(!profile.0.exists(), "确认进程树清空后才允许删 profile");
    }

    /// 进程树在宽限内清不空：返回错误，保留句柄与 profile，不谎报成功。
    #[tokio::test]
    async fn tree_cleanup_timeout_is_reported_and_keeps_handle_and_profile() {
        let profile = TempProfile::new("tree-timeout");
        let mut process = FakeProcess::running();
        let mut tree = FakeTree {
            survivors: 1,
            survivors_after_terminate: 1,
            ..FakeTree::default()
        };

        let started = tokio::time::Instant::now();
        let error = shutdown_browser(
            &mut process,
            &mut tree,
            &profile.0,
            Box::pin(async { Ok(json!({})) }),
            TEST_GRACE,
            TEST_GRACE,
            TEST_GRACE,
        ).await.expect_err("进程树未清空必须报错");
        let elapsed = started.elapsed();

        assert!(error.contains("进程树"), "错误应指明进程树未清空：{error}");
        assert_eq!(tree.terminations, 1, "应对进程树定向终止过");
        assert_eq!(tree.survivors, 1, "终止后仍有存活成员");
        assert!(!tree.released, "超时时不得释放进程树边界句柄");
        assert!(profile.0.exists(), "进程树未清空时不得删除 profile");
        assert!(elapsed < Duration::from_secs(2), "等待必须有界：{elapsed:?}");
    }

    /// 无法查询进程树状态：保守报错，不盲目终止、不删 profile。
    #[tokio::test]
    async fn tree_status_query_failure_is_reported_conservatively() {
        let profile = TempProfile::new("tree-query-fail");
        let mut process = FakeProcess::running();
        let mut tree = FakeTree::with_survivors(1);
        tree.fail_query = true;

        let error = shutdown_browser(
            &mut process,
            &mut tree,
            &profile.0,
            Box::pin(async { Ok(json!({})) }),
            TEST_GRACE,
            TEST_GRACE,
            TEST_GRACE,
        ).await.expect_err("进程树状态未知时必须报错");

        assert!(error.contains("无法查询进程树状态"), "{error}");
        assert_eq!(tree.terminations, 0, "状态未知时不得盲目终止进程树");
        assert!(profile.0.exists());
        assert!(!tree.released);
    }

    /// 定向终止失败：错误上抛，保留 profile 与边界句柄。
    #[tokio::test]
    async fn tree_terminate_failure_is_reported_and_keeps_profile() {
        let profile = TempProfile::new("tree-terminate-fail");
        let mut process = FakeProcess::running();
        let mut tree = FakeTree::with_survivors(1);
        tree.fail_terminate = true;

        let error = shutdown_browser(
            &mut process,
            &mut tree,
            &profile.0,
            Box::pin(async { Ok(json!({})) }),
            TEST_GRACE,
            TEST_GRACE,
            TEST_GRACE,
        ).await.expect_err("定向终止失败必须报错");

        assert!(error.contains("定向终止进程树失败"), "{error}");
        assert_eq!(tree.terminations, 1);
        assert!(profile.0.exists(), "终止失败时 profile 必须保留");
        assert!(!tree.released, "失败时不得释放进程树边界");
    }

    /// 带进程树清理的重复 stop 仍幂等：第二次不得再终止一次树。
    #[tokio::test]
    async fn repeated_stop_with_tree_cleanup_is_idempotent() {
        let profile = TempProfile::new("tree-idem");
        let mut process = FakeProcess::running();
        let mut tree = FakeTree::with_survivors(1);

        let first = shutdown_browser(
            &mut process,
            &mut tree,
            &profile.0,
            Box::pin(async { Ok(json!({})) }),
            TEST_GRACE,
            TEST_GRACE,
            TEST_GRACE,
        ).await.expect("第一次 stop 应成功");
        assert!(first.tree_terminated);
        assert_eq!(tree.terminations, 1);
        assert!(!profile.0.exists());

        let second = shutdown_browser(
            &mut process,
            &mut tree,
            &profile.0,
            Box::pin(async { Ok(json!({})) }),
            TEST_GRACE,
            TEST_GRACE,
            TEST_GRACE,
        ).await.expect("第二次 stop 必须幂等成功");

        assert_eq!(second.exit_path, ExitPath::AlreadyExited);
        assert!(!second.tree_terminated);
        assert_eq!(tree.terminations, 1, "重复 stop 不得重复终止进程树");
        assert!(second.warnings.is_empty());
    }
}
