//! Muse 专用原生辅助 Provider。
//!
//! 该 Provider 不提供模型或账号能力，只向已授权的 Muse WASM Provider
//! 暴露严格受限的本机 Chromium Runtime 操作。

mod chat;
mod media;

use std::collections::HashMap;
use std::path::PathBuf;
use std::process::Stdio;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use agent2api_provider_sdk::{PluginCtx, Provider, ProviderMeta, SendFuture};
use futures::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tokio::process::{Child, Command};
use tokio::sync::Mutex;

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

/// Ask Chromium to close itself before killing the launcher process.
///
/// `Child::kill()` only terminates the browser launcher. Renderer and GPU
/// helpers are separate processes; on Windows they can survive the launcher
/// and keep the temporary profile locked. `Browser.close` is a fixed,
/// allowlisted CDP operation that makes Chromium shut down its whole process
/// tree on both Windows and Ubuntu. The final kill is only a fallback for a
/// browser that no longer answers CDP.
async fn terminate_browser(child: &mut Child, port: u16) {
    if matches!(child.try_wait(), Ok(None)) {
        let _ = tokio::time::timeout(
            Duration::from_secs(5),
            cdp_command(port, "Browser.close", json!({})),
        ).await;
        let _ = tokio::time::timeout(Duration::from_secs(5), child.wait()).await;
    }
    let _ = child.kill().await;
    let _ = child.wait().await;
}

impl BrowserRuntime {
    async fn stop(mut self) {
        terminate_browser(&mut self.child, self.port).await;
        let _ = std::fs::remove_dir_all(&self.profile_dir);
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

async fn runtime_status(browser: &Mutex<Option<BrowserRuntime>>, account_key: &str) -> Value {
    let mut slot = browser.lock().await;
    let Some(runtime) = slot.as_mut() else {
        return json!({"running":false,"context_count":0,"account_context":false,
            "account_proxy_configured":false,"pending_uploads":0,"media_active":false,"video_generation_active":false});
    };
    let running = runtime.is_running().await;
    let context = runtime.contexts.get(account_key);
    json!({
        "running":running,
        "context_count":runtime.contexts.len(),
        "account_context":context.is_some(),
        "account_proxy_configured":context.and_then(|item| item.proxy_server.as_ref()).is_some(),
        "proxy_mode":match context { None => "not_configured", Some(item) if item.proxy_server.is_some() => "proxy", Some(_) => "direct" },
        "pending_uploads":context.map(|item| item.uploads.len()).unwrap_or(0),
        "media_active":context.is_some_and(|item| item.media.is_some() || item.active_video_task.is_some()),
        "video_generation_active":context.is_some_and(|item| item.active_video_task.is_some())
    })
}

fn new_profile_dir() -> Result<PathBuf, String> {
    let stamp = SystemTime::now().duration_since(UNIX_EPOCH)
        .map_err(|_| "系统时钟不可用".to_string())?.as_nanos();
    let path = std::env::temp_dir().join(format!("agent2api-muse-{}-{stamp}", std::process::id()));
    std::fs::create_dir(&path).map_err(|_| "无法创建隔离的 Chromium 临时配置目录".to_string())?;
    Ok(path)
}

async fn start_browser(browser: &Mutex<Option<BrowserRuntime>>) -> Result<Value, String> {
    let mut slot = browser.lock().await;
    if let Some(existing) = slot.as_mut() {
        if existing.is_running().await {
            return Ok(json!({ "running": true, "reused": true }));
        }
    }
    if let Some(stale) = slot.take() { stale.stop().await; }

    let executable = find_chromium().ok_or_else(|| "未在 PATH 中找到 Chromium/Chrome；请先安装浏览器并配置 PATH".to_string())?;
    let profile_dir = new_profile_dir()?;
    let mut child = match Command::new(executable)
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
        .kill_on_drop(true)
        .spawn()
    {
        Ok(child) => child,
        Err(_) => {
            let _ = std::fs::remove_dir_all(&profile_dir);
            return Err("Chromium 启动失败；请检查浏览器安装和运行环境".to_string());
        }
    };

    let active_port = profile_dir.join("DevToolsActivePort");
    let deadline = tokio::time::Instant::now() + STARTUP_TIMEOUT;
    loop {
        if let Ok(contents) = std::fs::read_to_string(&active_port) {
            if let Some(port) = contents.lines().next().and_then(|line| line.parse::<u16>().ok())
                .filter(|port| *port > 0)
            {
                *slot = Some(BrowserRuntime { child, profile_dir, port, contexts: HashMap::new() });
                return Ok(json!({ "running": true, "reused": false }));
            }
        }
        if !matches!(child.try_wait(), Ok(None)) {
            let _ = child.wait().await;
            let _ = std::fs::remove_dir_all(&profile_dir);
            return Err("Chromium 已启动但未能建立 DevTools 端点".to_string());
        }
        if tokio::time::Instant::now() >= deadline {
            let _ = child.kill().await;
            let _ = child.wait().await;
            let _ = std::fs::remove_dir_all(&profile_dir);
            return Err("等待 Chromium 启动超时".to_string());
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
    socket.send(Message::Text(command.to_string().into()))
        .await.map_err(|_| "发送 CDP 命令失败".to_string())?;
    let response = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(message) = socket.next().await {
            if let Message::Text(text) = message.map_err(|_| "读取 CDP 响应失败".to_string())? {
                let value: Value = serde_json::from_str(&text).map_err(|_| "CDP 响应格式无效".to_string())?;
                if value["id"].as_u64() == Some(1) { return Ok(value); }
            }
        }
        Err("CDP 通道提前关闭".to_string())
    }).await.map_err(|_| "等待 CDP 响应超时".to_string())??;
    let _ = socket.close(None).await;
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
    socket.send(Message::Text(json!({"id":1,"method":"Target.attachToTarget",
        "params":{"targetId":target_id,"flatten":true}}).to_string().into()))
        .await.map_err(|_| "附加 Muse 页面失败".to_string())?;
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
    socket.send(Message::Text(json!({"id":2,"sessionId":session_id,"method":method,"params":params})
        .to_string().into())).await.map_err(|_| "发送 Muse 页面命令失败".to_string())?;
    let response = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(message) = socket.next().await {
            if let Message::Text(text) = message.map_err(|_| "读取 CDP 响应失败".to_string())? {
                let value: Value = serde_json::from_str(&text).map_err(|_| "CDP 响应格式无效".to_string())?;
                if value["id"].as_u64() == Some(2) { return Ok(value); }
            }
        }
        Err("CDP 通道提前关闭".to_string())
    }).await.map_err(|_| "等待 Muse 页面响应超时".to_string())??;
    let _ = socket.close(None).await;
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
    socket.send(Message::Text(json!({
        "id":1,"method":"Target.attachToTarget",
        "params":{"targetId":target_id,"flatten":true}
    }).to_string().into())).await.map_err(|_| "附加 Muse 页面失败".to_string())?;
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

    socket.send(Message::Text(json!({"id":2,"sessionId":session_id,"method":"DOM.enable","params":{}})
        .to_string().into())).await.map_err(|_| "启用 Muse DOM 域失败".to_string())?;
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
    socket.send(Message::Text(json!({
        "id":3,"sessionId":session_id,"method":"Runtime.evaluate",
        "params":{"expression":FIND_INPUT,"returnByValue":false}
    }).to_string().into())).await.map_err(|_| "查找 Muse 上传控件失败".to_string())?;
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

    socket.send(Message::Text(json!({
        "id":4,"sessionId":session_id,"method":"DOM.setFileInputFiles",
        "params":{"files":[path.to_string_lossy()],"objectId":object_id}
    }).to_string().into())).await.map_err(|_| "设置 Muse 参考素材失败".to_string())?;
    let set = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(message) = socket.next().await {
            if let Message::Text(text) = message.map_err(|_| "读取 CDP 响应失败".to_string())? {
                let value: Value = serde_json::from_str(&text).map_err(|_| "CDP 响应格式无效".to_string())?;
                if value["id"].as_u64() == Some(4) { return Ok(value); }
            }
        }
        Err("CDP 通道提前关闭".to_string())
    }).await.map_err(|_| "等待文件选择完成超时".to_string())??;
    let _ = socket.close(None).await;
    if !set["error"].is_null() { return Err("Chromium 未能设置 Muse 参考素材文件".to_string()); }
    Ok(())
}

async fn ensure_context(
    browser: &Mutex<Option<BrowserRuntime>>,
    account_key: &str,
    proxy_server: Option<String>,
) -> Result<Value, String> {
    if !valid_account_key(account_key) { return Err("账号标识格式无效".to_string()); }
    let mut slot = browser.lock().await;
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
    let mut slot = browser.lock().await;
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
    let mut slot = browser.lock().await;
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

async fn verify_session(
    browser: &Mutex<Option<BrowserRuntime>>,
    account_key: &str,
) -> Result<Value, String> {
    if !valid_account_key(account_key) { return Err("账号标识格式无效".to_string()); }
    let mut slot = browser.lock().await;
    let runtime = slot.as_mut().ok_or_else(|| "Chromium Runtime 尚未启动".to_string())?;
    if !runtime.is_running().await { return Err("Chromium Runtime 已停止".to_string()); }
    let port = runtime.port;
    let context = runtime.contexts.get_mut(account_key)
        .ok_or_else(|| "请先创建账号 BrowserContext 并注入 Cookie".to_string())?;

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
    cdp_command_for_target(port, &target_id, "Page.enable", json!({})).await?;
    cdp_command_for_target(port, &target_id, "Runtime.enable", json!({})).await?;
    cdp_command_for_target(port, &target_id, "Page.navigate", json!({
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
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let evaluated = match cdp_command_for_target(port, &target_id, "Runtime.evaluate", json!({
            "expression": INSPECT,
            "returnByValue": true,
            "awaitPromise": true
        })).await {
            Ok(value) => value,
            Err(_) if tokio::time::Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(350)).await;
                continue;
            }
            Err(_) => return Ok(json!({
                "status":"indeterminate",
                "authenticated":false,
                "pageReady":false,
                "connecting":false
            })),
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
        tokio::time::sleep(Duration::from_millis(350)).await;
    }
}

async fn dispose_context(browser: &Mutex<Option<BrowserRuntime>>, account_key: &str) -> Result<Value, String> {
    if !valid_account_key(account_key) { return Err("账号标识格式无效".to_string()); }
    let _ = media::clear_uploads(browser, account_key).await;
    let mut slot = browser.lock().await;
    let runtime = slot.as_mut().ok_or_else(|| "Chromium Runtime 尚未启动".to_string())?;
    let Some(context) = runtime.contexts.get(account_key) else { return Ok(json!({"disposed":false})); };
    let id = context.id.clone();
    cdp_command(runtime.port, "Target.disposeBrowserContext", json!({"browserContextId":id})).await?;
    runtime.contexts.remove(account_key);
    Ok(json!({"disposed":true}))
}

async fn stop_browser(browser: &Mutex<Option<BrowserRuntime>>) -> Value {
    let mut slot = browser.lock().await;
    if let Some(runtime) = slot.take() {
        runtime.stop().await;
        json!({ "running": false, "stopped": true })
    } else {
        json!({ "running": false, "stopped": false })
    }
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
                        OP_BROWSER_STOP => Ok(stop_browser(&self.browser).await),
                        _ => Err("无效操作".to_string()),
                    }
                }
                OP_RUNTIME_STATUS => {
                    let fields = payload.as_object().ok_or_else(|| "缺少宿主账号绑定".to_string())?;
                    if fields.len() != 1 { return Err("运行状态检查只接受宿主账号绑定".to_string()); }
                    let key = fields.get("host_account_id").and_then(Value::as_str)
                        .filter(|value| valid_account_key(value))
                        .ok_or_else(|| "宿主账号绑定无效".to_string())?;
                    Ok(runtime_status(&self.browser, key).await)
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
            let _ = stop_browser(&self.browser).await;
            Ok(())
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
                let size = tokio::io::AsyncReadExt::read(&mut socket, &mut bytes).await.unwrap_or(0);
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
}
