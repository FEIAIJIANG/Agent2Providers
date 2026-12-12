//! Muse 专用原生辅助 Provider。
//!
//! 该 Provider 不提供模型或账号能力，只向已授权的 Muse WASM Provider
//! 暴露严格受限的本机 Chromium Runtime 操作。

use std::path::PathBuf;
use std::process::Stdio;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use agent2api_provider_protocol as proto;
use agent2api_provider_sdk::{PluginCtx, Provider, ProviderMeta, SendFuture};
use serde_json::{json, Value};
use tokio::process::{Child, Command};
use tokio::sync::Mutex;

pub const ID: &str = "muse-runtime";
pub const HELPER_ID: &str = "muse.browser.v1";
const CALLER_ID: &str = "muse";
const OP_RUNTIME_CHECK: &str = "runtime.check";
const OP_BROWSER_START: &str = "browser.start";
const OP_BROWSER_STOP: &str = "browser.stop";
const STARTUP_TIMEOUT: Duration = Duration::from_secs(12);

#[derive(Default)]
pub struct MuseRuntimeProvider {
    browser: Mutex<Option<BrowserRuntime>>,
}

struct BrowserRuntime {
    child: Child,
    profile_dir: PathBuf,
    port: u16,
}

impl BrowserRuntime {
    async fn stop(mut self) {
        let _ = self.child.kill().await;
        let _ = self.child.wait().await;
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
        &["chromium", "chromium-browser", "google-chrome", "google-chrome-stable", "chrome"]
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
    for directory in paths {
        for name in names {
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
        "discovery": if executable.is_some() { "PATH" } else { "not_found" },
        "platform": std::env::consts::OS,
        "architecture": std::env::consts::ARCH,
        "launch_supported": executable.is_some(),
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
            return Ok(json!({ "running": true, "port": existing.port, "reused": true }));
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
                *slot = Some(BrowserRuntime { child, profile_dir, port });
                return Ok(json!({ "running": true, "port": port, "reused": false }));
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
            "operations": [OP_RUNTIME_CHECK, OP_BROWSER_START, OP_BROWSER_STOP],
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
            if !payload.is_object() || payload.as_object().is_some_and(|fields| !fields.is_empty()) {
                return Err("该 Muse Runtime 操作不接受参数".to_string());
            }
            match operation {
                OP_RUNTIME_CHECK => Ok(runtime_report()),
                OP_BROWSER_START => start_browser(&self.browser).await,
                OP_BROWSER_STOP => Ok(stop_browser(&self.browser).await),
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
    fn helper_advertises_only_allowlisted_runtime_operations() {
        let helpers = MuseRuntimeProvider::default().native_helpers();
        assert_eq!(helpers.len(), 1);
        assert_eq!(helpers[0]["id"], HELPER_ID);
        assert_eq!(helpers[0]["operations"], json!([OP_RUNTIME_CHECK, OP_BROWSER_START, OP_BROWSER_STOP]));
    }
}
