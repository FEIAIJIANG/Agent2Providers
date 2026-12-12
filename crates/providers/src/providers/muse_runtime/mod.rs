//! Muse 专用原生辅助 Provider。
//!
//! 该 Provider 不提供模型或账号能力，只向已授权的 Muse WASM Provider
//! 暴露严格受限的本机 Runtime 探测操作。

use std::path::PathBuf;

use agent2api_provider_protocol as proto;
use agent2api_provider_sdk::{PluginCtx, Provider, ProviderMeta, SendFuture};
use serde_json::{json, Value};

pub const ID: &str = "muse-runtime";
pub const HELPER_ID: &str = "muse.browser.v1";
const CALLER_ID: &str = "muse";
const OP_RUNTIME_CHECK: &str = "runtime.check";

pub struct MuseRuntimeProvider;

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
        "launch_supported": false,
    })
}

impl Provider for MuseRuntimeProvider {
    fn meta(&self) -> ProviderMeta {
        ProviderMeta::new(ID, "Muse Runtime（内部辅助程序）")
    }

    fn native_helpers(&self) -> Vec<Value> {
        vec![json!({
            "id": HELPER_ID,
            "operations": [OP_RUNTIME_CHECK],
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
            if operation != OP_RUNTIME_CHECK {
                return Err(format!("不支持的 Muse Runtime 操作：{operation}"));
            }
            if !payload.is_object() || payload.as_object().is_some_and(|fields| !fields.is_empty()) {
                return Err("runtime.check 不接受参数".to_string());
            }
            Ok(runtime_report())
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
    fn helper_advertises_only_runtime_check() {
        let helpers = MuseRuntimeProvider.native_helpers();
        assert_eq!(helpers.len(), 1);
        assert_eq!(helpers[0]["id"], HELPER_ID);
        assert_eq!(helpers[0]["operations"], json!([OP_RUNTIME_CHECK]));
    }
}
