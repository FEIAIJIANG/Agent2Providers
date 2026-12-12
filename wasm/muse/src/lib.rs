//! Muse2API WASM provider bootstrap.
//!
//! Account import and an explicit, read-only Chromium runtime diagnostic are enabled.
//! Chat, images and videos stay disabled until isolated BrowserContexts and the
//! authenticated Muse workflow are implemented and verified.

#![deny(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod account;

use agent2api_wasm_sdk::{self as sdk, json, Error, Result, Value};

sdk::export_provider!(handle);

fn metadata() -> Value {
    json!({
        "id": "muse",
        "label": "Muse2API",
        "order": 100,
        "capabilities": {
            "chat": false,
            "stateful": false,
            "refresh": false,
            "model_refresh": false,
            "usage": false,
            "checkin": false,
            "claims": false,
            "web_login": false,
            "sse_model_rewrite": false,
            "sse_strip_newline_chunks": false,
            "anonymous_default_session": false,
            "system_proxy_when_unset": false,
            "refresh_uses_account": true,
            "supports_default_model": false,
            "env_credentials": false
        },
        "login_methods": [{
            "kind": "token",
            "label": "Muse Cookie",
            "placeholder": "粘贴 Muse Cookie（需包含 hatch_sess）",
            "extra_fields": []
        }],
        "account_features": {
            "usage": false,
            "identifier": ["uid"],
            "expiry": []
        },
        "default_models": []
    })
}

fn handle(method: &str, params: Value) -> Result<Value> {
    match method {
        "init" => Ok(json!([metadata()])),
        "ping" => Ok(json!(true)),
        "provider.info" => Ok(metadata()),
        "account.normalize" => account::normalize(&params),
        "account.view" => Ok(account::view(&params["secret"])),
        "admin.action" => {
            let operation = match params["action"].as_str() {
                Some("runtime.check") => "runtime.check",
                Some("browser.start") => "browser.start",
                Some("browser.stop") => "browser.stop",
                _ => return Err(Error::unsupported()),
            };
            if params["payload"].is_null() || params["payload"] == json!({}) {
                sdk::native_call("muse.browser.v1", operation, json!({}))
            } else {
                Err(Error::new("该 Muse Runtime 操作不接受参数"))
            }
        },
        "images.capabilities" => Ok(json!({
            "generation": false,
            "editing": false,
            "reason": "Muse Chromium/CDP runtime 尚未接入"
        })),
        _ => Err(Error::unsupported()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn capabilities_remain_disabled_until_runtime_is_verified() {
        let meta = metadata();
        assert_eq!(meta["capabilities"]["chat"], false);
        assert_eq!(meta["capabilities"]["stateful"], false);
    }

    #[test]
    fn account_public_view_never_exposes_cookie_values() {
        let secret = json!({
            "name": "Muse test",
            "cookies": {"hatch_sess": "never-expose-this"},
            "cookies_exp": {},
            "session_status": "imported_unverified"
        });
        let public = account::view(&secret);
        assert!(!public.to_string().contains("never-expose-this"));
        assert_eq!(public["cookieCount"], 1);
    }
}
