//! Muse2API WASM provider bootstrap.
//!
//! Only account import is enabled in this milestone. Chat, images and videos
//! stay disabled until the host-owned Chromium/CDP runtime is implemented and
//! verified. Never turn a cookie import into an implicit live-session claim.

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
