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

fn refresh_session(params: &Value) -> Result<Value> {
    let account_key = params["payload"]["account_key"].as_str()
        .filter(|value| !value.is_empty())
        .ok_or_else(|| Error::new("缺少当前 Muse 账号标识"))?;
    let _lock = sdk::AccountLock::acquire()?;
    let record = sdk::account()?;
    if record["provider"].as_str() != Some("muse") || sdk::account_disabled(&record) {
        return Err(Error::http(409, "Muse 账号已停用或归属发生变化"));
    }
    let before = record["secret"].clone();
    let original_cookies = before["cookies"].as_object()
        .ok_or_else(|| Error::http(400, "Muse 账号缺少 Cookie 数据"))?;
    if original_cookies.get("hatch_sess").and_then(Value::as_str).is_none_or(str::is_empty) {
        return Err(Error::http(400, "Muse 账号缺少 hatch_sess"));
    }
    let original_expiry = before["cookies_exp"].as_object().cloned().unwrap_or_default();

    let check = sdk::native_call("muse.browser.v1", "runtime.check", json!({}))?;
    if check["available"] != true {
        return Err(Error::http(503, "未找到可用的 Chromium/Chrome Runtime"));
    }
    sdk::native_call("muse.browser.v1", "browser.start", json!({}))?;
    sdk::native_call("muse.browser.v1", "context.ensure", json!({"account_key":account_key}))?;
    sdk::native_call("muse.browser.v1", "context.set_cookies", json!({
        "account_key":account_key,
        "cookies":original_cookies,
        "cookies_exp":original_expiry
    }))?;
    let verified = sdk::native_call("muse.browser.v1", "session.verify", json!({"account_key":account_key}))?;
    match verified["status"].as_str() {
        Some("authenticated") => {}
        Some("logged_out") => return Err(Error::http(401, "Muse Cookie 已失效，请重新登录后导入")),
        _ => return Err(Error::http(503, "Muse 登录状态暂时无法确认；未修改账号 Cookie")),
    }
    let rotated = sdk::native_call("muse.browser.v1", "context.get_cookies", json!({"account_key":account_key}))?;
    let next_cookies = rotated["cookies"].as_object()
        .ok_or_else(|| Error::http(502, "Muse Runtime 未返回有效 Cookie"))?;
    if next_cookies.get("hatch_sess").and_then(Value::as_str).is_none_or(str::is_empty) {
        return Err(Error::http(502, "Muse 会话轮换未返回有效 hatch_sess；旧 Cookie 保持不变"));
    }
    if next_cookies.len() > 128 || rotated.to_string().len() > 96 * 1024 {
        return Err(Error::http(502, "Muse 轮换后的 Cookie 超出安全上限"));
    }
    let mut next = before.clone();
    next["cookies"] = json!(next_cookies);
    next["cookies_exp"] = rotated.get("expires").cloned().unwrap_or_else(|| json!({}));
    next["session_status"] = json!("verified");
    if next == before {
        return Ok(json!({"status":"authenticated","updated":false,"cookieCount":next_cookies.len()}));
    }
    let public = account::view(&next);
    let saved = sdk::host("account.update", json!({
        "expect":before,
        "secret":next,
        "public":public
    }))?;
    if saved["updated"] != true {
        return Err(Error::http(409, "Muse 账号在 Cookie 更新期间发生变化；未覆盖其他操作"));
    }
    Ok(json!({"status":"authenticated","updated":true,"cookieCount":next_cookies.len()}))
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
                Some("context.ensure") => "context.ensure",
                Some("context.dispose") => "context.dispose",
                Some("context.set_cookies") => "context.set_cookies",
                Some("session.verify") => "session.verify",
                Some("context.get_cookies") => "context.get_cookies",
                _ => return Err(Error::unsupported()),
            };
            let payload = if operation == "context.ensure" || operation == "context.dispose" || operation == "session.verify" || operation == "context.get_cookies" {
                let key = params["payload"]["account_key"].as_str()
                    .ok_or_else(|| Error::new("缺少账号标识参数"))?;
                json!({"account_key":key})
            } else if operation == "context.set_cookies" {
                let account_key = params["payload"]["account_key"].as_str()
                    .ok_or_else(|| Error::new("缺少账号标识参数"))?;
                let cookies = params["payload"]["cookies"].as_object()
                    .ok_or_else(|| Error::new("缺少 Muse Cookie 对象"))?;
                let expires = params["payload"]["cookies_exp"].as_object()
                    .cloned().unwrap_or_default();
                json!({ "account_key": account_key, "cookies": cookies, "expires": expires })
            } else if params["payload"].is_null() || params["payload"] == json!({}) {
                json!({})
            } else {
                return Err(Error::new("该 Muse Runtime 操作不接受参数"));
            };
            sdk::native_call("muse.browser.v1", operation, payload)
        },
        "images.capabilities" => Ok(json!({
            "generation": false,
            "editing": false,
            "reason": "Muse 页面会话验证已接入；聊天与图片生成仍在开发"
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
