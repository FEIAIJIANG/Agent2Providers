//! Safe, account-scoped Muse account management actions.

use agent2api_wasm_sdk::{self as sdk, json, Error, Result, Value};

fn normalized_name(value: &str) -> Result<String> {
    let name = value.trim();
    if name.is_empty()
        || name.chars().count() > 64
        || name.chars().any(char::is_control)
    {
        return Err(Error::http(400, "Muse 账号名称必须为 1–64 个可见字符"));
    }
    Ok(name.to_string())
}

/// Return a sanitized projection only. Never serialize the account secret.
pub fn summary() -> Result<Value> {
    let _lock = sdk::AccountLock::acquire()?;
    let record = sdk::account()?;
    if record["provider"].as_str() != Some("muse") {
        return Err(Error::http(409, "当前账号不是 Muse 账号"));
    }
    let secret = &record["secret"];
    Ok(json!({
        "provider":"muse",
        "enabled":!sdk::account_disabled(&record),
        "account":super::account::view(secret),
        "cookiePresent":secret["cookies"]["hatch_sess"].as_str().is_some_and(|value| !value.is_empty())
    }))
}

/// Rename only the selected Muse account. Secret and public projections are
/// committed together using the host's compare-and-swap account update.
pub fn rename(params: &Value) -> Result<Value> {
    let requested = params["payload"]["name"].as_str()
        .ok_or_else(|| Error::http(400, "缺少新的 Muse 账号名称"))?;
    let name = normalized_name(requested)?;
    let _lock = sdk::AccountLock::acquire()?;
    let record = sdk::account()?;
    if record["provider"].as_str() != Some("muse") || sdk::account_disabled(&record) {
        return Err(Error::http(409, "Muse 账号已停用或归属发生变化"));
    }
    let before = record["secret"].clone();
    if before["name"].as_str() == Some(name.as_str()) {
        return Ok(json!({"updated":false,"name":name}));
    }
    let mut next = before.clone();
    next["name"] = json!(name);
    let saved = sdk::host("account.update", json!({
        "expect":before,
        "secret":next.clone(),
        "public":super::account::view(&next)
    }))?;
    if saved["updated"] != true {
        return Err(Error::http(409, "Muse 账号在重命名期间发生变化；未覆盖并发更新"));
    }
    Ok(json!({"updated":true,"name":name}))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn account_name_is_trimmed_and_bounded() {
        assert_eq!(normalized_name("  My Muse  ").ok().as_deref(), Some("My Muse"));
        assert!(normalized_name("").is_err());
        assert!(normalized_name(&"x".repeat(65)).is_err());
        assert!(normalized_name("Muse\\nAccount").is_err());
    }
}
