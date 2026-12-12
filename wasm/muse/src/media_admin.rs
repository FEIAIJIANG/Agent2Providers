//! Bounded, account-scoped image activity history for Muse management.

use agent2api_wasm_sdk::{self as sdk, json, Error, Result, Value};

const HISTORY_FIELD: &str = "media_history";
const MAX_HISTORY: usize = 50;
const MAX_PREVIEW_CHARS: usize = 240;

/// Keep only a short prompt preview and safe media metadata in the encrypted
/// account secret. Image bytes are stored by the host's persistent, account-scoped media store.
fn append_record(
    history: &mut Vec<Value>,
    now: i64,
    prompt: &str,
    operation: &str,
    mime: &str,
    size: u64,
    asset_id: &str,
) {
    let preview: String = prompt.chars().take(MAX_PREVIEW_CHARS).collect();
    let id = format!("image-{now}-{}", history.len());
    history.push(json!({
        "id":id,
        "created_at":now,
        "operation":operation,
        "status":"completed",
        "prompt_preview":preview,
        "mime":mime,
        "size_bytes":size,
        "asset_id":asset_id
    }));
    if history.len() > MAX_HISTORY {
        let excess = history.len() - MAX_HISTORY;
        history.drain(0..excess);
    }
}

pub fn record(prompt: &str, operation: &str, mime: &str, size: u64, asset_id: &str) -> bool {
    if !matches!(operation, "generation" | "editing")
        || !matches!(mime, "image/png" | "image/jpeg" | "image/webp")
        || size == 0
        || size > 32 * 1024 * 1024
        || asset_id.is_empty()
        || asset_id.len() > 128
    {
        return false;
    }
    let Ok(record) = sdk::account() else { return false; };
    if record["provider"].as_str() != Some("muse") || sdk::account_disabled(&record) {
        return false;
    }
    let before = record["secret"].clone();
    let mut history: Vec<Value> = before[HISTORY_FIELD].as_array()
        .map(|items| items.iter().rev().take(MAX_HISTORY).cloned().collect())
        .unwrap_or_default();
    history.reverse();
    append_record(&mut history, sdk::now(), prompt, operation, mime, size, asset_id);
    let mut next = before.clone();
    next[HISTORY_FIELD] = json!(history);
    sdk::host("account.update", json!({
        "expect":before,
        "secret":next.clone(),
        "public":super::account::view(&next)
    })).is_ok_and(|saved| saved["updated"] == true)
}

/// Return newest-first metadata only; never expose cookies or media bytes.
pub fn list() -> Result<Value> {
    let entries = {
        let _lock = sdk::AccountLock::acquire()?;
        let record = sdk::account()?;
        if record["provider"].as_str() != Some("muse") {
            return Err(Error::http(409, "当前账号不是 Muse 账号"));
        }
        record["secret"][HISTORY_FIELD].as_array()
            .map(|items| items.iter().rev().take(MAX_HISTORY).cloned().collect::<Vec<_>>())
            .unwrap_or_default()
    };
    // The host returns only sealed assets owned by the currently selected account.
    let assets = sdk::native_call("agent2api.media-assets.v1", "media.asset.list", json!({"limit":MAX_HISTORY}))?;
    let asset_count = assets.as_array().map_or(0, Vec::len);
    Ok(json!({
        "count":entries.len(),
        "limit":MAX_HISTORY,
        "items":entries,
        "asset_count":asset_count,
        "assets":assets
    }))
}

/// Delete persistent media bytes for the active account and prune only the
/// corresponding history entries. The host bounds each call to 1,000 assets.
pub fn clear_assets() -> Result<Value> {
    let _lock = sdk::AccountLock::acquire()?;
    let record = sdk::account()?;
    if record["provider"].as_str() != Some("muse") {
        return Err(Error::http(409, "当前账号不是 Muse 账号"));
    }
    let result = sdk::native_call(
        "agent2api.media-assets.v1",
        "media.asset.clear_all",
        json!({}),
    )?;
    let deleted_ids: std::collections::HashSet<String> = result["deleted_ids"].as_array()
        .into_iter().flatten()
        .filter_map(Value::as_str)
        .map(str::to_string)
        .collect();

    let mut history_entries_removed = 0usize;
    if !deleted_ids.is_empty() {
        // Retry the account CAS against a fresh secret so a concurrent metadata
        // update cannot leave history pointing at files that were just deleted.
        let mut saved = false;
        for attempt in 0..3 {
            let current = sdk::account()?;
            if current["provider"].as_str() != Some("muse") {
                return Err(Error::http(409, "当前账号已切换；媒体文件已删除，请重新检查历史"));
            }
            let before = current["secret"].clone();
            let mut next = before.clone();
            let history = before[HISTORY_FIELD].as_array().cloned().unwrap_or_default();
            let kept = history.iter().filter(|entry| {
                entry["asset_id"].as_str().is_none_or(|id| !deleted_ids.contains(id))
            }).cloned().collect::<Vec<_>>();
            let removed = history.len().saturating_sub(kept.len());
            if removed == 0 {
                saved = true;
                break;
            }
            next[HISTORY_FIELD] = json!(kept);
            let response = sdk::host("account.update", json!({
                "expect":before,
                "secret":next.clone(),
                "public":super::account::view(&next)
            }))?;
            if response["updated"] == true {
                history_entries_removed = removed;
                saved = true;
                break;
            }
            if attempt == 2 {
                return Err(Error::http(409, "媒体文件已删除，但历史索引发生并发变化；请重新检查历史"));
            }
        }
        if !saved {
            return Err(Error::http(409, "媒体文件已删除，但历史索引未能同步"));
        }
    }
    Ok(json!({
        "deleted":result["deleted"],
        "truncated":result["truncated"],
        "history_entries_removed":history_entries_removed
    }))
}

/// Clear only the activity index. It does not delete host API response resources.
pub fn clear() -> Result<Value> {
    let _lock = sdk::AccountLock::acquire()?;
    let record = sdk::account()?;
    if record["provider"].as_str() != Some("muse") {
        return Err(Error::http(409, "当前账号不是 Muse 账号"));
    }
    let before = record["secret"].clone();
    let count = before[HISTORY_FIELD].as_array().map_or(0, Vec::len);
    if count == 0 {
        return Ok(json!({"cleared":false,"count":0}));
    }
    let mut next = before.clone();
    if let Some(object) = next.as_object_mut() {
        object.remove(HISTORY_FIELD);
    }
    let saved = sdk::host("account.update", json!({
        "expect":before,
        "secret":next.clone(),
        "public":super::account::view(&next)
    }))?;
    if saved["updated"] != true {
        return Err(Error::http(409, "Muse 账号在清理历史期间发生变化；未覆盖并发更新"));
    }
    Ok(json!({"cleared":true,"count":count}))
}

pub fn summary() -> Result<Value> {
    let result = list()?;
    let latest = result["items"].as_array().and_then(|items| items.first()).cloned();
    Ok(json!({
        "count":result["count"],
        "limit":MAX_HISTORY,
        "latest":latest,
        "asset_count":result["asset_count"]
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn history_is_bounded_and_keeps_only_safe_metadata() {
        let mut history = Vec::new();
        for index in 0..55 {
            append_record(&mut history, index, &format!("prompt {index}"), "generation", "image/png", 1024, "asset-test");
        }
        assert_eq!(history.len(), MAX_HISTORY);
        assert_eq!(history[0]["created_at"], 5);
        assert_eq!(history[49]["created_at"], 54);
        assert_eq!(history[0]["status"], "completed");
        assert_eq!(history[0]["mime"], "image/png");
        assert!(history[0].get("cookies").is_none());
        assert!(history[0].get("resource").is_none());
        assert_eq!(history[0]["asset_id"], "asset-test");
    }

    #[test]
    fn history_prompt_preview_is_bounded_by_characters() {
        let mut history = Vec::new();
        append_record(&mut history, 1, &"界".repeat(500), "editing", "image/webp", 4096, "asset-test");
        assert_eq!(history[0]["prompt_preview"].as_str().map(|value| value.chars().count()), Some(MAX_PREVIEW_CHARS));
    }
}
