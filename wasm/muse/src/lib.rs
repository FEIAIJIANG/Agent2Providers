//! Muse2API WASM provider bootstrap.
//!
//! Account import, explicit session refresh, and browser-backed image generation with host-persisted media assets are implemented.
//! Real Muse account acceptance is still pending. Chat and video remain disabled.

#![deny(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod account;
mod account_admin;
mod chat;
mod media_admin;
mod tasks;
mod video;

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
            "refresh": true,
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
        "default_models": [{
            "id": "muse-image",
            "name": "Muse Image",
            "kind": "image",
            "output_modalities": ["image"],
            "supports_image_generation": true,
            "supports_image_editing": true
        }, {
            "id": "muse-video",
            "name": "Muse Video",
            "kind": "video",
            "output_modalities": ["video"],
            "supports_video_generation": true
            // Deliberately no supports_video_task_submission or
            // supports_video_task_polling: Muse uses its account-scoped
            // browser worker and does not expose a durable upstream job ID.
        }]
    })
}

fn merge_rotated_cookies(before: &Value, rotated: &Value) -> Result<Value> {
    let cookies = rotated["cookies"].as_object()
        .ok_or_else(|| Error::http(502, "Muse Runtime 未返回有效 Cookie"))?;
    if cookies.len() > 128 {
        return Err(Error::http(502, "Muse 轮换后的 Cookie 数量超出安全上限"));
    }
    let mut total = 0usize;
    for (name, value) in cookies {
        let value = value.as_str().ok_or_else(|| Error::http(502, "Muse 返回了无效 Cookie 值"))?;
        if name.is_empty() || name.len() > 256 || value.len() > 16 * 1024
            || !name.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
            || value.bytes().any(|byte| byte.is_ascii_control() || byte == b';') {
            return Err(Error::http(502, "Muse 返回的 Cookie 不符合安全限制"));
        }
        total = total.saturating_add(name.len()).saturating_add(value.len());
    }
    if total > 64 * 1024 {
        return Err(Error::http(502, "Muse 轮换后的 Cookie 总长度超出安全上限"));
    }
    if cookies.get("hatch_sess").and_then(Value::as_str).is_none_or(str::is_empty) {
        return Err(Error::http(502, "Muse 会话未返回有效 hatch_sess；旧 Cookie 保持不变"));
    }
    let expires = rotated.get("expires").and_then(Value::as_object)
        .filter(|items| items.len() <= 128)
        .cloned().unwrap_or_default();
    if expires.values().any(|value| value.as_i64().is_none_or(|expiry| expiry <= 0)) {
        return Err(Error::http(502, "Muse 返回了无效 Cookie 过期时间"));
    }
    let mut next = before.clone();
    next["cookies"] = json!(cookies);
    next["cookies_exp"] = json!(expires);
    next["session_status"] = json!("verified");
    Ok(next)
}

fn refresh_session(params: &Value) -> Result<Value> {
    // The native host replaces this placeholder with the trusted account ID
    // from the active provider context before dispatching muse.browser.v1.
    let account_key = params["payload"]["account_key"].as_str()
        .filter(|value| !value.is_empty())
        .unwrap_or("host-bound-account");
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
        "expires":original_expiry
    }))?;
    let verified = sdk::native_call("muse.browser.v1", "session.verify", json!({"account_key":account_key}))?;
    match verified["status"].as_str() {
        Some("authenticated") => {}
        Some("logged_out") => return Err(Error::http(401, "Muse Cookie 已失效，请重新登录后导入")),
        _ => return Err(Error::http(503, "Muse 登录状态暂时无法确认；未修改账号 Cookie")),
    }
    let rotated = sdk::native_call("muse.browser.v1", "context.get_cookies", json!({"account_key":account_key}))?;
    if rotated.to_string().len() > 96 * 1024 {
        return Err(Error::http(502, "Muse 轮换后的 Cookie 响应超出安全上限"));
    }
    let next = merge_rotated_cookies(&before, &rotated)?;
    let cookie_count = next["cookies"].as_object()
        .ok_or_else(|| Error::http(502, "Muse Runtime 未返回有效 Cookie"))?.len();
    if next == before {
        return Ok(json!({"status":"authenticated","updated":false,"cookieCount":cookie_count}));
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
    Ok(json!({"status":"authenticated","updated":true,"cookieCount":cookie_count}))
}


/// Read-only Muse session verification for account management. It deliberately
/// does not fetch or rotate cookies; it only records the observed session state
/// with a compare-and-swap update so a concurrent credential import wins.
fn check_runtime(params: &Value) -> Result<Value> {
    let account_key = params["payload"]["account_key"].as_str()
        .filter(|value| !value.is_empty())
        .unwrap_or("host-bound-account");
    let runtime = sdk::native_call("muse.browser.v1", "runtime.check", json!({}))?;
    let status = sdk::native_call("muse.browser.v1", "runtime.status", json!({"account_key":account_key}))?;
    let available = runtime["available"] == true;
    let running = status["running"] == true;
    Ok(json!({
        "available":available,
        "running":running,
        "contextCount":status["context_count"].as_u64().unwrap_or(0),
        "accountContext":status["account_context"] == true,
        "accountProxyConfigured":status["account_proxy_configured"] == true,
        "proxyMode":status["proxy_mode"].as_str().unwrap_or("not_configured"),
        "pendingUploads":status["pending_uploads"].as_u64().unwrap_or(0),
        "mediaActive":status["media_active"] == true,
        "platform":runtime["platform"],
        "architecture":runtime["architecture"],
        "status":if !available {"runtime_missing"} else if !running {"browser_stopped"} else {"ready"}
    }))
}

fn check_session(params: &Value) -> Result<Value> {
    let account_key = params["payload"]["account_key"].as_str()
        .filter(|value| !value.is_empty())
        .unwrap_or("host-bound-account");
    let _lock = sdk::AccountLock::acquire()?;
    let record = sdk::account()?;
    if record["provider"].as_str() != Some("muse") || sdk::account_disabled(&record) {
        return Err(Error::http(409, "Muse 账号已停用或归属发生变化"));
    }
    let before = record["secret"].clone();
    let cookies = before["cookies"].as_object()
        .ok_or_else(|| Error::http(400, "Muse 账号缺少 Cookie 数据"))?;
    if cookies.get("hatch_sess").and_then(Value::as_str).is_none_or(str::is_empty) {
        return Err(Error::http(400, "Muse 账号缺少 hatch_sess"));
    }
    let expires = before["cookies_exp"].as_object().cloned().unwrap_or_default();

    let runtime = sdk::native_call("muse.browser.v1", "runtime.check", json!({}))?;
    if runtime["available"] != true {
        return Err(Error::http(503, "未找到可用的 Chromium/Chrome Runtime"));
    }
    sdk::native_call("muse.browser.v1", "browser.start", json!({}))?;
    sdk::native_call("muse.browser.v1", "context.ensure", json!({"account_key":account_key}))?;
    sdk::native_call("muse.browser.v1", "context.set_cookies", json!({
        "account_key":account_key,"cookies":cookies,"expires":expires
    }))?;
    let verified = sdk::native_call("muse.browser.v1", "session.verify", json!({"account_key":account_key}))?;
    let status = match verified["status"].as_str() {
        Some("authenticated") => "verified",
        Some("logged_out") => "logged_out",
        _ => "indeterminate",
    };
    let cookie_count = cookies.len();
    let mut next = before.clone();
    next["session_status"] = json!(status);
    let updated = next != before;
    if updated {
        let saved = sdk::host("account.update", json!({
            "expect":before.clone(),
            "secret":next.clone(),
            "public":account::view(&next)
        }))?;
        if saved["updated"] != true {
            return Err(Error::http(409, "Muse 账号在状态检查期间发生变化；未覆盖其他操作"));
        }
    }
    Ok(json!({
        "status":status,
        "cookieCount":cookie_count,
        "runtime":"available",
        "updated":updated
    }))
}

fn materialize_image_resource(account_key: &str, media: &Value) -> Result<Value> {
    use base64::Engine as _;

    let media_id = media["media_id"].as_str()
        .filter(|value| !value.is_empty() && value.len() <= 128)
        .ok_or_else(|| Error::http(502, "Muse 图片句柄无效"))?;
    let mime = media["mime"].as_str()
        .filter(|value| matches!(*value, "image/png" | "image/jpeg" | "image/webp"))
        .ok_or_else(|| Error::http(502, "Muse 图片格式不受支持"))?;
    let total = media["size"].as_u64()
        .filter(|value| *value > 0 && *value <= 32 * 1024 * 1024)
        .ok_or_else(|| Error::http(502, "Muse 图片大小无效"))?;
    let chunk_size = media["chunk_bytes"].as_u64()
        .filter(|value| (1..=48 * 1024).contains(value))
        .ok_or_else(|| Error::http(502, "Muse 图片分块配置无效"))?;

    // The host creates the durable task/resource identity and binds it to the
    // active account. The browser helper never receives a host filesystem path.
    let stored = match sdk::native_call("agent2api.media-assets.v1", "media.asset.begin", json!({
        "kind":"image",
        "mime":mime
    })) {
        Ok(value) => value,
        Err(error) => {
            let _ = sdk::native_call("muse.browser.v1", "media.clear", json!({
                "account_key":account_key,"media_id":media_id
            }));
            return Err(error);
        }
    };
    let asset_id = stored["resource_id"].as_str()
        .filter(|value| !value.is_empty() && value.len() <= 128)
        .ok_or_else(|| Error::http(502, "宿主未返回有效的持久化媒体 ID"))?
        .to_string();
    if stored["offset"].as_u64() != Some(0) || stored["mime"].as_str() != Some(mime) {
        let _ = sdk::native_call("agent2api.media-assets.v1", "media.asset.delete", json!({"resource_id":asset_id}));
        return Err(Error::http(502, "宿主持久化媒体资源初始化校验失败"));
    }
    let cleanup_asset = || {
        let _ = sdk::native_call("agent2api.media-assets.v1", "media.asset.delete", json!({"resource_id":asset_id}));
    };
    let resource = match sdk::images::Resource::create(mime) {
        Ok(resource) => resource,
        Err(error) => {
            cleanup_asset();
            let _ = sdk::native_call("muse.browser.v1", "media.clear", json!({
                "account_key":account_key,"media_id":media_id
            }));
            return Err(error);
        }
    };
    let mut offset = 0_u64;
    while offset < total {
        let length = chunk_size.min(total - offset);
        let chunk = match sdk::native_call("muse.browser.v1", "media.read_chunk", json!({
            "account_key":account_key,
            "media_id":media_id,
            "offset":offset,
            "length":length
        })) {
            Ok(value) => value,
            Err(error) => {
                let _ = resource.remove();
                cleanup_asset();
                let _ = sdk::native_call("muse.browser.v1", "media.clear", json!({
                    "account_key":account_key,"media_id":media_id
                }));
                return Err(error);
            }
        };
        let decoded = match chunk["data"].as_str()
            .ok_or_else(|| Error::http(502, "Muse 图片分块缺少数据"))
            .and_then(|encoded| base64::engine::general_purpose::STANDARD.decode(encoded)
                .map_err(|_| Error::http(502, "Muse 图片分块编码无效"))) {
            Ok(bytes) => bytes,
            Err(error) => {
                let _ = resource.remove();
                cleanup_asset();
                let _ = sdk::native_call("muse.browser.v1", "media.clear", json!({
                    "account_key":account_key,"media_id":media_id
                }));
                return Err(error);
            }
        };
        let next = offset.saturating_add(decoded.len() as u64);
        if decoded.is_empty()
            || decoded.len() as u64 > length
            || chunk["media_id"].as_str() != Some(media_id)
            || chunk["mime"].as_str() != Some(mime)
            || chunk["offset"].as_u64() != Some(offset)
            || chunk["next_offset"].as_u64() != Some(next)
            || chunk["length"].as_u64() != Some(decoded.len() as u64)
            || chunk["total_size"].as_u64() != Some(total)
            || chunk["done"] != (next == total)
        {
            let _ = resource.remove();
            cleanup_asset();
            let _ = sdk::native_call("muse.browser.v1", "media.clear", json!({
                "account_key":account_key,"media_id":media_id
            }));
            return Err(Error::http(502, "Muse 图片分块顺序或长度校验失败"));
        }
        if let Err(error) = resource.append(&decoded) {
            let _ = resource.remove();
            cleanup_asset();
            let _ = sdk::native_call("muse.browser.v1", "media.clear", json!({
                "account_key":account_key,"media_id":media_id
            }));
            return Err(error);
        }
        let encoded = base64::engine::general_purpose::STANDARD.encode(&decoded);
        let persisted = match sdk::native_call("agent2api.media-assets.v1", "media.asset.append", json!({
            "resource_id":asset_id,
            "offset":offset,
            "data":encoded
        })) {
            Ok(value) => value,
            Err(error) => {
                let _ = resource.remove();
                cleanup_asset();
                let _ = sdk::native_call("muse.browser.v1", "media.clear", json!({
                    "account_key":account_key,"media_id":media_id
                }));
                return Err(error);
            }
        };
        if persisted["next_offset"].as_u64() != Some(next) {
            let _ = resource.remove();
            cleanup_asset();
            let _ = sdk::native_call("muse.browser.v1", "media.clear", json!({
                "account_key":account_key,"media_id":media_id
            }));
            return Err(Error::http(502, "宿主持久化媒体分块偏移不一致"));
        }
        offset = next;
    }
    if let Err(error) = sdk::native_call("muse.browser.v1", "media.clear", json!({
        "account_key":account_key,"media_id":media_id
    })) {
        let _ = resource.remove();
        cleanup_asset();
        return Err(error);
    }
    if let Err(error) = resource.seal() {
        let _ = resource.remove();
        cleanup_asset();
        return Err(error);
    }
    let sealed = match sdk::native_call("agent2api.media-assets.v1", "media.asset.seal", json!({
        "resource_id":asset_id
    })) {
        Ok(value) => value,
        Err(error) => {
            let _ = resource.remove();
            cleanup_asset();
            return Err(error);
        }
    };
    if sealed["resource_id"].as_str() != Some(asset_id.as_str())
        || sealed["state"].as_str() != Some("sealed")
        || sealed["byte_length"].as_u64() != Some(total)
    {
        let _ = resource.remove();
        cleanup_asset();
        return Err(Error::http(502, "宿主持久化媒体封存结果校验失败"));
    }
    Ok(json!({
        "resource":resource.id,
        "asset_id":asset_id,
        "sha256":sealed["sha256"]
    }))
}

fn upload_reference_images(account_key: &str, references: &[Value]) -> Result<()> {
    use base64::Engine as _;
    let clear = || sdk::native_call("muse.browser.v1", "media.clear_uploads", json!({"account_key":account_key}));
    clear()?;
    if references.is_empty() { return Ok(()); }
    if references.len() > 16 {
        return Err(Error::http(400, "Muse 图片编辑最多支持 16 张参考图"));
    }
    let result = (|| -> Result<()> {
        let mut total = 0_usize;
        for (index, reference) in references.iter().enumerate() {
            let url = reference["image_url"].as_str()
                .ok_or_else(|| Error::http(400, "参考图缺少 image_url"))?;
            let data_url = url.strip_prefix("data:")
                .ok_or_else(|| Error::http(400, "Muse 图片编辑只接受宿主校验后的 data URL"))?;
            let (metadata, encoded) = data_url.split_once(',')
                .ok_or_else(|| Error::http(400, "参考图 data URL 格式无效"))?;
            let mime = metadata.strip_suffix(";base64")
                .filter(|mime| matches!(*mime, "image/png" | "image/jpeg" | "image/webp"))
                .ok_or_else(|| Error::http(400, "参考图仅支持 PNG/JPEG/WebP Base64"))?;
            let bytes = base64::engine::general_purpose::STANDARD.decode(encoded)
                .map_err(|_| Error::http(400, "参考图 Base64 无效"))?;
            let valid_signature = match mime {
                "image/png" => bytes.starts_with(b"\x89PNG\r\n\x1a\n"),
                "image/jpeg" => bytes.starts_with(&[0xff, 0xd8, 0xff]),
                "image/webp" => bytes.len() >= 12 && &bytes[..4] == b"RIFF" && &bytes[8..12] == b"WEBP",
                _ => false
            };
            if !valid_signature || bytes.is_empty() || bytes.len() > 10 * 1024 * 1024 {
                return Err(Error::http(400, "参考图内容与 MIME 不匹配，或超过 10 MiB"));
            }
            total = total.saturating_add(bytes.len());
            if total > 14 * 1024 * 1024 {
                return Err(Error::http(400, "参考图总大小超过 14 MiB"));
            }
            let upload_id = format!("ref-{index}");
            sdk::native_call("muse.browser.v1", "media.upload_begin", json!({
                "account_key":account_key,"upload_id":upload_id,"mime":mime,"size":bytes.len()
            }))?;
            let mut offset = 0_usize;
            while offset < bytes.len() {
                let end = (offset + 48 * 1024).min(bytes.len());
                let encoded_chunk = base64::engine::general_purpose::STANDARD.encode(&bytes[offset..end]);
                let chunk = sdk::native_call("muse.browser.v1", "media.upload_chunk", json!({
                    "account_key":account_key,"upload_id":upload_id,"offset":offset,"data":encoded_chunk
                }))?;
                if chunk["next_offset"].as_u64() != Some(end as u64)
                    || chunk["complete"] != (end == bytes.len())
                {
                    return Err(Error::http(502, "参考图分块上传确认不一致"));
                }
                offset = end;
            }
            let attached = sdk::native_call("muse.browser.v1", "media.upload_attach", json!({
                "account_key":account_key,"upload_id":upload_id
            }))?;
            if attached["attached"] != true {
                return Err(Error::http(502, "Muse 未确认参考图已附加"));
            }
        }
        Ok(())
    })();
    if result.is_err() { let _ = clear(); }
    result
}

fn image_prompt_from_body(body: &Value) -> Result<String> {
    let prompt = body["prompt"].as_str()
        .filter(|value| !value.trim().is_empty() && value.len() <= 32 * 1024 - 512)
        .ok_or_else(|| Error::http(400, "图片提示词为空或超过 32 KiB 限制"))?;
    if body["n"].as_u64().is_some_and(|count| count != 1) {
        return Err(Error::http(400, "Muse 图片生成当前每次只支持 n=1"));
    }
    if body["background"].as_str().is_some_and(|value| value != "auto")
        || body["moderation"].as_str().is_some_and(|value| value != "auto")
    {
        return Err(Error::http(400, "Muse 图片通道暂只支持默认背景和默认审核策略"));
    }
    let mut expanded = prompt.to_string();
    if let Some(size) = body["size"].as_str().filter(|value| *value != "auto") {
        expanded.push_str(&format!("\nRequested image dimensions: {size}."));
    }
    if let Some(quality) = body["quality"].as_str().filter(|value| *value != "auto") {
        expanded.push_str(&format!("\nRequested rendering quality: {quality}."));
    }
    if let Some(style) = body["style"].as_str() {
        expanded.push_str(&format!("\nRequested visual style: {style}."));
    }
    Ok(expanded)
}

fn generate_image_prompt(prompt: &str, references: &[Value]) -> Result<Value> {
    let prompt = prompt.trim();
    if prompt.is_empty() || prompt.len() > 32 * 1024 - 128 {
        return Err(Error::http(400, "图片提示词为空或超过 32 KiB 限制"));
    }
    let _lock = sdk::AccountLock::acquire()?;
    let record = sdk::account()?;
    if record["provider"].as_str() != Some("muse") || sdk::account_disabled(&record) {
        return Err(Error::http(409, "Muse 账号已停用或归属发生变化"));
    }
    let secret = &record["secret"];
    let cookies = secret["cookies"].as_object()
        .ok_or_else(|| Error::http(400, "Muse 账号缺少 Cookie 数据"))?;
    if cookies.get("hatch_sess").and_then(Value::as_str).is_none_or(str::is_empty) {
        return Err(Error::http(400, "Muse 账号缺少 hatch_sess"));
    }
    let expires = secret["cookies_exp"].as_object().cloned().unwrap_or_default();
    const ACCOUNT_KEY: &str = "host-bound-account";
    let runtime = sdk::native_call("muse.browser.v1", "runtime.check", json!({}))?;
    if runtime["available"] != true {
        return Err(Error::http(503, "未找到可用的 Chromium/Chrome Runtime"));
    }
    sdk::native_call("muse.browser.v1", "browser.start", json!({}))?;
    sdk::native_call("muse.browser.v1", "context.ensure", json!({"account_key":ACCOUNT_KEY}))?;
    sdk::native_call("muse.browser.v1", "context.set_cookies", json!({
        "account_key":ACCOUNT_KEY,
        "cookies":cookies,
        "expires":expires
    }))?;
    let verified = sdk::native_call("muse.browser.v1", "session.verify", json!({"account_key":ACCOUNT_KEY}))?;
    match verified["status"].as_str() {
        Some("authenticated") => {}
        Some("logged_out") => return Err(Error::http(401, "Muse Cookie 已失效，请重新登录后导入")),
        _ => return Err(Error::http(503, "Muse 登录状态暂时无法确认；未发送图片生成请求")),
    }
    upload_reference_images(ACCOUNT_KEY, references)?;
    let generated = match sdk::native_call("muse.browser.v1", "media.generate_image", json!({
        "account_key":ACCOUNT_KEY,
        "prompt":prompt
    })) {
        Ok(value) => value,
        Err(error) => {
            let _ = sdk::native_call("muse.browser.v1", "media.clear_uploads", json!({
                "account_key":ACCOUNT_KEY
            }));
            return Err(error);
        }
    };
    let image = materialize_image_resource(ACCOUNT_KEY, &generated)?;
    let _history_saved = media_admin::record(
        prompt,
        if references.is_empty() { "generation" } else { "editing" },
        generated["mime"].as_str().unwrap_or(""),
        generated["size"].as_u64().unwrap_or(0),
        image["asset_id"].as_str().unwrap_or(""),
    );
    Ok(sdk::images::response(vec![image], json!({})))
}

fn generate_image(params: &Value) -> Result<Value> {
    let prompt = params["payload"]["prompt"].as_str()
        .filter(|value| !value.trim().is_empty() && value.len() <= 32 * 1024 - 128)
        .ok_or_else(|| Error::http(400, "图片提示词为空或超过 32 KiB 限制"))?;
    generate_image_prompt(prompt, &[])
}

fn images_generate(params: &Value) -> Result<Value> {
    let body = &params["body"];
    let prompt = image_prompt_from_body(body)?;
    let mut result = generate_image_prompt(&prompt, &[])?;
    if let Some(model) = body["model"].as_str() { result["model"] = json!(model); }
    Ok(result)
}

fn images_edit(params: &Value) -> Result<Value> {
    let body = &params["body"];
    let prompt = image_prompt_from_body(body)?;
    let references = body["images"].as_array()
        .filter(|images| !images.is_empty() && images.len() <= 16)
        .ok_or_else(|| Error::http(400, "Muse 图片编辑需要 1 到 16 张参考图"))?;
    let mut result = generate_image_prompt(&prompt, references)?;
    if let Some(model) = body["model"].as_str() { result["model"] = json!(model); }
    Ok(result)
}

fn handle(method: &str, params: Value) -> Result<Value> {
    match method {
        "init" => Ok(json!([metadata()])),
        "ping" => Ok(json!(true)),
        "provider.info" => Ok(metadata()),
        "account.normalize" => account::normalize(&params),
        "account.view" => Ok(account::view(&params["secret"])),
        "conversation" => { chat::forward(&params)?; Ok(Value::Null) },
        "images.generate" => images_generate(&params),
        "images.edit" => images_edit(&params),
        // Explicit refresh entry point. The host-bound account context supplies
        // the trusted account identity to every native helper operation.
        "token.refresh" => refresh_session(&params),
        // No reliable expiry is available for manually imported Muse Cookies.
        // Do not trigger speculative background refreshes; expose the explicit
        // refresh action through the host's account refresh affordance instead.
        "token.expiring" => Ok(json!(false)),
        "tasks.list" => Ok(tasks::list()),
        "tasks.categories" => Ok(tasks::categories()),
        "tasks.run" => tasks::run(&params),
        "admin.action" if params["action"] == "account.summary" => account_admin::summary(),
        "admin.action" if params["action"] == "account.rename" => account_admin::rename(&params),
        "admin.action" if params["action"] == "media.history.list" => media_admin::list(),
        "admin.action" if params["action"] == "media.history.clear" => media_admin::clear(),
        "admin.action" if params["action"] == "runtime.diagnostics" => check_runtime(&params),
        "admin.action" if params["action"] == "session.refresh" => refresh_session(&params),
        "admin.action" if params["action"] == "session.check" => check_session(&params),
        "admin.action" if params["action"] == "media.generate_image" => generate_image(&params),
        "admin.action" if params["action"] == "media.generate_video" => video::create(&params),
        "admin.action" if params["action"] == "media.cancel_video_generation" => video::cancel_active(&params),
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
                Some("chat.send") => "chat.send",
                Some("media.generate_image") => "media.generate_image",
                Some("media.prepare_latest_image") => "media.prepare_latest_image",
                Some("media.read_chunk") => "media.read_chunk",
                Some("media.clear") => "media.clear",
                _ => return Err(Error::unsupported()),
            };
            let payload = if operation == "context.ensure" || operation == "context.dispose" || operation == "session.verify" || operation == "context.get_cookies" || operation == "chat.send" || operation == "media.generate_image" || operation == "media.prepare_latest_image" || operation == "media.read_chunk" || operation == "media.clear" {
                let key = params["payload"]["account_key"].as_str()
                    .ok_or_else(|| Error::new("缺少账号标识参数"))?;
                match operation {
                    "media.generate_image" => {
                        let prompt = params["payload"]["prompt"].as_str()
                            .filter(|value| !value.trim().is_empty() && value.len() <= 32 * 1024)
                            .ok_or_else(|| Error::new("图片提示词为空或超过 32 KiB 限制"))?;
                        json!({"account_key":key,"prompt":prompt})
                    }
                    "chat.send" => {
                        let message = params["payload"]["message"].as_str()
                            .filter(|value| !value.trim().is_empty() && value.len() <= 32 * 1024)
                            .ok_or_else(|| Error::new("聊天消息为空或超过 32 KiB 限制"))?;
                        json!({"account_key":key,"message":message})
                    }
                    "media.read_chunk" => {
                        let media_id = params["payload"]["media_id"].as_str()
                            .filter(|value| !value.is_empty() && value.len() <= 128)
                            .ok_or_else(|| Error::new("媒体句柄无效"))?;
                        let offset = params["payload"]["offset"].as_u64()
                            .ok_or_else(|| Error::new("媒体偏移无效"))?;
                        let length = params["payload"]["length"].as_u64()
                            .filter(|value| (1..=48*1024).contains(value))
                            .ok_or_else(|| Error::new("媒体分块长度必须在 1 至 48 KiB 之间"))?;
                        json!({"account_key":key,"media_id":media_id,"offset":offset,"length":length})
                    }
                    "media.clear" => {
                        let media_id = params["payload"]["media_id"].as_str()
                            .filter(|value| !value.is_empty() && value.len() <= 128)
                            .ok_or_else(|| Error::new("媒体句柄无效"))?;
                        json!({"account_key":key,"media_id":media_id})
                    }
                    _ => json!({"account_key":key})
                }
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
            "generation": true,
            "editing": true,
            "reason": "Muse 图片生成和参考图编辑已接入受控浏览器与宿主资源通道；真实账号验收仍待完成"
        })),
        _ => Err(Error::unsupported()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rotated_cookie_merge_requires_valid_session_and_preserves_account_metadata() {
        let before = json!({
            "name":"Muse account",
            "uid":"user-123",
            "source":"manual",
            "cookies":{"hatch_sess":"old"},
            "cookies_exp":{},
            "session_status":"imported_unverified"
        });
        let rotated = json!({
            "cookies":{"hatch_sess":"new","theme":"dark"},
            "expires":{"hatch_sess":1900000000}
        });
        let next = merge_rotated_cookies(&before, &rotated).expect("valid rotated cookies");
        assert_eq!(next["cookies"]["hatch_sess"], "new");
        assert_eq!(next["cookies_exp"]["hatch_sess"], 1900000000);
        assert_eq!(next["uid"], "user-123");
        assert_eq!(next["name"], "Muse account");
        assert_eq!(next["session_status"], "verified");
        assert!(merge_rotated_cookies(&before, &json!({"cookies":{"other":"x"}})).is_err());
        assert!(merge_rotated_cookies(&before, &json!({
            "cookies":{"hatch_sess":"new"},
            "expires":{"hatch_sess":-1}
        })).is_err());
    }

    #[test]
    fn only_explicit_account_refresh_is_advertised_until_chat_is_verified() {
        let meta = metadata();
        assert_eq!(meta["capabilities"]["refresh"], true);
        assert_eq!(meta["capabilities"]["refresh_uses_account"], true);
        assert_eq!(meta["capabilities"]["chat"], false);
        assert_eq!(meta["capabilities"]["stateful"], false);
    }

    #[test]
    fn image_prompt_validation_applies_supported_options_and_rejects_multiple_outputs() {
        let prompt = image_prompt_from_body(&json!({
            "prompt":"a quiet forest",
            "size":"1024x1024",
            "quality":"high",
            "style":"natural",
            "n":1
        })).expect("valid image prompt");
        assert!(prompt.contains("a quiet forest"));
        assert!(prompt.contains("1024x1024"));
        assert!(prompt.contains("high"));
        assert!(prompt.contains("natural"));
        assert!(image_prompt_from_body(&json!({"prompt":"test","n":2})).is_err());
        assert!(image_prompt_from_body(&json!({"prompt":"test","background":"transparent"})).is_err());
    }

    #[test]
    fn muse_video_does_not_opt_into_generic_submit_or_poll_workers() {
        let model = metadata()["default_models"][1].clone();
        assert_eq!(model["supports_video_generation"], true);
        assert_ne!(model["supports_video_task_submission"], true);
        assert_ne!(model["supports_video_task_polling"], true);
    }

    #[test]
    fn image_generation_and_editing_are_advertised_but_chat_remains_disabled() {
        let meta = metadata();
        let image_caps = handle("images.capabilities", Value::Null).expect("image capability response");
        assert_eq!(image_caps["generation"], true);
        assert_eq!(image_caps["editing"], true);
        assert_eq!(meta["default_models"][0]["kind"], "image");
        assert_eq!(meta["default_models"][0]["supports_image_editing"], true);
        assert_eq!(meta["capabilities"]["chat"], false);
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
