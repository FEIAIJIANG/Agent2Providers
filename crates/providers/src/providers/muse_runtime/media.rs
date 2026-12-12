//! Bounded media extraction from a fixed Muse assistant attachment.
//! Large bytes are returned as small base64 chunks, never as one native-helper response.
use super::{cdp_command_for_target, valid_account_key, BrowserRuntime};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::Mutex;

const MAX_MEDIA_BYTES: u64 = 32 * 1024 * 1024;
const MAX_CHUNK_BYTES: u64 = 48 * 1024;
static NEXT_MEDIA_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Clone)]
pub(super) struct MediaHandle {
    pub id: String,
    pub mime: String,
    pub size: u64,
}

pub(super) async fn prepare_latest_image(
    browser: &Mutex<Option<BrowserRuntime>>,
    account_key: &str,
) -> Result<Value, String> {
    if !valid_account_key(account_key) {
        return Err("账号标识格式无效".to_string());
    }
    let (port, target_id) = {
        let mut slot = browser.lock().await;
        let runtime = slot.as_mut().ok_or_else(|| "Chromium Runtime 尚未启动".to_string())?;
        if !runtime.is_running().await {
            return Err("Chromium Runtime 已停止".to_string());
        }
        let context = runtime.contexts.get_mut(account_key)
            .ok_or_else(|| "请先创建该账号的 Muse BrowserContext".to_string())?;
        let target_id = context.target_id.clone()
            .ok_or_else(|| "Muse 页面尚未初始化".to_string())?;
        (runtime.port, target_id)
    };
    let media_id = format!("muse-media-{}", NEXT_MEDIA_ID.fetch_add(1, Ordering::Relaxed));
    let expression = format!(r#" (async () => {{
        const mediaId = {};
        const attachments = [...document.querySelectorAll('[data-testid^="hatch-chat-attachment-presentation-"]')]
            .filter(node => !node.closest('form,[class*="chat-user-bubble"],[class*="group/msg"]'));
        const images = attachments.flatMap(node => [...node.querySelectorAll('img')]);
        const assistants = [...document.querySelectorAll('div[class*="hatch-agent-bubble-bg"]')];
        const fallback = assistants.flatMap(node => [...node.querySelectorAll('img')]);
        const image = images[images.length - 1] || fallback[fallback.length - 1];
        if (!image) return JSON.stringify({{ok:false,reason:'image_not_found'}});
        const src = image.currentSrc || image.src || '';
        if (!(src.startsWith('blob:') || src.startsWith('https://')))
            return JSON.stringify({{ok:false,reason:'unsupported_media_source'}});
        const response = await fetch(src);
        if (!response.ok) return JSON.stringify({{ok:false,reason:'media_fetch_failed'}});
        const blob = await response.blob();
        const mime = (blob.type || image.getAttribute('type') || '').toLowerCase().split(';')[0];
        if (!['image/png','image/jpeg','image/webp','image/avif'].includes(mime))
            return JSON.stringify({{ok:false,reason:'unsupported_media_type'}});
        if (!blob.size || blob.size > {})
            return JSON.stringify({{ok:false,reason:'media_size_limit'}});
        window.__agent2apiMuseMedia = {{id:mediaId,blob}};
        return JSON.stringify({{ok:true,mime,size:blob.size}});
    }})()"#, serde_json::to_string(&media_id).map_err(|_| "无法生成媒体句柄".to_string())?, MAX_MEDIA_BYTES);
    let evaluated = cdp_command_for_target(port, &target_id, "Runtime.evaluate", json!({
        "expression": expression,
        "returnByValue": true,
        "awaitPromise": true
    })).await?;
    let state = evaluated["result"]["value"].as_str()
        .and_then(|value| serde_json::from_str::<Value>(value).ok())
        .unwrap_or_else(|| json!({}));
    if state["ok"] != true {
        return Err(match state["reason"].as_str() {
            Some("image_not_found") => "Muse 页面尚无可提取的助手图片附件".to_string(),
            Some("unsupported_media_source") => "Muse 图片来源不受支持".to_string(),
            Some("media_fetch_failed") => "无法从 Muse 页面读取图片".to_string(),
            Some("unsupported_media_type") => "Muse 返回了不支持的图片格式".to_string(),
            Some("media_size_limit") => "图片超过 32 MiB 安全上限".to_string(),
            _ => "Muse 图片资源准备失败".to_string(),
        });
    }
    let mime = state["mime"].as_str().ok_or_else(|| "图片 MIME 类型缺失".to_string())?;
    let size = state["size"].as_u64().filter(|size| *size > 0 && *size <= MAX_MEDIA_BYTES)
        .ok_or_else(|| "图片长度无效".to_string())?;
    {
        let mut slot = browser.lock().await;
        let runtime = slot.as_mut().ok_or_else(|| "Chromium Runtime 已停止".to_string())?;
        let context = runtime.contexts.get_mut(account_key)
            .ok_or_else(|| "Muse BrowserContext 已销毁".to_string())?;
        if context.target_id.as_deref() != Some(target_id.as_str()) {
            return Err("Muse 页面在准备图片期间发生变化".to_string());
        }
        context.media = Some(MediaHandle { id: media_id.clone(), mime: mime.to_string(), size });
    }
    Ok(json!({"media_id":media_id,"mime":mime,"size":size,"chunk_bytes":MAX_CHUNK_BYTES}))
}

pub(super) async fn read_chunk(
    browser: &Mutex<Option<BrowserRuntime>>,
    account_key: &str,
    media_id: &str,
    offset: u64,
    requested: u64,
) -> Result<Value, String> {
    if !valid_account_key(account_key) {
        return Err("账号标识格式无效".to_string());
    }
    if requested == 0 || requested > MAX_CHUNK_BYTES {
        return Err("媒体分块大小必须在 1 至 48 KiB 之间".to_string());
    }
    let (port, target_id, handle) = {
        let mut slot = browser.lock().await;
        let runtime = slot.as_mut().ok_or_else(|| "Chromium Runtime 尚未启动".to_string())?;
        if !runtime.is_running().await {
            return Err("Chromium Runtime 已停止".to_string());
        }
        let context = runtime.contexts.get_mut(account_key)
            .ok_or_else(|| "Muse BrowserContext 不存在".to_string())?;
        let target_id = context.target_id.clone().ok_or_else(|| "Muse 页面尚未初始化".to_string())?;
        let handle = context.media.clone().ok_or_else(|| "请先准备 Muse 图片资源".to_string())?;
        if handle.id != media_id {
            return Err("媒体句柄与当前账号不匹配".to_string());
        }
        if offset >= handle.size {
            return Err("媒体分块偏移超出资源范围".to_string());
        }
        (runtime.port, target_id, handle)
    };
    let length = requested.min(handle.size - offset);
    let expression = format!(r#"(() => {{
        const resource = window.__agent2apiMuseMedia;
        if (!resource || resource.id !== {}) return JSON.stringify({{ok:false}});
        const start = {}, end = {};
        return resource.blob.slice(start,end).arrayBuffer().then(buffer => {{
            const bytes = new Uint8Array(buffer);
            let binary = '';
            for (let i=0;i<bytes.length;i+=16384)
                binary += String.fromCharCode(...bytes.subarray(i,Math.min(i+16384,bytes.length)));
            return JSON.stringify({{ok:true,data:btoa(binary),length:bytes.length}});
        }});
    }})()"#,
        serde_json::to_string(media_id).map_err(|_| "媒体句柄无效".to_string())?,
        offset, offset + length);
    let evaluated = cdp_command_for_target(port, &target_id, "Runtime.evaluate", json!({
        "expression": expression,
        "returnByValue": true,
        "awaitPromise": true
    })).await?;
    let state = evaluated["result"]["value"].as_str()
        .and_then(|value| serde_json::from_str::<Value>(value).ok())
        .unwrap_or_else(|| json!({}));
    if state["ok"] != true {
        return Err("浏览器中的图片资源已失效，请重新准备".to_string());
    }
    let data = state["data"].as_str().filter(|value| !value.is_empty())
        .ok_or_else(|| "图片分块为空".to_string())?;
    let actual = state["length"].as_u64().ok_or_else(|| "图片分块长度无效".to_string())?;
    if actual != length {
        return Err("图片分块长度与请求不一致".to_string());
    }
    Ok(json!({
        "media_id":media_id,
        "offset":offset,
        "next_offset":offset+actual,
        "length":actual,
        "done":offset+actual==handle.size,
        "data":data
    }))
}

pub(super) async fn clear(
    browser: &Mutex<Option<BrowserRuntime>>,
    account_key: &str,
    media_id: &str,
) -> Result<Value, String> {
    if !valid_account_key(account_key) {
        return Err("账号标识格式无效".to_string());
    }
    let (port, target_id) = {
        let mut slot = browser.lock().await;
        let runtime = slot.as_mut().ok_or_else(|| "Chromium Runtime 尚未启动".to_string())?;
        let context = runtime.contexts.get_mut(account_key)
            .ok_or_else(|| "Muse BrowserContext 不存在".to_string())?;
        let handle = context.media.as_ref().ok_or_else(|| "媒体句柄不存在".to_string())?;
        if handle.id != media_id {
            return Err("媒体句柄与当前账号不匹配".to_string());
        }
        let target = context.target_id.clone().ok_or_else(|| "Muse 页面尚未初始化".to_string())?;
        context.media = None;
        (runtime.port, target)
    };
    let expression = format!(r#"(() => {{
        if (window.__agent2apiMuseMedia?.id !== {}) return false;
        delete window.__agent2apiMuseMedia;
        return true;
    }})()"#, serde_json::to_string(media_id).map_err(|_| "媒体句柄无效".to_string())?);
    let _ = cdp_command_for_target(port, &target_id, "Runtime.evaluate", json!({
        "expression":expression,"returnByValue":true
    })).await;
    tokio::time::sleep(Duration::from_millis(1)).await;
    Ok(json!({"cleared":true}))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chunk_limits_are_bounded_below_native_rpc_envelope() {
        assert_eq!(MAX_CHUNK_BYTES, 48 * 1024);
        assert!(MAX_CHUNK_BYTES * 4 / 3 < 256 * 1024);
        assert_eq!(MAX_MEDIA_BYTES, 32 * 1024 * 1024);
    }
}
