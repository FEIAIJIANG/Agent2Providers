//! Bounded media extraction from a fixed Muse assistant attachment.
//! Large bytes are returned as small base64 chunks, never as one native-helper response.
use super::{cdp_command_for_target, lock_runtime, valid_account_key, BrowserRuntime};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::Mutex;

const MAX_MEDIA_BYTES: u64 = 32 * 1024 * 1024;
const MAX_VIDEO_BYTES: u64 = 512 * 1024 * 1024;
const VIDEO_GENERATION_TIMEOUT: Duration = Duration::from_secs(600);
const MAX_CHUNK_BYTES: u64 = 48 * 1024;
static NEXT_MEDIA_ID: AtomicU64 = AtomicU64::new(1);

pub(super) struct UploadHandle {
    dir: std::path::PathBuf,
    path: std::path::PathBuf,
    size: u64,
    offset: u64,
    mime: String,
}

pub(super) async fn begin_upload(
    browser: &Mutex<Option<BrowserRuntime>>,
    account_key: &str,
    upload_id: &str,
    mime: &str,
    size: u64,
) -> Result<Value, String> {
    use std::fs::OpenOptions;
    if !valid_account_key(account_key)
        || upload_id.is_empty()
        || upload_id.len() > 64
        || !upload_id.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
    {
        return Err("参考素材上传标识无效".to_string());
    }
    if !matches!(mime, "image/png" | "image/jpeg" | "image/webp") || size == 0 || size > 10 * 1024 * 1024 {
        return Err("参考素材仅支持 PNG/JPEG/WebP，单张不得超过 10 MiB".to_string());
    }
    let mut slot = lock_runtime(browser).await?;
    let runtime = slot.as_mut().ok_or_else(|| "Chromium Runtime 尚未启动".to_string())?;
    if !runtime.is_running().await { return Err("Chromium Runtime 已停止".to_string()); }
    let context = runtime.contexts.get_mut(account_key)
        .ok_or_else(|| "Muse BrowserContext 不存在".to_string())?;
    if context.uploads.len() >= 16
        || context.uploads.values().map(|item| item.size).sum::<u64>().saturating_add(size) > 14 * 1024 * 1024
    {
        return Err("参考素材总量超过 16 张或 14 MiB 限制".to_string());
    }
    if context.uploads.contains_key(upload_id) {
        return Err("参考素材上传标识重复".to_string());
    }
    let root = runtime.profile_dir.join("muse-uploads");
    std::fs::create_dir_all(&root).map_err(|_| "无法创建参考素材隔离目录".to_string())?;
    let dir = root.join(upload_id);
    std::fs::create_dir(&dir).map_err(|_| "无法创建参考素材临时目录".to_string())?;
    let extension = match mime { "image/png" => "png", "image/jpeg" => "jpg", _ => "webp" };
    let path = dir.join(format!("reference.{extension}"));
    if let Err(_) = OpenOptions::new().write(true).create_new(true).open(&path) {
        let _ = std::fs::remove_dir_all(&dir);
        return Err("无法创建参考素材临时文件".to_string());
    }
    context.uploads.insert(upload_id.to_string(), UploadHandle {
        dir, path, size, offset: 0, mime: mime.to_string()
    });
    Ok(json!({"upload_id":upload_id,"size":size,"chunk_bytes":MAX_CHUNK_BYTES}))
}

pub(super) async fn write_upload_chunk(
    browser: &Mutex<Option<BrowserRuntime>>,
    account_key: &str,
    upload_id: &str,
    offset: u64,
    encoded: &str,
) -> Result<Value, String> {
    if !valid_account_key(account_key) {
        return Err("宿主账号标识无效".to_string());
    }
    use base64::Engine as _;
    use std::io::Write;
    if encoded.is_empty() || encoded.len() > 64 * 1024 {
        return Err("参考素材分块编码为空或过大".to_string());
    }
    let bytes = base64::engine::general_purpose::STANDARD.decode(encoded)
        .map_err(|_| "参考素材分块 Base64 无效".to_string())?;
    if bytes.is_empty() || bytes.len() as u64 > MAX_CHUNK_BYTES {
        return Err("参考素材分块必须在 1 至 48 KiB 之间".to_string());
    }
    let mut slot = lock_runtime(browser).await?;
    let runtime = slot.as_mut().ok_or_else(|| "Chromium Runtime 尚未启动".to_string())?;
    let context = runtime.contexts.get_mut(account_key)
        .ok_or_else(|| "Muse BrowserContext 不存在".to_string())?;
    let upload = context.uploads.get_mut(upload_id)
        .ok_or_else(|| "参考素材上传句柄不存在".to_string())?;
    if upload.offset != offset || offset.saturating_add(bytes.len() as u64) > upload.size {
        return Err("参考素材分块偏移或长度无效".to_string());
    }
    let mut file = std::fs::OpenOptions::new().append(true).open(&upload.path)
        .map_err(|_| "无法写入参考素材临时文件".to_string())?;
    file.write_all(&bytes).map_err(|_| "参考素材分块写入失败".to_string())?;
    upload.offset += bytes.len() as u64;
    Ok(json!({"upload_id":upload_id,"next_offset":upload.offset,"complete":upload.offset==upload.size}))
}

pub(super) async fn attach_upload(
    browser: &Mutex<Option<BrowserRuntime>>,
    account_key: &str,
    upload_id: &str,
) -> Result<Value, String> {
    if !valid_account_key(account_key) {
        return Err("宿主账号标识无效".to_string());
    }
    let (port, target_id, path, size, offset, mime) = {
        let mut slot = lock_runtime(browser).await?;
        let runtime = slot.as_mut().ok_or_else(|| "Chromium Runtime 尚未启动".to_string())?;
        let context = runtime.contexts.get_mut(account_key)
            .ok_or_else(|| "Muse BrowserContext 不存在".to_string())?;
        let target = context.target_id.clone().ok_or_else(|| "Muse 页面尚未初始化".to_string())?;
        let upload = context.uploads.get(upload_id).ok_or_else(|| "参考素材上传句柄不存在".to_string())?;
        (runtime.port, target, upload.path.clone(), upload.size, upload.offset, upload.mime.clone())
    };
    if offset != size || std::fs::metadata(&path).map(|metadata| metadata.len()).ok() != Some(size) {
        return Err("参考素材尚未完整上传".to_string());
    }
    let mut signature = [0_u8; 12];
    let mut file = std::fs::File::open(&path).map_err(|_| "参考素材临时文件不可读".to_string())?;
    use std::io::Read;
    let read = file.read(&mut signature).map_err(|_| "参考素材签名读取失败".to_string())?;
    let valid = match mime.as_str() {
        "image/png" => read >= 8 && signature[..8] == [0x89,b'P',b'N',b'G',0x0d,0x0a,0x1a,0x0a],
        "image/jpeg" => read >= 3 && signature[..3] == [0xff,0xd8,0xff],
        "image/webp" => read >= 12 && &signature[..4] == b"RIFF" && &signature[8..12] == b"WEBP",
        _ => false,
    };
    if !valid { return Err("参考素材文件签名与 MIME 不匹配".to_string()); }
    const COUNT: &str = r#"JSON.stringify((() => {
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
        const rx = /remove\s*attachment|移除附件|删除附件/i;
        const bubble = '[class*=chat-user-bubble],[class*="group/msg"],[class*=hatch-chat-groupable-bubble]';
        for (const root of roots) {
            const count = [...root.querySelectorAll('button[aria-label]')].filter(button =>
                rx.test(button.getAttribute('aria-label') || '') && !button.closest(bubble)).length;
            if (count) return count;
        }
        return 0;
    })())"#;
    let before = cdp_command_for_target(port, &target_id, "Runtime.evaluate", json!({
        "expression":COUNT,"returnByValue":true
    })).await?;
    let before = before["result"]["value"].as_str().and_then(|value| value.parse::<u64>().ok()).unwrap_or(0);
    super::cdp_set_file_input(port, &target_id, &path).await?;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let current = cdp_command_for_target(port, &target_id, "Runtime.evaluate", json!({
            "expression":COUNT,"returnByValue":true
        })).await?;
        let count = current["result"]["value"].as_str().and_then(|value| value.parse::<u64>().ok()).unwrap_or(0);
        if count > before { break; }
        if tokio::time::Instant::now() >= deadline {
            let _ = discard_upload(browser, account_key, upload_id).await;
            return Err("Muse 未确认参考素材已附加".to_string());
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    // Keep the file alive until Muse finishes consuming the selected File object.
    // The page may read file bytes lazily after the attachment preview appears.
    Ok(json!({"attached":true}))
}

async fn discard_upload(
    browser: &Mutex<Option<BrowserRuntime>>,
    account_key: &str,
    upload_id: &str,
) -> Result<(), String> {
    let dir = {
        let mut slot = lock_runtime(browser).await?;
        let runtime = slot.as_mut().ok_or_else(|| "Chromium Runtime 已停止".to_string())?;
        let context = runtime.contexts.get_mut(account_key)
            .ok_or_else(|| "Muse BrowserContext 已销毁".to_string())?;
        context.uploads.remove(upload_id).map(|upload| upload.dir)
    };
    if let Some(dir) = dir { std::fs::remove_dir_all(dir).map_err(|_| "参考素材临时文件清理失败".to_string())?; }
    Ok(())
}

pub(super) async fn clear_uploads(
    browser: &Mutex<Option<BrowserRuntime>>,
    account_key: &str,
) -> Result<Value, String> {
    if !valid_account_key(account_key) {
        return Err("宿主账号标识无效".to_string());
    }
    let (target, dirs) = {
        let mut slot = lock_runtime(browser).await?;
        let runtime = slot.as_mut().ok_or_else(|| "Chromium Runtime 尚未启动".to_string())?;
        let context = runtime.contexts.get_mut(account_key)
            .ok_or_else(|| "Muse BrowserContext 不存在".to_string())?;
        (context.target_id.clone(), context.uploads.drain().map(|(_, upload)| upload.dir).collect::<Vec<_>>())
    };
    if let Some(target) = target {
        let (port, _) = {
            let slot = lock_runtime(browser).await?;
            let runtime = slot.as_ref().ok_or_else(|| "Chromium Runtime 已停止".to_string())?;
            (runtime.port, ())
        };
        let expression = r#"(() => {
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
            const rx = /remove\s*attachment|移除附件|删除附件|移除|删除/i;
            const buttons = roots.flatMap(root => [...root.querySelectorAll('button[aria-label]')])
                .filter(button => rx.test(button.getAttribute('aria-label') || ''));
            buttons.forEach(button => button.click());
            roots.forEach(root => root.querySelectorAll('input[type="file"]').forEach(input => { input.value = ''; }));
            return buttons.length;
        })()"#;
        let _ = cdp_command_for_target(port, &target, "Runtime.evaluate", json!({
            "expression":expression,"returnByValue":true
        })).await;
    }
    for dir in dirs { let _ = std::fs::remove_dir_all(dir); }
    Ok(json!({"cleared":true}))
}

#[derive(Clone)]
pub(super) struct MediaHandle {
    pub id: String,
    pub mime: String,
    pub size: u64,
}

async fn image_sources(
    browser: &Mutex<Option<BrowserRuntime>>,
    account_key: &str,
) -> Result<Vec<String>, String> {
    let (port, target_id) = {
        let mut slot = lock_runtime(browser).await?;
        let runtime = slot.as_mut().ok_or_else(|| "Chromium Runtime 尚未启动".to_string())?;
        if !runtime.is_running().await {
            return Err("Chromium Runtime 已停止".to_string());
        }
        let context = runtime.contexts.get_mut(account_key)
            .ok_or_else(|| "Muse BrowserContext 不存在".to_string())?;
        let target = context.target_id.clone().ok_or_else(|| "Muse 页面尚未初始化".to_string())?;
        (runtime.port, target)
    };
    let expression = r#"JSON.stringify((() => {
        const roots = [...document.querySelectorAll('div[class*="hatch-agent-bubble-bg"]')];
        const sources = [];
        for (const root of roots) for (const image of root.querySelectorAll('img')) {
            const src = image.currentSrc || image.src || '';
            if (src && !sources.includes(src)) sources.push(src);
        }
        return sources;
    })())"#;
    let evaluated = cdp_command_for_target(port, &target_id, "Runtime.evaluate", json!({
        "expression":expression,"returnByValue":true
    })).await?;
    let value = evaluated["result"]["value"].as_str().unwrap_or("[]");
    serde_json::from_str::<Vec<String>>(value)
        .map_err(|_| "Muse 图片附件列表格式无效".to_string())
}

const IMAGE_GENERATION_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(180);

async fn submit_image_prompt(
    browser: &Mutex<Option<BrowserRuntime>>,
    account_key: &str,
    prompt: &str,
) -> Result<(), String> {
    let (port, target_id) = {
        let mut slot = lock_runtime(browser).await?;
        let runtime = slot.as_mut().ok_or_else(|| "Chromium Runtime 尚未启动".to_string())?;
        if !runtime.is_running().await {
            return Err("Chromium Runtime 已停止".to_string());
        }
        let context = runtime.contexts.get_mut(account_key)
            .ok_or_else(|| "Muse BrowserContext 不存在".to_string())?;
        let target = context.target_id.clone().ok_or_else(|| "Muse 页面尚未初始化".to_string())?;
        (runtime.port, target)
    };
    let encoded = serde_json::to_string(prompt).map_err(|_| "图片提示词编码失败".to_string())?;
    let expression = format!(r#"(() => {{
        const prompt = {encoded};
        const visible = e => !!e && e.getClientRects().length > 0 &&
            getComputedStyle(e).visibility !== 'hidden';
        const composer = [...document.querySelectorAll('textarea')].find(visible);
        if (!composer || composer.disabled) return JSON.stringify({{ok:false,reason:'composer_unavailable'}});
        const setter = Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, 'value')?.set;
        if (!setter) return JSON.stringify({{ok:false,reason:'composer_unavailable'}});
        setter.call(composer, prompt);
        composer.dispatchEvent(new Event('input', {{bubbles:true}}));
        composer.dispatchEvent(new Event('change', {{bubbles:true}}));
        const buttons = [...document.querySelectorAll('button,[role="button"]')].filter(visible);
        const send = buttons.find(e => {{
            const label = (e.getAttribute('aria-label') || '') + ' ' +
                (e.getAttribute('data-testid') || '') + ' ' + (e.innerText || '');
            return /send|发送/i.test(label) && !/stop|停止/i.test(label) && !e.disabled;
        }});
        if (!send) return JSON.stringify({{ok:false,reason:'send_button_unavailable'}});
        send.click();
        return JSON.stringify({{ok:true}});
    }})()"#);
    let evaluated = cdp_command_for_target(port, &target_id, "Runtime.evaluate", json!({
        "expression":expression,"returnByValue":true
    })).await?;
    let state = evaluated["result"]["value"].as_str()
        .and_then(|value| serde_json::from_str::<Value>(value).ok())
        .unwrap_or_else(|| json!({}));
    if state["ok"] == true { return Ok(()); }
    Err(match state["reason"].as_str() {
        Some("composer_unavailable") => "Muse 图片输入框当前不可用".to_string(),
        Some("send_button_unavailable") => "Muse 图片发送按钮当前不可用".to_string(),
        _ => "Muse 未能接受图片生成提示词".to_string(),
    })
}

async fn wait_for_new_image(
    browser: &Mutex<Option<BrowserRuntime>>,
    account_key: &str,
    baseline: &[String],
) -> Result<(), String> {
    let (port, target_id) = {
        let mut slot = lock_runtime(browser).await?;
        let runtime = slot.as_mut().ok_or_else(|| "Chromium Runtime 尚未启动".to_string())?;
        let context = runtime.contexts.get_mut(account_key)
            .ok_or_else(|| "Muse BrowserContext 不存在".to_string())?;
        let target = context.target_id.clone().ok_or_else(|| "Muse 页面尚未初始化".to_string())?;
        (runtime.port, target)
    };
    let baseline = serde_json::to_string(baseline).map_err(|_| "图片来源列表编码失败".to_string())?;
    let expression = format!(r#"JSON.stringify((() => {{
        const baseline = {baseline};
        const roots = [...document.querySelectorAll('div[class*="hatch-agent-bubble-bg"]')];
        const images = roots.flatMap(root => [...root.querySelectorAll('img')]);
        const ready = images.some(image => {{
            const src = image.currentSrc || image.src || '';
            return !!src && !baseline.includes(src) && image.complete && image.naturalWidth > 0;
        }});
        const stop = [...document.querySelectorAll('[data-testid="hatch-composer-stop-button"],button[aria-label*="Stop" i],button[aria-label*="停止"]')]
            .some(e => e.getClientRects().length > 0);
        return {{ready,stop}};
    }})())"#);
    let deadline = tokio::time::Instant::now() + IMAGE_GENERATION_TIMEOUT;
    loop {
        let evaluated = cdp_command_for_target(port, &target_id, "Runtime.evaluate", json!({
            "expression":expression,"returnByValue":true
        })).await?;
        let state = evaluated["result"]["value"].as_str()
            .and_then(|value| serde_json::from_str::<Value>(value).ok())
            .unwrap_or_else(|| json!({}));
        if state["ready"] == true && state["stop"] != true {
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            return Err("等待 Muse 图片生成超时；未重新提交请求".to_string());
        }
        tokio::time::sleep(std::time::Duration::from_millis(800)).await;
    }
}

pub(super) async fn generate_image(
    browser: &Mutex<Option<BrowserRuntime>>,
    account_key: &str,
    prompt: &str,
) -> Result<Value, String> {
    if prompt.trim().is_empty() || prompt.len() > 32 * 1024 - 128 {
        return Err("图片提示词为空或超过 32 KiB 限制".to_string());
    }
    let baseline = image_sources(browser, account_key).await?;
    let message = format!(
        "Generate an image. Create the image itself rather than only describing it. Image prompt: {}",
        prompt
    );
    if let Err(error) = submit_image_prompt(browser, account_key, &message).await {
        let _ = clear_uploads(browser, account_key).await;
        return Err(error);
    }
    if let Err(error) = wait_for_new_image(browser, account_key, &baseline).await {
        let _ = clear_uploads(browser, account_key).await;
        return Err(error);
    }
    let prepared_result = prepare_latest_image(browser, account_key).await;
    let cleanup_result = clear_uploads(browser, account_key).await;
    let mut prepared = prepared_result?;
    cleanup_result?;
    prepared["generated"] = json!(true);
    Ok(prepared)
}

async fn video_sources(
    browser: &Mutex<Option<BrowserRuntime>>,
    account_key: &str,
) -> Result<Vec<String>, String> {
    let (port, target_id) = {
        let mut slot = lock_runtime(browser).await?;
        let runtime = slot.as_mut().ok_or_else(|| "Chromium Runtime 尚未启动".to_string())?;
        if !runtime.is_running().await { return Err("Chromium Runtime 已停止".to_string()); }
        let context = runtime.contexts.get_mut(account_key)
            .ok_or_else(|| "Muse BrowserContext 不存在".to_string())?;
        let target = context.target_id.clone().ok_or_else(|| "Muse 页面尚未初始化".to_string())?;
        (runtime.port, target)
    };
    let expression = r#"JSON.stringify((() => {
        const roots = [...document.querySelectorAll('div[class*="hatch-agent-bubble-bg"]')];
        const sources = [];
        for (const root of roots) for (const video of root.querySelectorAll('video')) {
            const src = video.currentSrc || video.src || video.querySelector('source')?.src || '';
            if (src && !sources.includes(src)) sources.push(src);
        }
        return sources;
    })())"#;
    let evaluated = cdp_command_for_target(port, &target_id, "Runtime.evaluate", json!({
        "expression":expression,"returnByValue":true
    })).await?;
    let value = evaluated["result"]["value"].as_str().unwrap_or("[]");
    serde_json::from_str::<Vec<String>>(value)
        .map_err(|_| "Muse 视频附件列表格式无效".to_string())
}

/// Click only the active Muse composer stop control for this account's page.
async fn click_video_stop(port: u16, target_id: &str) -> Result<bool, String> {
    const CANCEL: &str = r#"JSON.stringify((() => {
        const visible = element => !!element && element.getClientRects().length > 0
            && getComputedStyle(element).visibility !== 'hidden';
        const textarea = [...document.querySelectorAll('textarea')].find(visible);
        if (!textarea) return {clicked:false,reason:'composer_unavailable'};
        const form = textarea.closest('form');
        const roots = form ? [form] : (() => {
            const result = []; let node = textarea.parentElement;
            for (let i=0;i<5 && node && node!==document.body;i++,node=node.parentElement) result.push(node);
            return result;
        })();
        const candidates = roots.flatMap(root => [
            ...root.querySelectorAll('[data-testid="hatch-composer-stop-button"]'),
            ...root.querySelectorAll('button[aria-label*="Stop" i],button[aria-label*="停止"]')
        ]);
        const button = candidates.find(element => visible(element) && !element.disabled);
        if (!button) return {clicked:false,reason:'stop_control_unavailable'};
        button.click();
        return {clicked:true};
    })())"#;
    let evaluated = cdp_command_for_target(port, target_id, "Runtime.evaluate", json!({
        "expression":CANCEL,"returnByValue":true
    })).await?;
    let state = evaluated["result"]["value"].as_str()
        .and_then(|value| serde_json::from_str::<Value>(value).ok())
        .unwrap_or_else(|| json!({}));
    Ok(state["clicked"] == true)
}

fn video_cancel_matches(active_task: Option<&str>, cancel_task: Option<&str>, task_id: &str) -> bool {
    cancel_task == Some(task_id)
        && active_task.is_none_or(|active| active == task_id)
}

async fn video_cancel_requested(
    browser: &Mutex<Option<BrowserRuntime>>,
    account_key: &str,
    task_id: &str,
) -> Result<bool, String> {
    let mut slot = lock_runtime(browser).await?;
    let runtime = slot.as_mut().ok_or_else(|| "Chromium Runtime 尚未启动".to_string())?;
    let context = runtime.contexts.get_mut(account_key)
        .ok_or_else(|| "Muse BrowserContext 不存在".to_string())?;
    Ok(video_cancel_matches(context.active_video_task.as_deref(), context.cancel_video_task.as_deref(), task_id))
}

/// Cancellation is recorded even if generation has not exposed its stop button yet.
/// The generation coroutine checks this task-scoped flag before submission and while polling.
pub(super) async fn cancel_video_generation(
    browser: &Mutex<Option<BrowserRuntime>>,
    account_key: &str,
    task_id: &str,
) -> Result<Value, String> {
    if !super::valid_account_key(account_key) || task_id.is_empty() || task_id.len() > 128 {
        return Err("宿主账号或视频任务标识无效".to_string());
    }
    let target = {
        let mut slot = lock_runtime(browser).await?;
        let runtime = slot.as_mut().ok_or_else(|| "Chromium Runtime 尚未启动".to_string())?;
        if !runtime.is_running().await {
            return Err("Chromium Runtime 已停止".to_string());
        }
        let context = runtime.contexts.get_mut(account_key)
            .ok_or_else(|| "Muse BrowserContext 不存在".to_string())?;
        if context.active_video_task.as_deref().is_some_and(|active| active != task_id) {
            return Err("该账号当前执行的是另一个视频任务".to_string());
        }
        context.cancel_video_task = Some(task_id.to_string());
        (runtime.port, context.target_id.clone())
    };
    let clicked = if let Some(target_id) = target.1 {
        click_video_stop(target.0, &target_id).await.unwrap_or(false)
    } else {
        false
    };
    Ok(json!({
        "cancel_recorded":true,
        "clicked":clicked,
        "task_id":task_id,
        "account_context":true
    }))
}

async fn wait_for_new_video(
    browser: &Mutex<Option<BrowserRuntime>>,
    account_key: &str,
    task_id: &str,
    baseline: &[String],
) -> Result<(), String> {
    let (port, target_id) = {
        let mut slot = lock_runtime(browser).await?;
        let runtime = slot.as_mut().ok_or_else(|| "Chromium Runtime 尚未启动".to_string())?;
        let context = runtime.contexts.get_mut(account_key)
            .ok_or_else(|| "Muse BrowserContext 不存在".to_string())?;
        let target = context.target_id.clone().ok_or_else(|| "Muse 页面尚未初始化".to_string())?;
        (runtime.port, target)
    };
    let baseline = serde_json::to_string(baseline).map_err(|_| "视频来源列表编码失败".to_string())?;
    let expression = format!(r#"JSON.stringify((() => {{
        const baseline = {baseline};
        const roots = [...document.querySelectorAll('div[class*="hatch-agent-bubble-bg"]')];
        const videos = roots.flatMap(root => [...root.querySelectorAll('video')]);
        const ready = videos.some(video => {{
            const src = video.currentSrc || video.src || video.querySelector('source')?.src || '';
            return !!src && !baseline.includes(src) && video.readyState >= 2
                && video.videoWidth > 0 && video.videoHeight > 0;
        }});
        const stop = [...document.querySelectorAll('[data-testid="hatch-composer-stop-button"],button[aria-label*="Stop" i],button[aria-label*="停止"]')]
            .some(element => element.getClientRects().length > 0);
        return {{ready,stop}};
    }})())"#);
    let deadline = tokio::time::Instant::now() + VIDEO_GENERATION_TIMEOUT;
    loop {
        let evaluated = cdp_command_for_target(port, &target_id, "Runtime.evaluate", json!({
            "expression":expression,"returnByValue":true
        })).await?;
        let state = evaluated["result"]["value"].as_str()
            .and_then(|value| serde_json::from_str::<Value>(value).ok())
            .unwrap_or_else(|| json!({}));
        if video_cancel_requested(browser, account_key, task_id).await? {
            let _ = click_video_stop(port, &target_id).await;
            return Err("Muse 视频生成已收到取消请求".to_string());
        }
        if state["ready"] == true && state["stop"] != true { return Ok(()); }
        if tokio::time::Instant::now() >= deadline {
            return Err("等待 Muse 视频生成超时；未重新提交请求".to_string());
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

fn validate_video_request(
    account_key: &str,
    prompt: &str,
    duration_seconds: u64,
    aspect_ratio: &str,
) -> Result<(), String> {
    if !valid_account_key(account_key) || prompt.trim().is_empty() || prompt.len() > 32 * 1024 - 256 {
        return Err("视频提示词为空、过长或账号标识无效".to_string());
    }
    if !(1..=60).contains(&duration_seconds) {
        return Err("视频时长必须在 1 至 60 秒之间".to_string());
    }
    if aspect_ratio.len() > 16 || !matches!(aspect_ratio, "16:9" | "9:16" | "1:1" | "4:3" | "3:4") {
        return Err("视频宽高比不受支持".to_string());
    }
    Ok(())
}

pub(super) async fn generate_video(
    browser: &Mutex<Option<BrowserRuntime>>,
    account_key: &str,
    task_id: &str,
    prompt: &str,
    duration_seconds: u64,
    aspect_ratio: &str,
) -> Result<Value, String> {
    validate_video_request(account_key, prompt, duration_seconds, aspect_ratio)?;
    if task_id.is_empty() || task_id.len() > 128 {
        return Err("视频任务 ID 无效".to_string());
    }
    {
        let mut slot = lock_runtime(browser).await?;
        let runtime = slot.as_mut().ok_or_else(|| "Chromium Runtime 尚未启动".to_string())?;
        let context = runtime.contexts.get_mut(account_key)
            .ok_or_else(|| "Muse BrowserContext 不存在".to_string())?;
        if context.active_video_task.is_some() {
            return Err("该账号已有视频生成任务正在执行".to_string());
        }
        if context.cancel_video_task.as_deref() == Some(task_id) {
            context.cancel_video_task = None;
            return Err("视频任务在提交前已收到取消请求".to_string());
        }
        // A cancellation can arrive after generation has returned but while the
        // host is persisting the media. The task store remains authoritative; a
        // stale native flag from that terminal task must not affect the next job.
        context.cancel_video_task = None;
        context.active_video_task = Some(task_id.to_string());
    }

    let result = async {
        let baseline = video_sources(browser, account_key).await?;
        let message = format!(
            "Generate a video clip. Create the video itself rather than only describing it. \
             Preferred duration: {duration_seconds} seconds. Preferred aspect ratio: {aspect_ratio}. \
             Video prompt: {prompt}"
        );
        if video_cancel_requested(browser, account_key, task_id).await? {
            return Err("视频任务在提交前已收到取消请求".to_string());
        }
        if let Err(error) = submit_image_prompt(browser, account_key, &message).await {
            let _ = clear_uploads(browser, account_key).await;
            return Err(error);
        }
        if let Err(error) = wait_for_new_video(browser, account_key, task_id, &baseline).await {
            let _ = clear_uploads(browser, account_key).await;
            return Err(error);
        }
        let prepared = prepare_latest_video(browser, account_key).await;
        let cleanup = clear_uploads(browser, account_key).await;
        let mut prepared = prepared?;
        cleanup?;
        prepared["generated"] = json!(true);
        Ok(prepared)
    }.await;

    {
        let mut slot = lock_runtime(browser).await?;
        if let Some(runtime) = slot.as_mut() {
            if let Some(context) = runtime.contexts.get_mut(account_key) {
                if context.active_video_task.as_deref() == Some(task_id) {
                    context.active_video_task = None;
                }
                if context.cancel_video_task.as_deref() == Some(task_id) {
                    context.cancel_video_task = None;
                }
            }
        }
    }
    result
}

pub(super) async fn prepare_latest_video(
    browser: &Mutex<Option<BrowserRuntime>>,
    account_key: &str,
) -> Result<Value, String> {
    if !valid_account_key(account_key) { return Err("账号标识格式无效".to_string()); }
    let (port, target_id) = {
        let mut slot = lock_runtime(browser).await?;
        let runtime = slot.as_mut().ok_or_else(|| "Chromium Runtime 已停止".to_string())?;
        if !runtime.is_running().await { return Err("Chromium Runtime 已停止".to_string()); }
        let context = runtime.contexts.get_mut(account_key)
            .ok_or_else(|| "请先创建该账号的 Muse BrowserContext".to_string())?;
        let target = context.target_id.clone().ok_or_else(|| "Muse 页面尚未初始化".to_string())?;
        (runtime.port, target)
    };
    let media_id = format!("muse-video-{}", NEXT_MEDIA_ID.fetch_add(1, Ordering::Relaxed));
    let expression = format!(r#"(async () => {{
        const mediaId = {};
        const roots = [...document.querySelectorAll('div[class*="hatch-agent-bubble-bg"]')];
        const videos = roots.flatMap(root => [...root.querySelectorAll('video')]);
        const video = videos[videos.length - 1];
        if (!video) return JSON.stringify({{ok:false,reason:'video_not_found'}});
        const src = video.currentSrc || video.src || video.querySelector('source')?.src || '';
        let safeSource = src.startsWith('blob:');
        if (src.startsWith('https://')) {{
            try {{
                const host = new URL(src).hostname.toLowerCase();
                safeSource = host === 'muse.ai' || host.endsWith('.muse.ai');
            }} catch (_) {{ safeSource = false; }}
        }}
        if (!safeSource) return JSON.stringify({{ok:false,reason:'unsupported_media_source'}});
        const response = await fetch(src);
        if (!response.ok) return JSON.stringify({{ok:false,reason:'media_fetch_failed'}});
        const blob = await response.blob();
        const mime = (blob.type || video.getAttribute('type') || video.querySelector('source')?.type || '')
            .toLowerCase().split(';')[0];
        if (!['video/mp4','video/webm','video/quicktime'].includes(mime))
            return JSON.stringify({{ok:false,reason:'unsupported_media_type'}});
        if (!blob.size || blob.size > {}) return JSON.stringify({{ok:false,reason:'media_size_limit'}});
        const head = new Uint8Array(await blob.slice(0,16).arrayBuffer());
        const ascii = bytes => String.fromCharCode(...bytes);
        const mp4 = head.length >= 12 && ascii(head.slice(4,8)) === 'ftyp';
        const webm = head.length >= 4 && head[0] === 0x1a && head[1] === 0x45
            && head[2] === 0xdf && head[3] === 0xa3;
        if (!mp4 && !webm) return JSON.stringify({{ok:false,reason:'invalid_video_signature'}});
        window.__agent2apiMuseMedia = {{id:mediaId,blob}};
        return JSON.stringify({{ok:true,mime,size:blob.size}});
    }})()"#,
        serde_json::to_string(&media_id).map_err(|_| "无法生成视频句柄".to_string())?,
        MAX_VIDEO_BYTES
    );
    let evaluated = cdp_command_for_target(port, &target_id, "Runtime.evaluate", json!({
        "expression":expression,"returnByValue":true,"awaitPromise":true
    })).await?;
    let state = evaluated["result"]["value"].as_str()
        .and_then(|value| serde_json::from_str::<Value>(value).ok())
        .unwrap_or_else(|| json!({}));
    if state["ok"] != true {
        return Err(match state["reason"].as_str() {
            Some("video_not_found") => "Muse 页面尚无助手视频附件".to_string(),
            Some("unsupported_media_source") => "Muse 视频来源不受支持".to_string(),
            Some("media_fetch_failed") => "无法从 Muse 页面读取视频".to_string(),
            Some("unsupported_media_type") => "Muse 返回了不支持的视频格式".to_string(),
            Some("media_size_limit") => "视频超过 512 MiB 安全上限".to_string(),
            Some("invalid_video_signature") => "Muse 视频文件签名无效".to_string(),
            _ => "Muse 视频资源准备失败".to_string(),
        });
    }
    let mime = state["mime"].as_str().ok_or_else(|| "视频 MIME 类型缺失".to_string())?;
    let size = state["size"].as_u64().filter(|size| *size > 0 && *size <= MAX_VIDEO_BYTES)
        .ok_or_else(|| "视频长度无效".to_string())?;
    {
        let mut slot = lock_runtime(browser).await?;
        let runtime = slot.as_mut().ok_or_else(|| "Chromium Runtime 已停止".to_string())?;
        let context = runtime.contexts.get_mut(account_key)
            .ok_or_else(|| "Muse BrowserContext 已销毁".to_string())?;
        if context.target_id.as_deref() != Some(target_id.as_str()) {
            return Err("Muse 页面在准备视频期间发生变化".to_string());
        }
        context.media = Some(MediaHandle { id:media_id.clone(), mime:mime.to_string(), size });
    }
    Ok(json!({"media_id":media_id,"mime":mime,"size":size,"chunk_bytes":MAX_CHUNK_BYTES}))
}

pub(super) async fn prepare_latest_image(
    browser: &Mutex<Option<BrowserRuntime>>,
    account_key: &str,
) -> Result<Value, String> {
    if !valid_account_key(account_key) {
        return Err("账号标识格式无效".to_string());
    }
    let (port, target_id) = {
        let mut slot = lock_runtime(browser).await?;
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
        const assistants = [...document.querySelectorAll('div[class*="hatch-agent-bubble-bg"]')];
        const images = assistants.flatMap(node => [...node.querySelectorAll('img')]);
        const image = images[images.length - 1];
        if (!image) return JSON.stringify({{ok:false,reason:'image_not_found'}});
        const src = image.currentSrc || image.src || '';
        let safeSource = src.startsWith('blob:');
        if (src.startsWith('https://')) {{
            try {{
                const host = new URL(src).hostname.toLowerCase();
                safeSource = host === 'muse.ai' || host.endsWith('.muse.ai');
            }} catch (_) {{ safeSource = false; }}
        }}
        if (!safeSource)
            return JSON.stringify({{ok:false,reason:'unsupported_media_source'}});
        const response = await fetch(src);
        if (!response.ok) return JSON.stringify({{ok:false,reason:'media_fetch_failed'}});
        const blob = await response.blob();
        const mime = (blob.type || image.getAttribute('type') || '').toLowerCase().split(';')[0];
        if (!['image/png','image/jpeg','image/webp'].includes(mime))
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
        let mut slot = lock_runtime(browser).await?;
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
        let mut slot = lock_runtime(browser).await?;
        let runtime = slot.as_mut().ok_or_else(|| "Chromium Runtime 尚未启动".to_string())?;
        if !runtime.is_running().await {
            return Err("Chromium Runtime 已停止".to_string());
        }
        let context = runtime.contexts.get_mut(account_key)
            .ok_or_else(|| "Muse BrowserContext 不存在".to_string())?;
        let target_id = context.target_id.clone().ok_or_else(|| "Muse 页面尚未初始化".to_string())?;
        let handle = context.media.clone().ok_or_else(|| "请先准备 Muse 媒体资源".to_string())?;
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
        return Err("浏览器中的媒体资源已失效，请重新准备".to_string());
    }
    let data = state["data"].as_str().filter(|value| !value.is_empty())
        .ok_or_else(|| "媒体分块为空".to_string())?;
    let actual = state["length"].as_u64().ok_or_else(|| "媒体分块长度无效".to_string())?;
    if actual != length {
        return Err("图片分块长度与请求不一致".to_string());
    }
    Ok(json!({
        "media_id":media_id,
        "offset":offset,
        "next_offset":offset+actual,
        "length":actual,
        "mime":handle.mime,
        "total_size":handle.size,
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
        let mut slot = lock_runtime(browser).await?;
        let runtime = slot.as_mut().ok_or_else(|| "Chromium Runtime 尚未启动".to_string())?;
        let context = runtime.contexts.get_mut(account_key)
            .ok_or_else(|| "Muse BrowserContext 不存在".to_string())?;
        let handle = context.media.as_ref().ok_or_else(|| "媒体句柄不存在".to_string())?;
        if handle.id != media_id {
            return Err("媒体句柄与当前账号不匹配".to_string());
        }
        let target = context.target_id.clone().ok_or_else(|| "Muse 页面尚未初始化".to_string())?;
        (runtime.port, target)
    };
    let expression = format!(r#"(() => {{
        if (window.__agent2apiMuseMedia?.id !== {}) return false;
        delete window.__agent2apiMuseMedia;
        return true;
    }})()"#, serde_json::to_string(media_id).map_err(|_| "媒体句柄无效".to_string())?);
    let cleared = cdp_command_for_target(port, &target_id, "Runtime.evaluate", json!({
        "expression":expression,"returnByValue":true
    })).await?;
    if cleared["result"]["value"] != true {
        return Err("浏览器中的媒体资源未能释放".to_string());
    }
    {
        let mut slot = lock_runtime(browser).await?;
        let runtime = slot.as_mut().ok_or_else(|| "Chromium Runtime 已停止".to_string())?;
        let context = runtime.contexts.get_mut(account_key)
            .ok_or_else(|| "Muse BrowserContext 已销毁".to_string())?;
        if context.media.as_ref().is_none_or(|handle| handle.id != media_id) {
            return Err("媒体句柄在清理期间发生变化".to_string());
        }
        context.media = None;
    }
    Ok(json!({"cleared":true}))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn video_cancellation_is_scoped_to_the_active_or_pending_task() {
        assert!(video_cancel_matches(None, Some("task-a"), "task-a"));
        assert!(video_cancel_matches(Some("task-a"), Some("task-a"), "task-a"));
        assert!(!video_cancel_matches(Some("task-b"), Some("task-a"), "task-a"));
        assert!(!video_cancel_matches(Some("task-a"), Some("task-b"), "task-a"));
        assert!(!video_cancel_matches(None, None, "task-a"));
    }

    #[test]
    fn video_request_validation_is_bounded() {
        assert!(validate_video_request("acct-1", "a moving coastline", 6, "16:9").is_ok());
        assert!(validate_video_request("acct-1", " ", 6, "16:9").is_err());
        assert!(validate_video_request("acct-1", "prompt", 0, "16:9").is_err());
        assert!(validate_video_request("acct-1", "prompt", 61, "16:9").is_err());
        assert!(validate_video_request("acct-1", "prompt", 6, "2:1").is_err());
        assert!(validate_video_request("", "prompt", 6, "16:9").is_err());
        assert!(validate_video_request("acct-1", &"x".repeat(32 * 1024), 6, "16:9").is_err());
    }

    #[tokio::test]
    async fn real_chromium_extracts_image_attachment_in_bounded_chunks() {
        let _test_guard = super::super::CHROMIUM_TEST_LOCK.lock().await;
        use super::super::{cdp_command, cdp_command_for_target, ensure_context, find_chromium, start_browser, stop_browser};

        if find_chromium().is_none() {
            assert!(std::env::var_os("MUSE_REQUIRE_CHROMIUM_TEST").is_none(),
                "CI requested a real Chromium media test but no supported browser was found");
            return;
        }

        let browser = Mutex::new(None);
        start_browser(&browser).await.expect("Chromium should start");
        ensure_context(&browser, "media-test", Some("direct://".to_string()))
            .await.expect("isolated media BrowserContext should be created");
        let (port, context_id) = {
            let slot = lock_runtime(&browser).await.expect("Runtime lock should stay available in tests");
            let runtime = slot.as_ref().expect("Chromium runtime");
            (runtime.port, runtime.contexts["media-test"].id.clone())
        };
        let html = r#"<div id="composer">
            <textarea></textarea>
            <input id="reference" type="file" style="display:none">
            <button aria-label="Send">Send</button>
        </div>
        <script>
        document.querySelector('#reference').addEventListener('change', () => {
            const remove = document.createElement('button');
            remove.setAttribute('aria-label','Remove attachment');
            remove.addEventListener('click', () => remove.remove());
            document.querySelector('#composer').appendChild(remove);
        });
        document.querySelector('[aria-label="Send"]').addEventListener('click', () => {
            const bubble = document.createElement('div');
            bubble.className = 'hatch-agent-bubble-bg';
            const attachment = document.createElement('div');
            attachment.setAttribute('data-testid','hatch-chat-attachment-presentation-media');
            if (document.querySelector('textarea').value.includes('Generate a video clip')) {
                bubble.innerText = 'Video generated';
                const video = document.createElement('video');
                const bytes = Uint8Array.from([0,0,0,24,102,116,121,112,105,115,111,109,0,0,2,0]);
                video.src = URL.createObjectURL(new Blob([bytes], {type:'video/mp4'}));
                Object.defineProperty(video, 'readyState', {get:() => 4});
                Object.defineProperty(video, 'videoWidth', {get:() => 1280});
                Object.defineProperty(video, 'videoHeight', {get:() => 720});
                attachment.appendChild(video);
            } else {
                bubble.innerText = 'Image generated';
                const image = document.createElement('img');
                const bytes = Uint8Array.from(atob('iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+/l0sAAAAASUVORK5CYII='), c => c.charCodeAt(0));
                image.src = URL.createObjectURL(new Blob([bytes], {type:'image/png'}));
                attachment.appendChild(image);
            }
            bubble.appendChild(attachment);
            document.body.appendChild(bubble);
        });
        </script>"#;
        let encoded = url::form_urlencoded::byte_serialize(html.as_bytes())
            .collect::<String>().replace('+', "%20");
        let target = cdp_command(port, "Target.createTarget", json!({
            "url":format!("data:text/html;charset=utf-8,{encoded}"),
            "browserContextId":context_id
        })).await.expect("fake media page should be created");
        let target_id = target["targetId"].as_str().expect("page target id").to_string();
        {
            let mut slot = lock_runtime(&browser).await.expect("Runtime lock should stay available in tests");
            slot.as_mut().expect("Chromium runtime")
                .contexts.get_mut("media-test").expect("media context").target_id = Some(target_id.clone());
        }
        cdp_command_for_target(port, &target_id, "Page.enable", json!({}))
            .await.expect("page domain should enable");
        cdp_command_for_target(port, &target_id, "Runtime.enable", json!({}))
            .await.expect("runtime domain should enable");
        let ready_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let ready = cdp_command_for_target(port, &target_id, "Runtime.evaluate", json!({
                "expression":"document.readyState === 'complete' && !!document.querySelector('textarea') && !!document.querySelector('input[type=file]')",
                "returnByValue":true
            })).await.expect("fake composer readiness should be queryable");
            if ready["result"]["value"] == true { break; }
            assert!(tokio::time::Instant::now() < ready_deadline, "fake Muse composer should load");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        use base64::Engine as _;
        let reference = base64::engine::general_purpose::STANDARD
            .decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+/l0sAAAAASUVORK5CYII=")
            .expect("fixture PNG should decode");
        begin_upload(&browser, "media-test", "ref-0", "image/png", reference.len() as u64)
            .await.expect("reference upload should begin");
        let encoded_reference = base64::engine::general_purpose::STANDARD.encode(&reference);
        let written = write_upload_chunk(&browser, "media-test", "ref-0", 0, &encoded_reference)
            .await.expect("reference chunk should write");
        assert_eq!(written["complete"], true);
        let attached = attach_upload(&browser, "media-test", "ref-0")
            .await.expect("reference image should attach through Chromium file input");
        assert_eq!(attached["attached"], true);
        {
            let slot = lock_runtime(&browser).await.expect("Runtime lock should stay available in tests");
            let runtime = slot.as_ref().expect("Chromium runtime");
            let upload = runtime.contexts["media-test"].uploads.get("ref-0")
                .expect("reference file should remain until generation completes");
            assert!(upload.path.exists());
        }

        let prepared = generate_image(&browser, "media-test", "a blue bird on a branch").await
            .expect("image generation flow should submit prompt and prepare the new attachment");
        let media_id = prepared["media_id"].as_str().expect("media id");
        assert_eq!(prepared["mime"], "image/png");
        assert!(prepared["size"].as_u64().unwrap_or(0) > 0);
        let chunk = read_chunk(&browser, "media-test", media_id, 0, MAX_CHUNK_BYTES).await
            .expect("media chunk should be readable");
        assert_eq!(chunk["offset"], 0);
        assert_eq!(chunk["done"], true);
        assert_eq!(chunk["mime"], "image/png");
        assert!(!chunk["data"].as_str().unwrap_or("").is_empty());
        {
            let slot = lock_runtime(&browser).await.expect("Runtime lock should stay available in tests");
            let runtime = slot.as_ref().expect("Chromium runtime");
            assert!(runtime.contexts["media-test"].uploads.is_empty(),
                "reference upload handles should be cleared after generation");
        }
        assert!(read_chunk(&browser, "media-test", "other-account-handle", 0, 32).await.is_err());
        assert!(read_chunk(&browser, "media-test", media_id, prepared["size"].as_u64().unwrap_or(1), 32).await.is_err());
        clear(&browser, "media-test", media_id).await.expect("media handle should clear");

        let video = generate_video(&browser, "media-test", "task-video-1", "a slow ocean wave", 6, "16:9").await
            .expect("video generation should wait for a new assistant video attachment");
        let video_id = video["media_id"].as_str().expect("video media id");
        assert_eq!(video["mime"], "video/mp4");
        assert_eq!(video["size"], 16);
        let video_chunk = read_chunk(&browser, "media-test", video_id, 0, MAX_CHUNK_BYTES).await
            .expect("video chunks should be readable");
        assert_eq!(video_chunk["mime"], "video/mp4");
        assert_eq!(video_chunk["done"], true);
        assert_eq!(video_chunk["length"], 16);

        cdp_command_for_target(port, &target_id, "Runtime.evaluate", json!({
            "expression":r#"(() => {
                const stop = document.createElement('button');
                stop.setAttribute('data-testid','hatch-composer-stop-button');
                stop.addEventListener('click', () => stop.dataset.clicked = 'true');
                document.querySelector('#composer').appendChild(stop);
                return true;
            })()"#,
            "returnByValue":true
        })).await.expect("fake Muse stop control should be added");
        {
            let mut slot = lock_runtime(&browser).await.expect("Runtime lock should stay available in tests");
            let context = slot.as_mut().expect("Chromium runtime")
                .contexts.get_mut("media-test").expect("media context");
            context.active_video_task = Some("task-cancel-1".to_string());
        }
        let cancellation = cancel_video_generation(&browser, "media-test", "task-cancel-1").await
            .expect("account-scoped video stop should be accepted");
        assert_eq!(cancellation["cancel_recorded"], true);
        assert_eq!(cancellation["clicked"], true);
        let clicked = cdp_command_for_target(port, &target_id, "Runtime.evaluate", json!({
            "expression":"document.querySelector('[data-testid=\\\"hatch-composer-stop-button\\\"]').dataset.clicked === 'true'",
            "returnByValue":true
        })).await.expect("stop click should be observable");
        assert_eq!(clicked["result"]["value"], true);
        {
            let mut slot = lock_runtime(&browser).await.expect("Runtime lock should stay available in tests");
            let context = slot.as_mut().expect("Chromium runtime")
                .contexts.get_mut("media-test").expect("media context");
            context.active_video_task = None;
            context.cancel_video_task = None;
        }
        clear(&browser, "media-test", video_id).await.expect("video handle should clear");
        let _ = stop_browser(&browser).await;
    }

    #[test]
    fn chunk_limits_are_bounded_below_native_rpc_envelope() {
        assert_eq!(MAX_CHUNK_BYTES, 48 * 1024);
        assert!(MAX_CHUNK_BYTES * 4 / 3 < 256 * 1024);
        assert_eq!(MAX_MEDIA_BYTES, 32 * 1024 * 1024);
    }

    /// 锁被占用时，Media 上传/读取/清理/视频取消入口都必须经有界锁超时返回，
    /// 错误里不得把锁超时误报成「浏览器已关闭」，槽位也不得被改写。
    ///
    /// 用暂停时钟把 30s 的生产期限确定性推进到期，不真正等待、也不改超时值。
    #[tokio::test(start_paused = true)]
    async fn media_operations_time_out_on_runtime_lock_without_claiming_closure() {
        let browser = Mutex::new(None);
        let guard = browser.lock().await;

        let upload_error = begin_upload(&browser, "acct-1", "upload-1", "image/png", 16)
            .await
            .expect_err("持锁期间上传入口必须锁超时");
        let read_error = read_chunk(&browser, "acct-1", "media-1", 0, 16)
            .await
            .expect_err("持锁期间读取入口必须锁超时");
        let clear_error = clear(&browser, "acct-1", "media-1")
            .await
            .expect_err("持锁期间清理入口必须锁超时");
        let cancel_error = cancel_video_generation(&browser, "acct-1", "task-1")
            .await
            .expect_err("持锁期间视频取消入口必须锁超时");

        for error in [&upload_error, &read_error, &clear_error, &cancel_error] {
            assert!(error.contains("锁超时"), "错误应指明锁等待超时：{error}");
            for wrong in ["已停止", "尚未启动", "已关闭", "未启动"] {
                assert!(
                    !error.contains(wrong),
                    "锁超时不得误报成浏览器状态（{wrong}）：{error}"
                );
            }
        }

        drop(guard);
        // 锁超时路径从未拿到 guard，槽位必须保持原样（句柄 / 状态不被改写）。
        let slot = browser.lock().await;
        assert!(slot.is_none(), "锁超时不得改写 Runtime 槽位或释放句柄");
    }

    /// 锁释放后等待中的 Media 操作必须继续原逻辑（拿到的是「未启动」语义错误，
    /// 而不是锁超时）。
    #[tokio::test]
    async fn media_operation_resumes_after_runtime_lock_is_released() {
        let browser = std::sync::Arc::new(Mutex::new(None::<BrowserRuntime>));
        let guard = browser.lock().await;
        let waiting_browser = browser.clone();
        let mut waiting = tokio::spawn(async move {
            read_chunk(&waiting_browser, "acct-1", "media-1", 0, 16).await
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!waiting.is_finished(), "持锁期间 Media 操作必须在锁上等待");
        drop(guard);

        let outcome = tokio::time::timeout(Duration::from_secs(2), &mut waiting)
            .await
            .expect("锁释放后操作必须有界返回")
            .expect("task 不应 panic");
        let error = outcome.expect_err("空 Runtime 槽位应返回未启动错误");
        assert!(error.contains("尚未启动"), "锁释放后应继续原逻辑：{error}");
        assert!(!error.contains("锁超时"), "锁已释放不应再报超时：{error}");
    }

    /// Media 取消与 Runtime stop 并发：共用同一把有界锁，互不绕过、互不死锁。
    #[tokio::test]
    async fn media_cancel_and_runtime_stop_serialize_without_deadlock() {
        use super::super::stop_browser;

        let browser = std::sync::Arc::new(Mutex::new(None::<BrowserRuntime>));
        let guard = browser.lock().await;
        let cancel_browser = browser.clone();
        let stop_handle = browser.clone();
        let mut cancel = tokio::spawn(async move {
            cancel_video_generation(&cancel_browser, "acct-1", "task-1").await
        });
        let mut stop = tokio::spawn(async move { stop_browser(&stop_handle).await });

        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!cancel.is_finished(), "media cancel 必须等待 Runtime 锁，不能绕过");
        assert!(!stop.is_finished(), "runtime stop 必须与 media 共用同一把锁");
        drop(guard);

        let cancel_outcome = tokio::time::timeout(Duration::from_secs(2), &mut cancel)
            .await
            .expect("锁释放后 media cancel 必须有界返回")
            .expect("cancel task 不应 panic");
        let stop_outcome = tokio::time::timeout(Duration::from_secs(2), &mut stop)
            .await
            .expect("锁释放后 stop 必须有界返回")
            .expect("stop task 不应 panic");

        let cancel_error = cancel_outcome.expect_err("空槽位时 cancel 不得报告成功");
        assert!(cancel_error.contains("尚未启动"), "{cancel_error}");
        let stopped = stop_outcome.expect("空槽位 stop 必须成功");
        assert_eq!(stopped["stopped"], false);
        assert_eq!(stopped["running"], false);
        assert!(browser.lock().await.is_none(), "并发路径不得改写槽位");
    }
}
