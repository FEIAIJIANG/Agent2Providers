//! Durable Muse video task submission and background execution.

use agent2api_wasm_sdk::{self as sdk, json, Error, Result, Value};

const TASKS_HELPER: &str = "agent2api.media-tasks.v1";
const ASSETS_HELPER: &str = "agent2api.media-assets.v1";
const BROWSER_HELPER: &str = "muse.browser.v1";
const ACCOUNT_KEY: &str = "host-bound-account";
const CHUNK_BYTES: u64 = 48 * 1024;
const MAX_VIDEO_BYTES: u64 = 512 * 1024 * 1024;

fn validate_request(prompt: &str, duration: u64, aspect: &str) -> Result<()> {
    if prompt.trim().is_empty() || prompt.len() > 32 * 1024 - 256 {
        return Err(Error::http(400, "视频提示词为空或超过 32 KiB 限制"));
    }
    if !(1..=60).contains(&duration) {
        return Err(Error::http(400, "视频时长必须在 1 至 60 秒之间"));
    }
    if !matches!(aspect, "16:9" | "9:16" | "1:1" | "4:3" | "3:4") {
        return Err(Error::http(400, "视频宽高比不受支持"));
    }
    Ok(())
}

fn has_valid_hatch_session(value: Option<&Value>) -> bool {
    value.and_then(Value::as_str).is_some_and(|cookie| !cookie.trim().is_empty())
}

fn validate_opaque_id(value: Option<&Value>, max_len: usize) -> Option<&str> {
    let value = value?.as_str()?;
    (!value.trim().is_empty() && value == value.trim() && value.len() <= max_len)
        .then_some(value)
}

fn validate_task_id(value: Option<&Value>) -> Option<&str> {
    let value = value?.as_str()?;
    (!value.is_empty() && value == value.trim() && value.len() <= 128).then_some(value)
}

/// Any non-null upstream ID reserves a task for the generic provider poller.
/// Invalid persisted values must fail closed rather than trigger local resubmission.
fn has_upstream_task_binding(task: &Value) -> bool {
    task.get("upstream_task_id").is_some_and(|value| !value.is_null())
}

fn validate_idempotency_key(value: Option<&Value>) -> Result<Option<&str>> {
    match value {
        None => Ok(None),
        Some(value) => value.as_str()
            .filter(|key| !key.is_empty() && *key == key.trim() && key.len() <= 256)
            .map(Some)
            .ok_or_else(|| Error::http(400, "视频任务幂等键无效")),
    }
}

fn account_record() -> Result<Value> {
    let record = sdk::account()?;
    if record["provider"].as_str() != Some("muse") || sdk::account_disabled(&record) {
        return Err(Error::http(409, "Muse 账号已停用或归属发生变化"));
    }
    let cookies = record["secret"]["cookies"].as_object()
        .ok_or_else(|| Error::http(400, "Muse 账号缺少 Cookie 数据"))?;
    if !has_valid_hatch_session(cookies.get("hatch_sess")) {
        return Err(Error::http(400, "Muse 账号缺少有效的 hatch_sess"));
    }
    Ok(record)
}

/// Queue a task and return immediately; the host's account-scoped maintenance worker executes it.
pub fn create(params: &Value) -> Result<Value> {
    let prompt = params["payload"]["prompt"].as_str().unwrap_or("");
    let duration = match params["payload"].get("duration_seconds") {
        Some(value) => value.as_u64().ok_or_else(|| Error::http(400, "视频时长必须是整数"))?,
        None => 8,
    };
    let aspect = match params["payload"].get("aspect_ratio") {
        Some(value) => value.as_str().ok_or_else(|| Error::http(400, "视频宽高比必须是文本"))?,
        None => "16:9",
    };
    validate_request(prompt, duration, aspect)?;
    let _lock = sdk::AccountLock::acquire()?;
    let _record = account_record()?;
    let idempotency_key = validate_idempotency_key(params["payload"].get("idempotency_key"))?;
    let mut payload = json!({
        "media_kind":"video",
        "request":{
            "prompt":prompt.trim(),
            "duration_seconds":duration,
            "aspect_ratio":aspect
        }
    });
    if let Some(key) = idempotency_key {
        payload["idempotency_key"] = json!(key);
    }
    let task = sdk::native_call(TASKS_HELPER, "task.create", payload)?;
    Ok(json!({
        "task_id":task["task_id"],
        "status":task["status"],
        "created_at":task["created_at"],
        "message":"视频任务已进入队列；后台工作器将按账号隔离执行"
    }))
}

fn get_task(task_id: &str) -> Result<Value> {
    sdk::native_call(TASKS_HELPER, "task.get", json!({"task_id":task_id}))
}

fn advance(task: &Value, status: &str, error_code: Option<&str>, error_message: Option<&str>) -> Result<Value> {
    let mut payload = json!({
        "task_id":task["task_id"],
        "revision":task["revision"],
        "status":status
    });
    if let Some(code) = error_code { payload["error_code"] = json!(code); }
    if let Some(message) = error_message { payload["error_message"] = json!(message); }
    sdk::native_call(TASKS_HELPER, "task.advance", payload)
}

fn clear_video(media_id: &str) {
    let _ = sdk::native_call(BROWSER_HELPER, "media.clear", json!({
        "account_key":ACCOUNT_KEY,
        "media_id":media_id
    }));
}

fn canceled(task_id: &str) -> Result<bool> {
    let task = get_task(task_id)?;
    if task["cancel_requested"] != true { return Ok(false); }
    if !matches!(task["status"].as_str(), Some("cancel_pending")) { return Ok(false); }
    let _ = advance(&task, "canceled", None, None)?;
    Ok(true)
}

/// Ask the isolated Muse Runtime to stop the current generation for this account.
/// The durable task must already be in cancel_pending state; otherwise no browser action runs.
pub fn cancel_active(params: &Value) -> Result<Value> {
    let task_id = validate_task_id(params["payload"].get("task_id"))
        .ok_or_else(|| Error::http(400, "视频任务 ID 无效"))?;
    let task = get_task(task_id)?;
    if task["cancel_requested"] != true || task["status"] != "cancel_pending" {
        return Err(Error::http(409, "视频任务当前没有待确认的取消请求"));
    }
    let result = sdk::native_call(BROWSER_HELPER, "media.cancel_video_generation", json!({
        "account_key":ACCOUNT_KEY,
        "task_id":task_id
    }))?;
    if result["cancel_recorded"] != true {
        return Err(Error::http(409, "Muse Runtime 未能登记当前任务的取消请求"));
    }
    Ok(cancel_response(task_id, result["clicked"] == true))
}

fn cancel_response(task_id: &str, stop_clicked: bool) -> Value {
    json!({
        "task_id":task_id,
        "status":"cancel_pending",
        "cancel_recorded":true,
        "stop_clicked":stop_clicked,
        "message":if stop_clicked {
            "已向当前账号的 Muse 生成页面发送停止操作；任务将在工作器确认停止后进入终态"
        } else {
            "取消请求已持久登记，但当前页面尚未确认停止按钮；工作器会在安全边界检查取消状态"
        }
    })
}

fn browser_session() -> Result<()> {
    let record = account_record()?;
    let cookies = &record["secret"]["cookies"];
    let expires = record["secret"]["cookies_exp"].as_object().cloned().unwrap_or_default();
    let runtime = sdk::native_call(BROWSER_HELPER, "runtime.check", json!({}))?;
    if runtime["available"] != true {
        return Err(Error::http(503, "未找到可用的 Chromium/Chrome Runtime"));
    }
    sdk::native_call(BROWSER_HELPER, "browser.start", json!({}))?;
    sdk::native_call(BROWSER_HELPER, "context.ensure", json!({"account_key":ACCOUNT_KEY}))?;
    sdk::native_call(BROWSER_HELPER, "context.set_cookies", json!({
        "account_key":ACCOUNT_KEY,
        "cookies":cookies,
        "expires":expires
    }))?;
    let verified = sdk::native_call(BROWSER_HELPER, "session.verify", json!({"account_key":ACCOUNT_KEY}))?;
    match verified["status"].as_str() {
        Some("authenticated") => Ok(()),
        Some("logged_out") => Err(Error::http(401, "Muse Cookie 已失效，请重新导入登录凭据")),
        _ => Err(Error::http(503, "Muse 登录状态暂时无法确认；未发送视频生成请求")),
    }
}

fn validate_video_size(size: u64) -> Result<()> {
    if size == 0 || size > MAX_VIDEO_BYTES {
        return Err(Error::http(413, "视频超过 512 MiB 的宿主持久化上传上限"));
    }
    Ok(())
}

fn validate_video_signature(mime: &str, bytes: &[u8]) -> Result<()> {
    let valid = match mime {
        "video/mp4" => bytes.len() >= 12 && &bytes[4..8] == b"ftyp",
        "video/webm" => bytes.starts_with(&[0x1A, 0x45, 0xDF, 0xA3]),
        _ => false,
    };
    if !valid {
        return Err(Error::http(502, "视频文件头与声明的 MP4/WebM 格式不匹配"));
    }
    Ok(())
}

fn validate_video_chunk(
    chunk: &Value,
    media_id: &str,
    mime: &str,
    offset: u64,
    requested: u64,
    total: u64,
) -> Result<(String, u64)> {
    use base64::Engine as _;

    let data = chunk["data"].as_str()
        .filter(|value| !value.is_empty() && value.len() <= 64 * 1024)
        .ok_or_else(|| Error::http(502, "Muse 视频分片无效"))?;
    let decoded = base64::engine::general_purpose::STANDARD.decode(data)
        .map_err(|_| Error::http(502, "Muse 视频分片 Base64 无效"))?;
    let length = u64::try_from(decoded.len())
        .map_err(|_| Error::http(502, "Muse 视频分片长度无效"))?;
    let next = offset.saturating_add(length);
    if offset == 0 {
        validate_video_signature(mime, &decoded)?;
    }
    if length == 0
        || length > requested
        || next > total
        || chunk["media_id"].as_str() != Some(media_id)
        || chunk["mime"].as_str() != Some(mime)
        || chunk["offset"].as_u64() != Some(offset)
        || chunk["length"].as_u64() != Some(length)
        || chunk["next_offset"].as_u64() != Some(next)
        || chunk["total_size"].as_u64() != Some(total)
        || chunk["done"] != (next == total)
    {
        return Err(Error::http(502, "Muse 视频分片元数据、顺序或长度校验失败"));
    }
    Ok((data.to_string(), next))
}

fn upload_video(task_id: &str, media: &Value) -> Result<String> {
    let media_id = validate_opaque_id(media.get("media_id"), 128)
        .ok_or_else(|| Error::http(502, "Muse 未返回有效视频句柄"))?;
    let mime = media["mime"].as_str().unwrap_or("");
    let size = media["size"].as_u64()
        .ok_or_else(|| Error::http(502, "Muse 未返回有效视频文件大小"))?;
    validate_video_size(size)?;
    if !matches!(mime, "video/mp4" | "video/webm") {
        return Err(Error::http(502, "Muse 返回了不支持的视频格式"));
    }

    let mut created_resource: Option<String> = None;
    let result = (|| -> Result<String> {
        let begun = sdk::native_call(ASSETS_HELPER, "media.asset.begin", json!({
            "task_id":task_id,
            "kind":"video",
            "mime":mime
        }))?;
        let resource_id = validate_opaque_id(begun.get("resource_id"), 128)
            .ok_or_else(|| Error::http(502, "宿主未返回视频资源 ID"))?
            .to_string();
        created_resource = Some(resource_id.clone());
        if begun["offset"].as_u64() != Some(0) || begun["mime"].as_str() != Some(mime) {
            return Err(Error::http(502, "宿主视频资源初始化状态与请求不一致"));
        }
        let mut offset = 0u64;
        while offset < size {
            if canceled(task_id)? {
                return Err(Error::http(409, "视频任务已取消；已丢弃未完成的输出"));
            }
            let length = CHUNK_BYTES.min(size - offset);
            let chunk = sdk::native_call(BROWSER_HELPER, "media.read_chunk", json!({
                "account_key":ACCOUNT_KEY,
                "media_id":media_id,
                "offset":offset,
                "length":length
            }))?;
            let (data, next) = validate_video_chunk(&chunk, media_id, mime, offset, length, size)?;
            let appended = sdk::native_call(ASSETS_HELPER, "media.asset.append", json!({
                "resource_id":resource_id,
                "offset":offset,
                "data":data
            }))?;
            if appended["next_offset"].as_u64() != Some(next) {
                return Err(Error::http(502, "宿主视频上传确认偏移与已校验分片不一致"));
            }
            offset = next;
        }
        if canceled(task_id)? {
            return Err(Error::http(409, "视频任务已取消；已丢弃输出文件"));
        }
        let sealed = sdk::native_call(ASSETS_HELPER, "media.asset.seal", json!({"resource_id":resource_id}))?;
        if sealed["state"] != "sealed" || sealed["task_id"].as_str() != Some(task_id) {
            return Err(Error::http(502, "宿主视频资源封存或任务归属验证失败"));
        }
        Ok(resource_id)
    })();

    if let Err(error) = &result {
        if let Ok(latest) = get_task(task_id) {
            if latest["status"] == "processing" {
                let _ = advance(&latest, "failed", Some("video_persist_failed"), Some(error.message.as_str()));
            } else if latest["status"] == "cancel_pending" {
                let _ = advance(&latest, "canceled", None, None);
            }
        }
        if let Some(resource_id) = created_resource {
            // Mark the task terminal before deleting the partial asset so the
            // asset store preserves the more useful failure/cancellation reason.
            let _ = sdk::native_call(ASSETS_HELPER, "media.asset.delete", json!({"resource_id":resource_id}));
        }
    }
    clear_video(media_id);
    result
}

fn process_task(task: &Value) -> Result<bool> {
    let task_id = validate_task_id(task.get("task_id"))
        .ok_or_else(|| Error::http(502, "视频任务缺少有效的宿主任务 ID"))?;
    // Tasks with any persisted upstream binding belong to a provider poller,
    // not this local Chromium worker. Treat malformed non-null values as bound
    // too: falling through could submit a second browser job for a task whose
    // upstream identity is corrupt or was written by another worker.
    if has_upstream_task_binding(task) { return Ok(true); }
    if task["status"] == "cancel_pending" {
        if task["poll_attempts"].as_u64().unwrap_or(0) == 0 {
            let _ = advance(task, "canceled", None, None)?;
            return Ok(true);
        }
        let _ = advance(task, "failed", Some("cancel_unconfirmed"),
            Some("任务已在执行期间请求取消，但浏览器操作无法中断；未重发生成请求"))?;
        return Ok(false);
    }
    if task["status"] == "processing" {
        let _ = advance(task, "failed", Some("worker_interrupted"),
            Some("视频任务执行期间工作器中断；为避免重复扣费，没有重新提交 Muse 生成请求"))?;
        return Ok(false);
    }
    if task["status"] != "queued" { return Ok(true); }
    let request = &task["request"];
    let prompt = request["prompt"].as_str().unwrap_or("");
    let duration = request["duration_seconds"].as_u64().unwrap_or(0);
    let aspect = request["aspect_ratio"].as_str().unwrap_or("");
    validate_request(prompt, duration, aspect)?;
    if task["cancel_requested"] == true {
        let _ = advance(task, "canceled", None, None)?;
        return Ok(true);
    }
    let _processing = advance(task, "processing", None, None)?;
    if canceled(task_id)? { return Ok(true); }
    let generated = (|| -> Result<Value> {
        browser_session()?;
        if canceled(task_id)? {
            return Err(Error::http(409, "视频任务在浏览器会话准备期间收到取消请求"));
        }
        sdk::native_call(BROWSER_HELPER, "media.generate_video", json!({
            "account_key":ACCOUNT_KEY,
            "task_id":task_id,
            "prompt":prompt,
            "duration_seconds":duration,
            "aspect_ratio":aspect
        }))
    })();
    let media = match generated {
        Ok(value) => value,
        Err(error) => {
            if let Ok(latest) = get_task(task_id) {
                if latest["status"] == "cancel_pending" {
                    let _ = advance(&latest, "canceled", None, None);
                    return Ok(true);
                }
                let _ = advance(&latest, "failed", Some("video_generation_failed"), Some(error.message.as_str()));
            }
            return Err(error);
        }
    };
    let latest = get_task(task_id)?;
    if latest["cancel_requested"] == true {
        if latest["status"] == "cancel_pending" { let _ = advance(&latest, "canceled", None, None)?; }
        if let Some(id) = media["media_id"].as_str() { clear_video(id); }
        return Ok(true);
    }
    let current = get_task(task_id)?;
    if current["status"] == "cancel_pending" {
        let _ = advance(&current, "canceled", None, None)?;
        if let Some(id) = media["media_id"].as_str() { clear_video(id); }
        return Ok(true);
    }
    let _resource_id = match upload_video(task_id, &media) {
        Ok(resource_id) => resource_id,
        Err(error) => {
            if let Some(id) = media["media_id"].as_str() { clear_video(id); }
            if let Ok(latest) = get_task(task_id) {
                if latest["status"] == "processing" || latest["status"] == "cancel_pending" {
                    let status = if latest["status"] == "cancel_pending" { "canceled" } else { "failed" };
                    let code = if status == "canceled" { None } else { Some("video_persist_failed") };
                    let message = if status == "canceled" { None } else { Some(error.message.as_str()) };
                    let _ = advance(&latest, status, code, message);
                }
            }
            return Err(error);
        }
    };
    // The host seals the file first, then CAS-advances its associated task to completed.
    let current = get_task(task_id)?;
    if current["status"] != "completed" {
        if current["status"] == "cancel_pending" {
            let _ = advance(&current, "canceled", None, None)?;
            return Ok(true);
        }
        return Err(Error::http(502, "视频任务封存后没有进入 completed 状态"));
    }
    Ok(true)
}

/// Called by the account-scoped scheduled worker; it never replays a processing task after restart.
pub fn run_worker() -> Result<Value> {
    let _lock = sdk::AccountLock::acquire()?;
    // One request body can be up to 32 KiB; keep the helper response comfortably
    // below the 256 KiB native-call envelope and process one task per lease.
    let response = sdk::native_call(TASKS_HELPER, "task.list_recoverable", json!({
        "limit":1,
        "media_kind":"video"
    }))?;
    let items = response["data"].as_array().cloned().unwrap_or_default();
    let mut processed = 0usize;
    let mut failed = 0usize;
    // Process one oldest task per scheduled invocation. Video generation and
    // chunked persistence can be long-running; this keeps each scheduler lease bounded.
    if let Some(task) = items.iter().find(|task| task["media_kind"] == "video") {
        match process_task(task) {
            Ok(true) => processed += 1,
            Ok(false) => failed += 1,
            Err(_) => failed += 1,
        }
    }
    Ok(json!({"processed":processed,"failed":failed,"checked":items.len()}))
}


#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_video_chunks_and_rejects_metadata_or_payload_mismatch() {
        use base64::Engine as _;
        let fixture = b"\x00\x00\x00\x18ftypisom";
        let encoded = base64::engine::general_purpose::STANDARD.encode(fixture);
        let valid = json!({
            "media_id":"media-1",
            "mime":"video/mp4",
            "offset":0,
            "next_offset":12,
            "length":12,
            "total_size":12,
            "done":true,
            "data":encoded
        });
        let (data, next) = validate_video_chunk(&valid, "media-1", "video/mp4", 0, 12, 12)
            .expect("valid video chunk");
        assert_eq!(data, encoded);
        assert_eq!(next, 12);

        let mut wrong_offset = valid.clone();
        wrong_offset["offset"] = json!(1);
        assert!(validate_video_chunk(&wrong_offset, "media-1", "video/mp4", 0, 12, 12).is_err());

        let mut wrong_mime = valid.clone();
        wrong_mime["mime"] = json!("video/webm");
        assert!(validate_video_chunk(&wrong_mime, "media-1", "video/mp4", 0, 12, 12).is_err());

        let mut wrong_total = valid.clone();
        wrong_total["total_size"] = json!(6);
        assert!(validate_video_chunk(&wrong_total, "media-1", "video/mp4", 0, 12, 12).is_err());

        let mut wrong_length = valid.clone();
        wrong_length["length"] = json!(4);
        assert!(validate_video_chunk(&wrong_length, "media-1", "video/mp4", 0, 12, 12).is_err());

        let mut wrong_data = valid.clone();
        wrong_data["data"] = json!("not-base64!");
        assert!(validate_video_chunk(&wrong_data, "media-1", "video/mp4", 0, 12, 12).is_err());

        let mut wrong_media = valid.clone();
        wrong_media["media_id"] = json!("another-resource");
        assert!(validate_video_chunk(&wrong_media, "media-1", "video/mp4", 0, 12, 12).is_err());

        let mut empty_data = valid.clone();
        empty_data["data"] = json!("");
        assert!(validate_video_chunk(&empty_data, "media-1", "video/mp4", 0, 12, 12).is_err());

        let mut oversized_encoded = valid.clone();
        oversized_encoded["data"] = json!("A".repeat(64 * 1024 + 4));
        assert!(validate_video_chunk(&oversized_encoded, "media-1", "video/mp4", 0, 12, 12).is_err());

        assert!(validate_video_chunk(&valid, "media-1", "video/mp4", 0, 11, 12).is_err());
    }

    #[test]
    fn cancel_response_distinguishes_recorded_intent_from_stop_confirmation() {
        let stopped = cancel_response("task-1", true);
        assert_eq!(stopped["cancel_recorded"], true);
        assert_eq!(stopped["stop_clicked"], true);
        assert!(stopped["message"].as_str().unwrap_or("").contains("发送停止操作"));

        let pending = cancel_response("task-2", false);
        assert_eq!(pending["cancel_recorded"], true);
        assert_eq!(pending["stop_clicked"], false);
        assert!(pending["message"].as_str().unwrap_or("").contains("尚未确认停止按钮"));
    }

    #[test]
    fn accepts_video_sizes_through_native_runtime_limit() {
        assert!(validate_video_size(1).is_ok());
        assert!(validate_video_size(MAX_VIDEO_BYTES).is_ok());
        assert_eq!(validate_video_size(MAX_VIDEO_BYTES + 1).unwrap_err().status, Some(413));
        assert_eq!(validate_video_size(0).unwrap_err().status, Some(413));
    }

    #[test]
    fn rejects_mismatched_video_file_signatures() {
        assert!(validate_video_signature("video/mp4", b"\x00\x00\x00\x18ftypisom").is_ok());
        assert!(validate_video_signature("video/webm", &[0x1A, 0x45, 0xDF, 0xA3, 0x00]).is_ok());
        assert!(validate_video_signature("video/mp4", b"not a video file").is_err());
        assert!(validate_video_signature("video/mp4", b"1234fty").is_err());
        assert!(validate_video_signature("video/mp4", b"1234ftyp").is_err());
        assert!(validate_video_signature("video/webm", b"\x00\x00\x00\x18ftypisom").is_err());
        assert!(validate_video_signature("video/unknown", b"anything").is_err());
    }

    #[test]
    fn media_and_resource_handles_must_be_trimmed_bounded_text() {
        assert_eq!(validate_opaque_id(Some(&json!("media-1")), 128), Some("media-1"));
        assert_eq!(validate_opaque_id(Some(&json!("x".repeat(128))), 128).map(str::len), Some(128));
        assert_eq!(validate_opaque_id(None, 128), None);
        assert_eq!(validate_opaque_id(Some(&json!(null)), 128), None);
        assert_eq!(validate_opaque_id(Some(&json!(42)), 128), None);
        assert_eq!(validate_opaque_id(Some(&json!("")), 128), None);
        assert_eq!(validate_opaque_id(Some(&json!("   ")), 128), None);
        assert_eq!(validate_opaque_id(Some(&json!(" media-1")), 128), None);
        assert_eq!(validate_opaque_id(Some(&json!("media-1 ")), 128), None);
        assert_eq!(validate_opaque_id(Some(&json!("x".repeat(129))), 128), None);
    }

    #[test]
    fn hatch_session_cookie_must_be_nonempty_text() {
        assert!(has_valid_hatch_session(Some(&json!("session-cookie"))));
        assert!(!has_valid_hatch_session(None));
        assert!(!has_valid_hatch_session(Some(&json!(null))));
        assert!(!has_valid_hatch_session(Some(&json!(123))));
        assert!(!has_valid_hatch_session(Some(&json!(""))));
        assert!(!has_valid_hatch_session(Some(&json!("   "))));
    }

    #[test]
    fn any_non_null_upstream_binding_prevents_local_resubmission() {
        assert!(!has_upstream_task_binding(&json!({"task_id":"t-1"})));
        assert!(!has_upstream_task_binding(&json!({"upstream_task_id":null})));
        assert!(has_upstream_task_binding(&json!({"upstream_task_id":"remote-1"})));
        assert!(has_upstream_task_binding(&json!({"upstream_task_id":""})));
        assert!(has_upstream_task_binding(&json!({"upstream_task_id":"  " })));
        assert!(has_upstream_task_binding(&json!({"upstream_task_id":123})));
        assert!(has_upstream_task_binding(&json!({"upstream_task_id":{}})));
    }

    #[test]
    fn task_ids_must_be_nonempty_trimmed_text_within_limit() {
        assert_eq!(validate_task_id(Some(&json!("host-task-1"))), Some("host-task-1"));
        assert_eq!(validate_task_id(None), None);
        assert_eq!(validate_task_id(Some(&json!(null))), None);
        assert_eq!(validate_task_id(Some(&json!(42))), None);
        assert_eq!(validate_task_id(Some(&json!(""))), None);
        assert_eq!(validate_task_id(Some(&json!("   "))), None);
        assert_eq!(validate_task_id(Some(&json!(" host-task-1"))), None);
        assert_eq!(validate_task_id(Some(&json!("host-task-1 "))), None);
        assert_eq!(validate_task_id(Some(&json!("x".repeat(129)))), None);
        assert_eq!(validate_task_id(Some(&json!("x".repeat(128)))).map(str::len), Some(128));
    }

    #[test]
    fn idempotency_key_must_be_nonempty_trimmed_text_within_limit() {
        assert_eq!(validate_idempotency_key(None).unwrap(), None);
        assert_eq!(
            validate_idempotency_key(Some(&json!("client-request-1"))).unwrap(),
            Some("client-request-1")
        );
        assert!(validate_idempotency_key(Some(&json!(""))).is_err());
        assert!(validate_idempotency_key(Some(&json!("   "))).is_err());
        assert!(validate_idempotency_key(Some(&json!(" client-request-1"))).is_err());
        assert!(validate_idempotency_key(Some(&json!("client-request-1 "))).is_err());
        assert!(validate_idempotency_key(Some(&json!("x".repeat(257)))).is_err());
        assert!(validate_idempotency_key(Some(&json!(123))).is_err());
    }

    #[test]
    fn validates_supported_video_requests_and_bounds() {
        assert!(validate_request("cinematic city at dusk", 8, "16:9").is_ok());
        assert!(validate_request("portrait clip", 12, "9:16").is_ok());
        assert!(validate_request("", 8, "16:9").is_err());
        assert!(validate_request("clip", 0, "16:9").is_err());
        assert!(validate_request("clip", 61, "16:9").is_err());
        assert!(validate_request("clip", 8, "2:1").is_err());
        assert!(validate_request(&"x".repeat(32 * 1024), 8, "16:9").is_err());
    }
}
