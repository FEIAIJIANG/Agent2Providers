//! Provider 作者用的异步视频任务响应构造器。
//!
//! 网关与插件的线上契约定义在 `agent2api_provider_protocol::video`。这里只做
//! 「把合法结果/错误封装成标准响应」的薄封装：插件不自己拼状态字符串，也不
//! 把上游错误原文塞回网关，避免错误分类在几十个 provider 里各自漂移。

use agent2api_provider_protocol as proto;
use serde_json::Value;

pub use proto::video as contract;
pub use proto::video::{
    validated_upstream_task_id, VideoChunk, VideoChunkRequest, VideoTaskCapabilities,
    VideoTaskError, VideoTaskErrorClass, VideoTaskSnapshot, VideoTaskStatus, VideoTaskSubmission,
};

/// 能力缺失：走 SDK 既有的 UNSUPPORTED 通道，由网关在调度前/调用后统一拦截。
pub fn unsupported_capability(capability: &str) -> String {
    crate::provider::unsupported(format!("缺少视频任务能力：{capability}"))
}

/// 把分类错误转成控制面错误信封。message 只发净化后的 code，不泄漏上游正文。
pub fn error_message(error: &VideoTaskError) -> String {
    if error.class == VideoTaskErrorClass::Capability {
        return unsupported_capability(&error.code);
    }
    crate::control_error(
        error.class.http_status(),
        error.code.clone(),
        Some(error.code.clone()),
        None,
    )
}

/// 提交成功响应：`upstream_task_id` 必须是 provider 侧按宿主 task_id 幂等保存的 ID。
pub fn submission(upstream_task_id: &str) -> Result<Value, String> {
    match VideoTaskSubmission::from_value(&serde_json::json!({
        "upstream_task_id": upstream_task_id,
    })) {
        Ok(result) => Ok(result.to_value()),
        Err(error) => Err(error_message(&error)),
    }
}

/// 轮询快照：completed 必须同时提供可下载 MIME 与总字节数。
pub fn snapshot(
    status: VideoTaskStatus,
    upstream_task_id: Option<&str>,
    mime_type: Option<&str>,
    total_size: Option<u64>,
) -> Result<Value, String> {
    let mut value = serde_json::json!({ "status": status.as_str() });
    if let Some(id) = upstream_task_id { value["upstream_task_id"] = Value::String(id.to_owned()); }
    if let Some(mime) = mime_type { value["mime_type"] = Value::String(mime.to_owned()); }
    if let Some(size) = total_size { value["total_size"] = Value::from(size); }
    match VideoTaskSnapshot::from_value(&value) {
        Ok(_) => Ok(value),
        Err(error) => Err(error_message(&error)),
    }
}

/// 视频分片：Base64 编码由调用方提供，本函数只做契约校验。
pub fn chunk(offset: u64, total_size: u64, mime_type: &str, data_base64: &str) -> Result<Value, String> {
    let value = serde_json::json!({
        "offset": offset,
        "total_size": total_size,
        "mime_type": mime_type,
        "data": data_base64,
    });
    match VideoChunk::from_value(&value) {
        Ok(_) => Ok(value),
        Err(error) => Err(error_message(&error)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn submission_helper_validates_ids_and_reports_classified_errors() {
        assert_eq!(submission("remote-1").unwrap()["upstream_task_id"], "remote-1");
        assert!(submission(" remote-1").is_err());
        assert!(submission("").is_err());
        let error = error_message(&VideoTaskError::transient("upstream_timeout"));
        assert!(error.starts_with("CONTROL_ERROR:"));
        assert!(unsupported_capability("supports_video_task_polling").starts_with("UNSUPPORTED:"));
    }

    #[test]
    fn snapshot_helper_requires_valid_completed_output() {
        assert!(snapshot(VideoTaskStatus::Processing, Some("r-1"), None, None).is_ok());
        assert!(snapshot(
            VideoTaskStatus::Completed, Some("r-1"), Some("video/mp4"), Some(1024),
        ).is_ok());
        assert!(snapshot(VideoTaskStatus::Completed, Some("r-1"), Some("video/mp4"), Some(4)).is_err());
        assert!(snapshot(VideoTaskStatus::Completed, Some("r-1"), Some("image/png"), Some(1024)).is_err());
    }

    #[test]
    fn chunk_helper_rejects_oversized_or_invalid_payloads() {
        assert!(chunk(0, 1024, "video/mp4", "QUJD").is_ok());
        assert!(chunk(1024, 1024, "video/mp4", "QUJD").is_err());
        assert!(chunk(0, 1024, "video/mp4", "!!!").is_err());
        assert!(chunk(0, 1024, "video/mp4", &"A".repeat(65 * 1024)).is_err());
    }
}
