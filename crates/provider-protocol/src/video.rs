//! Provider-neutral asynchronous video task contract (`media.tasks.v1`).
//!
//! 这个文件是**网关与插件共同编译的线上契约**，不是某个 provider 的实现细节。
//! 网关只认这里定义的方法名、状态、错误分类与字段形状；任何 provider 都通过
//! 声明模型能力 + 实现这四个标准动作接入，Muse 没有特殊通道。
//!
//! 网关侧对应实现在 Agent2API 的 `core/video_task_contract.rs`（网关依赖的
//! 协议 crate 按 tag 发布，不能引用未发布的本地版本；两侧 JSON 形状必须一致）。

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// 提交异步视频任务。入参携带宿主 `task_id` 与同值 `idempotency_key`。
pub const METHOD_GENERATE_VIDEO: &str = "media.generate_video";
/// 按已保存的上游任务 ID 查询状态；**不得**发起新的生成。
pub const METHOD_POLL_VIDEO: &str = "media.poll_video_generation";
/// 取消已提交的上游任务。
pub const METHOD_CANCEL_VIDEO: &str = "media.cancel_video_generation";
/// 按 offset/length 读取一段 Base64 编码的视频字节。
pub const METHOD_READ_VIDEO_CHUNK: &str = "media.read_video_generation_chunk";

pub const MAX_UPSTREAM_TASK_ID_BYTES: usize = 512;
pub const MAX_CHUNK_BYTES: u64 = 48 * 1024;
pub const MAX_VIDEO_BYTES: u64 = 2 * 1024 * 1024 * 1024;

/// 通用任务状态。宿主持久化状态与 provider 上报状态共用同一套词表。
///
/// `Submitting` / `Submitted` 是提交阶段的两侧视图：宿主在调用 provider 前
/// 记录 `submitting`，provider 成功返回后宿主绑定上游 ID 并进入 `processing`；
/// provider 可以回报 `submitted` 表示上游已受理但尚未开始生成。
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VideoTaskStatus {
    Queued,
    Submitting,
    Submitted,
    Processing,
    Completed,
    Failed,
    CancelPending,
    Canceled,
}

impl VideoTaskStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Submitting => "submitting",
            Self::Submitted => "submitted",
            Self::Processing => "processing",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::CancelPending => "cancel_pending",
            Self::Canceled => "canceled",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value.trim() {
            "queued" => Some(Self::Queued),
            "submitting" => Some(Self::Submitting),
            "submitted" => Some(Self::Submitted),
            "processing" => Some(Self::Processing),
            "completed" | "succeeded" | "success" => Some(Self::Completed),
            "failed" => Some(Self::Failed),
            "cancel_pending" | "canceling" | "cancelling" => Some(Self::CancelPending),
            "canceled" | "cancelled" => Some(Self::Canceled),
            _ => None,
        }
    }

    pub fn terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Failed | Self::Canceled)
    }

    /// 未知 provider 状态只能保守地映射成 processing，绝不能当成完成。
    pub fn from_unknown_provider_state() -> Self {
        Self::Processing
    }
}

/// 错误分类决定宿主是否允许重试；消息正文永远不进任务视图。
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VideoTaskErrorClass {
    /// 模型或 provider 未声明该能力；调度前拒绝，不调用上游。
    Capability,
    /// 瞬时错误（超时、限流、上游暂时不可用）；允许后续轮询/重试。
    Retryable,
    /// 确定性失败（请求无效、上游拒绝）；进入终态，不自动重试。
    Permanent,
    /// provider 返回了残缺或自相矛盾的数据；不允许把它解释成成功。
    Protocol,
}

impl VideoTaskErrorClass {
    pub fn retryable(self) -> bool {
        matches!(self, Self::Retryable)
    }

    /// 对应控制面 HTTP 状态；仅用于生成 `control_error` 信封。
    pub fn http_status(self) -> i32 {
        match self {
            Self::Capability => 501,
            Self::Retryable => 503,
            Self::Permanent => 400,
            Self::Protocol => 502,
        }
    }
}

/// 经过净化的视频任务错误。code 只保留安全字符，message 仅用于宿主日志。
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VideoTaskError {
    pub code: String,
    pub class: VideoTaskErrorClass,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

impl VideoTaskError {
    pub fn new(class: VideoTaskErrorClass, code: impl Into<String>, message: Option<String>) -> Self {
        Self { code: sanitize_code(code), class, message }
    }

    pub fn capability(capability: &str) -> Self {
        Self::new(
            VideoTaskErrorClass::Capability,
            format!("video_capability_missing_{capability}"),
            Some(format!("模型未声明视频任务能力：{capability}")),
        )
    }

    /// 构造一个瞬时错误（名称避免与 `retryable()` 查询方法冲突）。
    pub fn transient(code: &str) -> Self {
        Self::new(VideoTaskErrorClass::Retryable, code, None)
    }

    pub fn permanent(code: &str) -> Self {
        Self::new(VideoTaskErrorClass::Permanent, code, None)
    }

    pub fn protocol(code: &str) -> Self {
        Self::new(VideoTaskErrorClass::Protocol, code, None)
    }

    pub fn retryable(&self) -> bool {
        self.class.retryable()
    }

    /// Provider 返回的错误形状：`{"error":{"class":"retryable","code":"...","message":"..."}}`。
    /// 也兼容扁平的 `{"class":...,"code":...}`。未知 class 一律按 Protocol 处理。
    pub fn from_value(value: &Value) -> Option<Self> {
        let error = value.get("error").unwrap_or(value);
        let code = error.get("code")?.as_str()?;
        let class = match error.get("class").and_then(Value::as_str) {
            Some("capability") => VideoTaskErrorClass::Capability,
            Some("retryable") => VideoTaskErrorClass::Retryable,
            Some("permanent") => VideoTaskErrorClass::Permanent,
            Some("protocol") => VideoTaskErrorClass::Protocol,
            // 旧 provider 只有 retryable 布尔值时按可重试处理，其余保守处理。
            None if error.get("retryable").and_then(Value::as_bool) == Some(true) => {
                VideoTaskErrorClass::Retryable
            }
            _ => VideoTaskErrorClass::Protocol,
        };
        let message = error.get("message").and_then(Value::as_str)
            .filter(|text| !text.is_empty() && text.len() <= 512)
            .map(str::to_owned);
        Some(Self::new(class, code, message))
    }

    pub fn to_value(&self) -> Value {
        let mut error = serde_json::json!({
            "code": self.code,
            "class": self.class.as_str_name(),
        });
        if let Some(message) = self.message.as_deref() {
            error["message"] = Value::String(message.to_owned());
        }
        serde_json::json!({ "error": error })
    }
}

impl VideoTaskErrorClass {
    pub fn as_str_name(self) -> &'static str {
        match self {
            Self::Capability => "capability",
            Self::Retryable => "retryable",
            Self::Permanent => "permanent",
            Self::Protocol => "protocol",
        }
    }
}

fn sanitize_code(code: impl Into<String>) -> String {
    let sanitized: String = code.into().chars()
        .filter(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-' | '.'))
        .take(64)
        .collect();
    if sanitized.is_empty() { "provider_error".to_owned() } else { sanitized }
}

/// 模型级能力声明。缺失、非布尔或 false 都视为不支持，默认全关。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct VideoTaskCapabilities {
    pub generation: bool,
    pub submission: bool,
    pub polling: bool,
    pub cancellation: bool,
}

impl VideoTaskCapabilities {
    pub fn from_model_metadata(record: &Value) -> Self {
        let flag = |name: &str| record.get(name).and_then(Value::as_bool) == Some(true);
        Self {
            generation: flag("supports_video_generation"),
            submission: flag("supports_video_task_submission"),
            polling: flag("supports_video_task_polling"),
            cancellation: flag("supports_video_task_cancel"),
        }
    }

    pub fn require_generation(&self) -> Result<(), VideoTaskError> {
        if self.generation { Ok(()) } else { Err(VideoTaskError::capability("supports_video_generation")) }
    }

    pub fn require_submission(&self) -> Result<(), VideoTaskError> {
        if self.generation && self.submission {
            Ok(())
        } else {
            Err(VideoTaskError::capability("supports_video_task_submission"))
        }
    }

    pub fn require_polling(&self) -> Result<(), VideoTaskError> {
        if self.generation && self.polling {
            Ok(())
        } else {
            Err(VideoTaskError::capability("supports_video_task_polling"))
        }
    }

    pub fn require_cancellation(&self) -> Result<(), VideoTaskError> {
        if self.generation && self.cancellation {
            Ok(())
        } else {
            Err(VideoTaskError::capability("supports_video_task_cancel"))
        }
    }
}

/// 提交结果：provider 必须返回一个稳定的上游任务 ID。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VideoTaskSubmission {
    pub upstream_task_id: String,
}

pub fn validated_upstream_task_id(value: Option<&Value>) -> Option<&str> {
    let id = value?.as_str()?;
    (!id.is_empty()
        && id == id.trim()
        && id.len() <= MAX_UPSTREAM_TASK_ID_BYTES
        && !id.chars().any(char::is_control))
        .then_some(id)
}

impl VideoTaskSubmission {
    pub fn from_value(value: &Value) -> Result<Self, VideoTaskError> {
        let error = || VideoTaskError::protocol("invalid_upstream_task_id");
        if let Some(error_value) = value.get("error") {
            if let Some(error) = VideoTaskError::from_value(error_value) {
                return Err(error);
            }
        }
        let id = validated_upstream_task_id(value.get("upstream_task_id")).ok_or_else(error)?;
        Ok(Self { upstream_task_id: id.to_owned() })
    }

    pub fn to_value(&self) -> Value {
        serde_json::json!({ "upstream_task_id": self.upstream_task_id })
    }
}

/// 轮询快照。只有宿主的封存资源成功后才允许把任务标记为 completed。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VideoTaskSnapshot {
    pub status: VideoTaskStatus,
    pub upstream_task_id: Option<String>,
    pub mime_type: Option<String>,
    pub total_size: Option<u64>,
    pub error: Option<VideoTaskError>,
}

impl VideoTaskSnapshot {
    pub fn from_value(value: &Value) -> Result<Self, VideoTaskError> {
        let error = || VideoTaskError::protocol("invalid_video_snapshot");
        let raw_status = value.get("status").and_then(Value::as_str).ok_or_else(error)?;
        if raw_status.is_empty() || raw_status.len() > 64 || !raw_status.is_ascii() {
            return Err(error());
        }
        let status = VideoTaskStatus::parse(raw_status)
            .unwrap_or(VideoTaskStatus::from_unknown_provider_state());
        let upstream_task_id = match value.get("upstream_task_id") {
            None => None,
            Some(id) => Some(
                validated_upstream_task_id(Some(id)).ok_or_else(error)?.to_owned()
            ),
        };
        let mime_type = match value.get("mime_type").and_then(Value::as_str) {
            None => None,
            Some(mime @ ("video/mp4" | "video/webm")) => Some(mime.to_owned()),
            Some(_) => return Err(error()),
        };
        let total_size = match value.get("total_size") {
            None => None,
            Some(size) => {
                let size = size.as_u64().filter(|size| (8..=MAX_VIDEO_BYTES).contains(size)).ok_or_else(error)?;
                Some(size)
            }
        };
        let error = value.get("error").and_then(VideoTaskError::from_value);
        Ok(Self { status, upstream_task_id, mime_type, total_size, error })
    }

    /// 轮询返回的 ID 若存在，必须与宿主持久化的 ID 完全一致。
    pub fn matches_upstream(&self, expected: &str) -> bool {
        self.upstream_task_id.as_deref().is_none_or(|id| id == expected)
    }

    /// 完成态必须同时携带可下载资源的 MIME 与大小。
    pub fn completed_output(&self) -> Option<(&str, u64)> {
        if self.status != VideoTaskStatus::Completed { return None; }
        Some((self.mime_type.as_deref()?, self.total_size?))
    }
}

/// 分片读取请求；`length` 由宿主按固定窗口计算，provider 不得自行扩大。
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VideoChunkRequest {
    pub task_id: String,
    pub upstream_task_id: String,
    pub offset: u64,
    pub length: u64,
}

/// 分片响应。字节只以 Base64 文本传输，provider 永远不接触宿主的存储路径。
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VideoChunk {
    pub offset: u64,
    pub total_size: u64,
    pub mime_type: String,
    pub data: String,
}

impl VideoChunk {
    pub fn from_value(value: &Value) -> Result<Self, VideoTaskError> {
        let error = || VideoTaskError::protocol("invalid_video_chunk");
        let chunk: Self = serde_json::from_value(value.clone()).map_err(|_| error())?;
        if chunk.offset >= chunk.total_size || chunk.total_size > MAX_VIDEO_BYTES
            || !matches!(chunk.mime_type.as_str(), "video/mp4" | "video/webm")
            || chunk.data.is_empty() || chunk.data.len() > 64 * 1024
            || !chunk.data.bytes().all(|byte| byte.is_ascii_alphanumeric()
                || matches!(byte, b'+' | b'/' | b'='))
        {
            return Err(error());
        }
        Ok(chunk)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn status_parser_covers_all_lifecycle_states_and_unknown_is_processing() {
        assert_eq!(VideoTaskStatus::parse("queued"), Some(VideoTaskStatus::Queued));
        assert_eq!(VideoTaskStatus::parse("submitting"), Some(VideoTaskStatus::Submitting));
        assert_eq!(VideoTaskStatus::parse("submitted"), Some(VideoTaskStatus::Submitted));
        assert_eq!(VideoTaskStatus::parse("processing"), Some(VideoTaskStatus::Processing));
        assert_eq!(VideoTaskStatus::parse("completed"), Some(VideoTaskStatus::Completed));
        assert_eq!(VideoTaskStatus::parse("failed"), Some(VideoTaskStatus::Failed));
        assert_eq!(VideoTaskStatus::parse("cancel_pending"), Some(VideoTaskStatus::CancelPending));
        assert_eq!(VideoTaskStatus::parse("canceled"), Some(VideoTaskStatus::Canceled));
        assert_eq!(VideoTaskStatus::parse("brand_new_state"), None);
        assert_eq!(VideoTaskStatus::from_unknown_provider_state(), VideoTaskStatus::Processing);
        assert!(VideoTaskStatus::Completed.terminal());
        assert!(!VideoTaskStatus::CancelPending.terminal());
    }

    #[test]
    fn capabilities_fail_closed_on_missing_or_malformed_metadata() {
        let none = VideoTaskCapabilities::from_model_metadata(&json!({"id":"v"}));
        assert!(none.require_generation().is_err());
        assert!(none.require_submission().is_err());
        assert!(none.require_polling().is_err());
        assert!(none.require_cancellation().is_err());

        let submit_only = VideoTaskCapabilities::from_model_metadata(&json!({
            "id":"v", "supports_video_generation":true,
            "supports_video_task_submission":true, "supports_video_task_polling":"true"
        }));
        assert!(submit_only.require_submission().is_ok());
        assert!(submit_only.require_polling().is_err());
        assert!(submit_only.require_cancellation().is_err());
    }

    #[test]
    fn error_classification_controls_retryability() {
        let retryable = VideoTaskError::from_value(&json!({
            "error":{"class":"retryable","code":"upstream_timeout","message":"secret cookie=1"}
        })).unwrap();
        assert!(retryable.retryable());
        assert_eq!(retryable.code, "upstream_timeout");
        let permanent = VideoTaskError::from_value(&json!({"class":"permanent","code":"bad request/!!"})).unwrap();
        assert!(!permanent.retryable());
        assert_eq!(permanent.code, "badrequest");
        let unknown = VideoTaskError::from_value(&json!({"code":"x","class":"mystery"})).unwrap();
        assert_eq!(unknown.class, VideoTaskErrorClass::Protocol);
        assert!(!unknown.retryable());
        let capability = VideoTaskError::capability("supports_video_task_polling");
        assert_eq!(capability.class.http_status(), 501);
        assert_eq!(capability.to_value()["error"]["class"], "capability");
    }

    #[test]
    fn submission_requires_a_stable_upstream_id() {
        let parsed = VideoTaskSubmission::from_value(&json!({"upstream_task_id":"remote-1"})).unwrap();
        assert_eq!(parsed.upstream_task_id, "remote-1");
        assert_eq!(parsed.to_value()["upstream_task_id"], "remote-1");
        for invalid in [json!({}), json!({"upstream_task_id":""}), json!({"upstream_task_id":" x"}),
            json!({"upstream_task_id":123}), json!({"upstream_task_id":"x\ny"})] {
            assert!(VideoTaskSubmission::from_value(&invalid).is_err());
        }
        let classified = VideoTaskSubmission::from_value(&json!({
            "error":{"class":"retryable","code":"timeout"}
        })).unwrap_err();
        assert!(classified.retryable());
    }

    #[test]
    fn snapshot_rejects_malformed_completed_output_and_foreign_ids() {
        let snapshot = VideoTaskSnapshot::from_value(&json!({
            "status":"completed", "upstream_task_id":"remote-1",
            "mime_type":"video/mp4", "total_size":1024
        })).unwrap();
        assert_eq!(snapshot.completed_output(), Some(("video/mp4", 1024)));
        assert!(snapshot.matches_upstream("remote-1"));
        assert!(!snapshot.matches_upstream("remote-2"));
        assert!(!snapshot.matches_upstream(""));

        let processing = VideoTaskSnapshot::from_value(&json!({"status":"some_new_state"})).unwrap();
        assert_eq!(processing.status, VideoTaskStatus::Processing);
        assert_eq!(processing.completed_output(), None);
        assert!(VideoTaskSnapshot::from_value(&json!({
            "status":"completed","mime_type":"video/mp4","total_size":7
        })).is_err());
        assert!(VideoTaskSnapshot::from_value(&json!({
            "status":"processing","upstream_task_id":" remote-1"
        })).is_err());
    }
}
