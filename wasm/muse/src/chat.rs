//! Muse browser-backed OpenAI-compatible conversation adapter.
//! The upstream browser response is buffered; SSE frames are emitted only after completion.
use agent2api_wasm_sdk::{self as sdk, json, Error, Result, Value};

const MAX_PROMPT_BYTES: usize = 32 * 1024;
const MAX_REPLY_BYTES: usize = 64 * 1024;

fn message_text(content: &Value) -> Result<String> {
    if let Some(text) = content.as_str() {
        return Ok(text.to_string());
    }
    let parts = content.as_array().ok_or_else(|| {
        Error::http(400, "Muse 当前只接受文本消息；多模态消息暂不支持")
    })?;
    let mut output = String::new();
    for part in parts {
        if part["type"].as_str() != Some("text") {
            return Err(Error::http(
                400,
                "Muse 当前只接受文本消息；图片和其他多模态内容暂不支持",
            ));
        }
        let text = part["text"]
            .as_str()
            .ok_or_else(|| Error::http(400, "消息文本片段格式无效"))?;
        output.push_str(text);
    }
    Ok(output)
}

fn build_prompt(body: &Value) -> Result<String> {
    let messages = body["messages"]
        .as_array()
        .filter(|messages| !messages.is_empty() && messages.len() <= 128)
        .ok_or_else(|| Error::http(400, "Muse 请求必须包含 1 至 128 条 messages"))?;
    let mut prompt = String::new();
    for message in messages {
        let role = message["role"].as_str().unwrap_or("");
        let label = match role {
            "system" => "System",
            "developer" => "Developer",
            "user" => "User",
            "assistant" => "Assistant",
            _ => {
                return Err(Error::http(
                    400,
                    "Muse 暂不支持 tool/function 等消息角色",
                ));
            }
        };
        let content = message_text(&message["content"])?;
        if content.is_empty() {
            continue;
        }
        if !prompt.is_empty() {
            prompt.push_str("\n\n");
        }
        prompt.push_str(label);
        prompt.push_str(":\n");
        prompt.push_str(&content);
        if prompt.len() > MAX_PROMPT_BYTES {
            return Err(Error::http(413, "Muse 对话上下文超过 32 KiB 限制"));
        }
    }
    if prompt.trim().is_empty() {
        return Err(Error::http(400, "Muse 对话内容不能为空"));
    }
    prompt.push_str("\n\nAssistant:");
    if prompt.len() > MAX_PROMPT_BYTES {
        return Err(Error::http(413, "Muse 对话上下文超过 32 KiB 限制"));
    }
    Ok(prompt)
}

pub fn forward(params: &Value) -> Result<()> {
    let body = &params["body"];
    if !body.is_object() {
        return Err(Error::http(400, "Muse Chat 请求体必须是 JSON 对象"));
    }
    let prompt = build_prompt(body)?;
    let model = body["model"]
        .as_str()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or("muse");
    if model.len() > 128 {
        return Err(Error::http(400, "Muse 模型标识过长"));
    }

    let _lock = sdk::AccountLock::acquire()?;
    let account = sdk::account()?;
    if account["provider"].as_str() != Some("muse") || sdk::account_disabled(&account) {
        return Err(Error::http(409, "Muse 账号已停用或归属发生变化"));
    }
    let secret = &account["secret"];
    let cookies = secret["cookies"]
        .as_object()
        .ok_or_else(|| Error::http(400, "Muse 账号缺少 Cookie 数据"))?;
    if cookies
        .get("hatch_sess")
        .and_then(Value::as_str)
        .is_none_or(str::is_empty)
    {
        return Err(Error::http(400, "Muse 账号缺少 hatch_sess"));
    }
    let expires = secret["cookies_exp"].as_object().cloned().unwrap_or_default();

    let runtime = sdk::native_call("muse.browser.v1", "runtime.check", json!({}))?;
    if runtime["available"] != true {
        return Err(Error::http(503, "未找到可用的 Chromium/Chrome Runtime"));
    }
    sdk::native_call("muse.browser.v1", "browser.start", json!({}))?;
    const ACCOUNT_KEY: &str = "host-bound-account";
    sdk::native_call(
        "muse.browser.v1",
        "context.ensure",
        json!({ "account_key": ACCOUNT_KEY }),
    )?;
    sdk::native_call(
        "muse.browser.v1",
        "context.set_cookies",
        json!({
            "account_key": ACCOUNT_KEY,
            "cookies": cookies,
            "cookies_exp": expires
        }),
    )?;
    let verified = sdk::native_call(
        "muse.browser.v1",
        "session.verify",
        json!({ "account_key": ACCOUNT_KEY }),
    )?;
    match verified["status"].as_str() {
        Some("authenticated") => {}
        Some("logged_out") => {
            return Err(Error::http(
                401,
                "Muse Cookie 已失效，请重新登录后导入",
            ));
        }
        _ => {
            return Err(Error::http(
                503,
                "Muse 登录状态暂时无法确认；未发送聊天请求",
            ));
        }
    }
    let result = sdk::native_call(
        "muse.browser.v1",
        "chat.send",
        json!({
            "account_key": ACCOUNT_KEY,
            "message": prompt
        }),
    )?;
    let content = result["text"]
        .as_str()
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| Error::http(502, "Muse 返回了空回答"))?;
    if content.len() > MAX_REPLY_BYTES {
        return Err(Error::http(502, "Muse 回复超过 64 KiB 限制"));
    }

    // Muse's current DOM helper returns a completed answer, not a live token stream.
    // Keep the OpenAI SSE envelope compatible without claiming upstream streaming.
    let random = sdk::host("random.bytes", json!({ "length": 16 }))?;
    let id = format!(
        "chatcmpl-{}",
        random.as_str().filter(|value| !value.is_empty()).unwrap_or("muse-session")
    );
    let created = sdk::host("clock.now", Value::Null)?
        .as_i64()
        .filter(|value| *value > 0)
        .unwrap_or(1)
        / 1000;
    sdk::stream_head(200)?;
    sdk::stream_event(&json!({
        "id": id,
        "object": "chat.completion.chunk",
        "created": created,
        "model": model,
        "choices": [{"index": 0, "delta": {"role": "assistant"}, "finish_reason": null}]
    }))?;
    let chars: Vec<char> = content.chars().collect();
    for chunk in chars.chunks(512) {
        let text: String = chunk.iter().collect();
        sdk::stream_event(&json!({
            "id": id,
            "object": "chat.completion.chunk",
            "created": created,
            "model": model,
            "choices": [{"index": 0, "delta": {"content": text}, "finish_reason": null}]
        }))?;
    }
    sdk::stream_event(&json!({
        "id": id,
        "object": "chat.completion.chunk",
        "created": created,
        "model": model,
        "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]
    }))?;
    sdk::stream_bytes(b"data: [DONE]\n\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_bounded_text_transcript_from_supported_roles() {
        let body = json!({
            "messages": [
                {"role": "system", "content": "Be concise"},
                {"role": "user", "content": "Hello"},
                {"role": "assistant", "content": "Hi"},
                {"role": "user", "content": [{"type": "text", "text": "Again"}]}
            ]
        });
        let prompt = build_prompt(&body).expect("valid transcript");
        assert!(prompt.contains("System:\nBe concise"));
        assert!(prompt.contains("Assistant:\nHi"));
        assert!(prompt.ends_with("Assistant:"));
    }

    #[test]
    fn rejects_tool_and_multimodal_messages() {
        assert!(build_prompt(&json!({
            "messages": [{"role": "tool", "content": "x"}]
        })).is_err());
        assert!(build_prompt(&json!({
            "messages": [{
                "role": "user",
                "content": [{"type": "image_url", "image_url": {"url": "x"}}]
            }]
        })).is_err());
    }

    #[test]
    fn rejects_oversized_transcript() {
        let body = json!({
            "messages": [{"role": "user", "content": "x".repeat(MAX_PROMPT_BYTES)}]
        });
        assert!(build_prompt(&body).is_err());
    }
}
