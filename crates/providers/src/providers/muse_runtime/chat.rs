//! Muse 页面聊天操作。仅暴露固定页面、固定选择器和受限文本输入。
use super::{cdp_command_for_target, valid_account_key, BrowserRuntime};
use serde_json::{json, Value};
use std::time::Duration;
use tokio::sync::Mutex;

const MAX_PROMPT_BYTES: usize = 32 * 1024;
const MAX_REPLY_BYTES: usize = 64 * 1024;
const CHAT_TIMEOUT: Duration = Duration::from_secs(120);

fn js_string(value: &str) -> Result<String, String> {
    serde_json::to_string(value).map_err(|_| "无法安全编码聊天文本".to_string())
}

pub async fn send(
    browser: &Mutex<Option<BrowserRuntime>>,
    account_key: &str,
    message: &str,
) -> Result<Value, String> {
    if !valid_account_key(account_key) {
        return Err("账号标识格式无效".to_string());
    }
    if message.trim().is_empty() || message.len() > MAX_PROMPT_BYTES {
        return Err("聊天文本为空或超过 32 KiB 限制".to_string());
    }
    let (port, target_id) = {
        let mut slot = browser.lock().await;
        let runtime = slot
            .as_mut()
            .ok_or_else(|| "Chromium Runtime 尚未启动".to_string())?;
        if !runtime.is_running().await {
            return Err("Chromium Runtime 已停止".to_string());
        }
        let context = runtime
            .contexts
            .get_mut(account_key)
            .ok_or_else(|| "请先创建并验证该账号的 Muse 页面会话".to_string())?;
        let target_id = context
            .target_id
            .clone()
            .ok_or_else(|| "Muse 页面尚未初始化；请先验证账号会话".to_string())?;
        (runtime.port, target_id)
    };

    const COUNT: &str = r#"JSON.stringify({count:document.querySelectorAll('div.hatch-agent-bubble-bg, div[class*="hatch-agent-bubble-bg"]').length})"#;
    let baseline = cdp_command_for_target(
        port,
        &target_id,
        "Runtime.evaluate",
        json!({
            "expression": COUNT,
            "returnByValue": true
        }),
    )
    .await?;
    let baseline_count = baseline["result"]["value"]
        .as_str()
        .and_then(|value| serde_json::from_str::<Value>(value).ok())
        .and_then(|value| value["count"].as_u64())
        .unwrap_or(0);
    let encoded = js_string(message)?;
    let expression = format!(
        r#"(() => {{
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
    }})()"#
    );
    let submitted = cdp_command_for_target(
        port,
        &target_id,
        "Runtime.evaluate",
        json!({
            "expression": expression,
            "returnByValue": true,
            "awaitPromise": true
        }),
    )
    .await?;
    let state = submitted["result"]["value"]
        .as_str()
        .and_then(|value| serde_json::from_str::<Value>(value).ok())
        .unwrap_or_else(|| json!({}));
    if state["ok"] != true {
        return Err(match state["reason"].as_str() {
            Some("composer_unavailable") => "Muse 输入框当前不可用".to_string(),
            Some("send_button_unavailable") => "Muse 发送按钮当前不可用".to_string(),
            _ => "Muse 未能接受聊天消息".to_string(),
        });
    }

    const READ: &str = r#"(() => {
        const visible = e => !!e && e.getClientRects().length > 0 &&
            getComputedStyle(e).visibility !== 'hidden';
        const assistants = [...document.querySelectorAll('div.hatch-agent-bubble-bg, div[class*="hatch-agent-bubble-bg"]')].filter(visible);
        const last = assistants[assistants.length - 1];
        const text = (last?.innerText || '').trim();
        const stop = [...document.querySelectorAll('[data-testid="hatch-composer-stop-button"],button[aria-label*="Stop" i],button[aria-label*="停止"]')].some(visible);
        const composer = [...document.querySelectorAll('textarea')].find(visible);
        return JSON.stringify({text,stop,count:assistants.length,composerReady:!!composer && !composer.disabled});
    })()"#;
    let deadline = tokio::time::Instant::now() + CHAT_TIMEOUT;
    let mut last_text = String::new();
    let mut stable = 0_u8;
    loop {
        let evaluated = cdp_command_for_target(
            port,
            &target_id,
            "Runtime.evaluate",
            json!({
                "expression": READ,
                "returnByValue": true
            }),
        )
        .await?;
        let snapshot = evaluated["result"]["value"]
            .as_str()
            .and_then(|value| serde_json::from_str::<Value>(value).ok())
            .unwrap_or_else(|| json!({}));
        let text = snapshot["text"].as_str().unwrap_or("").trim();
        if text.len() > MAX_REPLY_BYTES {
            return Err("Muse 回复超过 64 KiB 限制".to_string());
        }
        if !text.is_empty() && text == last_text {
            stable = stable.saturating_add(1);
        } else {
            stable = 0;
        }
        last_text = text.to_string();
        let current_count = snapshot["count"].as_u64().unwrap_or(baseline_count);
        if current_count > baseline_count
            && !last_text.is_empty()
            && stable >= 2
            && snapshot["stop"] != true
        {
            return Ok(json!({
                "text": last_text,
                "completed": true,
                "streaming": false
            }));
        }
        if tokio::time::Instant::now() >= deadline {
            return Err("等待 Muse 回复超时；请检查页面状态后重试".to_string());
        }
        tokio::time::sleep(Duration::from_millis(700)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn real_chromium_submits_prompt_and_reads_new_assistant_reply() {
        let _test_guard = super::super::CHROMIUM_TEST_LOCK.lock().await;
        use super::super::{
            cdp_command, ensure_context, find_chromium, start_browser, stop_browser,
        };

        if find_chromium().is_none() {
            assert!(
                std::env::var_os("MUSE_REQUIRE_CHROMIUM_TEST").is_none(),
                "CI requested a real Chromium chat test but no supported browser was found"
            );
            return;
        }

        let browser = Mutex::new(None);
        start_browser(&browser)
            .await
            .expect("real Chromium should start for chat test");
        ensure_context(&browser, "chat-test", Some("direct://".to_string()))
            .await
            .expect("isolated chat BrowserContext should be created");
        let (port, context_id) = {
            let slot = browser.lock().await;
            let runtime = slot.as_ref().expect("Chromium runtime");
            (
                runtime.port,
                runtime.contexts["chat-test"].id.clone(),
            )
        };
        let html = r#"<textarea></textarea>
            <button aria-label="Send">Send</button>
            <script>
            document.querySelector('button').addEventListener('click', () => {
                const prompt = document.querySelector('textarea').value;
                setTimeout(() => {
                    const bubble = document.createElement('div');
                    bubble.className = 'hatch-agent-bubble-bg';
                    bubble.innerText = 'Echo: ' + prompt;
                    document.body.appendChild(bubble);
                }, 350);
            });
            </script>"#;
        let encoded: String = url::form_urlencoded::byte_serialize(html.as_bytes())
            .collect::<String>()
            .replace('+', "%20");
        let target = cdp_command(
            port,
            "Target.createTarget",
            json!({
                "url": format!("data:text/html;charset=utf-8,{encoded}"),
                "browserContextId": context_id
            }),
        )
        .await
        .expect("fake Muse page should be created");
        let target_id = target["targetId"]
            .as_str()
            .expect("page target id")
            .to_string();
        {
            let mut slot = browser.lock().await;
            let runtime = slot.as_mut().expect("Chromium runtime");
            runtime.contexts.get_mut("chat-test").expect("chat context").target_id =
                Some(target_id.clone());
        }
        cdp_command_for_target(port, &target_id, "Page.enable", json!({}))
            .await
            .expect("fake page should enable Page domain");
        cdp_command_for_target(port, &target_id, "Runtime.enable", json!({}))
            .await
            .expect("fake page should enable Runtime domain");
        let ready_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let ready = cdp_command_for_target(
                port,
                &target_id,
                "Runtime.evaluate",
                json!({
                    "expression": "document.readyState === 'complete' && !!document.querySelector('textarea')",
                    "returnByValue": true
                }),
            )
            .await
            .expect("fake page readiness should be queryable");
            if ready["result"]["value"] == true {
                break;
            }
            assert!(
                tokio::time::Instant::now() < ready_deadline,
                "fake Muse page should finish loading"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        let result = send(
            &browser,
            "chat-test",
            "hello \"muse\"",
        )
        .await
        .expect("chat helper should submit and read the new reply");
        assert_eq!(result["text"], "Echo: hello \"muse\"");
        let _ = stop_browser(&browser).await;
    }

    #[test]
    fn prompt_is_encoded_as_a_javascript_string_not_executable_code() {
        let prompt = r#"hello"; alert(document.cookie); //"#;
        let encoded = js_string(prompt).expect("JSON string encoding");
        assert!(encoded.starts_with('"'));
        assert!(encoded.ends_with('"'));
        assert!(encoded.starts_with("\"hello\\\";"));
    }
}
