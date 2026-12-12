//! Muse Cookie import and redacted account projection.
//!
//! Muse's current engine treats `hatch_sess` as the essential session cookie.
//! Import is intentionally local-only in this milestone: it validates shape,
//! not whether Muse accepts the session. Live verification will be added with
//! the isolated browser runtime, and the UI must continue to show this status
//! as unverified until then.

use base64::Engine as _;
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

use agent2api_provider_protocol as proto;

const ESSENTIAL_COOKIE: &str = "hatch_sess";
const MAX_COOKIES: usize = 128;
const MAX_COOKIE_VALUE: usize = 16 * 1024;
const MAX_COOKIE_TOTAL: usize = 64 * 1024;
const MAX_NAME: usize = 64;

struct Imported {
    cookies: Map<String, Value>,
    cookies_exp: Map<String, Value>,
    name: String,
    uid: String,
    source: &'static str,
}

pub(super) fn normalize(input: proto::NormalizeInput) -> Result<proto::NormalizedAccount, String> {
    let (payload, source) = match input.source {
        proto::NormalizeSource::Manual { payload } => (payload, "manual"),
        proto::NormalizeSource::FileText { content, .. } => (decode_text(&content)?, "file"),
        proto::NormalizeSource::FileBase64 { content, .. } => {
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(content.trim())
                .map_err(|_| "Muse Cookie 文件不是有效的 Base64".to_string())?;
            let text = String::from_utf8(bytes)
                .map_err(|_| "Muse Cookie 文件必须是 UTF-8 文本或 JSON".to_string())?;
            (decode_text(&text)?, "file")
        }
        proto::NormalizeSource::Desktop => {
            return Err("Muse 桌面端 Cookie 导入尚未实现；请先粘贴 Cookie 或导入文件".to_string());
        }
    };

    let imported = parse_payload(payload, source)?;
    let name = input.name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or(imported.name);
    let name: String = name.chars().take(MAX_NAME).collect();

    // Cookie sessions rotate. They are not a stable account identity. Only use
    // an explicitly supplied stable Muse user id; otherwise leave identity empty
    // so the host falls back to credential-content deduplication.
    let identity = if imported.uid.is_empty() {
        String::new()
    } else {
        let digest = Sha256::digest(imported.uid.as_bytes());
        format!("muse-{}", digest.iter().map(|b| format!("{b:02x}")).collect::<String>())
    };

    let secret = json!({
        "name": name,
        "identity": identity,
        "uid": imported.uid,
        "cookies": imported.cookies,
        "cookies_exp": imported.cookies_exp,
        "source": imported.source,
        "session_status": "imported_unverified",
    });
    let public = view(&secret);

    Ok(proto::NormalizedAccount {
        secret,
        public,
        identity,
        desktop: false,
    })
}

fn decode_text(text: &str) -> Result<Value, String> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Err("Muse Cookie 内容不能为空".to_string());
    }
    if trimmed.starts_with('{') || trimmed.starts_with('[') {
        serde_json::from_str(trimmed).map_err(|_| "Muse Cookie JSON 格式无效".to_string())
    } else {
        Ok(json!({ "cookie": trimmed }))
    }
}

fn parse_payload(payload: Value, source: &'static str) -> Result<Imported, String> {
    let object = payload.as_object();
    let cookies_value = object
        .and_then(|o| o.get("cookies"))
        .filter(|v| v.is_object() || v.is_array());
    let cookie_text = object.and_then(|o| {
        ["cookie", "cookie_header", "cookieHeader"]
            .iter()
            .find_map(|key| o.get(*key).and_then(Value::as_str))
    });

    let mut cookies = Map::new();
    if let Some(value) = cookies_value {
        match value {
            Value::Object(map) => {
                for (key, value) in map {
                    if let Some(value) = value.as_str() {
                        insert_cookie(&mut cookies, key, value)?;
                    }
                }
            }
            Value::Array(items) => {
                for item in items {
                    let name = item.get("name").and_then(Value::as_str).unwrap_or("");
                    let value = item.get("value").and_then(Value::as_str).unwrap_or("");
                    if !name.is_empty() && !value.is_empty() {
                        insert_cookie(&mut cookies, name, value)?;
                    }
                }
            }
            _ => {}
        }
    } else if let Some(text) = cookie_text {
        parse_cookie_header(text, &mut cookies)?;
    } else if let Some(text) = payload.as_str() {
        parse_cookie_header(text, &mut cookies)?;
    } else {
        return Err("请提供 Cookie 字符串，或包含 cookies 对象/数组的 JSON".to_string());
    }

    let essential = cookies.get(ESSENTIAL_COOKIE).and_then(Value::as_str).unwrap_or("");
    if essential.is_empty() {
        return Err("Muse Cookie 缺少必需的 hatch_sess；请重新从 Muse 登录态导出".to_string());
    }
    if cookies.len() > MAX_COOKIES {
        return Err("Muse Cookie 数量超过安全上限".to_string());
    }
    let total: usize = cookies.iter().map(|(k, v)| k.len() + v.as_str().unwrap_or("").len()).sum();
    if total > MAX_COOKIE_TOTAL {
        return Err("Muse Cookie 总长度超过安全上限".to_string());
    }

    let cookies_exp = object
        .and_then(|o| o.get("cookies_exp").or_else(|| o.get("expires")))
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();

    let name = object
        .and_then(|o| o.get("name").or_else(|| o.get("label")))
        .and_then(Value::as_str)
        .unwrap_or("Muse 账号")
        .trim()
        .chars()
        .take(MAX_NAME)
        .collect::<String>();
    let uid = object
        .and_then(|o| ["user_id", "userId", "uid", "account_id"].iter().find_map(|k| o.get(*k).and_then(Value::as_str)))
        .unwrap_or("")
        .trim()
        .to_string();

    Ok(Imported { cookies, cookies_exp, name, uid, source })
}

fn parse_cookie_header(text: &str, output: &mut Map<String, Value>) -> Result<(), String> {
    for segment in text.lines().flat_map(|line| line.split(';')) {
        let Some((name, value)) = segment.trim().split_once('=') else { continue };
        let name = name.trim();
        let value = value.trim();
        if name.is_empty() || value.is_empty() || name.eq_ignore_ascii_case("set-cookie") {
            continue;
        }
        // Set-Cookie attributes are not request cookies.
        if matches!(name.to_ascii_lowercase().as_str(), "path" | "domain" | "expires" | "max-age" | "samesite" | "secure" | "httponly") {
            continue;
        }
        insert_cookie(output, name, value)?;
    }
    Ok(())
}

fn insert_cookie(output: &mut Map<String, Value>, name: &str, value: &str) -> Result<(), String> {
    let valid_name = !name.is_empty() && name.len() <= 256
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'));
    if !valid_name || value.len() > MAX_COOKIE_VALUE || value.bytes().any(|b| b.is_ascii_control()) {
        return Err("Muse Cookie 包含无效名称、控制字符或过长的值".to_string());
    }
    output.insert(name.to_string(), Value::String(value.to_string()));
    Ok(())
}

pub(super) fn view(secret: &Value) -> Value {
    let cookies = secret.get("cookies").and_then(Value::as_object);
    let count = cookies.map(Map::len).unwrap_or(0);
    json!({
        "name": secret.get("name").and_then(Value::as_str).unwrap_or("Muse 账号"),
        "uid": secret.get("uid").and_then(Value::as_str).unwrap_or(""),
        "cookieCount": count,
        "sessionStatus": secret.get("session_status").and_then(Value::as_str).unwrap_or("unknown"),
        "source": secret.get("source").and_then(Value::as_str).unwrap_or("unknown"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_cookie_header_and_requires_hatch_session() {
        let payload = decode_text("hatch_sess=abc123; theme=dark");
        assert!(payload.is_ok());
        let parsed = payload.and_then(|value| parse_payload(value, "manual"));
        assert!(parsed.is_ok());
        if let Ok(parsed) = parsed {
            assert_eq!(parsed.cookies.get("hatch_sess").and_then(Value::as_str), Some("abc123"));
        }
        assert!(parse_payload(json!({"cookie":"other=value"}), "manual").is_err());
    }

    #[test]
    fn accepts_cookie_object_and_redacts_values_from_public_view() {
        let payload = json!({"name":"test","cookies":{"hatch_sess":"secret-cookie","theme":"dark"}});
        let parsed = parse_payload(payload, "manual");
        assert!(parsed.is_ok());
        if let Ok(parsed) = parsed {
            let secret = json!({"name":parsed.name,"cookies":parsed.cookies,"cookies_exp":parsed.cookies_exp,"source":parsed.source});
            let public = view(&secret);
            assert_eq!(public["cookieCount"], 2);
            assert!(!public.to_string().contains("secret-cookie"));
        }
    }

    #[test]
    fn set_cookie_attributes_are_not_imported_as_request_cookies() {
        let mut cookies = Map::new();
        let result = parse_cookie_header("hatch_sess=abc; Path=/; HttpOnly; Secure", &mut cookies);
        assert!(result.is_ok());
        assert_eq!(cookies.len(), 1);
    }
}
