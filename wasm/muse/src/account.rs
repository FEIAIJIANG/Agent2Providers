//! Local Muse Cookie import. This checks the credential shape only;
//! it does not contact Muse and does not claim that the session is valid.

use base64::Engine as _;
use serde_json::{json, Map, Value};

use agent2api_wasm_sdk::{Error, Result};

const ESSENTIAL_COOKIE: &str = "hatch_sess";
const MAX_COOKIES: usize = 128;
const MAX_COOKIE_VALUE: usize = 16 * 1024;
const MAX_COOKIE_TOTAL: usize = 64 * 1024;
const MAX_NAME: usize = 64;

pub fn normalize(params: &Value) -> Result<Value> {
    if params.get("provider").and_then(Value::as_str).is_some_and(|id| id != "muse") {
        return Err(Error::http(400, "账号不属于 Muse2API"));
    }
    if params.to_string().len() > 128 * 1024 {
        return Err(Error::http(413, "Muse Cookie 导入内容超过 128 KiB"));
    }
    let source = &params["source"];
    let (payload, source_name) = match source["kind"].as_str() {
        Some("manual") => (manual_payload(&source["payload"])?, "manual"),
        Some("file_text") => (decode_text(source["content"].as_str().unwrap_or(""))?, "file"),
        Some("file_base64") => {
            let encoded = source["content"].as_str().unwrap_or("").trim();
            let bytes = base64::engine::general_purpose::STANDARD.decode(encoded)
                .map_err(|_| Error::http(400, "Muse Cookie 文件不是有效的 Base64"))?;
            let text = String::from_utf8(bytes)
                .map_err(|_| Error::http(400, "Muse Cookie 文件必须是 UTF-8 文本或 JSON"))?;
            (decode_text(&text)?, "file")
        }
        Some("desktop") => return Err(Error::http(400, "Muse 桌面端 Cookie 导入尚未实现；请先粘贴 Cookie 或导入文件")),
        _ => return Err(Error::http(400, "请选择手工 Cookie 或文本文件导入")),
    };

    let cookies = parse_cookies(&payload)?;
    let essential = cookies.get(ESSENTIAL_COOKIE).and_then(Value::as_str).unwrap_or("");
    if essential.is_empty() {
        return Err(Error::http(400, "Muse Cookie 缺少必需的 hatch_sess；请重新从 Muse 登录态导出"));
    }
    if cookies.len() > MAX_COOKIES {
        return Err(Error::http(400, "Muse Cookie 数量超过安全上限"));
    }
    let total: usize = cookies.iter().map(|(key, value)| key.len() + value.as_str().unwrap_or("").len()).sum();
    if total > MAX_COOKIE_TOTAL {
        return Err(Error::http(400, "Muse Cookie 总长度超过安全上限"));
    }

    let cookies_exp = payload.get("cookies_exp").or_else(|| payload.get("expires"))
        .and_then(Value::as_object)
        .filter(|map| map.len() <= MAX_COOKIES)
        .map(|map| map.iter()
            .filter(|(_, expiry)| expiry.as_i64().is_some())
            .map(|(name, expiry)| (name.clone(), expiry.clone()))
            .collect::<Map<String, Value>>())
        .unwrap_or_default();
    let name = params.get("name").and_then(Value::as_str)
        .or_else(|| payload.get("name").and_then(Value::as_str))
        .or_else(|| payload.get("label").and_then(Value::as_str))
        .map(str::trim).filter(|value| !value.is_empty())
        .unwrap_or("Muse 账号").chars().take(MAX_NAME).collect::<String>();
    let uid = ["user_id", "userId", "uid", "account_id"].iter()
        .find_map(|key| payload.get(*key).and_then(Value::as_str))
        .unwrap_or("").trim();

    let secret = json!({
        "name": name,
        "uid": uid,
        "cookies": cookies,
        "cookies_exp": cookies_exp,
        "source": source_name,
        "session_status": "imported_unverified"
    });
    Ok(json!({
        "public": view(&secret),
        "secret": secret,
        "desktop": false
    }))
}

fn manual_payload(value: &Value) -> Result<Value> {
    if let Some(text) = value.as_str() {
        return decode_text(text);
    }
    if value.is_object() {
        return Ok(value.clone());
    }
    Err(Error::http(400, "Muse 手工导入需要 Cookie 字符串或 JSON 对象"))
}

fn decode_text(text: &str) -> Result<Value> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Err(Error::http(400, "Muse Cookie 内容不能为空"));
    }
    if trimmed.starts_with('{') || trimmed.starts_with('[') {
        return serde_json::from_str(trimmed)
            .map_err(|_| Error::http(400, "Muse Cookie JSON 格式无效"));
    }
    Ok(json!({"cookie": trimmed}))
}

fn parse_cookies(payload: &Value) -> Result<Map<String, Value>> {
    let mut cookies = Map::new();
    if let Some(object) = payload.get("cookies").and_then(Value::as_object) {
        if object.len() > MAX_COOKIES {
            return Err(Error::http(400, "Muse Cookie 数量超过安全上限"));
        }
        for (name, value) in object {
            if let Some(value) = value.as_str() {
                insert_cookie(&mut cookies, name, value)?;
            }
        }
    } else if let Some(items) = payload.get("cookies").and_then(Value::as_array) {
        if items.len() > MAX_COOKIES {
            return Err(Error::http(400, "Muse Cookie 数量超过安全上限"));
        }
        for item in items {
            let name = item.get("name").and_then(Value::as_str).unwrap_or("");
            let value = item.get("value").and_then(Value::as_str).unwrap_or("");
            if !name.is_empty() && !value.is_empty() {
                insert_cookie(&mut cookies, name, value)?;
            }
        }
    } else {
        let raw = ["cookie", "cookie_header", "cookieHeader"]
            .iter().find_map(|key| payload.get(*key).and_then(Value::as_str))
            .or_else(|| payload.as_str())
            .ok_or_else(|| Error::http(400, "请提供 Cookie 字符串或 cookies 对象"))?;
        parse_cookie_header(raw, &mut cookies)?;
    }
    Ok(cookies)
}

fn parse_cookie_header(raw: &str, output: &mut Map<String, Value>) -> Result<()> {
    for segment in raw.lines().flat_map(|line| line.split(';')) {
        let Some((name, value)) = segment.trim().split_once('=') else { continue };
        let name = name.trim();
        let value = value.trim();
        if name.is_empty() || value.is_empty() || name.eq_ignore_ascii_case("set-cookie") {
            continue;
        }
        if matches!(name.to_ascii_lowercase().as_str(),
            "path" | "domain" | "expires" | "max-age" | "samesite" | "secure" | "httponly") {
            continue;
        }
        insert_cookie(output, name, value)?;
    }
    Ok(())
}

fn insert_cookie(output: &mut Map<String, Value>, name: &str, value: &str) -> Result<()> {
    let valid_name = !name.is_empty() && name.len() <= 256
        && name.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'));
    if !output.contains_key(name) && output.len() >= MAX_COOKIES {
        return Err(Error::http(400, "Muse Cookie 数量超过安全上限"));
    }
    if !valid_name || value.len() > MAX_COOKIE_VALUE || value.bytes().any(|byte| byte.is_ascii_control()) {
        return Err(Error::http(400, "Muse Cookie 包含无效名称、控制字符或过长的值"));
    }
    output.insert(name.to_string(), Value::String(value.to_string()));
    Ok(())
}

pub fn view(secret: &Value) -> Value {
    let count = secret.get("cookies").and_then(Value::as_object).map(Map::len).unwrap_or(0);
    json!({
        "name": secret.get("name").and_then(Value::as_str).unwrap_or("Muse 账号"),
        "uid": secret.get("uid").and_then(Value::as_str).unwrap_or(""),
        "cookieCount": count,
        "sessionStatus": secret.get("session_status").and_then(Value::as_str).unwrap_or("unknown"),
        "source": secret.get("source").and_then(Value::as_str).unwrap_or("unknown")
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_cookie_header_and_rejects_missing_session_cookie() {
        let parsed = decode_text("hatch_sess=abc123; theme=dark");
        assert!(parsed.is_ok());
        if let Ok(payload) = parsed {
            let cookies = parse_cookies(&payload);
            assert!(cookies.is_ok());
            if let Ok(cookies) = cookies {
                assert_eq!(cookies.get("hatch_sess").and_then(Value::as_str), Some("abc123"));
                assert_eq!(cookies.len(), 2);
            }
        }
        let invalid = json!({"cookie":"other=value"});
        let cookies = parse_cookies(&invalid);
        assert!(cookies.is_ok());
        if let Ok(cookies) = cookies {
            assert!(cookies.get(ESSENTIAL_COOKIE).is_none());
        }
    }

    #[test]
    fn cookie_attributes_are_not_saved_as_request_cookies() {
        let parsed = decode_text("hatch_sess=abc; Path=/; HttpOnly; Secure");
        assert!(parsed.is_ok());
        if let Ok(payload) = parsed {
            let cookies = parse_cookies(&payload);
            assert!(cookies.is_ok());
            if let Ok(cookies) = cookies {
                assert_eq!(cookies.len(), 1);
                assert!(cookies.get("Path").is_none());
            }
        }
    }

    #[test]
    fn public_projection_does_not_expose_cookie_values() {
        let secret = json!({
            "name": "Muse test",
            "cookies": {"hatch_sess":"secret-cookie"},
            "session_status": "imported_unverified"
        });
        let public = view(&secret);
        assert!(!public.to_string().contains("secret-cookie"));
        assert_eq!(public["cookieCount"], 1);
    }
}
