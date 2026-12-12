//! Muse account-management maintenance actions shown in the host plugin panel.

use agent2api_wasm_sdk::{json, tasks, Error, Result, Value};

const SESSION_CHECK: &str = "session_check";
const SESSION_REFRESH: &str = "session_refresh";

pub fn list() -> Value {
    json!([
        tasks::Task {
            id: SESSION_CHECK.into(),
            label: "检查 Muse 登录状态".into(),
            enabled: false,
            times: Vec::new(),
            interval_ms: Some(24 * 60 * 60 * 1000),
            utc_offset_minutes: 0,
            checkin: false,
            legacy_config: None,
        },
        tasks::Task {
            id: SESSION_REFRESH.into(),
            label: "刷新 Muse Cookie 会话".into(),
            enabled: false,
            times: Vec::new(),
            interval_ms: Some(24 * 60 * 60 * 1000),
            utc_offset_minutes: 0,
            checkin: false,
            legacy_config: None,
        }
    ])
}

pub fn categories() -> Value {
    json!({
        SESSION_CHECK: tasks::Category::Maintenance,
        SESSION_REFRESH: tasks::Category::Maintenance
    })
}

pub fn run(params: &Value) -> Result<Value> {
    let task_id = params["task"].as_str()
        .or_else(|| params["id"].as_str()).unwrap_or("");
    match task_id {
        SESSION_CHECK => {
            let result = super::check_session(params)?;
            match result["status"].as_str() {
                Some("verified") => Ok(tasks::result(true, "Muse 登录状态正常；Cookie 未被修改。")),
                Some("logged_out") => Ok(tasks::result(false, "Muse Cookie 已失效，请重新导入登录凭据。")),
                _ => Ok(tasks::result(false, "暂时无法确认 Muse 登录状态，请检查浏览器运行环境和网络代理。")),
            }
        }
        SESSION_REFRESH => {
            let result = super::refresh_session(params)?;
            let updated = result["updated"] == true;
            Ok(tasks::result(true, if updated {
                "Muse 登录会话已验证，Cookie 已安全更新。"
            } else {
                "Muse 登录会话有效，Cookie 无需更新。"
            }))
        }
        _ => Err(Error::unsupported()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_check_is_a_manual_first_maintenance_task() {
        let tasks: Vec<tasks::Task> = serde_json::from_value(list()).expect("valid task list");
        assert_eq!(tasks.len(), 2);
        assert_eq!(tasks[0].id, SESSION_CHECK);
        assert_eq!(tasks[1].id, SESSION_REFRESH);
        assert!(tasks.iter().all(|task| !task.enabled));
        assert!(tasks.iter().all(|task| task.interval_ms == Some(24 * 60 * 60 * 1000)));
        assert_eq!(categories()[SESSION_CHECK], "maintenance");
        assert_eq!(categories()[SESSION_REFRESH], "maintenance");
    }
}
