//! Muse account-management maintenance actions shown in the host plugin panel.

use agent2api_wasm_sdk::{json, tasks, Error, Result, Value};

const SESSION_CHECK: &str = "session_check";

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
        }
    ])
}

pub fn categories() -> Value {
    json!({ SESSION_CHECK: tasks::Category::Maintenance })
}

pub fn run(params: &Value) -> Result<Value> {
    let task_id = params["task"].as_str()
        .or_else(|| params["id"].as_str()).unwrap_or("");
    if task_id != SESSION_CHECK {
        return Err(Error::unsupported());
    }
    let result = super::check_session(params)?;
    match result["status"].as_str() {
        Some("verified") => Ok(tasks::result(true, "Muse 登录状态正常；Cookie 未被修改。")),
        Some("logged_out") => Ok(tasks::result(false, "Muse Cookie 已失效，请重新导入登录凭据。")),
        _ => Ok(tasks::result(false, "暂时无法确认 Muse 登录状态，请检查浏览器运行环境和网络代理。")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_check_is_a_manual_first_maintenance_task() {
        let tasks: Vec<tasks::Task> = serde_json::from_value(list()).expect("valid task list");
        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].id, SESSION_CHECK);
        assert!(!tasks[0].enabled);
        assert_eq!(tasks[0].interval_ms, Some(24 * 60 * 60 * 1000));
        assert_eq!(categories()[SESSION_CHECK], "maintenance");
    }
}
