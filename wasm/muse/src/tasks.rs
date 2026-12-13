//! Muse account-management maintenance actions shown in the host plugin panel.

use agent2api_wasm_sdk::{json, tasks, Error, Result, Value};

const RUNTIME_CHECK: &str = "runtime_diagnostics";
const SESSION_CHECK: &str = "session_check";
const SESSION_REFRESH: &str = "session_refresh";
const MEDIA_HISTORY: &str = "media_history_summary";
const MEDIA_HISTORY_CLEAR: &str = "media_history_clear";
const MEDIA_ASSETS_CLEAR: &str = "media_assets_clear";
const VIDEO_WORKER: &str = "video_task_worker";

pub fn list() -> Value {
    json!([
        tasks::Task {
            id: RUNTIME_CHECK.into(),
            label: "检查 Muse 浏览器运行环境".into(),
            enabled: false,
            times: Vec::new(),
            interval_ms: Some(24 * 60 * 60 * 1000),
            utc_offset_minutes: 0,
            checkin: false,
            legacy_config: None,
        },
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
            id: MEDIA_HISTORY.into(),
            label: "查看 Muse 图片生成历史".into(),
            enabled: false,
            times: Vec::new(),
            interval_ms: Some(24 * 60 * 60 * 1000),
            utc_offset_minutes: 0,
            checkin: false,
            legacy_config: None,
        },
        tasks::Task {
            id: MEDIA_HISTORY_CLEAR.into(),
            label: "清理 Muse 图片历史索引".into(),
            enabled: false,
            times: Vec::new(),
            interval_ms: Some(24 * 60 * 60 * 1000),
            utc_offset_minutes: 0,
            checkin: false,
            legacy_config: None,
        },
        tasks::Task {
            id: MEDIA_ASSETS_CLEAR.into(),
            label: "清理 Muse 持久化媒体文件".into(),
            enabled: false,
            times: Vec::new(),
            interval_ms: Some(24 * 60 * 60 * 1000),
            utc_offset_minutes: 0,
            checkin: false,
            legacy_config: None,
        },
        tasks::Task {
            id: VIDEO_WORKER.into(),
            label: "处理 Muse 视频生成队列".into(),
            enabled: true,
            times: Vec::new(),
            interval_ms: Some(60 * 1000),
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
        RUNTIME_CHECK: tasks::Category::Maintenance,
        SESSION_CHECK: tasks::Category::Maintenance,
        SESSION_REFRESH: tasks::Category::Maintenance,
        MEDIA_HISTORY: tasks::Category::Maintenance,
        MEDIA_HISTORY_CLEAR: tasks::Category::Maintenance,
        MEDIA_ASSETS_CLEAR: tasks::Category::Maintenance,
        VIDEO_WORKER: tasks::Category::Maintenance
    })
}

pub fn run(params: &Value) -> Result<Value> {
    let task_id = params["task"].as_str()
        .or_else(|| params["id"].as_str()).unwrap_or("");
    match task_id {
        RUNTIME_CHECK => {
            let result = super::check_runtime(params)?;
            let proxy = result["proxyMode"].as_str().unwrap_or("not_configured");
            let contexts = result["contextCount"].as_u64().unwrap_or(0);
            let account_context = result["accountContext"] == true;
            let proxy_configured = result["accountProxyConfigured"] == true;
            let uploads = result["pendingUploads"].as_u64().unwrap_or(0);
            let media_active = result["mediaActive"] == true;
            let platform = result["platform"].as_str().unwrap_or("unknown");
            let architecture = result["architecture"].as_str().unwrap_or("unknown");
            let details = format!(
                "账号隔离上下文：{}；活动上下文总数：{contexts}；代理模式：{proxy}；账号代理已配置：{proxy_configured}；待上传参考素材：{uploads}；媒体任务活动：{media_active}；运行平台：{platform}/{architecture}",
                if account_context { "已建立" } else { "尚未建立" }
            );
            match result["status"].as_str() {
                Some("ready") => Ok(tasks::result(true, &format!("Muse Chromium Runtime 正常。{details}。未读取或输出代理地址、密码和 Cookie。"))),
                Some("browser_stopped") => Ok(tasks::result(true, &format!("已找到 Chromium；浏览器当前处于按需待机状态，执行 Muse 登录检查或生成任务时会自动启动。{details}。"))),
                _ => Ok(tasks::result(false, &format!("未找到 Chromium/Chrome；请安装浏览器并确认其可从 PATH 访问。{details}。"))),
            }
        }
        SESSION_CHECK => {
            let result = super::check_session(params)?;
            match result["status"].as_str() {
                Some("verified") => Ok(tasks::result(true, "Muse 登录状态正常；Cookie 未被修改。")),
                Some("logged_out") => Ok(tasks::result(false, "Muse Cookie 已失效，请重新导入登录凭据。")),
                _ => Ok(tasks::result(false, "暂时无法确认 Muse 登录状态，请检查浏览器运行环境和网络代理。")),
            }
        }
        MEDIA_HISTORY => {
            let result = super::media_admin::summary()?;
            let count = result["count"].as_u64().unwrap_or(0);
            let asset_count = result["asset_count"].as_u64().unwrap_or(0);
            let latest = result["latest"]["created_at"].as_i64().unwrap_or(0);
            let preview = result["latest"]["prompt_preview"].as_str().unwrap_or("暂无记录");
            let mime = result["latest"]["mime"].as_str().unwrap_or("未知格式");
            let bytes = result["latest"]["size_bytes"].as_u64().unwrap_or(0);
            let assets_preview = result["assets"].as_array().map(|items| items.iter().take(10)
                .map(|asset| format!("{}（{}，{} 字节）",
                    asset["resource_id"].as_str().unwrap_or("未知 ID"),
                    asset["mime_type"].as_str().unwrap_or("未知格式"),
                    asset["byte_length"].as_u64().unwrap_or(0)))
                .collect::<Vec<_>>().join("；"))
                .filter(|value| !value.is_empty()).unwrap_or_else(|| "暂无已封存媒体文件".into());
            Ok(tasks::result(true, &format!("Muse 图片生成历史：共 {count} 条（最多保留 50 条）；宿主持久化媒体文件：{asset_count} 个（当前最多展示 10 个）；最近记录时间戳：{latest}；格式：{mime}；大小：{bytes} 字节；提示词摘要：{preview}；媒体资源：{assets_preview}。")))
        }
        MEDIA_HISTORY_CLEAR => {
            let result = super::media_admin::clear()?;
            let count = result["count"].as_u64().unwrap_or(0);
            Ok(tasks::result(true, &format!("已清理 {count} 条 Muse 图片历史索引；不会删除此前已返回给调用方的图片文件。")))
        }
        MEDIA_ASSETS_CLEAR => {
            let result = super::media_admin::clear_assets()?;
            let deleted = result["deleted"].as_u64().unwrap_or(0);
            let removed = result["history_entries_removed"].as_u64().unwrap_or(0);
            let message = if result["truncated"] == true {
                format!("本次已删除 {deleted} 个媒体文件，并清理 {removed} 条对应历史记录；达到单次 1,000 个文件上限，仍有剩余文件，请再次运行。")
            } else {
                format!("已删除 {deleted} 个 Muse 持久化媒体文件，并清理 {removed} 条对应历史记录。")
            };
            Ok(tasks::result(true, &message))
        }
        VIDEO_WORKER => {
            let result = super::video::run_worker()?;
            let processed = result["processed"].as_u64().unwrap_or(0);
            let failed = result["failed"].as_u64().unwrap_or(0);
            Ok(tasks::result(failed == 0,
                &format!("Muse 视频队列检查完成：处理 {processed} 项，失败 {failed} 项。")))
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
        assert_eq!(tasks.len(), 7);
        assert_eq!(tasks[0].id, RUNTIME_CHECK);
        assert_eq!(tasks[1].id, SESSION_CHECK);
        assert_eq!(tasks[2].id, MEDIA_HISTORY);
        assert_eq!(tasks[3].id, MEDIA_HISTORY_CLEAR);
        assert_eq!(tasks[4].id, MEDIA_ASSETS_CLEAR);
        assert_eq!(tasks[5].id, VIDEO_WORKER);
        assert_eq!(tasks[6].id, SESSION_REFRESH);
        assert!(tasks.iter().filter(|task| task.id != VIDEO_WORKER).all(|task| !task.enabled));
        assert!(tasks.iter().find(|task| task.id == VIDEO_WORKER).is_some_and(|task| task.enabled));
        assert!(tasks.iter().filter(|task| task.id != VIDEO_WORKER)
            .all(|task| task.interval_ms == Some(24 * 60 * 60 * 1000)));
        assert_eq!(tasks.iter().find(|task| task.id == VIDEO_WORKER)
            .and_then(|task| task.interval_ms), Some(60 * 1000));
        assert_eq!(categories()[RUNTIME_CHECK], "maintenance");
        assert_eq!(categories()[SESSION_CHECK], "maintenance");
        assert_eq!(categories()[SESSION_REFRESH], "maintenance");
        assert_eq!(categories()[MEDIA_HISTORY], "maintenance");
        assert_eq!(categories()[MEDIA_HISTORY_CLEAR], "maintenance");
        assert_eq!(categories()[MEDIA_ASSETS_CLEAR], "maintenance");
        assert_eq!(categories()[VIDEO_WORKER], "maintenance");
    }
}
