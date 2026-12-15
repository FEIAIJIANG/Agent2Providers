use agent2api_provider_protocol as proto;
use serde_json::{json, Value};
use tokio::io::BufReader;
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tokio::time::{timeout, Duration};

async fn send(stdin: &mut ChildStdin, id: i64, method: &str, params: Value) {
    let frame = proto::Frame {
        id,
        method: Some(method.to_string()),
        params: Some(params),
        ..Default::default()
    };
    proto::write_frame(stdin, &frame)
        .await
        .expect("request frame should be written");
}

async fn receive(stdout: &mut BufReader<ChildStdout>, expected_id: i64) -> proto::Frame {
    let frame = timeout(Duration::from_secs(10), proto::read_frame(stdout))
        .await
        .expect("native helper response should arrive before timeout")
        .expect("native helper response should be readable")
        .expect("native helper should not close stdout before responding");
    assert_eq!(frame.id, expected_id, "response must correlate to request id");
    frame
}

async fn start_helper() -> (Child, ChildStdin, BufReader<ChildStdout>) {
    let executable = env!("CARGO_BIN_EXE_agent2api-providers");
    let mut child = Command::new(executable)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .expect("provider helper process should spawn");
    let stdin = child.stdin.take().expect("helper stdin should be piped");
    let stdout = BufReader::new(child.stdout.take().expect("helper stdout should be piped"));
    (child, stdin, stdout)
}

async fn exercise_helper_process(instance: usize) {
    let data_dir = std::env::temp_dir().join(format!(
        "agent2api-muse-helper-process-test-{}-{instance}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&data_dir);
    let (mut child, mut stdin, mut stdout) = start_helper().await;

    send(
        &mut stdin,
        1,
        proto::methods::gateway::INIT,
        json!({
            "env": {
                "data_dir": data_dir.to_string_lossy(),
                "host_version": "native-helper-process-test",
                "target": std::env::consts::ARCH,
                "proxy": "",
                "debug_traffic": false,
                "loopback_port": 0
            }
        }),
    )
    .await;
    let initialized = receive(&mut stdout, 1).await;
    assert!(initialized.error.is_none(), "init must succeed: {:?}", initialized.error);
    let providers = initialized.result.expect("init must return provider metadata");
    assert!(
        providers.as_array().is_some_and(|items| items.iter().any(|item| item["id"] == "muse-runtime")),
        "real process handshake must advertise Muse Runtime"
    );

    send(
        &mut stdin,
        2,
        "native.helpers",
        json!({"provider":"muse-runtime"}),
    )
    .await;
    let helpers = receive(&mut stdout, 2).await;
    assert!(helpers.error.is_none(), "helper discovery must succeed");
    let helpers = helpers.result.expect("helper discovery result");
    assert_eq!(helpers[0]["id"], "muse.browser.v1");
    let operations = helpers[0]["operations"].as_array().expect("helper operations must be an array");
    for required in [
        "runtime.check",
        "runtime.status",
        "browser.start",
        "browser.stop",
        "context.ensure",
        "context.dispose",
        "context.set_cookies",
        "session.verify",
        "context.get_cookies",
        "chat.send",
        "media.generate_image",
        "media.generate_video",
        "media.cancel_video_generation",
        "media.prepare_latest_image",
        "media.read_chunk",
        "media.clear",
        "media.upload_begin",
        "media.upload_chunk",
        "media.upload_attach",
        "media.clear_uploads",
    ] {
        assert!(
            operations.iter().any(|operation| operation == required),
            "real helper process must advertise {required}"
        );
    }
    assert!(
        !operations.iter().any(|operation| operation == "cdp.send"),
        "raw CDP must never be exposed through the helper allowlist"
    );

    // A valid account key reaches the read-only status operation; malformed
    // account identities must be rejected before any browser state is consulted.
    send(
        &mut stdin,
        19,
        "native.call",
        json!({
            "provider":"muse-runtime",
            "caller":"muse",
            "helper":"muse.browser.v1",
            "operation":"runtime.status",
            "payload":{"host_account_id":"account-1"}
        }),
    )
    .await;
    let valid_status = receive(&mut stdout, 19).await;
    assert!(
        valid_status.error.is_none(),
        "a well-formed host account identity must reach the status operation"
    );

    let oversized_account = "a".repeat(129);
    for (index, account_id) in ["", " account-1", "account-1 ", "account/1", "account\n1", oversized_account.as_str()].into_iter().enumerate() {
        let request_id = 20 + index as i64;
        send(
            &mut stdin,
            request_id,
            "native.call",
            json!({
                "provider":"muse-runtime",
                "caller":"muse",
                "helper":"muse.browser.v1",
                "operation":"runtime.status",
                "payload":{"host_account_id":account_id}
            }),
        )
        .await;
        let response = receive(&mut stdout, request_id).await;
        let error = response.error.expect("malformed account identity must be rejected");
        assert_eq!(
            error.message,
            "宿主账号绑定无效",
            "malformed account identity case {index} must fail at the identity validation boundary"
        );
    }

    send(
        &mut stdin,
        3,
        "native.call",
        json!({
            "provider":"muse-runtime",
            "caller":"muse",
            "helper":"muse.browser.v1",
            "operation":"runtime.check",
            "payload":{}
        }),
    )
    .await;
    let runtime = receive(&mut stdout, 3).await;
    assert!(runtime.error.is_none(), "runtime.check must succeed");
    let runtime = runtime.result.expect("runtime report");
    assert_eq!(runtime["helper"], "muse.browser.v1");
    assert_eq!(runtime["runtime"], "chromium");
    assert!(runtime["available"].is_boolean());

    send(
        &mut stdin,
        4,
        "native.call",
        json!({
            "provider":"muse-runtime",
            "caller":"muse",
            "helper":"muse.browser.v1",
            "operation":"cdp.send",
            "payload":{"method":"Runtime.evaluate"}
        }),
    )
    .await;
    let rejected = receive(&mut stdout, 4).await;
    assert!(rejected.error.is_some(), "arbitrary CDP operations must be rejected");

    send(
        &mut stdin,
        5,
        "native.call",
        json!({
            "provider":"muse-runtime",
            "caller":"muse",
            "helper":"muse.browser.v1",
            "operation":"media.generate_video",
            "payload":{}
        }),
    )
    .await;
    let malformed_media = receive(&mut stdout, 5).await;
    assert_eq!(
        malformed_media.error.expect("empty video payload must be rejected").message,
        "视频生成参数无效",
        "empty video payload must fail shape validation before browser access"
    );

    // The process boundary must validate every typed field and reject extra
    // caller-controlled fields before touching a browser or account context.
    let invalid_media_payloads = [
        (json!({"host_account_id":"account-1","task_id":"","prompt":"hello","duration_seconds":8,"aspect_ratio":"16:9"}), "视频任务 ID 无效"),
        (json!({"host_account_id":" account-1","task_id":"task-1","prompt":"hello","duration_seconds":8,"aspect_ratio":"16:9"}), "宿主账号绑定无效"),
        (json!({"host_account_id":"account-1","task_id":"task-1","prompt":7,"duration_seconds":8,"aspect_ratio":"16:9"}), "视频提示词必须是文本"),
        (json!({"host_account_id":"account-1","task_id":"task-1","prompt":"hello","duration_seconds":true,"aspect_ratio":"16:9"}), "视频时长无效"),
        (json!({"host_account_id":"account-1","task_id":"task-1","prompt":"hello","duration_seconds":8,"aspect_ratio":16}), "视频宽高比无效"),
        (json!({"host_account_id":"account-1","task_id":"task-1","prompt":"hello","duration_seconds":8,"aspect_ratio":"16:9","account_key":"attacker"}), "视频生成只接受宿主账号、任务 ID、提示词、时长和宽高比"),
    ];
    for (index, (payload, expected_error)) in invalid_media_payloads.into_iter().enumerate() {
        let request_id = 6 + index as i64;
        send(
            &mut stdin,
            request_id,
            "native.call",
            json!({
                "provider":"muse-runtime",
                "caller":"muse",
                "helper":"muse.browser.v1",
                "operation":"media.generate_video",
                "payload":payload
            }),
        )
        .await;
        let response = receive(&mut stdout, request_id).await;
        let error = response.error.expect("invalid media payload must be rejected");
        assert_eq!(
            error.message,
            expected_error,
            "invalid media payload case {index} must fail its specific validation before browser access"
        );
    }

    // Cancellation and image operations share the same trusted account boundary.
    let oversized_task = "a".repeat(129);
    let invalid_followup_calls = [
        ("media.cancel_video_generation", json!({"host_account_id":" account-1","task_id":"task-1"}), "宿主账号绑定无效"),
        ("media.cancel_video_generation", json!({"host_account_id":"account-1","task_id":" task-1"}), "视频任务 ID 无效"),
        ("media.cancel_video_generation", json!({"host_account_id":"account-1","task_id":"task-1 "}), "视频任务 ID 无效"),
        ("media.cancel_video_generation", json!({"host_account_id":"account-1","task_id":"task\n1"}), "视频任务 ID 无效"),
        ("media.cancel_video_generation", json!({"host_account_id":"account-1","task_id":"task\u0000id"}), "视频任务 ID 无效"),
        ("media.cancel_video_generation", json!({"host_account_id":"account-1","task_id":oversized_task.as_str()}), "视频任务 ID 无效"),
        ("media.generate_image", json!({"host_account_id":"account/1","prompt":"hello"}), "宿主账号绑定无效"),
    ];
    for (index, (operation, payload, expected_error)) in invalid_followup_calls.into_iter().enumerate() {
        let request_id = 40 + index as i64;
        send(
            &mut stdin,
            request_id,
            "native.call",
            json!({
                "provider":"muse-runtime",
                "caller":"muse",
                "helper":"muse.browser.v1",
                "operation":operation,
                "payload":payload
            }),
        )
        .await;
        let response = receive(&mut stdout, request_id).await;
        let error = response.error.expect("invalid follow-up payload must be rejected");
        assert_eq!(
            error.message,
            expected_error,
            "invalid {operation} payload case {index} must fail the intended validation"
        );
    }

    // Rejected CDP and malformed media calls must not poison the process-level RPC loop.
    // The protocol ping is provider-independent and should still receive a reply.
    send(&mut stdin, 60, proto::methods::gateway::PING, json!({})).await;
    let ping = receive(&mut stdout, 60).await;
    assert!(ping.error.is_none(), "helper must remain responsive after a rejected operation");
    assert_eq!(ping.result, Some(Value::Null));

    drop(stdin);
    let status = timeout(Duration::from_secs(10), child.wait())
        .await
        .expect("helper should shut down cleanly after stdin EOF")
        .expect("helper process should exit");
    assert!(
        status.success(),
        "helper must exit successfully after stdin EOF, got {status}"
    );
    let _ = std::fs::remove_dir_all(data_dir);
}

#[tokio::test]
async fn muse_native_helper_uses_real_json_line_process_transport() {
    // Run twice to cover a clean helper restart with a fresh process and protocol state.
    exercise_helper_process(1).await;
    exercise_helper_process(2).await;
}
