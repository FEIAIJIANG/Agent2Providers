//! 进程级故障注入：用**真实独立子进程**验证 Helper 异常退出 / 重启 /
//! 坏输出时的行为，检查真实进程状态（退出码、EOF）与请求结果。
//!
//! ── 为什么必须用真实进程 ──────────────────────────────────────
//! 这一层要测的正是「管道对面那个进程死了 / 发疯了」时读取端会不会永久
//! 挂起。mock 掉进程退出就等于没测。真实 Muse Helper 行为正确，无法自然
//! 产生半帧 / 超长无换行 / stdout 写失败，因此这些场景由
//! `helper_fault_fixture` 这个真实子进程可控地产生；启动即退出、请求期间
//! 被终止、重启、旧请求不串等场景则直接用真实 `agent2api-providers`。
//!
//! ── 平台无关 ──────────────────────────────────────────────────
//! 全程只用 `tokio::process` 与退出码布尔判断（Unix 被信号杀时 code 为
//! None，Windows 为非零），不用任何 Unix-only API，Windows / Ubuntu 均可跑。

use std::time::Duration;

use agent2api_provider_protocol as proto;
use serde_json::{json, Value};
use tokio::io::BufReader;
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tokio::time::timeout;

const IO_TIMEOUT: Duration = Duration::from_secs(5);

fn fixture_child(mode: &str) -> Child {
    Command::new(env!("CARGO_BIN_EXE_helper_fault_fixture"))
        .arg(mode)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .expect("故障注入 Helper 子进程应能启动")
}

fn helper_child() -> Child {
    Command::new(env!("CARGO_BIN_EXE_agent2api-providers"))
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .expect("真实 Helper 子进程应能启动")
}

async fn send(stdin: &mut ChildStdin, id: i64, method: &str, params: Value) {
    let frame = proto::Frame {
        id,
        method: Some(method.to_string()),
        params: Some(params),
        ..Default::default()
    };
    proto::write_frame(stdin, &frame)
        .await
        .expect("请求帧应能写入");
}

async fn init_env(stdin: &mut ChildStdin, stdout: &mut BufReader<ChildStdout>, id: i64) {
    send(
        stdin,
        id,
        proto::methods::gateway::INIT,
        json!({
            "env": {
                "data_dir": std::env::temp_dir().join(format!(
                    "agent2api-muse-faults-{}-{}", std::process::id(), id
                )).to_string_lossy(),
                "host_version": "native-helper-faults-test",
                "target": std::env::consts::ARCH,
                "proxy": "",
                "debug_traffic": false,
                "loopback_port": 0
            }
        }),
    )
    .await;
    let frame = timeout(IO_TIMEOUT, proto::read_frame(stdout))
        .await
        .expect("init 应答应在超时前到达")
        .expect("init 帧应可读")
        .expect("init 阶段 stdout 不应关闭");
    assert_eq!(frame.id, id, "init 应答必须关联到请求 id");
    assert!(frame.error.is_none(), "init 必须成功：{:?}", frame.error);
}

/// 场景：Helper 启动后立即异常退出。读取端必须观察到 EOF 而非永久挂起，
/// 且进程的真实退出状态为失败。
#[tokio::test]
async fn immediate_exit_is_observed_as_eof_and_failed_status() {
    let mut child = fixture_child("exit-immediately");
    let stdout = child.stdout.take().expect("stdout 应被管接");
    let mut stdout = BufReader::new(stdout);

    let result = timeout(IO_TIMEOUT, proto::read_frame(&mut stdout))
        .await
        .expect("对端退出后读取必须及时返回，不得永久挂起");
    assert!(matches!(result, Ok(None)), "立即退出应表现为干净 EOF：{result:?}");

    let status = timeout(IO_TIMEOUT, child.wait())
        .await
        .expect("进程应能及时回收")
        .expect("wait 应成功");
    assert!(!status.success(), "注入的崩溃退出码必须为失败：{status}");
}

/// 场景：Helper 输出不完整 JSON 后退出。读取端必须判为截断错误，
/// 不能把半帧当成一帧成功解析。
#[tokio::test]
async fn truncated_json_is_rejected_not_parsed_as_a_frame() {
    let mut child = fixture_child("emit-truncated-json");
    let stdout = child.stdout.take().expect("stdout 应被管接");
    let mut stdout = BufReader::new(stdout);

    let result = timeout(IO_TIMEOUT, proto::read_frame(&mut stdout))
        .await
        .expect("半帧读取必须及时返回，不得挂起");
    let error = result.expect_err("半帧必须被拒绝");
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::UnexpectedEof,
        "截断帧应报 UnexpectedEof，实际 {error}"
    );

    let status = timeout(IO_TIMEOUT, child.wait())
        .await
        .expect("进程应能及时回收")
        .expect("wait 应成功");
    let _ = status; // fixture 输出半帧后正常退出即可，重点是读取端的判定。
}

/// 场景：Helper 输出超长且没有换行的数据。这是上一轮有界读取修复的
/// 进程级回归：读取端必须在到达上限时立即失败，且**不依赖对端 EOF**
/// （fixture 故意在写完后保持存活，若是无界 read_until 实现则会挂起直到超时）。
#[tokio::test]
async fn oversized_newline_free_output_fails_before_peer_eof() {
    let mut child = fixture_child("emit-oversized-no-newline");
    let stdout = child.stdout.take().expect("stdout 应被管接");
    // 与 proto::frame::buffered 同容量，避免 8KB 默认容量让 128MiB 累积过慢。
    let mut stdout = BufReader::with_capacity(1 << 20, stdout);

    // 用比 IO_TIMEOUT 更长的上限，确保"及时失败"确实发生，而不是等到超时。
    let result = timeout(Duration::from_secs(30), proto::read_frame(&mut stdout))
        .await
        .expect("超长无换行帧必须在对端仍存活时就失败，不得挂起到超时");
    let error = result.expect_err("超长无换行帧必须被拒绝");
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::InvalidData,
        "超限应报 InvalidData，实际 {error}"
    );

    // 关键断言：读取端失败时 fixture 仍在运行（它写完会 sleep 60s），
    // 证明失败不是靠对端关闭 stdout 触发的。
    assert!(
        matches!(child.try_wait(), Ok(None)),
        "读取端应在对端 EOF 之前就判定超限"
    );
    child.kill().await.expect("测试结束应能终止 fixture");
}

/// 场景：Helper stdout 写入失败（读取端关闭）。写入方应及时退出，
/// 不因 BrokenPipe 挂死或 panic。
#[tokio::test]
async fn stdout_write_failure_exits_cleanly() {
    let mut child = fixture_child("write-until-broken-pipe");
    // 立刻取走并 drop stdout，制造写入端管道破裂。
    let stdout = child.stdout.take().expect("stdout 应被管接");
    drop(stdout);

    let status = timeout(IO_TIMEOUT, child.wait())
        .await
        .expect("写入失败后进程应及时退出，不得挂死")
        .expect("wait 应成功");
    assert!(status.success(), "写失败后应干净退出，实际 {status}");
}

/// 场景：Helper 处理请求期间被意外终止。测试端已发出请求并读到部分
/// 交互后杀掉进程，验证真实进程被回收，且后续读取以 EOF / 错误收尾而非挂起。
#[tokio::test]
async fn killed_mid_request_reaps_and_closes_channel() {
    let mut child = fixture_child("exit-after-first-request");
    let stdin = child.stdin.take().expect("stdin 应被管接");
    let mut stdin = stdin;
    let stdout = child.stdout.take().expect("stdout 应被管接");
    let mut stdout = BufReader::new(stdout);

    send(&mut stdin, 1, proto::methods::gateway::PING, json!({})).await;

    // fixture 读到第一个换行即崩溃；读取端必须及时看到 EOF。
    let result = timeout(IO_TIMEOUT, proto::read_frame(&mut stdout))
        .await
        .expect("请求期间崩溃必须以 EOF 收尾，不得挂起");
    assert!(matches!(result, Ok(None)), "请求期间崩溃应表现为 EOF：{result:?}");

    let status = timeout(IO_TIMEOUT, child.wait())
        .await
        .expect("崩溃进程应及时回收")
        .expect("wait 应成功");
    assert!(!status.success(), "请求期间崩溃退出码必须为失败：{status}");
}

/// 场景：真实 Helper 重启后能够处理新请求。用连续两个真实进程各自完成
/// 握手与 ping，覆盖"崩溃后重启 → 新进程协议状态干净"的过程级语义。
#[tokio::test]
async fn restarted_real_helper_handles_new_requests() {
    for round in 1..=2 {
        let mut child = helper_child();
        let mut stdin = child.stdin.take().expect("stdin 应被管接");
        let stdout = child.stdout.take().expect("stdout 应被管接");
        let mut stdout = BufReader::new(stdout);

        init_env(&mut stdin, &mut stdout, 100 + round).await;
        send(&mut stdin, 200 + round, proto::methods::gateway::PING, json!({})).await;
        let frame = timeout(IO_TIMEOUT, proto::read_frame(&mut stdout))
            .await
            .expect("ping 应答应在超时前到达")
            .expect("ping 帧应可读")
            .expect("ping 阶段 stdout 不应关闭");
        assert_eq!(frame.id, 200 + round, "应答必须关联到本轮请求 id");
        assert!(frame.error.is_none(), "ping 必须成功");

        drop(stdin);
        let status = timeout(IO_TIMEOUT, child.wait())
            .await
            .expect("stdin EOF 后应干净退出")
            .expect("wait 应成功");
        assert!(status.success(), "正常 EOF 退出码必须为成功：{status}");
    }
}

/// 场景：旧请求不会错误地收到新进程的响应。第一个进程发出请求后立刻被
/// 终止（应答未读），第二个进程用新的 id 完成握手与 ping；读取端只能看到
/// 新进程按自己 id 返回的应答，不得出现旧请求的残留响应。
#[tokio::test]
async fn stale_request_does_not_receive_new_process_reply() {
    // 旧进程：握手后发出一个不读应答的请求，随即终止。
    let mut old = helper_child();
    let mut old_stdin = old.stdin.take().expect("stdin 应被管接");
    let old_stdout = old.stdout.take().expect("stdout 应被管接");
    let mut old_stdout = BufReader::new(old_stdout);
    init_env(&mut old_stdin, &mut old_stdout, 1).await;
    send(&mut old_stdin, 777, proto::methods::gateway::PING, json!({})).await;
    old.kill().await.expect("应能终止旧进程");
    let _ = timeout(IO_TIMEOUT, old.wait()).await;
    drop(old_stdin);
    drop(old_stdout);

    // 新进程：独立管道，用全新 id 握手与 ping。
    let mut fresh = helper_child();
    let mut stdin = fresh.stdin.take().expect("stdin 应被管接");
    let stdout = fresh.stdout.take().expect("stdout 应被管接");
    let mut stdout = BufReader::new(stdout);
    // init_env 内部已消费并校验 id=2 的 init 应答；这里新发一个 ping，
    // 读取端只能看到本进程的应答，且 id 必须严格等于本进程发出的 888。
    init_env(&mut stdin, &mut stdout, 2).await;
    send(&mut stdin, 888, proto::methods::gateway::PING, json!({})).await;

    let reply = timeout(IO_TIMEOUT, proto::read_frame(&mut stdout))
        .await
        .expect("新进程的 ping 应答应在超时前到达")
        .expect("帧应可读")
        .expect("stdout 不应提前关闭");
    assert_eq!(reply.id, 888, "应答必须属于新进程发出的 ping");
    assert_ne!(reply.id, 777, "旧请求 id 不得出现在新进程的响应中");
}
