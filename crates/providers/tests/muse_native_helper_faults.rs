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

/// 场景：Helper 输出超长且没有换行的数据。这是有界读取修复的进程级回归：
/// 读取端必须在到达上限时立即失败，且**不依赖对端 EOF**（fixture 故意在写完后
/// 保持存活，若是无界 `read_until` 实现则会挂起直到超时）。
///
/// ── 为什么注入 64 KiB 而不是用 128 MiB 的协议常量 ────────────────
/// 两条路径是同一份代码，只差一个参数。用真实常量意味着这条测试要真写
/// 128 MiB 进管道、读取端再堆同样大的缓冲（峰值几百 MB、数秒时间），却不多
/// 验证任何东西；换成一个能压住 fixture 的小上限后，测试仍是「真进程 + 真管道
/// + 真的在对端存活时失败」，代价降到几十 KB。
#[tokio::test]
async fn oversized_newline_free_output_fails_before_peer_eof() {
    // fixture 写 256 KiB 且不换行，必须在 64 KiB 处被判超限。
    const INJECTED_LIMIT: usize = 64 * 1024;

    let mut child = fixture_child("emit-oversized-no-newline");
    let stdout = child.stdout.take().expect("stdout 应被管接");
    let mut stdout = BufReader::new(stdout);

    let result = timeout(IO_TIMEOUT, proto::read_frame_with_limit(&mut stdout, INJECTED_LIMIT))
        .await
        .expect("超长无换行帧必须在对端仍存活时就失败，不得挂起到超时");
    let error = result.expect_err("超长无换行帧必须被拒绝");
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::InvalidData,
        "超限应报 InvalidData，实际 {error}"
    );
    assert!(
        error.to_string().contains(&INJECTED_LIMIT.to_string()),
        "错误里应写明被突破的上限，实际 {error}"
    );

    // 关键断言：读取端失败时 fixture 仍在运行，证明失败不是靠对端关闭 stdout
    // 触发的（它写完还在 sleep）。
    assert!(
        matches!(child.try_wait(), Ok(None)),
        "读取端应在对端 EOF 之前就判定超限"
    );
    child.kill().await.expect("测试结束应能终止 fixture");
    let _ = timeout(IO_TIMEOUT, child.wait()).await;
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

/// 场景：Helper 在服务一条请求时自己崩溃（读到请求后立即退出）。
///
/// ── 这条原来叫什么、为什么改名 ────────────────────────────────
/// 它原先叫 `killed_mid_request_*`，但**测试从未 kill 任何进程**：fixture
/// 自己读到换行就 `exit(9)`。名字与断言对不上，等于宣称覆盖了「被外部终止」
/// 却根本没测。真正的「被外部终止」见下一条用例，这条改为如实描述
/// 「对端在服务请求期间自行崩溃」。
#[tokio::test]
async fn crash_while_servicing_request_is_observed_as_eof_and_failure() {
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

/// 场景：Helper 服务请求期间**被外部强制终止**（由测试真的发信号杀掉它）。
///
/// 与上一条的区别是「谁让它死」：上一条是对端自己崩，这一条是宿主杀它。
/// 读取端在两种情况下都只该看到帧边界上的收尾（EOF 或截断），但这里额外要
/// 证明两件事：`kill` 之后进程真的被回收（拿得到失败退出状态，而不是留僵尸），
/// 并且读取不会挂住。
#[tokio::test]
async fn externally_killed_helper_reaps_and_closes_channel() {
    let mut child = helper_child();
    let mut stdin = child.stdin.take().expect("stdin 应被管接");
    let stdout = child.stdout.take().expect("stdout 应被管接");
    let mut stdout = BufReader::new(stdout);

    // 先握手，确保它是「活着且已就绪」的进程，而不是启动失败的空壳。
    init_env(&mut stdin, &mut stdout, 1).await;

    // 发出请求但不等应答，随即强制终止。
    send(&mut stdin, 2, proto::methods::gateway::PING, json!({})).await;
    // 用 `start_kill` 而不是 `kill`：后者内部已经 `wait` 过，之后再 `wait`
    // 拿不到状态。这里要的就是「杀 + 自己回收一次」。
    child.start_kill().expect("应能强制终止 Helper");

    let status = timeout(IO_TIMEOUT, child.wait())
        .await
        .expect("被终止的进程必须能及时回收，不得留下僵尸")
        .expect("wait 应成功");
    assert!(!status.success(), "强制终止的退出状态必须是失败：{status}");

    // 管道已关：读端必须以 EOF 或截断收尾，不得挂起。
    let result = timeout(IO_TIMEOUT, proto::read_frame(&mut stdout))
        .await
        .expect("进程被终止后读取必须及时返回，不得永久挂起");
    match result {
        // 恰好停在帧边界。
        Ok(None) => {}
        // 终止前应答已写出：那必须是本条请求的应答，不能是别人的。
        Ok(Some(frame)) => assert_eq!(frame.id, 2, "只可能是终止前已写出的 ping 应答"),
        // 停在帧中间：截断。这是「杀在写一半」时唯一正确的判定。
        Err(error) => assert_eq!(
            error.kind(),
            std::io::ErrorKind::UnexpectedEof,
            "被终止后的收尾只允许 EOF 或截断，实际 {error}"
        ),
    }
    drop(stdin);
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
