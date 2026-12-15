//! 进程级故障注入 Helper：**仅用于集成测试**，不进入发布包。
//!
//! ── 它为什么存在 ──────────────────────────────────────────────
//! 真实 Muse Helper 行为正确，无法自然产生「输出半帧 JSON」「输出超长无
//! 换行数据」「stdout 写入失败」这些状态。要验证**读取端**（测试扮演网关）
//! 面对坏对端时的行为，就需要一个行为可控的**真实独立进程**——不是 mock，
//! 而是被 spawn、有真实退出码与真实 stdout 管道的子进程。
//!
//! 各模式由第一个命令行参数选择，见 `main` 的 match 分支。

use std::io::{Read, Write};
use std::time::Duration;

fn main() {
    let mode = std::env::args().nth(1).unwrap_or_default();
    match mode.as_str() {
        // 启动后立即异常退出，不读写任何帧。
        "exit-immediately" => std::process::exit(9),

        // 读到第一个完整请求（换行）后异常退出，模拟处理请求期间崩溃。
        "exit-after-first-request" => {
            let mut stdin = std::io::stdin();
            let mut byte = [0u8; 1];
            loop {
                match stdin.read(&mut byte) {
                    Ok(0) | Err(_) => break,
                    Ok(_) if byte[0] == b'\n' => break,
                    Ok(_) => {}
                }
            }
            std::process::exit(9);
        }

        // 输出一个被截断的 JSON 帧（没有换行），保持存活后退出。
        // 读取端应判为 UnexpectedEof，而不是把它当成一帧成功解析。
        "emit-truncated-json" => {
            let mut out = std::io::stdout();
            let _ = out.write_all(b"{\"id\":1,\"method\":\"pin");
            let _ = out.flush();
            // 只要保证「字节已进管道、写端随后关闭」即可；200 ms 足够，
            // 又不会让测试白等（读取端判定与这个时长无关）。
            std::thread::sleep(Duration::from_millis(200));
        }

        // 输出远超**调用方注入的**帧上限、且没有换行的数据，并且不主动退出。
        //
        // ── 为什么不按 128 MiB 的协议常量写 ─────────────────────────
        // 读取端（测试）用 `read_frame_with_limit` 把上限压到 64 KiB，这里写
        // 256 KiB 就足以越过它。若坚持按真实常量 128 MiB 写，一条测试要真
        // 写 128 MiB 进管道、读取端再堆同样大的缓冲 —— 占几百 MB 内存和数秒
        // 时间，却不多验证任何东西（两条路径是同一份代码，只差一个参数）。
        "emit-oversized-no-newline" => {
            let mut out = std::io::stdout();
            let block = vec![b'x'; 8 * 1024];
            let blocks = (256 * 1024) / (8 * 1024);
            for _ in 0..blocks {
                if out.write_all(&block).is_err() {
                    break;
                }
            }
            let _ = out.flush();
            // 保持进程存活：证明读取端不是靠对端 EOF 才判定超限。
            // 10 s 足够覆盖任何断言失败后的观察窗口，又不会在测试异常中断时
            // 留下一个睡 60 s 的孤儿把 CI 拖住（另有 kill_on_drop 兜底）。
            std::thread::sleep(Duration::from_secs(10));
        }

        // 持续写合法帧，直到 stdout 写入失败（对端关闭读端），然后正常退出。
        // Rust 默认忽略 SIGPIPE，write_all 会返回 Err 而非杀死进程。
        "write-until-broken-pipe" => {
            let mut out = std::io::stdout();
            let frame = b"{\"id\":1,\"result\":null}\n";
            loop {
                if out.write_all(frame).is_err() || out.flush().is_err() {
                    break;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            std::process::exit(0);
        }

        _ => std::process::exit(2),
    }
}
