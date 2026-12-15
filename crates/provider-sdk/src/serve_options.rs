use agent2api_provider_protocol as proto;

use crate::provider::BoxProvider;

#[derive(Clone, Copy, Default)]
pub struct ServeOptions {
    /// 在握手应答前初始化机器级资源；失败时拒绝握手。
    pub on_init: Option<fn(&proto::HostEnv) -> std::io::Result<()>>,
    /// 仅申报已在所有出站请求中应用账号 UA 的提供商。
    pub account_user_agent: Option<fn(&str) -> bool>,
    /// 关闭时**第一阶段**安静等待在途请求自行结束的宽限；`None` = 5 秒。
    ///
    /// ── 它管什么、不管什么 ──────────────────────────────────────
    /// 收尾必须先等 `native_call` 这类正在用浏览器/连接池的请求结束，才能
    /// `provider.shutdown()`，否则资源会在它们手里被拆掉。这个值只决定
    /// 「安静地等多久」，**不决定**等不到时怎么办：
    ///
    ///   · 宽限内归零 → 立即 `provider.shutdown()`；
    ///   · 宽限到期仍没归零 → 转入延迟收尾：继续等（没有上限），期间每
    ///     30 秒打一条诊断；在途归零之后才关 provider，然后才允许退出。
    ///
    /// 也就是说它**不是放弃点**。这里曾经写着「超时后继续收尾」，那等于
    /// 允许一边有人用、一边把资源拆掉；现在不允许了 —— 宁可退出得晚，
    /// 也不制造「资源已释放」的假象（`process::exit` 不跑 Drop，
    /// Chromium 会真的被留下）。
    pub shutdown_grace: Option<std::time::Duration>,
    /// 退出进程的方式。默认 `std::process::exit`。
    ///
    /// 仅供测试替换：否则一次 `shutdown` 请求会把测试进程本身带走。
    #[doc(hidden)]
    pub exit_process: Option<fn(i32)>,
}

pub fn serve_blocking(providers: Vec<BoxProvider>) {
    serve_blocking_with(providers, ServeOptions::default());
}

pub fn serve_blocking_with(providers: Vec<BoxProvider>, options: ServeOptions) {
    let runtime = match tokio::runtime::Builder::new_multi_thread().enable_all().build() {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("provider host: 建 tokio 运行时失败: {e}");
            std::process::exit(2);
        }
    };
    if let Err(e) = runtime.block_on(crate::serve::serve_with(providers, options)) {
        eprintln!("provider host: 主循环异常退出: {e}");
        std::process::exit(1);
    }
}
