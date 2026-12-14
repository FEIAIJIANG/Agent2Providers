use agent2api_provider_protocol as proto;

use crate::provider::BoxProvider;

#[derive(Clone, Copy, Default)]
pub struct ServeOptions {
    /// 在握手应答前初始化机器级资源；失败时拒绝握手。
    pub on_init: Option<fn(&proto::HostEnv) -> std::io::Result<()>>,
    /// 仅申报已在所有出站请求中应用账号 UA 的提供商。
    pub account_user_agent: Option<fn(&str) -> bool>,
    /// 关闭时等待在途请求自行结束的宽限；`None` = 5 秒。
    ///
    /// ── 为什么需要这个上限 ──────────────────────────────────────
    /// 收尾必须先等 `native_call` 这类正在用浏览器/连接池的请求结束，才
    /// 能 `provider.shutdown()`，否则资源在别人手里被拆掉。但这些请求
    /// 不可抢占 —— 一个卡在上游的请求能让关闭永远等下去，那比资源晚释放
    /// 更糟（网关重启 Helper 时会一直等到自己超时）。所以是「等到宽限
    /// 为止」，超时后继续收尾并打印一条可诊断的记录。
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
