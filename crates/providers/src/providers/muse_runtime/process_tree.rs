//! 每个 `BrowserRuntime` 独立的进程树边界。
//!
//! 背景：Chromium 的 launcher 进程退出后，renderer / GPU / utility 等子进程
//! 是独立进程，可能继续存活并持有临时 profile 目录的句柄（Windows 上会直接
//! 锁住目录）。只对 launcher 发信号无法保证整棵树消失。
//!
//! 边界规则：
//! - **Windows**：每个 Runtime 一个独立 Job Object，设置
//!   `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`。spawn 之后立刻把 launcher 纳入该
//!   Job；Job 成员派生的子进程默认继承成员身份，`TerminateJobObject` /
//!   关闭 Job 句柄只影响这一个 Runtime。
//! - **Ubuntu（unix）**：spawn 时 `process_group(0)`，让 launcher 成为独立
//!   进程组组长（pgid = pid）。子进程默认继承该 pgid，用 `killpg` 只清理这
//!   一个组。
//! - 绝不使用 `taskkill` / `pkill` 或按进程名匹配任何进程。
//!
//! 已知限制（不要当成已解决）：
//! 1. Windows 是 spawn 之后再 `AssignProcessToJobObject`，存在「launcher 在
//!    纳入 Job 之前就派生子进程」的极短窗口。现有依赖栈（tokio Command）拿
//!    不到线程句柄做 `CREATE_SUSPENDED` 恢复，也没有可用的原子入 Job 路径，
//!    所以这里**不宣称**原子覆盖，只保证纳入之后的整棵树可控。
//! 2. Ubuntu 上 `killpg(pgid, 0)` 判定组存活存在极小的 PGID 复用窗口
//!    （launcher 已回收、组恰好为空、pid 被新进程复用的瞬间）。launcher 退出
//!    后立刻检查，正常情况下组内仍有子进程，pgid 不会被复用。

use std::time::Duration;

/// 轮询进程树是否清空的间隔。
const TREE_POLL_INTERVAL: Duration = Duration::from_millis(50);

/// 清空进程树的结果。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TreeOutcome {
    /// 树里已经没有存活成员（CDP 正常关闭 / 全部自行退出）。
    AlreadyEmpty,
    /// 发现仍有存活成员，已定向终止并确认清空。
    Terminated,
}

/// 进程树控制的可注入视图。
///
/// 真实实现按平台在下面的 `platform` 模块里；测试用替身驱动「launcher 已
/// 退出但子进程仍存活」「树清不掉」「状态查不到」等路径。
pub(super) trait ProcessTreeControl {
    /// 树里是否仍有存活成员（不含已被回收的 launcher）。
    fn has_survivors(&mut self) -> Result<bool, String>;
    /// 定向终止本 Runtime 的整棵树；只影响自己的 Job / 进程组。
    fn terminate(&mut self) -> Result<(), String>;
    /// 树已确认清空、profile 已清理：释放边界句柄（幂等）。
    fn release(&mut self);
    /// 诊断描述。
    fn describe(&self) -> String;
}

/// 确认进程树清空：有存活成员就定向终止，并轮询到清空或超时。
///
/// 超时返回 `Err`，调用方必须保留 runtime 与 profile ——「已发送终止信号」
/// 不等于「进程树已退出」。
pub(super) async fn settle_process_tree<T: ProcessTreeControl + ?Sized>(
    tree: &mut T,
    grace: Duration,
) -> Result<TreeOutcome, String> {
    if !tree.has_survivors()? {
        return Ok(TreeOutcome::AlreadyEmpty);
    }
    tree.terminate()?;
    let deadline = tokio::time::Instant::now() + grace;
    loop {
        if !tree.has_survivors()? {
            return Ok(TreeOutcome::Terminated);
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(format!(
                "Chromium launcher 已退出，但进程树在 {}ms 内仍未清空（{}）；已保留 runtime 与 profile 目录",
                grace.as_millis(),
                tree.describe()
            ));
        }
        tokio::time::sleep(TREE_POLL_INTERVAL).await;
    }
}

/// 没有进程树边界时的占位（边界建立失败后的降级收尾路径使用）。
pub(super) struct NoTree;

impl ProcessTreeControl for NoTree {
    fn has_survivors(&mut self) -> Result<bool, String> {
        Ok(false)
    }

    fn terminate(&mut self) -> Result<(), String> {
        Ok(())
    }

    fn release(&mut self) {}

    fn describe(&self) -> String {
        "无进程树边界".to_string()
    }
}

#[cfg(windows)]
mod platform {
    use tokio::process::{Child, Command};
    use windows::core::PCWSTR;
    use windows::Win32::Foundation::{CloseHandle, HANDLE};
    use windows::Win32::System::JobObjects::{
        AssignProcessToJobObject, CreateJobObjectW, JobObjectBasicAccountingInformation,
        JobObjectExtendedLimitInformation, QueryInformationJobObject, SetInformationJobObject,
        TerminateJobObject, JOBOBJECT_BASIC_ACCOUNTING_INFORMATION,
        JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
    };

    use super::ProcessTreeControl;

    /// spawn 之前建好的 Job；spawn 之后立刻把 launcher 纳入。
    pub struct PendingTree {
        job: Option<HANDLE>,
    }

    // SAFETY: `PendingTree` 独占刚创建、尚未分配给任何进程的 Job 句柄；除本
    // 结构外没有别名，Win32 句柄操作/关闭可在任意线程调用。`HANDLE` 是
    // `*mut c_void` 新类型，不会自动实现 `Send`，但句柄本体按所有权可跨线程
    // 传递（与 std 的进程句柄一致）。缺了这个实现，Windows 下会在
    // `Mutex<Option<BrowserRuntime>>` 与 `SendFuture` 边界上编译失败。
    unsafe impl Send for PendingTree {}

    impl PendingTree {
        /// 建独立 Job 并设置 `KILL_ON_JOB_CLOSE`。
        pub(super) fn prepare(_command: &mut Command) -> Result<Self, String> {
            // SAFETY: 未命名的 Job，返回的句柄随后非空校验并由本结构独占。
            let job = unsafe { CreateJobObjectW(None, PCWSTR::null()) }
                .map_err(|error| format!("创建 Chromium Job Object 失败: {error}"))?;
            let mut limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
            limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
            // SAFETY: `limits` 尺寸与声明的类匹配，调用期间有效。
            let configured = unsafe {
                SetInformationJobObject(
                    job,
                    JobObjectExtendedLimitInformation,
                    (&limits as *const JOBOBJECT_EXTENDED_LIMIT_INFORMATION).cast(),
                    std::mem::size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
                )
            };
            if let Err(error) = configured {
                // SAFETY: `job` 是刚创建且独占的有效句柄。
                unsafe { let _ = CloseHandle(job); }
                return Err(format!("设置 Chromium Job Object 限制失败: {error}"));
            }
            Ok(Self { job: Some(job) })
        }

        /// spawn 之后立刻把 launcher 纳入 Job；失败即关闭句柄，绝不留下
        /// 「以为有边界、实际没有」的假保证。
        pub(super) fn attach(mut self, child: &Child) -> Result<ProcessTree, String> {
            let job = self.job.take().expect("PendingTree 尚未被 attach");
            let Some(raw) = child.raw_handle() else {
                // 子进程已经结束：Job 里不会有成员，仍保留句柄走统一收尾。
                return Ok(ProcessTree { job: Some(job) });
            };
            // SAFETY: `job` 是本结构创建的 Job；`raw` 是本 Runtime 刚 spawn 的
            // 直接子进程句柄（只按句柄操作，不按进程名匹配）。
            if let Err(error) = unsafe { AssignProcessToJobObject(job, HANDLE(raw)) } {
                // SAFETY: 同上，句柄有效且此处不再使用。
                unsafe { let _ = CloseHandle(job); }
                return Err(format!(
                    "无法把 Chromium 纳入独立 Job Object（进程树边界未建立）: {error}"
                ));
            }
            Ok(ProcessTree { job: Some(job) })
        }
    }

    impl Drop for PendingTree {
        fn drop(&mut self) {
            if let Some(job) = self.job.take() {
                // SAFETY: 句柄由本结构独占，Drop 只关闭一次。
                unsafe { let _ = CloseHandle(job); }
            }
        }
    }

    /// 一个 Runtime 专属的 Job Object 句柄。
    pub struct ProcessTree {
        job: Option<HANDLE>,
    }

    // SAFETY: `ProcessTree` 独占本 Runtime 的 Job 句柄（`Option` + `take`
    // 保证只关闭一次，无共享别名）；Win32 Job 操作与 `CloseHandle` 可在任意
    // 线程调用。`HANDLE` 内含裸指针不会自动 `Send`，但句柄所有权语义上是
    // `Send` 的：它就是 `BrowserRuntime` 的一部分，随 `tokio::sync::Mutex` 与
    // `SendFuture` 跨任务移动。
    unsafe impl Send for ProcessTree {}

    impl ProcessTree {
        /// Job 里当前存活的进程数（含刚终止尚未清账的）。
        pub(super) fn active_processes(&self) -> Result<u32, String> {
            let Some(job) = self.job else {
                return Ok(0);
            };
            let mut info = JOBOBJECT_BASIC_ACCOUNTING_INFORMATION::default();
            // SAFETY: `info` 尺寸与类匹配，输出缓冲有效。
            unsafe {
                QueryInformationJobObject(
                    Some(job),
                    JobObjectBasicAccountingInformation,
                    (&mut info as *mut JOBOBJECT_BASIC_ACCOUNTING_INFORMATION).cast(),
                    std::mem::size_of::<JOBOBJECT_BASIC_ACCOUNTING_INFORMATION>() as u32,
                    None,
                )
            }
            .map_err(|error| format!("查询 Chromium Job Object 状态失败: {error}"))?;
            Ok(info.ActiveProcesses)
        }
    }

    impl ProcessTreeControl for ProcessTree {
        fn has_survivors(&mut self) -> Result<bool, String> {
            Ok(self.active_processes()? > 0)
        }

        fn terminate(&mut self) -> Result<(), String> {
            let Some(job) = self.job else {
                return Ok(());
            };
            // SAFETY: 对本 Runtime 自己的 Job 定向终止，不影响其他 Runtime。
            unsafe { TerminateJobObject(job, 1) }
                .map_err(|error| format!("终止 Chromium Job Object 失败: {error}"))
        }

        fn release(&mut self) {
            if let Some(job) = self.job.take() {
                // SAFETY: 句柄由本结构独占，`take` 保证只关闭一次。
                unsafe { let _ = CloseHandle(job); }
            }
        }

        fn describe(&self) -> String {
            match self.active_processes() {
                Ok(active) => format!("job active_processes={active}"),
                Err(message) => format!("job 状态不可读（{message}）"),
            }
        }
    }

    impl Drop for ProcessTree {
        fn drop(&mut self) {
            self.release();
        }
    }
}

#[cfg(unix)]
mod platform {
    use tokio::process::{Child, Command};

    use super::ProcessTreeControl;

    /// spawn 之前没有实体资源：只在 Command 上设置「自成进程组」。
    pub struct PendingTree;

    impl PendingTree {
        pub(super) fn prepare(command: &mut Command) -> Result<Self, String> {
            // pgid = 子进程自己的 pid；它派生的 renderer / GPU 默认继承该 pgid。
            command.process_group(0);
            Ok(Self)
        }

        pub(super) fn attach(self, child: &Child) -> Result<ProcessTree, String> {
            let pid = child
                .id()
                .ok_or_else(|| "无法获取 Chromium 进程组标识（子进程已退出）".to_string())?;
            let pgid = libc::pid_t::try_from(pid)
                .map_err(|_| format!("Chromium 进程标识超出平台范围: {pid}"))?;
            Ok(ProcessTree { pgid })
        }
    }

    /// 一个 Runtime 专属的进程组（pgid = launcher 的 pid）。
    pub struct ProcessTree {
        pgid: libc::pid_t,
    }

    /// 组里是否还有进程：`killpg(pgid, 0)` 返回 0 即存在成员，`ESRCH` 表示组
    /// 已不存在；其他错误保守按「仍存在」处理。
    fn group_alive(pgid: libc::pid_t) -> bool {
        // SAFETY: 信号量 0 只做存在性探测，不终止进程；对象是本 Runtime 自己
        // 创建的进程组。
        let result = unsafe { libc::killpg(pgid, 0) };
        if result == 0 {
            return true;
        }
        std::io::Error::last_os_error().raw_os_error() != Some(libc::ESRCH)
    }

    impl ProcessTreeControl for ProcessTree {
        fn has_survivors(&mut self) -> Result<bool, String> {
            Ok(group_alive(self.pgid))
        }

        fn terminate(&mut self) -> Result<(), String> {
            // SAFETY: 只向本 Runtime 独立进程组发 SIGKILL，不匹配任何进程名。
            let result = unsafe { libc::killpg(self.pgid, libc::SIGKILL) };
            if result == 0 {
                return Ok(());
            }
            let error = std::io::Error::last_os_error();
            if error.raw_os_error() == Some(libc::ESRCH) {
                // 组已经空了：与「终止成功」等效。
                return Ok(());
            }
            Err(format!(
                "向 Chromium 进程组 {} 发送 SIGKILL 失败: {error}",
                self.pgid
            ))
        }

        fn release(&mut self) {
            // 进程组没有需要显式释放的句柄；pgid 只是整数。
        }

        fn describe(&self) -> String {
            format!("pgid={} alive={}", self.pgid, group_alive(self.pgid))
        }
    }
}

#[cfg(not(any(unix, windows)))]
mod platform {
    use tokio::process::{Child, Command};

    use super::ProcessTreeControl;

    /// 未支持进程树边界的平台：只保留占位，不宣称进程树保证。
    pub struct PendingTree;

    impl PendingTree {
        pub(super) fn prepare(_command: &mut Command) -> Result<Self, String> {
            Ok(Self)
        }

        pub(super) fn attach(self, _child: &Child) -> Result<ProcessTree, String> {
            Ok(ProcessTree)
        }
    }

    pub struct ProcessTree;

    impl ProcessTreeControl for ProcessTree {
        fn has_survivors(&mut self) -> Result<bool, String> {
            Ok(false)
        }

        fn terminate(&mut self) -> Result<(), String> {
            Ok(())
        }

        fn release(&mut self) {}

        fn describe(&self) -> String {
            "当前平台没有进程树边界".to_string()
        }
    }
}

pub(super) use platform::{PendingTree, ProcessTree};

#[cfg(all(test, unix))]
mod unix_tests {
    use super::{settle_process_tree, PendingTree, ProcessTreeControl, TreeOutcome};
    use std::process::Stdio;
    use std::time::Duration;
    use tokio::process::{Child, Command};

    /// 起一个「launcher 立刻退出、但同进程组里留下长命子进程」的替身。
    /// 不涉及 Chromium：`sh -c 'sleep 30 & exit 0'` 复现孤儿 renderer 形态。
    async fn spawn_orphan_leader() -> (Child, super::ProcessTree) {
        let mut command = Command::new("sh");
        command
            .arg("-c")
            .arg("sleep 30 & exit 0")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        let pending = PendingTree::prepare(&mut command).expect("prepare process group");
        let mut child = command.spawn().expect("spawn sh");
        let tree = pending.attach(&child).expect("attach process group");
        tokio::time::timeout(Duration::from_secs(5), child.wait())
            .await
            .expect("launcher 应及时退出")
            .expect("wait launcher");
        (child, tree)
    }

    #[tokio::test]
    async fn process_group_detects_and_cleans_orphaned_children() {
        let (_leader, mut tree) = spawn_orphan_leader().await;
        // launcher 已回收，但同组 sleep 仍存活 —— 正是 renderer/GPU 残留形态。
        assert!(
            tree.has_survivors().expect("query survivors"),
            "孤儿进程应被识别为存活"
        );

        let outcome = settle_process_tree(&mut tree, Duration::from_secs(2))
            .await
            .expect("定向终止后进程组应清空");
        assert_eq!(outcome, TreeOutcome::Terminated);
        assert!(!tree.has_survivors().expect("query after cleanup"));
        tree.release();
    }

    #[tokio::test]
    async fn clean_exit_does_not_force_terminate() {
        let mut command = Command::new("sh");
        command
            .arg("-c")
            .arg("exit 0")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        let pending = PendingTree::prepare(&mut command).expect("prepare");
        let mut child = command.spawn().expect("spawn sh");
        let mut tree = pending.attach(&child).expect("attach");
        tokio::time::timeout(Duration::from_secs(5), child.wait())
            .await
            .expect("launcher 应及时退出")
            .expect("wait launcher");

        let outcome = settle_process_tree(&mut tree, Duration::from_secs(2))
            .await
            .expect("空进程组应直接返回");
        assert_eq!(outcome, TreeOutcome::AlreadyEmpty);
    }

    #[tokio::test]
    async fn process_group_cleanup_does_not_touch_a_sibling_runtime() {
        let (_leader_a, mut tree_a) = spawn_orphan_leader().await;
        let (_leader_b, mut tree_b) = spawn_orphan_leader().await;

        let outcome = settle_process_tree(&mut tree_a, Duration::from_secs(2))
            .await
            .expect("A 的进程组应清空");
        assert_eq!(outcome, TreeOutcome::Terminated);

        assert!(
            tree_b.has_survivors().expect("query B survivors"),
            "清理 A 不得影响 B 的进程组"
        );
        let outcome_b = settle_process_tree(&mut tree_b, Duration::from_secs(2))
            .await
            .expect("B 的进程组应能独立清空");
        assert_eq!(outcome_b, TreeOutcome::Terminated);
    }
}

#[cfg(all(test, windows))]
mod windows_tests {
    use super::{settle_process_tree, PendingTree, ProcessTreeControl, TreeOutcome};
    use std::process::Stdio;
    use std::time::Duration;
    use tokio::process::{Child, Command};

    /// 起一个会派生子进程（ping）的替身：`cmd /C ping -n 30 127.0.0.1`。
    /// cmd 与 ping 构成「launcher → 子进程」的最小进程树，不涉及 Chromium。
    async fn spawn_cmd_with_child() -> (Child, super::ProcessTree) {
        let mut command = Command::new("cmd");
        command
            .arg("/C")
            .arg("ping -n 30 127.0.0.1 > NUL")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        let pending = PendingTree::prepare(&mut command).expect("prepare job object");
        let child = command.spawn().expect("spawn cmd");
        let tree = pending.attach(&child).expect("assign child to job object");
        (child, tree)
    }

    /// 等 Job 里的进程数达到 `expected`（cmd 拉起 ping 需要一点时间）。
    async fn wait_for_at_least(tree: &super::ProcessTree, expected: u32) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while tokio::time::Instant::now() < deadline {
            if let Ok(active) = tree.active_processes() {
                if active >= expected {
                    return;
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("等待 Job 内进程数达到 {expected} 超时");
    }

    #[tokio::test]
    async fn job_object_terminates_whole_tree_including_children() {
        let (mut child, mut tree) = spawn_cmd_with_child().await;
        // cmd 拉起 ping 之后，Job 里应至少有 2 个进程（cmd + ping）。
        wait_for_at_least(&tree, 2).await;

        let outcome = settle_process_tree(&mut tree, Duration::from_secs(5))
            .await
            .expect("TerminateJobObject 后 Job 应清空");
        assert_eq!(outcome, TreeOutcome::Terminated);

        let status = tokio::time::timeout(Duration::from_secs(5), child.wait())
            .await
            .expect("被 Job 终止后 launcher 应及时退出")
            .expect("wait launcher");
        assert!(!status.success(), "被强制终止的 launcher 不应报告成功退出");
        assert_eq!(tree.active_processes().expect("query after cleanup"), 0);
        tree.release();
    }

    #[tokio::test]
    async fn dropping_job_handle_kills_the_running_tree() {
        let (mut child, tree) = spawn_cmd_with_child().await;
        wait_for_at_least(&tree, 2).await;

        // 不显式 terminate：直接释放句柄，KILL_ON_JOB_CLOSE 应终止整个 Job。
        drop(tree);

        let status = tokio::time::timeout(Duration::from_secs(5), child.wait())
            .await
            .expect("关闭 Job 句柄后 launcher 应被终止")
            .expect("wait launcher");
        assert!(!status.success(), "KILL_ON_JOB_CLOSE 应强制结束 launcher");
    }

    #[tokio::test]
    async fn separate_jobs_do_not_kill_each_other() {
        let (mut child_a, mut tree_a) = spawn_cmd_with_child().await;
        let (mut child_b, mut tree_b) = spawn_cmd_with_child().await;
        wait_for_at_least(&tree_a, 2).await;
        wait_for_at_least(&tree_b, 2).await;

        let outcome = settle_process_tree(&mut tree_a, Duration::from_secs(5))
            .await
            .expect("A 的 Job 应清空");
        assert_eq!(outcome, TreeOutcome::Terminated);
        let _ = tokio::time::timeout(Duration::from_secs(5), child_a.wait()).await;

        assert!(
            tree_b.active_processes().expect("query B") >= 1,
            "终止 A 的 Job 不得影响 B 的 Job"
        );
        let outcome_b = settle_process_tree(&mut tree_b, Duration::from_secs(5))
            .await
            .expect("B 的 Job 应能独立清空");
        assert_eq!(outcome_b, TreeOutcome::Terminated);
        let _ = tokio::time::timeout(Duration::from_secs(5), child_b.wait()).await;
    }
}
