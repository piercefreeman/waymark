use std::fs::File;
use std::path::Component;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};

use color_eyre::eyre::{WrapErr as _, bail};
use tokio::process::Command;
use tracing::{info, warn};

use crate::data;

/// How long to wait for the executor to exit once it has been killed.
const KILL_WAIT_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug)]
pub struct ExecutorProcess {
    /// The handle, until the exit is observed: a poll that sees the exit
    /// takes it, and so does the stop. `None` once it is gone.
    pub child: Option<waymark_managed_process::Child>,
    pub log_path: PathBuf,
}

impl ExecutorProcess {
    /// Polls the executor. Its exit status once the exit is observed, the
    /// handle gone with it; `None` while it runs, or once the handle is
    /// gone. A failed poll leaves the handle in place, for the stop to
    /// deal with.
    pub fn poll_exit(&mut self) -> Result<Option<std::process::ExitStatus>, std::io::Error> {
        waymark_managed_process::Child::try_observe_in(
            &mut self.child,
            waymark_managed_process::Child::try_wait,
        )
    }
}

pub async fn start_executor(
    args: &crate::cli::SoakArgs,
    run_dir: &Path,
) -> Result<ExecutorProcess, color_eyre::eyre::Report> {
    let http_enabled = !args.disable_http;
    let log_path = run_dir.join("executor.log");
    // `CARGO_MANIFEST_DIR` here is `crates/bin/soak-harness`, while the soak action module lives at
    // `<workspace>/python/tests/fixtures_actions/soak_actions.py` and the child binary is resolved from
    // `<workspace>/target/debug/waymark-executor`. Run the child from the workspace root and seed
    // `PYTHONPATH` with the workspace Python directories so `tests.fixtures_actions.soak_actions`
    // remains importable.
    let repo_root = repo_root();
    let log_file = File::create(&log_path)
        .wrap_err_with(|| format!("create executor log file {}", log_path.display()))?;
    let log_file_err = log_file
        .try_clone()
        .wrap_err_with(|| format!("clone executor log handle {}", log_path.display()))?;

    let mut cmd = executor_command();
    cmd.current_dir(&repo_root);
    cmd.env("WAYMARK_DATABASE_URL", args.dsn.expose_secret());
    // The main database's own URLs win over `WAYMARK_DATABASE_URL`: one
    // inherited from the harness's environment would point the executor at
    // another database than the one the harness resets and checks. The
    // shared migrations URL would do the same for both databases, which
    // the harness migrates through `--dsn` itself.
    cmd.env_remove("WAYMARK_MAIN_DATABASE_URL");
    cmd.env_remove("WAYMARK_MAIN_MIGRATIONS_DATABASE_URL");
    cmd.env_remove("WAYMARK_MIGRATIONS_DATABASE_URL");
    cmd.env("WAYMARK_USER_MODULE", &args.user_module);
    cmd.env("PYTHONPATH", soak_python_path(&repo_root)?);
    cmd.env("WAYMARK_WORKER_COUNT", args.worker_count.to_string());
    cmd.env(
        "WAYMARK_CONCURRENT_PER_WORKER",
        args.concurrent_per_worker.to_string(),
    );
    cmd.env(
        "WAYMARK_MAX_CONCURRENT_INSTANCES",
        args.max_concurrent_instances.to_string(),
    );
    cmd.env(
        "WAYMARK_POLL_INTERVAL_MS",
        args.poll_interval_ms.to_string(),
    );
    cmd.env(
        "WAYMARK_PERSIST_INTERVAL_MS",
        args.persist_interval_ms.to_string(),
    );
    cmd.env("WAYMARK_HTTP_ENABLED", http_enabled.to_string());
    cmd.env("WAYMARK_HTTP_ADDR", &args.http_addr);

    cmd.stdout(Stdio::from(log_file));
    cmd.stderr(Stdio::from(log_file_err));

    let child = waymark_managed_process::spawn(cmd).wrap_err("spawn waymark-executor process")?;
    info!(
        log_path = %log_path.display(),
        http_enabled,
        http_addr = %args.http_addr,
        "started executor process"
    );

    Ok(ExecutorProcess {
        child: Some(child),
        log_path,
    })
}

fn executor_command() -> Command {
    let repo_root = repo_root();
    let local_debug_bin = repo_root
        .join("target")
        .join("debug")
        .join(if cfg!(windows) {
            "waymark-executor.exe"
        } else {
            "waymark-executor"
        });
    if local_debug_bin.is_file() {
        return Command::new(local_debug_bin);
    }

    if let Some(executor_bin) = find_executable("waymark-executor") {
        return Command::new(executor_bin);
    }

    let mut command = Command::new("cargo");
    command
        .arg("run")
        .arg("--bin")
        .arg("waymark-executor")
        .arg("--");
    command
}

fn repo_root() -> PathBuf {
    let mut path = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    for _ in 0..3 {
        debug_assert!(
            path.components().next_back() != Some(Component::RootDir),
            "expected soak harness to live under workspace root"
        );
        path.pop();
    }
    path
}

fn soak_python_path(repo_root: &Path) -> Result<std::ffi::OsString, color_eyre::eyre::Report> {
    let mut python_paths = vec![
        repo_root.join("python"),
        repo_root.join("python").join("src"),
    ];
    if let Some(existing) = std::env::var_os("PYTHONPATH") {
        python_paths.extend(std::env::split_paths(&existing));
    }

    std::env::join_paths(&python_paths).wrap_err("build soak PYTHONPATH")
}

fn find_executable(bin: &str) -> Option<PathBuf> {
    let path_var = std::env::var_os("PATH")?;
    for directory in std::env::split_paths(&path_var) {
        let candidate = directory.join(bin);
        if candidate.is_file() {
            return Some(candidate);
        }
        #[cfg(windows)]
        {
            let exe_candidate = directory.join(format!("{bin}.exe"));
            if exe_candidate.is_file() {
                return Some(exe_candidate);
            }
        }
    }
    None
}

/// Asks the executor process to stop and waits for it, killing it when
/// `stop_timeout` runs out. An abort drops the process handle instead,
/// which kills the executor without waiting for it. An executor that exited
/// unsuccessfully, or that had to be killed on a platform where it could
/// have stopped on its own, is an error. Where the platform has no
/// graceful stop, the kill is the stop.
pub async fn shutdown_executor(
    executor: ExecutorProcess,
    stop_timeout: Duration,
    abort_token: &tokio_util::sync::CancellationToken,
) -> Result<(), color_eyre::eyre::Report> {
    // The exit was observed already: there is nothing left to stop.
    let Some(child) = executor.child else {
        return Ok(());
    };
    warn!(?stop_timeout, "stopping executor process");
    let shutdown = child.shutdown(stop_timeout, KILL_WAIT_TIMEOUT);
    let shutdown_result = abort_token.run_until_cancelled(shutdown).await;
    let outcome = match shutdown_result {
        Some(outcome) => outcome?,
        None => {
            bail!("aborted while stopping the executor process; it was killed");
        }
    };

    match outcome {
        waymark_managed_process::ShutdownOutcome::Exited(status) if status.success() => {
            info!(status = %status, "executor process stopped");
        }
        waymark_managed_process::ShutdownOutcome::Exited(status) => {
            bail!("executor process stopped with {status}");
        }
        waymark_managed_process::ShutdownOutcome::KillSent(status)
            if waymark_managed_process::Child::CAN_GRACEFULLY_TERMINATE =>
        {
            bail!("executor process did not stop within the timeout and was killed; {status}");
        }
        waymark_managed_process::ShutdownOutcome::KillSent(status) => {
            info!(status = %status, "executor process killed, as this platform has no graceful stop");
        }
    }
    Ok(())
}

pub async fn shutdown_executor_if_running(
    executor: &mut Option<ExecutorProcess>,
    stop_timeout: Duration,
    abort_token: &tokio_util::sync::CancellationToken,
) {
    if let Some(executor_process) = executor.take()
        && let Err(err) = shutdown_executor(executor_process, stop_timeout, abort_token).await
    {
        warn!(error = %err, "failed to stop executor process during error cleanup");
    }
}

pub async fn wait_for_node_sample(
    store: &waymark_observability_store_postgres::Store,
    timeout: Duration,
    startup_log_interval: Duration,
    executor: &mut ExecutorProcess,
) -> Result<(), color_eyre::eyre::Report> {
    let deadline = Instant::now() + timeout;
    let started = Instant::now();
    let mut last_log_at = Instant::now();

    while Instant::now() < deadline {
        if let Some(status) = executor
            .poll_exit()
            .wrap_err("check executor status during startup wait")?
        {
            let tail = crate::common::read_tail_lines(&executor.log_path, 80).unwrap_or_default();
            let tail_text = if tail.is_empty() {
                "executor log unavailable".to_string()
            } else {
                tail.join("\n")
            };
            bail!(
                "executor process exited before its first node sample: {status}\nlog tail:\n{tail_text}"
            );
        }

        if data::fetch_latest_node_sample(store).await?.is_some() {
            info!(
                startup_wait_secs = started.elapsed().as_secs_f64(),
                "first node sample detected"
            );
            return Ok(());
        }

        if last_log_at.elapsed() >= startup_log_interval {
            info!(
                startup_wait_secs = started.elapsed().as_secs_f64(),
                "waiting for the first node sample"
            );
            last_log_at = Instant::now();
        }

        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    bail!("timed out waiting for node samples; executor may not have started successfully");
}
