//! Launches `makima worker` processes for the TUI and sees to their end.

use std::collections::VecDeque;
use std::convert::Infallible;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::{Command as StdCommand, ExitStatus, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use color_eyre::Result;
use color_eyre::eyre::{Context, Report, bail, eyre};
use futures_lite::StreamExt;
use futures_lite::future::{or, pending};
use futures_lite::io::{AsyncBufReadExt, AsyncRead, AsyncWriteExt, BufReader};
use makima_config::StorageConfig;
use makima_config::env::ClientEnv;
use makima_config::project::{TrustAnswer, TrustQuestion};
use makima_domain::{LockExt, ModelPolicy};
use makima_lua::session_host::SHUTDOWN_LIMIT;
use makima_lua::{Frontend, Handover, OpenSession, WorkerAddress};
use makima_protocol::launch::Listening;
use makima_providers::ModelId;
use makima_ui::{Launcher, TabWorker, WorkerProcess, WorkerSetup};
use smol::process::{Child, ChildStdin, ChildStdout, Command};
use tracing::{error, info, warn};
use ukai_daemon::detach;

use super::handshake::{FromWorker, Ready, TrustReply};
use crate::cli::Cli;

/// What other clients of a worker call the TUI.
const CLIENT_NAME: &str = "tui";
#[cfg(unix)]
const PROGRAM_NAME: &str = "makima";
/// How long a worker may go without a word before it listens. A question to
/// the user does not count.
const START_TIMEOUT: Duration = Duration::from_secs(60);
const EXIT_TIMEOUT: Duration = SHUTDOWN_LIMIT.saturating_add(Duration::from_secs(3));
const KILL_TIMEOUT: Duration = Duration::from_secs(2);
/// Of what a worker prints, for the error when it does not start.
const KEPT_LINES: usize = 20;
const NOT_STARTED: &str = "the session worker did not start";

type AskTrust<'a> = &'a dyn Fn(&TrustQuestion) -> TrustAnswer;

pub(super) struct ProcessLauncher {
    program: PathBuf,
    cli_args: Vec<OsString>,
    cwd: Mutex<PathBuf>,
    processes: Mutex<Vec<Arc<Process>>>,
}

/// The first worker, with what only that one decides.
pub(super) struct FirstWorker {
    pub(super) worker: TabWorker,
    pub(super) resumed: Option<OpenSession>,
    pub(super) cwd: PathBuf,
    pub(super) storage: StorageConfig,
    pub(super) env: ClientEnv,
}

/// A worker process. A task of its own waits for its end.
struct Process {
    pid: u32,
    /// Its end tells the worker to leave.
    stdin: Mutex<Option<ChildStdin>>,
    /// Set once a daemon has the worker.
    released: AtomicBool,
    /// Set once it could have a session.
    is_ready: AtomicBool,
    kill: flume::Sender<()>,
    /// Closes once the process is over and `status` is there.
    gone: flume::Receiver<Infallible>,
    status: Mutex<Option<String>>,
}

impl ProcessLauncher {
    pub(super) fn new(program: PathBuf, cli: &Cli, cwd: PathBuf) -> Self {
        Self {
            program,
            cli_args: cli.worker_args(),
            cwd: Mutex::new(cwd),
            processes: Mutex::default(),
        }
    }

    /// Launches the worker of the first tab, which takes the model and the
    /// session named in {cli}. {ask_trust} is absent when nobody can answer.
    /// Later workers start where this one ended up.
    pub(super) fn launch_first(
        &self,
        cli: &Cli,
        ask_trust: Option<AskTrust<'_>>,
    ) -> Result<FirstWorker> {
        let mut command = self.command();
        command.args(cli.first_worker_args()).arg("worker");
        if ask_trust.is_some() {
            command.arg("--ask-trust");
        }
        let (ready, process) = self.start(command, ask_trust)?;
        let (resumed, cwd, storage) = (ready.resumed.clone(), ready.cwd.clone(), ready.storage);
        let env = ready.env.clone();
        self.cwd.lock_unpoisoned().clone_from(&cwd);
        Ok(FirstWorker {
            worker: attach(ready, process)?,
            resumed,
            cwd,
            storage,
            env,
        })
    }

    /// Blocks until every worker is over, and kills those that take too long.
    /// One that still starts, as for a reload, has nothing to save.
    pub(super) fn finish(&self) {
        let now = Instant::now();
        for process in self.processes.lock_unpoisoned().drain(..) {
            let is_ready = process.is_ready.load(Ordering::Acquire);
            let time = if is_ready {
                EXIT_TIMEOUT
            } else {
                Duration::ZERO
            };
            if !process.end(now + time) && is_ready {
                error!(
                    pid = process.pid,
                    "a session worker was stuck and was killed"
                );
            }
        }
    }

    fn command(&self) -> StdCommand {
        let mut command = StdCommand::new(&self.program);
        command
            .args(&self.cli_args)
            .current_dir(&*self.cwd.lock_unpoisoned());
        #[cfg(unix)]
        std::os::unix::process::CommandExt::arg0(&mut command, PROGRAM_NAME);
        detach(&mut command);
        command
    }

    fn start(
        &self,
        command: StdCommand,
        ask_trust: Option<AskTrust<'_>>,
    ) -> Result<(Ready, Arc<Process>)> {
        let started = Instant::now();
        let mut command = Command::from(command);
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .context(NOT_STARTED)?;
        let (stdin, stdout, stderr) =
            (child.stdin.take(), child.stdout.take(), child.stderr.take());
        let printed = Arc::new(Mutex::new(VecDeque::new()));
        if let Some(stderr) = stderr {
            smol::spawn(keep_last_lines(stderr, Arc::clone(&printed))).detach();
        }
        let process = Process::watch(child);
        {
            let mut processes = self.processes.lock_unpoisoned();
            processes.retain(|process| process.ended().is_none());
            processes.push(Arc::clone(&process));
        }
        let ready = smol::block_on(greet(stdin, stdout, ask_trust));
        match ready {
            Ok((ready, stdin)) => {
                *process.stdin.lock_unpoisoned() = Some(stdin);
                process.is_ready.store(true, Ordering::Release);
                info!(
                    pid = process.pid,
                    elapsed_ms = started.elapsed().as_millis() as u64,
                    "session worker started"
                );
                Ok((ready, process))
            }
            Err(Greeting::Refused(error)) => Err(error),
            Err(Greeting::Silent(error)) => {
                process.end(Instant::now() + KILL_TIMEOUT);
                let printed = Vec::from(printed.lock_unpoisoned().clone()).join("\n");
                let ended = process.ended().unwrap_or_default();
                let mut reason = error.wrap_err(format!("{NOT_STARTED} ({ended})"));
                if !printed.is_empty() {
                    reason = eyre!(printed).wrap_err(format!("{reason:#}"));
                }
                Err(reason)
            }
        }
    }
}

impl Launcher for ProcessLauncher {
    fn launch(&self, fallback: Option<ModelId>) -> Result<TabWorker, String> {
        let mut command = self.command();
        command.arg("worker");
        if let Some(model) = fallback {
            command.arg("--beside-model").arg(model.to_string());
        }
        self.start(command, None)
            .and_then(|(ready, process)| attach(ready, process))
            .map_err(|error| format!("{error:#}"))
    }
}

/// This very program, also after an update replaced its file.
pub(super) fn own_program() -> Result<PathBuf> {
    const RUNNING: &str = "/proc/self/exe";
    if cfg!(target_os = "linux") && Path::new(RUNNING).exists() {
        return Ok(RUNNING.into());
    }
    std::env::current_exe().context("find the makima program")
}

/// Why there is no worker.
enum Greeting {
    /// It said so itself.
    Refused(Report),
    Silent(Report),
}

async fn greet(
    stdin: Option<ChildStdin>,
    stdout: Option<ChildStdout>,
    ask_trust: Option<AskTrust<'_>>,
) -> Result<(Ready, ChildStdin), Greeting> {
    let (Some(mut stdin), Some(stdout)) = (stdin, stdout) else {
        return Err(Greeting::Silent(eyre!("it has no pipes")));
    };
    let mut lines = BufReader::new(stdout).split(b'\n');
    loop {
        let line = or(
            async {
                match lines.next().await {
                    Some(line) => line.map_err(Report::from),
                    None => Err(eyre!("it ended before it was ready")),
                }
            },
            async {
                smol::Timer::after(START_TIMEOUT).await;
                Err(eyre!("it said nothing for {} s", START_TIMEOUT.as_secs()))
            },
        )
        .await
        .map_err(Greeting::Silent)?;
        // A plugin may print while it loads.
        let Ok(message) = serde_json::from_slice::<FromWorker>(&line) else {
            continue;
        };
        match message {
            FromWorker::Ready(ready) => return Ok((*ready, stdin)),
            FromWorker::Failed(failure) => return Err(Greeting::Refused(failure.into())),
            FromWorker::AskTrust { question } => {
                let answer = ask_trust.map_or(TrustAnswer::NotNow, |ask| ask(&question));
                let told = async {
                    let mut line = serde_json::to_string(&TrustReply { answer })?;
                    line.push('\n');
                    stdin.write_all(line.as_bytes()).await?;
                    Ok(stdin.flush().await?)
                };
                told.await.map_err(Greeting::Silent)?;
            }
        }
    }
}

fn attach(ready: Ready, process: Arc<Process>) -> Result<TabWorker> {
    let Ready {
        listening:
            Listening {
                port,
                token,
                needs_login,
            },
        agent,
        ui,
        storage,
        env,
        allowed_models,
        excluded_models,
        trust_question,
        notice,
        warnings,
        cwd: _,
        resumed: _,
    } = ready;
    let address = WorkerAddress { port, token };
    let frontend = match Frontend::connect(address, CLIENT_NAME, Some(process.gone.clone())) {
        Ok(frontend) => frontend,
        Err(error) => {
            process.end(Instant::now() + KILL_TIMEOUT);
            bail!(Report::from(error).wrap_err("connect to the session worker"));
        }
    };
    Ok(TabWorker {
        frontend,
        setup: WorkerSetup {
            config: agent,
            ui_config: ui,
            input_history_size: storage.input_history_size,
            env,
            model_policy: ModelPolicy::new(&allowed_models, &excluded_models)?,
            trust_question,
            needs_login,
            notice,
            warnings,
            handover: Handover::None,
        },
        process,
    })
}

async fn keep_last_lines(output: impl AsyncRead + Unpin, kept: Arc<Mutex<VecDeque<String>>>) {
    let mut lines = BufReader::new(output).split(b'\n');
    while let Some(Ok(line)) = lines.next().await {
        let line = String::from_utf8_lossy(&line).trim_end().to_owned();
        warn!(line, "a session worker printed");
        let mut kept = kept.lock_unpoisoned();
        if kept.len() == KEPT_LINES {
            kept.pop_front();
        }
        kept.push_back(line);
    }
}

impl Process {
    fn watch(mut child: Child) -> Arc<Self> {
        let (kill, killed) = flume::bounded(1);
        let (going, gone) = flume::bounded(0);
        let process = Arc::new(Self {
            pid: child.id(),
            stdin: Mutex::default(),
            released: AtomicBool::new(false),
            is_ready: AtomicBool::new(false),
            kill,
            gone,
            status: Mutex::default(),
        });
        let watched = Arc::clone(&process);
        smol::spawn(async move {
            let over = child.status();
            let killing = async {
                if killed.recv_async().await.is_ok()
                    && let Err(error) = child.kill()
                {
                    warn!(%error, "a session worker was not killed");
                }
                pending().await
            };
            let status = or(over, killing)
                .await
                .map_or_else(|error| error.to_string(), describe);
            info!(pid = watched.pid, status, "session worker exited");
            *watched.status.lock_unpoisoned() = Some(status);
            drop(going);
        })
        .detach();
        process
    }
}

/// How the process ended, in words for the user.
fn describe(status: ExitStatus) -> String {
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        if let Some(signal) = status.signal() {
            return format!("killed by signal {signal}");
        }
    }
    match status.code() {
        Some(code) => format!("exited with code {code}"),
        None => status.to_string(),
    }
}

impl WorkerProcess for Process {
    fn ended(&self) -> Option<String> {
        self.status.lock_unpoisoned().clone()
    }

    fn release(&self) {
        self.released.store(true, Ordering::Release);
    }

    fn end(&self, deadline: Instant) -> bool {
        self.stdin.lock_unpoisoned().take();
        if self.released.load(Ordering::Acquire) {
            return true;
        }
        if self.gone.recv_deadline(deadline) == Err(flume::RecvTimeoutError::Disconnected) {
            return true;
        }
        let _ = self.kill.try_send(());
        let _ = self.gone.recv_timeout(KILL_TIMEOUT);
        false
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    const REASON: &str = "no model";
    const LAST: &str = "the last line";

    /// It ended the reading, and the worker's next words went nowhere.
    #[test]
    fn a_line_that_is_no_text_ends_nothing() {
        let failed = FromWorker::Failed((&eyre!(REASON)).into());
        let mut child = Command::new("sh")
            .args(["-c", r#"printf '\377\n%s\n' "$SAID""#])
            .env("SAID", serde_json::to_string(&failed).unwrap())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let greeting = smol::block_on(greet(child.stdin.take(), child.stdout.take(), None));
        assert!(matches!(greeting, Err(Greeting::Refused(error)) if error.to_string() == REASON));

        let printed = [b"\xff\n", LAST.as_bytes(), b"\n"].concat();
        let kept = Arc::default();
        smol::block_on(keep_last_lines(printed.as_slice(), Arc::clone(&kept)));
        assert_eq!(kept.lock_unpoisoned().back().unwrap(), LAST);
    }
}
