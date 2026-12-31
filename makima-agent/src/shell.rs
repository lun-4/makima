#[cfg(windows)]
use std::env;
#[cfg(windows)]
use std::os::windows::process::CommandExt;
#[cfg(any(windows, test))]
use std::path::Path;
use std::path::PathBuf;
use std::process::Command;
use std::time::{Duration, Instant};

#[cfg(unix)]
use std::os::unix::process::CommandExt;

use async_process::{Command as AsyncCommand, Stdio};
use futures_lite::StreamExt;
use futures_lite::future::or;
use futures_lite::io::{AsyncBufReadExt, AsyncRead, BufReader};
use thiserror::Error;

use crate::{ActorError, AgentConfig, AgentRef, CancelToken, ChildGuard, ManagerError};

use makima_config::Shell;
use makima_domain::shell::shell_message_start;

const STREAM_FLUSH_INTERVAL: Duration = Duration::from_millis(100);
const SHELL_TIMEOUT: Duration = Duration::from_secs(300);

#[cfg(windows)]
const GIT_INSTALL_ROOT: &str = "GIT_INSTALL_ROOT";
#[cfg(windows)]
const PROGRAM_FILES: &str = "ProgramFiles";
#[cfg(any(windows, test))]
const GIT_EXE: &str = "git.exe";
/// Relative to the Git installation. `bin/bash.exe` is the shim Git for
/// Windows ships so a plain spawn gets the same MSYS environment as its own
/// terminal.
#[cfg(any(windows, test))]
const GIT_BASH: &str = "bin/bash.exe";
/// The Git installation as seen from the parent of the directory on `PATH`:
/// the Git installer adds its own `cmd` or `bin`, Scoop adds its `shims`.
#[cfg(any(windows, test))]
const GIT_ROOTS: [&str; 2] = ["", "apps/git/current"];

/// Builds the command that runs `script` under the configured shell. Unix
/// always gets `bash -c`.
pub fn command(shell: impl Into<ResolvedShell>, script: &str) -> Command {
    let ResolvedShell { syntax, program } = shell.into();
    let mut command = Command::new(program);
    match syntax {
        #[cfg(windows)]
        Syntax::Cmd => {
            command
                .args(["/D", "/S", "/C"])
                .raw_arg(format!(r#""{script}""#));
        }
        #[cfg(windows)]
        Syntax::Powershell => {
            command.args(["-NoProfile", "-NonInteractive", "-Command", script]);
        }
        Syntax::Bash => {
            command.args(["-c", script]);
        }
    }
    command
}

/// What a shell reads, which decides its arguments.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Syntax {
    Bash,
    #[cfg(windows)]
    Cmd,
    #[cfg(windows)]
    Powershell,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedShell {
    syntax: Syntax,
    program: PathBuf,
}

impl From<Shell> for ResolvedShell {
    #[cfg(not(windows))]
    fn from(_: Shell) -> Self {
        Self::new(Syntax::Bash, "bash")
    }

    /// `auto` is Git Bash when there is one, and cmd.exe otherwise, so a
    /// machine without Git for Windows keeps working instead of spawning a
    /// bash that is not there.
    #[cfg(windows)]
    fn from(shell: Shell) -> Self {
        match shell {
            Shell::Auto => git_bash().map_or_else(
                || Self::new(Syntax::Cmd, "cmd.exe"),
                |bash| Self::new(Syntax::Bash, bash),
            ),
            Shell::Cmd => Self::new(Syntax::Cmd, "cmd.exe"),
            Shell::Powershell => Self::new(Syntax::Powershell, "powershell.exe"),
            Shell::Path(program) => Self::new(syntax_of(&program), program),
        }
    }
}

impl ResolvedShell {
    fn new(syntax: Syntax, program: impl Into<PathBuf>) -> Self {
        Self {
            syntax,
            program: program.into(),
        }
    }

    pub fn name(&self) -> &'static str {
        match self.syntax {
            Syntax::Bash => "bash",
            #[cfg(windows)]
            Syntax::Cmd => "cmd",
            #[cfg(windows)]
            Syntax::Powershell => "powershell",
        }
    }
}

#[cfg(windows)]
fn syntax_of(program: &Path) -> Syntax {
    let is = |name: &str| {
        program
            .file_stem()
            .is_some_and(|stem| stem.eq_ignore_ascii_case(name))
    };
    if is("cmd") {
        Syntax::Cmd
    } else if is("powershell") || is("pwsh") {
        Syntax::Powershell
    } else {
        Syntax::Bash
    }
}

#[cfg(windows)]
fn git_bash() -> Option<PathBuf> {
    let path = env::var_os("PATH").unwrap_or_default();
    find_git_bash(
        env::var_os(GIT_INSTALL_ROOT).map(PathBuf::from),
        env::split_paths(&path),
        env::var_os(PROGRAM_FILES).map(PathBuf::from),
        Path::is_file,
    )
}

/// Git for Windows exports `GIT_INSTALL_ROOT` only to its children, so a
/// session started from Explorer has to look for the installation. A
/// `bash.exe` on `PATH` is no answer: often it is the launcher of WSL, which
/// runs the command inside Linux.
#[cfg(any(windows, test))]
fn find_git_bash(
    install_root: Option<PathBuf>,
    path: impl Iterator<Item = PathBuf>,
    program_files: Option<PathBuf>,
    is_file: impl Fn(&Path) -> bool,
) -> Option<PathBuf> {
    let bash_in = |root: PathBuf| Some(root.join(GIT_BASH)).filter(|bash| is_file(bash));
    install_root
        .and_then(bash_in)
        .or_else(|| {
            path.filter(|dir| is_file(&dir.join(GIT_EXE)))
                .find_map(|dir| {
                    let parent = dir.parent()?;
                    GIT_ROOTS.iter().find_map(|root| bash_in(parent.join(root)))
                })
        })
        .or_else(|| bash_in(program_files?.join("Git")))
}

#[derive(Debug, Error)]
pub enum ShellError {
    #[error(transparent)]
    Manager(#[from] ManagerError),
    #[error(transparent)]
    Actor(#[from] ActorError),
    #[error("agent working directory is unavailable")]
    MissingConfig,
    #[error("could not save shell result: {0}")]
    Persistence(String),
}

pub struct ShellOutput {
    pub output: String,
    pub is_error: bool,
}

impl AgentRef {
    /// Runs an explicit user command. Both forms report output to the caller;
    /// only `visible` commands add their result to the next user turn.
    pub async fn run_shell(
        &self,
        command: &str,
        visible: bool,
        config: &AgentConfig,
        cancel: &CancelToken,
        on_output: impl Fn(&str) + Send,
    ) -> Result<ShellOutput, ShellError> {
        self.validate_live()?;
        let actor = self.actor()?;
        let policy = actor.effective_config().ok_or(ShellError::MissingConfig)?;
        let manager = self.manager();
        let _pass = or(
            async { Some(manager.tool_gate().pass(format!("$ {command}")).await) },
            async {
                cancel.cancelled().await;
                None
            },
        )
        .await;
        let (output, is_error) =
            match run_command(command, on_output, cancel, config, policy.context.cwd()).await {
                Ok(output) => (output, false),
                Err(output) => (output, true),
            };
        if visible {
            let label = if is_error { "Error" } else { "Output" };
            let start = shell_message_start(command);
            actor.record_preamble(format!("{start}\n{label}:\n{output}"))?;
            let journal = self.manager().journal();
            if journal.has_writer() {
                journal.flush().await.map_err(ShellError::Persistence)?;
            }
        }
        Ok(ShellOutput { output, is_error })
    }
}

async fn run_command(
    command: &str,
    on_output: impl Fn(&str),
    cancel: &CancelToken,
    config: &AgentConfig,
    cwd: &Path,
) -> Result<String, String> {
    let mut std_cmd = self::command(config.shell.clone(), command);
    std_cmd.current_dir(cwd).env("GIT_TERMINAL_PROMPT", "0");

    #[cfg(unix)]
    unsafe {
        std_cmd.pre_exec(|| {
            libc::setsid();
            Ok(())
        });
    }

    let mut cmd: AsyncCommand = std_cmd.into();
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    let mut child = cmd.spawn().map_err(|e| format!("failed to spawn: {e}"))?;

    let (line_tx, line_rx) = flume::unbounded::<String>();
    if let Some(stdout) = child.stdout.take() {
        spawn_line_reader(BufReader::new(stdout), line_tx.clone());
    }
    if let Some(stderr) = child.stderr.take() {
        spawn_line_reader(BufReader::new(stderr), line_tx.clone());
    }
    let mut guard = ChildGuard::new(child);
    drop(line_tx);

    let mut output = String::new();
    let mut line_count: usize = 0;
    let mut truncated = false;
    let mut last_flush = Instant::now();
    let deadline = Instant::now() + SHELL_TIMEOUT;

    macro_rules! race_deadline {
        ($future:expr) => {
            futures_lite::future::race(
                $future,
                futures_lite::future::race(
                    async {
                        smol::Timer::at(deadline).await;
                        Err(format!("timed out after {}s", SHELL_TIMEOUT.as_secs()))
                    },
                    async {
                        cancel.cancelled().await;
                        Err("cancelled".to_string())
                    },
                ),
            )
            .await
        };
    }

    loop {
        let line = race_deadline!(async { Ok(line_rx.recv_async().await.ok()) });
        match line {
            Ok(Some(line)) => {
                if !truncated {
                    if !output.is_empty() {
                        output.push('\n');
                    }
                    output.push_str(&line);
                    line_count += 1;
                    if output.len() > config.max_output_bytes
                        || line_count >= config.max_output_lines
                    {
                        truncated = true;
                    }
                }
            }
            Ok(None) => break,
            Err(e) => {
                guard.kill_and_reap().await;
                return Err(e);
            }
        }

        if last_flush.elapsed() >= STREAM_FLUSH_INTERVAL && !output.is_empty() {
            on_output(&output);
            last_flush = Instant::now();
        }
    }

    let status =
        race_deadline!(async { guard.status().await.map_err(|e| format!("wait error: {e}")) });
    match status {
        Ok(status) => {
            on_output(&output);
            if truncated {
                output.push_str("\n[truncated]");
            }
            if !status.success() {
                if output.is_empty() {
                    return Err(format!("exited with code {}", status.code().unwrap_or(-1)));
                }
                return Err(output);
            }
            Ok(output)
        }
        Err(e) => {
            guard.kill_and_reap().await;
            Err(e)
        }
    }
}

fn spawn_line_reader<R: AsyncRead + Unpin + Send + 'static>(
    reader: BufReader<R>,
    tx: flume::Sender<String>,
) {
    smol::spawn(async move {
        let mut lines = reader.lines();
        while let Some(line) = lines.next().await {
            let Ok(line) = line else { break };
            if tx.send(line).is_err() {
                break;
            }
        }
    })
    .detach();
}

#[cfg(test)]
mod tests {
    #[cfg(windows)]
    use std::{fs, io};

    use test_case::test_case;

    #[cfg(windows)]
    use super::ResolvedShell;
    use super::{Path, PathBuf, Shell, command, find_git_bash};

    const INSTALL_ROOT: &str = "/env/Git";
    const PROGRAM_FILES_DIR: &str = "/Program Files";
    const ENV_BASH: &str = "/env/Git/bin/bash.exe";
    const PROGRAM_FILES_BASH: &str = "/Program Files/Git/bin/bash.exe";
    #[cfg(windows)]
    const BATCH_SOURCE: &[u8] = b"@type \"%~1\"\r\n";
    #[cfg(windows)]
    const INPUT_CONTENT: &[u8] = b"hello from cmd\r\n";

    #[test_case(&[ENV_BASH, "/git/cmd/git.exe", "/git/bin/bash.exe"], Some(ENV_BASH) ; "install_root_comes_first")]
    #[test_case(&["/git/cmd/git.exe", "/git/bin/bash.exe", PROGRAM_FILES_BASH], Some("/git/bin/bash.exe") ; "installer_cmd_dir_before_program_files")]
    #[test_case(&["/git/bin/git.exe", "/git/bin/bash.exe"], Some("/git/bin/bash.exe") ; "installer_bin_dir")]
    #[test_case(&["/scoop/shims/git.exe", "/scoop/apps/git/current/bin/bash.exe"], Some("/scoop/apps/git/current/bin/bash.exe") ; "scoop_shims")]
    #[test_case(&["/scoop/shims/git.exe", "/git/cmd/git.exe", "/git/bin/bash.exe"], Some("/git/bin/bash.exe") ; "a_git_without_bash_does_not_end_the_search")]
    #[test_case(&[PROGRAM_FILES_BASH], Some(PROGRAM_FILES_BASH) ; "program_files_without_git_on_path")]
    #[test_case(&["/system32/bash.exe"], None ; "wsl_launcher_on_path_is_not_used")]
    fn git_bash_search(files: &[&str], expected: Option<&str>) {
        let path = ["/system32", "/scoop/shims", "/git/bin", "/git/cmd"];
        let found = find_git_bash(
            Some(INSTALL_ROOT.into()),
            path.iter().map(PathBuf::from),
            Some(PROGRAM_FILES_DIR.into()),
            |file| files.iter().any(|known| Path::new(known) == file),
        );
        assert_eq!(found.as_deref(), expected.map(Path::new));
    }

    #[cfg(not(windows))]
    #[test_case(Shell::Cmd ; "cmd")]
    #[test_case(Shell::Path("/opt/pwsh".into()) ; "path")]
    fn unix_always_uses_bash_dash_c(shell: Shell) {
        let command = command(shell, "echo hi");
        assert_eq!(command.get_program(), "bash");
        let args: Vec<_> = command.get_args().collect();
        assert_eq!(args, ["-c", "echo hi"]);
    }

    #[cfg(windows)]
    #[test_case(Shell::Cmd, "cmd.exe", "cmd" ; "cmd")]
    #[test_case(Shell::Powershell, "powershell.exe", "powershell" ; "powershell")]
    #[test_case(Shell::Path(r"D:\tools\CMD.EXE".into()), r"D:\tools\CMD.EXE", "cmd" ; "cmd_path")]
    #[test_case(Shell::Path(r"D:\ps\7\pwsh.exe".into()), r"D:\ps\7\pwsh.exe", "powershell" ; "pwsh_path")]
    #[test_case(Shell::Path(r"D:\msys\zsh.exe".into()), r"D:\msys\zsh.exe", "bash" ; "any_other_path")]
    fn each_shell_has_its_program_and_arguments(shell: Shell, program: &str, name: &str) {
        let script = "echo 42";
        let resolved = ResolvedShell::from(shell);
        assert_eq!(resolved.name(), name);
        let command = command(resolved, script);
        assert_eq!(command.get_program(), program);
        let expected: &[&str] = match name {
            "cmd" => &["/D", "/S", "/C", r#""echo 42""#],
            "powershell" => &["-NoProfile", "-NonInteractive", "-Command", script],
            _ => &["-c", script],
        };
        assert_eq!(command.get_args().collect::<Vec<_>>(), expected);
    }

    #[cfg(windows)]
    #[test_case("quoted command.cmd", "input file.txt", "output file.txt" ; "spaces")]
    #[test_case("quoted & command.cmd", "input & file.txt", "output & file.txt" ; "spaces_and_ampersands")]
    fn cmd_script_preserves_quotes_and_redirection(
        batch_file: &str,
        input_file: &str,
        output_file: &str,
    ) -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        fs::write(dir.path().join(batch_file), BATCH_SOURCE)?;
        fs::write(dir.path().join(input_file), INPUT_CONTENT)?;

        let script = format!(r#"".\{batch_file}" "{input_file}" > "{output_file}""#);
        let output = command(Shell::Cmd, &script)
            .current_dir(dir.path())
            .output()?;
        assert!(
            output.status.success(),
            "cmd exited with {}: {}",
            output.status,
            String::from_utf8_lossy(&output.stderr),
        );
        assert_eq!(fs::read(dir.path().join(output_file))?, INPUT_CONTENT);
        Ok(())
    }
}
