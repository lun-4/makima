//! `makima daemon` and `makima ukai`.

use std::io::{self, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use async_signal::Signals;
use color_eyre::Result;
use color_eyre::eyre::Context;
use futures_lite::StreamExt;
use makima_storage::StateDir;
use serde_json::Value;
use smol::channel;
use tracing::error;
use ukai_daemon::{Client, Daemon, Options};
use ukai_protocol::{NodeInfo, Place, ProjectInfo, Request};

use super::storage::{SHUTDOWN_SIGNALS, prepare_serve};
use super::subcmd::print_lines;
use crate::cli::{ProjectAction, UkaiAction};

pub const DAEMON_READY_MSG: &str = "ukai daemon ready, node";
pub const DAEMON_STOPPED_MSG: &str = "ukai daemon stopped";
pub const NO_PROJECTS_MSG: &str = "no projects yet; add one with `makima ukai project add`";
pub const FORGOT_MSG: &str = "forgot the project; its folders are untouched";
const CLIENT_NAME: &str = "makima ukai";
const APP_DIR: &str = "ukai";
const MIGRATION_POLL: Duration = Duration::from_secs(30);
const UNKNOWN_NODE: &str = "unknown machine";

/// ukai's own state, next to makima's.
fn ukai_dir(state: &StateDir) -> PathBuf {
    state.path().with_file_name(APP_DIR)
}

/// Runs until SIGINT or SIGTERM (Ctrl-C on Windows), serving `makima.db` as `storage serve` does.
pub fn daemon(state: &StateDir, listen: SocketAddr, advertise: Option<String>) -> Result<()> {
    let mut signals = Signals::new(SHUTDOWN_SIGNALS).context("listen for shutdown signals")?;
    run_daemon(state, listen, advertise, async move {
        signals.next().await;
    })?;
    eprintln!("{DAEMON_STOPPED_MSG}");
    Ok(())
}

fn run_daemon(
    state: &StateDir,
    listen: SocketAddr,
    advertise: Option<String>,
    shutdown: impl Future<Output = ()>,
) -> Result<()> {
    let serving = prepare_serve(state, listen, advertise, &mut io::stderr())?;
    let daemon = Daemon::start(Options {
        state: state.clone(),
        ukai: ukai_dir(state),
        makima_version: env!("CARGO_PKG_VERSION").to_owned(),
        store: serving.store() as Arc<_>,
        migration_poll: MIGRATION_POLL,
    })?;
    eprintln!("{DAEMON_READY_MSG} {}", daemon.node());
    let (stop, stopped) = channel::bounded::<()>(1);
    thread::scope(|scope| {
        let store = scope.spawn(move || {
            serving.run(async move {
                let _ = stopped.recv().await;
            })
        });
        let served = daemon.run(shutdown);
        stop.close();
        match store.join() {
            Ok(Ok(())) => {}
            Ok(Err(error)) => error!(%error, "store server failed"),
            Err(_) => error!("store server panicked"),
        }
        Ok(served?)
    })
}

pub fn run(action: UkaiAction, state: &StateDir, mut out: &mut dyn Write) -> Result<()> {
    let mut client = Client::connect(state, CLIENT_NAME)?;
    match action {
        UkaiAction::Nodes => {
            let nodes: Vec<NodeInfo> = client.request(&Request::ListNodes {})?;
            print_lines(&mut out, nodes.iter().map(node_line))?;
        }
        UkaiAction::Project { action } => project(&mut client, action, out)?,
    }
    Ok(())
}

fn project(client: &mut Client, action: ProjectAction, mut out: &mut dyn Write) -> Result<()> {
    let nodes: Vec<NodeInfo> = client.request(&Request::ListNodes {})?;
    match action {
        ProjectAction::Add { path, name } => {
            let added: ProjectInfo = client.request(&Request::AddProject {
                path: absolute(path.as_deref().unwrap_or(Path::new(".")))?,
                name,
            })?;
            print_lines(&mut out, project_lines(&added, &nodes))?;
        }
        ProjectAction::List => {
            let projects: Vec<ProjectInfo> = client.request(&Request::ListProjects {})?;
            if projects.is_empty() {
                writeln!(out, "{NO_PROJECTS_MSG}")?;
            }
            let lines = projects
                .iter()
                .flat_map(|project| project_lines(project, &nodes));
            print_lines(&mut out, lines)?;
        }
        ProjectAction::Remove { project } => {
            client.request::<Value>(&Request::RemoveProject { project })?;
            writeln!(out, "{FORGOT_MSG}")?;
        }
        ProjectAction::Relocate { project, path } => {
            let path = absolute(&path)?;
            let moved: ProjectInfo = client.request(&Request::RelocatePrimary { project, path })?;
            print_lines(&mut out, project_lines(&moved, &nodes))?;
        }
    }
    Ok(())
}

/// The daemon has another working directory.
fn absolute(path: &Path) -> Result<String> {
    let absolute =
        std::path::absolute(path).with_context(|| format!("resolve {}", path.display()))?;
    Ok(absolute.to_string_lossy().into_owned())
}

fn node_line(node: &NodeInfo) -> String {
    let status = match (node.this, node.online) {
        (true, _) => "this machine",
        (false, true) => "online",
        (false, false) => "offline",
    };
    format!("{}  {}  {status}", node.id, node.name)
}

fn project_lines(project: &ProjectInfo, nodes: &[NodeInfo]) -> Vec<String> {
    let at = |place: &Place| {
        let machine = nodes
            .iter()
            .find(|node| node.id == place.machine)
            .map_or(UNKNOWN_NODE, |node| &node.name);
        format!("{machine}:{}", place.path)
    };
    let mut lines = vec![
        format!("{}  {}", project.id, project.name),
        format!("  primary  {}", at(&project.primary)),
    ];
    lines.extend(
        project
            .copies
            .iter()
            .map(|copy| format!("  copy     {}", at(&copy.place))),
    );
    lines
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::thread;
    use std::time::Instant;

    use makima_store_remote::{RemoteStore, discovery};
    use ukai_daemon::find;

    use super::*;
    use crate::cmd::storage::ALREADY_SERVING_ERR;

    const LOOPBACK: &str = "127.0.0.1:0";
    const START_LIMIT: Duration = Duration::from_secs(20);

    fn output(action: UkaiAction, state: &StateDir) -> Result<String> {
        let mut out = Vec::new();
        run(action, state, &mut out)?;
        Ok(String::from_utf8(out)?)
    }

    fn on_project(action: ProjectAction) -> UkaiAction {
        UkaiAction::Project { action }
    }

    #[test]
    fn the_daemon_serves_the_store_and_project_commands() {
        let root = tempfile::tempdir().unwrap();
        let state = StateDir::from_path(root.path().join("makima"));
        let folder = root.path().join("app");
        fs::create_dir(&folder).unwrap();
        assert!(output(UkaiAction::Nodes, &state).is_err(), "no daemon yet");
        let (stop, stopped) = channel::bounded::<()>(1);
        thread::scope(|scope| {
            let daemon = scope.spawn(|| {
                run_daemon(&state, LOOPBACK.parse().unwrap(), None, async move {
                    let _ = stopped.recv().await;
                })
            });
            let started = Instant::now();
            while find(&state).unwrap().is_none() {
                assert!(started.elapsed() < START_LIMIT, "the daemon never started");
                thread::yield_now();
            }
            let server = discovery::read(&state).unwrap().unwrap();
            RemoteStore::connect_once(&server.url, &server.token).unwrap();
            let second = prepare_serve(&state, LOOPBACK.parse().unwrap(), None, &mut Vec::new());
            let refused = second.err().unwrap().to_string();
            assert!(refused.starts_with(ALREADY_SERVING_ERR), "{refused}");

            assert!(
                output(UkaiAction::Nodes, &state)
                    .unwrap()
                    .contains("this machine")
            );
            let list = || output(on_project(ProjectAction::List), &state).unwrap();
            assert!(list().contains(NO_PROJECTS_MSG));
            let added = output(
                on_project(ProjectAction::Add {
                    path: Some(folder.clone()),
                    name: None,
                }),
                &state,
            )
            .unwrap();
            assert_eq!(list(), added);
            let project = added.split_whitespace().next().unwrap().to_owned();
            output(on_project(ProjectAction::Remove { project }), &state).unwrap();
            assert!(folder.is_dir());
            stop.close();
            daemon.join().unwrap().unwrap();
        });
        assert!(discovery::read(&state).unwrap().is_none());
    }
}
