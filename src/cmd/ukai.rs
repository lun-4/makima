//! `makima daemon` and `makima ukai`.

use std::io::{self, BufRead, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use async_signal::Signals;
use color_eyre::Result;
use color_eyre::eyre::{Context, bail};
use futures_lite::StreamExt;
use makima_storage::StateDir;
use serde_json::Value;
use smol::channel;
use tracing::error;
use ukai_daemon::{Client, Daemon, Network, Options, Relay, now_ms};
use ukai_protocol::{NodeInfo, Place, ProjectInfo, Request, RevocationImpact};

use super::storage::{SHUTDOWN_SIGNALS, is_yes, prepare_serve};
use super::subcmd::print_lines;
use crate::cli::{DaemonAction, ProjectAction, UkaiAction};

pub const DAEMON_READY_MSG: &str = "ukai daemon ready, node";
pub const DAEMON_STOPPED_MSG: &str = "ukai daemon stopped";
pub const NO_PROJECTS_MSG: &str = "no projects yet; add one with `makima ukai project add`";
pub const FORGOT_MSG: &str = "forgot the project; its folders are untouched";
pub const ENROLLED_MSG: &str = "enrolled; `makima ukai nodes` lists your machines";
pub const REVOKED_MSG: &str = "revoked; it is shut out of every machine that hears of this";
pub const REVOKE_PROMPT: &str = "revoke it for good? [y/N] ";
pub const NOT_REVOKED_ERR: &str = "nothing was revoked";
const RELAY_OFF: &str = "off";
const REDIAL: Duration = Duration::from_secs(30);
const CLIENT_NAME: &str = "makima ukai";
const APP_DIR: &str = "ukai";
const MIGRATION_POLL: Duration = Duration::from_secs(30);
const UNKNOWN_NODE: &str = "unknown machine";

/// ukai's own state, next to makima's.
fn ukai_dir(state: &StateDir) -> PathBuf {
    state.path().with_file_name(APP_DIR)
}

pub fn network(relay: Option<String>, no_discovery: bool) -> Network {
    Network {
        relay: match relay {
            None => Relay::Public,
            Some(relay) if relay == RELAY_OFF => Relay::Off,
            Some(url) => Relay::Custom(url),
        },
        discovery: !no_discovery,
        bind: None,
        redial: REDIAL,
    }
}

/// Runs until SIGINT or SIGTERM (Ctrl-C on Windows), serving `makima.db` as `storage serve` does.
pub fn daemon(
    state: &StateDir,
    listen: SocketAddr,
    advertise: Option<String>,
    network: Network,
) -> Result<()> {
    let mut signals = Signals::new(SHUTDOWN_SIGNALS).context("listen for shutdown signals")?;
    run_daemon(state, listen, advertise, network, async move {
        signals.next().await;
    })?;
    eprintln!("{DAEMON_STOPPED_MSG}");
    Ok(())
}

fn run_daemon(
    state: &StateDir,
    listen: SocketAddr,
    advertise: Option<String>,
    network: Network,
    shutdown: impl Future<Output = ()>,
) -> Result<()> {
    let serving = prepare_serve(state, listen, advertise, &mut io::stderr())?;
    let daemon = Daemon::start(Options {
        state: state.clone(),
        ukai: ukai_dir(state),
        makima_version: env!("CARGO_PKG_VERSION").to_owned(),
        store: serving.store() as Arc<_>,
        migration_poll: MIGRATION_POLL,
        network,
        now: Arc::new(now_ms),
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

/// `makima daemon enroll` and `makima daemon revoke`.
pub fn membership(
    action: DaemonAction,
    state: &StateDir,
    input: &mut dyn BufRead,
    out: &mut dyn Write,
) -> Result<()> {
    let mut client = Client::connect(state, CLIENT_NAME)?;
    match action {
        DaemonAction::Enroll { ticket: None, .. } => {
            let ticket: String = client.request(&Request::CreateTicket {})?;
            writeln!(out, "{ticket}")?;
        }
        DaemonAction::Enroll {
            ticket: Some(ticket),
            ..
        } => {
            client.request::<Value>(&Request::Enroll { ticket })?;
            writeln!(out, "{ENROLLED_MSG}")?;
        }
        DaemonAction::Revoke {
            node,
            keep,
            decline,
            yes,
        } => {
            let impact: RevocationImpact =
                client.request(&Request::RevocationImpactOf { node: node.clone() })?;
            let nodes: Vec<NodeInfo> = client.request(&Request::ListNodes {})?;
            for line in impact_lines(&node, &impact, &keep, &decline, &nodes) {
                writeln!(out, "{line}")?;
            }
            if !yes {
                write!(out, "{REVOKE_PROMPT}")?;
                out.flush()?;
                let mut answer = String::new();
                input.read_line(&mut answer)?;
                if !is_yes(&answer) {
                    bail!(NOT_REVOKED_ERR);
                }
            }
            client.request::<Value>(&Request::RevokeNode {
                node,
                keep_nodes: keep,
                decline_revocations: decline,
            })?;
            writeln!(out, "{REVOKED_MSG}")?;
        }
    }
    Ok(())
}

fn impact_lines(
    node: &str,
    impact: &RevocationImpact,
    keep: &[String],
    decline: &[String],
    nodes: &[NodeInfo],
) -> Vec<String> {
    let named = |id: &str| format!("{id}  {}", name_of(id, nodes));
    let mut lines = vec![format!("revoking {}", named(node))];
    lines.extend(impact.introduced.iter().map(|id| {
        let fate = if keep.contains(id) {
            "stays"
        } else {
            "is revoked too (--keep to spare it)"
        };
        format!("  it introduced {}: {fate}", named(id))
    }));
    lines.extend(impact.revoked.iter().map(|id| {
        let fate = if decline.contains(id) {
            "comes back"
        } else {
            "stays revoked (--decline to bring it back)"
        };
        format!("  it revoked {}: {fate}", named(id))
    }));
    lines
}

fn name_of<'a>(id: &str, nodes: &'a [NodeInfo]) -> &'a str {
    nodes
        .iter()
        .find(|node| node.id == id)
        .map_or(UNKNOWN_NODE, |node| &node.name)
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
    let at = |place: &Place| format!("{}:{}", name_of(&place.machine, nodes), place.path);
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

    fn offline() -> Network {
        Network {
            bind: Some(LOOPBACK.parse().unwrap()),
            ..network(Some(RELAY_OFF.to_owned()), true)
        }
    }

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
                run_daemon(
                    &state,
                    LOOPBACK.parse().unwrap(),
                    None,
                    offline(),
                    async move {
                        let _ = stopped.recv().await;
                    },
                )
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

            let member = |action, answer: &str| {
                let mut out = Vec::new();
                membership(action, &state, &mut answer.as_bytes(), &mut out)
                    .map(|()| String::from_utf8(out).unwrap())
            };
            let print = DaemonAction::Enroll {
                ticket: None,
                print_ticket: true,
            };
            let ticket = member(print, "").unwrap();
            let own = DaemonAction::Enroll {
                ticket: Some(ticket),
                print_ticket: false,
            };
            assert!(member(own, "").is_err());
            let revoke = DaemonAction::Revoke {
                node: "0a".repeat(32),
                keep: Vec::new(),
                decline: Vec::new(),
                yes: false,
            };
            let kept = member(revoke, "n\n").unwrap_err();
            assert_eq!(kept.to_string(), NOT_REVOKED_ERR);
            stop.close();
            daemon.join().unwrap().unwrap();
        });
        assert!(discovery::read(&state).unwrap().is_none());
    }
}
