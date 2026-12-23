//! What a worker is started with, and the checks before it is.
//!
//! A spawner turns a request into a spec, for example to put the worker into a sandbox. The checks
//! catch mistakes in what it says. They prove nothing about what its launcher does.

use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};

use makima_storage::paths::normalize_path;
use thiserror::Error;
use ukai_plugins::{
    MAKIMA_LAUNCHER,
    contracts::{Network, Request, Spec},
};

/// What a worker needs to run.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LaunchRequest {
    /// Runs the worker without a sandbox. The program comes first.
    pub argv: Vec<String>,
    /// On top of the daemon's own environment.
    pub env: BTreeMap<String, String>,
    pub cwd: PathBuf,
    /// The id of the thread's project, which decides who the spawner is.
    pub project: Option<String>,
    /// Everything it reads or writes, apart from the store.
    pub paths: Vec<PathBuf>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LaunchSpec {
    pub argv: Vec<String>,
    /// On top of the daemon's own environment.
    pub env: BTreeMap<String, String>,
    pub cwd: PathBuf,
    pub mounts: Vec<Mount>,
    pub network: NetworkAccess,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Mount {
    pub path: PathBuf,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NetworkAccess {
    Host,
    None,
}

#[derive(Debug, Error, Eq, PartialEq)]
pub enum SpecError {
    #[error("it names no program to start")]
    Empty,
    #[error("it wants to start '{0}', which `allowed_launchers` does not list")]
    Launcher(String),
    #[error("it leaves out {}, which the worker needs", .0.display())]
    Mount(PathBuf),
    #[error("it gives the worker no network, which it needs for the daemon and the model")]
    Network,
}

pub trait Spawner: Send + Sync {
    /// The error is for the user.
    fn spec(&self, request: &LaunchRequest) -> Result<LaunchSpec, String>;
}

/// Starts workers as they are, without a sandbox.
pub struct NativeSpawner;

impl Spawner for NativeSpawner {
    fn spec(&self, request: &LaunchRequest) -> Result<LaunchSpec, String> {
        let LaunchRequest {
            argv,
            env,
            cwd,
            paths,
            project: _,
        } = request.clone();
        Ok(LaunchSpec {
            argv,
            env,
            cwd,
            mounts: paths.into_iter().map(|path| Mount { path }).collect(),
            network: NetworkAccess::Host,
        })
    }
}

fn text(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}

impl From<&LaunchRequest> for Request {
    fn from(request: &LaunchRequest) -> Self {
        Self {
            argv: request.argv.iter().cloned().collect(),
            env: request.env.clone(),
            cwd: text(&request.cwd),
            paths: request.paths.iter().map(|path| text(path)).collect(),
            project: request.project.clone(),
        }
    }
}

impl From<Request> for LaunchRequest {
    fn from(request: Request) -> Self {
        Self {
            argv: request.argv.0,
            env: request.env,
            cwd: request.cwd.into(),
            paths: request.paths.0.into_iter().map(PathBuf::from).collect(),
            project: request.project,
        }
    }
}

impl From<LaunchSpec> for Spec {
    fn from(spec: LaunchSpec) -> Self {
        Self {
            argv: spec.argv.into_iter().collect(),
            env: Some(spec.env),
            cwd: text(&spec.cwd),
            mounts: spec.mounts.iter().map(|mount| text(&mount.path)).collect(),
            network: match spec.network {
                NetworkAccess::Host => Network::Host,
                NetworkAccess::None => Network::None,
            },
        }
    }
}

impl From<Spec> for LaunchSpec {
    fn from(spec: Spec) -> Self {
        let mounts = spec.mounts.0.into_iter();
        Self {
            argv: spec.argv.0,
            env: spec.env.unwrap_or_default(),
            cwd: spec.cwd.into(),
            mounts: mounts.map(|path| Mount { path: path.into() }).collect(),
            network: match spec.network {
                Network::Host => NetworkAccess::Host,
                Network::None => NetworkAccess::None,
            },
        }
    }
}

/// Refuses a spec that a worker cannot run with, or whose launcher is not in `allowed`.
pub(crate) fn check(
    spec: &LaunchSpec,
    request: &LaunchRequest,
    allowed: &[String],
) -> Result<(), SpecError> {
    let program = spec.argv.first().ok_or(SpecError::Empty)?;
    let is_allowed = |allowed: &String| {
        if *allowed == MAKIMA_LAUNCHER {
            return request.argv.first() == Some(program);
        }
        // A path means that very program, and a name the program wherever it is.
        let is_path = Path::new(allowed).components().nth(1).is_some();
        allowed == program || (!is_path && Path::new(program).file_name() == Some(allowed.as_ref()))
    };
    if !allowed.iter().any(is_allowed) {
        return Err(SpecError::Launcher(program.clone()));
    }
    let mounts: Vec<PathBuf> = spec
        .mounts
        .iter()
        .map(|mount| normalize_path(&mount.path))
        .collect();
    let missing = request.paths.iter().find(|path| {
        let path = normalize_path(path);
        !mounts.iter().any(|mount| path.starts_with(mount))
    });
    if let Some(path) = missing {
        return Err(SpecError::Mount(path.clone()));
    }
    match spec.network {
        NetworkAccess::Host => Ok(()),
        NetworkAccess::None => Err(SpecError::Network),
    }
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::*;

    fn request() -> LaunchRequest {
        LaunchRequest {
            argv: vec!["/opt/makima/bin/makima".to_owned(), "worker".to_owned()],
            env: BTreeMap::from([("LANG".to_owned(), "C".to_owned())]),
            cwd: "/home/me/app".into(),
            project: Some("prj_1".to_owned()),
            paths: vec!["/home/me/app".into(), "/home/me/.config/makima".into()],
        }
    }

    fn allowed() -> Vec<String> {
        [MAKIMA_LAUNCHER, "bwrap", "/opt/box/run"]
            .map(str::to_owned)
            .to_vec()
    }

    fn checked(change: impl FnOnce(&mut LaunchSpec)) -> Result<(), SpecError> {
        let request = request();
        let mut spec = NativeSpawner.spec(&request).unwrap();
        change(&mut spec);
        check(&spec, &request, &allowed())
    }

    fn mount(path: &str) -> Mount {
        Mount { path: path.into() }
    }

    #[test_case(|_| {} ; "native")]
    #[test_case(|spec| spec.argv.insert(0, "bwrap".to_owned()) ; "listed_launcher")]
    #[test_case(|spec| spec.argv.insert(0, "/usr/bin/bwrap".to_owned()) ; "listed_launcher_by_path")]
    #[test_case(|spec| spec.argv.insert(0, "/opt/box/run".to_owned()) ; "listed_path")]
    #[test_case(|spec| spec.mounts = vec![mount("/home/me")] ; "parent_folder")]
    fn a_spec_that_covers_everything_passes(change: fn(&mut LaunchSpec)) {
        assert_eq!(checked(change), Ok(()));
    }

    #[test_case(|spec| spec.argv.clear(), SpecError::Empty ; "nothing")]
    #[test_case(|spec| spec.argv.insert(0, "docker".to_owned()), SpecError::Launcher("docker".to_owned()) ; "unknown_launcher")]
    #[test_case(|spec| spec.argv[0] = "/tmp/makima2".to_owned(), SpecError::Launcher("/tmp/makima2".to_owned()) ; "another_program")]
    #[test_case(|spec| spec.argv[0] = "/tmp/makima".to_owned(), SpecError::Launcher("/tmp/makima".to_owned()) ; "another_makima")]
    #[test_case(|spec| spec.argv[0] = "makima".to_owned(), SpecError::Launcher("makima".to_owned()) ; "whatever_makima_is_found")]
    #[test_case(|spec| spec.argv.insert(0, "/tmp/run".to_owned()), SpecError::Launcher("/tmp/run".to_owned()) ; "same_name_as_a_listed_path")]
    #[test_case(|spec| drop(spec.mounts.pop()), SpecError::Mount("/home/me/.config/makima".into()) ; "missing_mount")]
    #[test_case(|spec| spec.mounts = vec![mount("/home/me/a"), mount("/home/me/.config")], SpecError::Mount("/home/me/app".into()) ; "same_prefix_of_a_name")]
    #[test_case(|spec| spec.mounts = vec![mount("/home/me/x/../../you")], SpecError::Mount("/home/me/app".into()) ; "mount_that_leads_elsewhere")]
    #[test_case(|spec| spec.network = NetworkAccess::None, SpecError::Network ; "no_network")]
    fn a_spec_that_cannot_work_is_refused(change: fn(&mut LaunchSpec), why: SpecError) {
        assert_eq!(checked(change), Err(why));
    }

    #[test]
    fn nothing_is_lost_on_the_way_through_a_plugin() {
        let request = request();
        assert_eq!(LaunchRequest::from(Request::from(&request)), request);
        let spec = NativeSpawner.spec(&request).unwrap();
        assert_eq!(LaunchSpec::from(Spec::from(spec.clone())), spec);
    }

    #[test]
    fn makima_itself_has_to_be_allowed_too() {
        let request = request();
        let spec = NativeSpawner.spec(&request).unwrap();
        let refused = check(&spec, &request, &["bwrap".to_owned()]);
        assert_eq!(refused, Err(SpecError::Launcher(request.argv[0].clone())));
    }
}
