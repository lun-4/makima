//! What a worker is started with, and the checks before it is.
//!
//! A spawner turns a request into a spec, for example to put the worker into a sandbox. The checks
//! catch mistakes in what it says. They prove nothing about what its launcher does.

use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};

use makima_storage::paths::{canonical_key, normalize_path};
use thiserror::Error;
use ukai_plugins::{
    MAKIMA_LAUNCHER,
    contracts::{self, Network, Request, Spec},
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LaunchRequest {
    /// Runs the worker without a sandbox. The program comes first.
    pub argv: Vec<String>,
    /// Where the program is, for a launcher from which the first of `argv` cannot be reached.
    pub program: PathBuf,
    /// On top of the daemon's own environment.
    pub env: BTreeMap<String, String>,
    pub cwd: PathBuf,
    /// The id of the thread's project, which decides who the spawner is.
    pub project: Option<String>,
    /// What it needs and what is kept from it, apart from the store. A folder comes before what is in
    /// it.
    pub mounts: Vec<Mount>,
    /// What is kept from the worker, and yet it could put something else in its place, as the thread
    /// works in a folder around it or inside of it. No sandbox holds then.
    pub(crate) exposed: Option<PathBuf>,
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
    pub access: Access,
}

impl Mount {
    #[must_use]
    pub fn new(path: impl Into<PathBuf>, access: Access) -> Self {
        let path = path.into();
        Self { path, access }
    }
}

/// Later ones allow more.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum Access {
    /// It does not see what is in there.
    None,
    Read,
    Write,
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
    #[error("it lets the worker only read {}, and it has to write there", .0.display())]
    ReadOnly(PathBuf),
    #[error("it does not say that {} is kept from the worker", .0.display())]
    Unhidden(PathBuf),
    #[error("it opens {} to the worker, which would be able to take its sandbox away there", .0.display())]
    Opens(PathBuf),
    #[error(
        "the thread works around or inside of {}, so it could put something else there, and no sandbox would hold. Give the project another folder",
        .0.display()
    )]
    Exposed(PathBuf),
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
            mounts,
            program: _,
            project: _,
            exposed: _,
        } = request.clone();
        Ok(LaunchSpec {
            argv,
            env,
            cwd,
            mounts,
            network: NetworkAccess::Host,
        })
    }
}

fn text(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}

impl From<Mount> for contracts::Mount {
    fn from(mount: Mount) -> Self {
        Self {
            path: text(&mount.path),
            access: match mount.access {
                Access::None => contracts::Access::None,
                Access::Read => contracts::Access::Read,
                Access::Write => contracts::Access::Write,
            },
        }
    }
}

impl From<contracts::Mount> for Mount {
    fn from(mount: contracts::Mount) -> Self {
        let access = match mount.access {
            contracts::Access::None => Access::None,
            contracts::Access::Read => Access::Read,
            contracts::Access::Write => Access::Write,
        };
        Self::new(mount.path, access)
    }
}

impl From<&LaunchRequest> for Request {
    fn from(request: &LaunchRequest) -> Self {
        Self {
            argv: request.argv.iter().cloned().collect(),
            program: text(&request.program),
            env: request.env.clone(),
            cwd: text(&request.cwd),
            mounts: request.mounts.iter().cloned().map(Into::into).collect(),
            project: request.project.clone(),
        }
    }
}

impl From<Request> for LaunchRequest {
    fn from(request: Request) -> Self {
        Self {
            argv: request.argv.0,
            program: request.program.into(),
            env: request.env,
            cwd: request.cwd.into(),
            mounts: request.mounts.0.into_iter().map(Into::into).collect(),
            project: request.project,
            exposed: None,
        }
    }
}

impl From<LaunchSpec> for Spec {
    fn from(spec: LaunchSpec) -> Self {
        Self {
            argv: spec.argv.into_iter().collect(),
            env: Some(spec.env),
            cwd: text(&spec.cwd),
            mounts: spec.mounts.into_iter().map(Into::into).collect(),
            network: match spec.network {
                NetworkAccess::Host => Network::Host,
                NetworkAccess::None => Network::None,
            },
        }
    }
}

impl From<Spec> for LaunchSpec {
    fn from(spec: Spec) -> Self {
        Self {
            argv: spec.argv.0,
            env: spec.env.unwrap_or_default(),
            cwd: spec.cwd.into(),
            mounts: spec.mounts.0.into_iter().map(Into::into).collect(),
            network: match spec.network {
                Network::Host => NetworkAccess::Host,
                Network::None => NetworkAccess::None,
            },
        }
    }
}

/// What a worker gets of `mounts` in all, for a thread that works in `cwd`: every path as it really
/// is, each folder before what is in it. Of two that say something else about one path, the one that
/// allows less counts. Looks at the disk.
pub(crate) fn mounts_for(mounts: &[Mount], cwd: Option<&Path>) -> (Vec<Mount>, Option<PathBuf>) {
    let mut all = BTreeMap::new();
    let works_in = cwd.map(|cwd| Mount::new(cwd, Access::Write));
    for Mount { path, access } in mounts.iter().chain(&works_in) {
        let least = all.entry(canonical_key(path)).or_insert(*access);
        *least = (*least).min(*access);
    }
    let all = all.into_iter();
    let all = all.map(|(path, access)| Mount { path, access }).collect();
    let cwd = cwd.map(canonical_key);
    let exposed = mounts.iter().filter(|mount| mount.access < Access::Write);
    let mut exposed = exposed.filter(|mount| {
        let (named, real) = (normalize_path(&mount.path), canonical_key(&mount.path));
        let has_link_in = |cwd: &Path| named.ancestors().any(|at| is_link_in(cwd, at));
        // A folder that is mounted itself stays where it is. One around it can be renamed, and a
        // link replaced.
        cwd.as_ref().is_some_and(|cwd| {
            cwd.starts_with(&real)
                || real.starts_with(cwd) && real.parent() != Some(cwd)
                || has_link_in(cwd)
        })
    });
    (all, exposed.next().map(|mount| mount.path.clone()))
}

/// Whether `path` itself, and not only a folder around it, is a link that lies in `cwd`.
fn is_link_in(cwd: &Path, path: &Path) -> bool {
    let (Some(parent), Some(name)) = (path.parent(), path.file_name()) else {
        return false;
    };
    let lies_at = canonical_key(parent).join(name);
    lies_at.starts_with(cwd) && lies_at != canonical_key(path)
}

/// What the innermost mount around `path` says.
fn access_to(mounts: &[Mount], path: &Path) -> Option<Access> {
    let around = mounts.iter().filter(|mount| path.starts_with(&mount.path));
    let innermost = around.max_by_key(|mount| mount.path.components().count());
    innermost.map(|mount| mount.access)
}

/// Refuses a spec that a worker cannot run with, that gives it more than it may have, or whose
/// launcher is not in `allowed`.
pub(crate) fn check(
    spec: &LaunchSpec,
    request: &LaunchRequest,
    allowed: &[String],
) -> Result<(), SpecError> {
    let program = spec.argv.first().ok_or(SpecError::Empty)?;
    let is_makima = request.argv.first() == Some(program);
    let is_allowed = |allowed: &String| {
        if *allowed == MAKIMA_LAUNCHER {
            return is_makima;
        }
        // A path means that very program, and a name the program wherever it is.
        let is_path = Path::new(allowed).components().nth(1).is_some();
        allowed == program || (!is_path && Path::new(program).file_name() == Some(allowed.as_ref()))
    };
    if !allowed.iter().any(is_allowed) {
        return Err(SpecError::Launcher(program.clone()));
    }
    if let Some(path) = request.exposed.as_ref().filter(|_| !is_makima) {
        return Err(SpecError::Exposed(path.clone()));
    }
    let given = spec.mounts.iter();
    let given = given.map(|mount| Mount::new(normalize_path(&mount.path), mount.access));
    let given: Vec<_> = given.collect();
    for Mount { path, access } in &request.mounts {
        let path = path.clone();
        match (access_to(&given, &path), access) {
            (None, Access::None) => return Err(SpecError::Unhidden(path)),
            (None | Some(Access::None), Access::Read | Access::Write) => {
                return Err(SpecError::Mount(path));
            }
            (Some(Access::Read), Access::Write) => return Err(SpecError::ReadOnly(path)),
            _ => {}
        }
    }
    let opened = request.mounts.iter().chain(&given).find(|mount| {
        let allowed = access_to(&request.mounts, &mount.path);
        allowed.is_some_and(|allowed| access_to(&given, &mount.path) > Some(allowed))
    });
    if let Some(mount) = opened {
        return Err(SpecError::Opens(mount.path.clone()));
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

    const CONFIG: &str = "/home/me/.config/makima";
    const STATE: &str = "/home/me/.local/state/makima";
    const PLANS: &str = "/home/me/.local/state/makima/plans";

    fn request() -> LaunchRequest {
        LaunchRequest {
            argv: vec!["/opt/makima/bin/makima".to_owned(), "worker".to_owned()],
            program: "/opt/makima/bin/makima".into(),
            env: BTreeMap::from([("LANG".to_owned(), "C".to_owned())]),
            cwd: "/home/me/app".into(),
            project: Some("prj_1".to_owned()),
            mounts: vec![
                Mount::new("/home/me/.config/makima", Access::Read),
                Mount::new(STATE, Access::None),
                Mount::new(PLANS, Access::Write),
                Mount::new("/home/me/app", Access::Write),
            ],
            exposed: None,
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

    /// Instead of what the request says of it.
    fn set(spec: &mut LaunchSpec, path: &str, access: Access) {
        spec.mounts.retain(|mount| mount.path != Path::new(path));
        spec.mounts.push(Mount::new(path, access));
    }

    #[test_case(|_| {} ; "native")]
    #[test_case(|spec| spec.argv.insert(0, "bwrap".to_owned()) ; "listed_launcher")]
    #[test_case(|spec| spec.argv.insert(0, "/usr/bin/bwrap".to_owned()) ; "listed_launcher_by_path")]
    #[test_case(|spec| spec.argv.insert(0, "/opt/box/run".to_owned()) ; "listed_path")]
    #[test_case(|spec| spec.mounts.reverse() ; "in_another_order")]
    #[test_case(|spec| set(spec, "/home/me/.cargo", Access::Write) ; "another_folder")]
    #[test_case(|spec| set(spec, "/home/me/.ssh", Access::None) ; "hides_more")]
    #[test_case(|spec| { spec.mounts.retain(|mount| mount.path != Path::new("/home/me/app")); set(spec, "/home/me", Access::Write) } ; "a_folder_around")]
    fn a_spec_that_covers_everything_passes(change: fn(&mut LaunchSpec)) {
        assert_eq!(checked(change), Ok(()));
    }

    #[test_case(|spec| spec.argv.clear(), SpecError::Empty ; "nothing")]
    #[test_case(|spec| spec.argv.insert(0, "docker".to_owned()), SpecError::Launcher("docker".to_owned()) ; "unknown_launcher")]
    #[test_case(|spec| spec.argv[0] = "/tmp/makima2".to_owned(), SpecError::Launcher("/tmp/makima2".to_owned()) ; "another_program")]
    #[test_case(|spec| spec.argv[0] = "/tmp/makima".to_owned(), SpecError::Launcher("/tmp/makima".to_owned()) ; "another_makima")]
    #[test_case(|spec| spec.argv[0] = "makima".to_owned(), SpecError::Launcher("makima".to_owned()) ; "whatever_makima_is_found")]
    #[test_case(|spec| spec.argv.insert(0, "/tmp/run".to_owned()), SpecError::Launcher("/tmp/run".to_owned()) ; "same_name_as_a_listed_path")]
    #[test_case(|spec| spec.mounts.clear(), SpecError::Mount(CONFIG.into()) ; "no_mounts")]
    #[test_case(|spec| drop(spec.mounts.pop()), SpecError::Mount("/home/me/app".into()) ; "missing_mount")]
    #[test_case(|spec| spec.mounts[3].path = "/home/me/a".into(), SpecError::Mount("/home/me/app".into()) ; "same_prefix_of_a_name")]
    #[test_case(|spec| spec.mounts[3].path = "/home/me/app/../x".into(), SpecError::Mount("/home/me/app".into()) ; "mount_that_leads_elsewhere")]
    #[test_case(|spec| set(spec, "/home/me/app", Access::Read), SpecError::ReadOnly("/home/me/app".into()) ; "a_project_that_cannot_be_written")]
    #[test_case(|spec| drop(spec.mounts.remove(1)), SpecError::Unhidden(STATE.into()) ; "nothing_hides_the_state")]
    #[test_case(|spec| set(spec, STATE, Access::Read), SpecError::Opens(STATE.into()) ; "the_state_can_be_read")]
    #[test_case(|spec| set(spec, CONFIG, Access::Write), SpecError::Opens(CONFIG.into()) ; "the_config_can_be_written")]
    #[test_case(|spec| set(spec, "/home/me/.config/makima/ukai", Access::Write), SpecError::Opens("/home/me/.config/makima/ukai".into()) ; "a_part_of_the_config_can_be_written")]
    #[test_case(|spec| { spec.mounts.remove(0); set(spec, "/home/me", Access::Write) }, SpecError::Opens(CONFIG.into()) ; "everything_can_be_written")]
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

    /// Else the worker puts another config there, with no spawner in it.
    #[test_case("home", Some("home/.config/makima") ; "around_the_config")]
    #[test_case("home/.config/makima", Some("home/.config/makima") ; "the_config_itself")]
    #[test_case("home/.config/makima/ukai", Some("home/.config/makima") ; "inside_of_the_config")]
    #[test_case("home/.config", None ; "right_around_it")]
    #[test_case("home/app", None ; "beside_it")]
    fn a_thread_cannot_replace_what_is_kept_from_it(cwd: &str, exposed: Option<&str>) {
        cannot_replace(cwd, "home/.config/makima", exposed);
    }

    #[cfg(unix)]
    #[test_case("links", "links/makima", Some("links/makima") ; "the_last_step")]
    #[test_case("links", "links/config/makima", Some("links/config/makima") ; "a_step_before")]
    #[test_case("home/.config", "links/config/makima", None ; "a_link_out_of_its_reach")]
    fn a_thread_cannot_replace_a_link_to_what_is_kept_from_it(
        cwd: &str,
        config: &str,
        exposed: Option<&str>,
    ) {
        cannot_replace(cwd, config, exposed);
    }

    fn cannot_replace(cwd: &str, config: &str, exposed: Option<&str>) {
        let root = tempfile::tempdir().unwrap();
        let at = |path: &str| root.path().join(path);
        for folder in ["home/.config/makima/ukai", "home/app", "links"] {
            std::fs::create_dir_all(at(folder)).unwrap();
        }
        #[cfg(unix)]
        for (to, link) in [
            ("home/.config/makima", "links/makima"),
            ("home/.config", "links/config"),
        ] {
            std::os::unix::fs::symlink(at(to), at(link)).unwrap();
        }
        let kept = [Mount::new(at(config), Access::Read)];
        let (mounts, found) = mounts_for(&kept, Some(&at(cwd)));
        assert_eq!(found, exposed.map(at));
        let mut sorted = mounts.clone();
        sorted.sort_by(|one, other| one.path.cmp(&other.path));
        assert_eq!(mounts, sorted);

        let request = LaunchRequest {
            exposed: found,
            mounts,
            ..request()
        };
        let mut spec = NativeSpawner.spec(&request).unwrap();
        assert_eq!(
            check(&spec, &request, &allowed()),
            Ok(()),
            "there is no sandbox"
        );
        spec.argv.insert(0, "bwrap".to_owned());
        let refused = exposed.map(|path| SpecError::Exposed(at(path)));
        assert_eq!(check(&spec, &request, &allowed()).err(), refused);
    }
}
