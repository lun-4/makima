//! Project records: which folder on which machine is a project's primary, and where its copies are.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use makima_storage::paths::{canonicalize_clean, normalize_path};
use makima_store_remote::protocol::generate_token;
use thiserror::Error;
use ukai_directory::{Body, Copy, Directory, Key, Location, NodeId, Project};
use ukai_plugins::contracts::PROJECT_PREFIX;
use ukai_protocol::{CopyInfo, Place, ProjectInfo};

use crate::folders::{Folders, Looks, NotKnown};
use crate::state::{State, StateError};

const PROJECT_ID_CHARS: usize = 12;
const SHORT_ID_CHARS: usize = 8;
/// File systems allow 255 for a whole name.
const MAX_NAME_BYTES: usize = 100;
/// How long the folders of projects are looked at.
const LOOK_LIMIT: Duration = Duration::from_secs(1);

#[derive(Debug, Error)]
pub enum ProjectError {
    #[error("{0} is not a folder")]
    NotAFolder(PathBuf),
    #[error("{path} is already part of project '{name}'")]
    AlreadyAdded { path: String, name: String },
    #[error("no project {0}")]
    Unknown(String),
    #[error("project '{project}' has no copy on {machine}")]
    NoCopy { project: String, machine: String },
    #[error("the primary of '{0}' is on another machine; relocate it there")]
    PrimaryElsewhere(String),
    #[error(transparent)]
    State(#[from] StateError),
}

/// A thread would go without the sandbox that its project may have.
#[derive(Debug, Error)]
#[error("{} does not answer, so it is not known whether a project has it; try again", .0.display())]
pub struct NoAnswer(PathBuf);

pub(crate) fn list(state: &State) -> Vec<ProjectInfo> {
    projects(&state.directory())
}

fn projects(directory: &Directory) -> Vec<ProjectInfo> {
    directory
        .live()
        .filter_map(|(key, body)| match (key, body) {
            (Key::Project { project }, Body::Project(entry)) => Some(ProjectInfo {
                id: project.clone(),
                name: entry.name.clone(),
                primary: place(entry.primary.machine, &entry.primary.path),
                copies: copies(directory, project),
                missing: Vec::new(),
            }),
            _ => None,
        })
        .collect()
}

fn copies(directory: &Directory, wanted: &str) -> Vec<CopyInfo> {
    directory
        .live()
        .filter_map(|(key, body)| match (key, body) {
            (Key::Copy { project, machine }, Body::Copy(copy)) if project == wanted => {
                Some(CopyInfo {
                    place: place(*machine, &copy.path),
                    copied_at_ms: copy.copied_at_ms,
                    from: copy.from.to_string(),
                    created_by_ukai: copy.created_by_ukai,
                })
            }
            _ => None,
        })
        .collect()
}

fn place(machine: NodeId, path: &str) -> Place {
    Place {
        machine: machine.to_string(),
        path: path.to_owned(),
    }
}

/// Makes a folder of this machine the primary of a new project.
pub(crate) fn add(
    state: &State,
    path: &Path,
    name: Option<String>,
) -> Result<ProjectInfo, ProjectError> {
    let path = folder(state, path)?;
    let name = name.unwrap_or_else(|| {
        Path::new(&path)
            .file_name()
            .map_or_else(|| path.clone(), |name| name.to_string_lossy().into_owned())
    });
    state.forget_made_folder(&path)?;
    let id = format!("{PROJECT_PREFIX}{}", &generate_token()[..PROJECT_ID_CHARS]);
    let entry = Project {
        name,
        primary: Location {
            machine: state.node,
            path,
        },
        primary_created_by_ukai: false,
    };
    state.write(vec![(project_key(&id), Body::Project(entry))])?;
    info(state, &id)
}

/// The canonical path of a folder on this machine that no project uses yet.
fn folder(state: &State, path: &Path) -> Result<String, ProjectError> {
    let path = canonicalize_clean(path);
    if !path.is_dir() {
        return Err(ProjectError::NotAFolder(path));
    }
    let path = path.to_string_lossy().into_owned();
    match at(state, &path) {
        Some(project) => Err(ProjectError::AlreadyAdded {
            path,
            name: project.name,
        }),
        None => Ok(path),
    }
}

/// The project that has a folder of this machine as its primary or a copy.
pub(crate) fn at(state: &State, path: &str) -> Option<ProjectInfo> {
    let here = place(state.node, path);
    projects(&state.directory()).into_iter().find(|project| {
        project.primary == here || project.copies.iter().any(|copy| copy.place == here)
    })
}

/// The project that a folder of this machine is in. Of several, the innermost.
///
/// A folder on a drive that hangs never answers, and somebody may wait who has given a lease away.
/// So after [`LOOK_LIMIT`] what is known by then counts: the paths as they are written, and of those
/// that answered also where their links lead. The ones of projects had none when they were added.
/// Fails when the links in `folder` itself were not followed.
pub(crate) async fn around(
    state: &State,
    links: &Arc<Looks<PathBuf>>,
    folder: &Path,
) -> Result<Option<String>, NoAnswer> {
    let around = look_around(state, links, folder).await;
    match around.is_found {
        true => Ok(around.project),
        false => Err(NoAnswer(folder.to_owned())),
    }
}

/// Whether a thread of `project` may work in `folder`: no other project is around it. Says no as well
/// when that is not known in time.
pub(crate) async fn has(
    state: &State,
    links: &Arc<Looks<PathBuf>>,
    project: &str,
    folder: &Path,
) -> bool {
    let around = look_around(state, links, folder).await;
    around.is_sure && around.project.as_deref() == Some(project)
}

struct Around {
    project: Option<String>,
    /// The links in the folder itself were followed.
    is_found: bool,
    /// Links were followed, on every drive in question.
    is_sure: bool,
}

async fn look_around(state: &State, links: &Arc<Looks<PathBuf>>, folder: &Path) -> Around {
    let mut places = places_here(state);
    if places.is_empty() {
        return Around {
            project: None,
            is_found: true,
            is_sure: true,
        };
    }
    let written = places.iter().map(|(_, path)| path.clone());
    let asked: BTreeSet<PathBuf> = written.chain([folder.to_owned()]).collect();
    let count = asked.len();
    let real = links.at(asked, LOOK_LIMIT).await;
    let resolved = places
        .iter()
        .filter_map(|(id, path)| Some((id.clone(), real.get(path)?.clone())));
    let resolved: Vec<_> = resolved.collect();
    places.extend(resolved);
    let found = real.get(folder);
    let as_written = normalize_path(folder);
    Around {
        project: innermost(&places, found.unwrap_or(&as_written)),
        is_found: found.is_some(),
        is_sure: real.len() == count,
    }
}

/// Every folder that a project has on this machine, with the project.
pub(crate) fn places_here(state: &State) -> Vec<(String, PathBuf)> {
    let here = state.node.to_string();
    let places = list(state).into_iter().flat_map(|project| {
        let copies = project.copies.into_iter().map(|copy| copy.place);
        copies
            .chain([project.primary])
            .map(move |place| (project.id.clone(), place))
    });
    places
        .filter(|(_, place)| place.machine == here)
        .map(|(id, place)| (id, place.path.into()))
        .collect()
}

fn innermost(places: &[(String, PathBuf)], folder: &Path) -> Option<String> {
    let around = places.iter().filter(|(_, path)| folder.starts_with(path));
    let innermost = around.max_by_key(|(_, path)| path.components().count());
    innermost.map(|(id, _)| id.clone())
}

fn project_key(id: &str) -> Key {
    Key::Project {
        project: id.to_owned(),
    }
}

pub(crate) fn find(state: &State, id: &str) -> Result<Project, ProjectError> {
    match state.directory().get(&project_key(id)) {
        Some(Body::Project(project)) => Ok(project.clone()),
        _ => Err(ProjectError::Unknown(id.to_owned())),
    }
}

pub(crate) fn copy_key(id: &str, machine: NodeId) -> Key {
    Key::Copy {
        project: id.to_owned(),
        machine,
    }
}

pub(crate) fn copy_on(state: &State, id: &str, machine: NodeId) -> Option<Copy> {
    match state.directory().get(&copy_key(id, machine)) {
        Some(Body::Copy(copy)) => Some(copy.clone()),
        _ => None,
    }
}

/// The folder that a project has on this machine, whether it is there or not.
pub(crate) fn folder_here(state: &State, id: &str) -> Option<PathBuf> {
    let project = find(state, id).ok()?;
    if project.primary.machine == state.node {
        return Some(project.primary.path.into());
    }
    copy_on(state, id, state.node).map(|copy| copy.path.into())
}

/// Where a thread works: the folder it began in or, once that is gone, the one its project has by
/// now. `None` when neither is there. As long as it is not known whether one is gone, no other takes
/// its place.
pub(crate) async fn folder_of_thread(
    state: &State,
    folders: &Folders,
    project: Option<&str>,
    cwd: &Path,
) -> Result<Option<PathBuf>, NotKnown> {
    if folders.has(cwd).await? {
        return Ok(Some(cwd.to_owned()));
    }
    let Some(folder) = project.and_then(|project| folder_here(state, project)) else {
        return Ok(None);
    };
    Ok(folders.has(&folder).await?.then_some(folder))
}

/// Whether [`folder_of_thread`] has none, if the `gone` folders are.
pub(crate) fn has_no_folder(
    state: &State,
    project: Option<&str>,
    cwd: &Path,
    gone: &BTreeSet<PathBuf>,
) -> bool {
    let of_project = || project.and_then(|project| folder_here(state, project));
    gone.contains(cwd) && of_project().is_none_or(|folder| gone.contains(&folder))
}

/// Projects that should have a folder on this machine and do not, if the `gone` folders are.
pub(crate) fn missing_here(state: &State, gone: &BTreeSet<PathBuf>) -> Vec<String> {
    let places = places_here(state).into_iter();
    let missing = places.filter(|(_, path)| gone.contains(path));
    let missing: BTreeSet<String> = missing.map(|(id, _)| id).collect();
    missing.into_iter().collect()
}

/// What a copy's folder is called: readable, unique, and one plain path component whatever the
/// project is called.
pub(crate) fn folder_name(project: &Project, id: &str) -> String {
    let plain = |text: &str| -> String {
        text.chars()
            .map(|letter| match letter {
                '.' | '_' => letter,
                letter if letter.is_alphanumeric() => letter,
                _ => '-',
            })
            .collect()
    };
    let mut name = plain(&project.name).trim_start_matches('.').to_owned();
    name.truncate(name.floor_char_boundary(MAX_NAME_BYTES));
    let id = id.strip_prefix(PROJECT_PREFIX).unwrap_or(id);
    let short: String = id.chars().take(SHORT_ID_CHARS).collect();
    format!("{name}-{}", plain(&short))
}

/// Another project that lives in `folder` on this machine, or in a folder below it.
pub(crate) fn inside(state: &State, id: &str, folder: &Path) -> Option<ProjectInfo> {
    let here = state.node.to_string();
    list(state).into_iter().find(|project| {
        let copies = project.copies.iter().map(|copy| &copy.place);
        project.id != id
            && copies
                .chain([&project.primary])
                .any(|place| place.machine == here && Path::new(&place.path).starts_with(folder))
    })
}

fn info(state: &State, id: &str) -> Result<ProjectInfo, ProjectError> {
    list(state)
        .into_iter()
        .find(|project| project.id == id)
        .ok_or_else(|| ProjectError::Unknown(id.to_owned()))
}

/// Forgets a project and its copies. No folder is touched.
pub(crate) fn remove(state: &State, id: &str) -> Result<(), ProjectError> {
    find(state, id)?;
    let mut keys: Vec<Key> = state
        .directory()
        .live()
        .filter_map(|(key, _)| match key {
            Key::Copy { project, .. } if project == id => Some(key.clone()),
            _ => None,
        })
        .collect();
    keys.push(project_key(id));
    state.write(keys.into_iter().map(|key| (key, Body::Tombstone)).collect())?;
    Ok(())
}

/// Swaps the primary with a copy. Each folder keeps its record of who created it, so ukai never
/// comes to own a folder the user added.
pub(crate) fn make_primary(
    state: &State,
    id: &str,
    machine: &str,
) -> Result<ProjectInfo, ProjectError> {
    let project = find(state, id)?;
    let no_copy = || ProjectError::NoCopy {
        project: project.name.clone(),
        machine: machine.to_owned(),
    };
    let target = NodeId::try_from(machine.to_owned()).map_err(|_| no_copy())?;
    let copy_key = |machine| copy_key(id, machine);
    let copy = copy_on(state, id, target).ok_or_else(no_copy)?;
    let former = Copy {
        path: project.primary.path.clone(),
        copied_at_ms: (state.now)(),
        from: target,
        created_by_ukai: project.primary_created_by_ukai,
    };
    let promoted = Project {
        name: project.name.clone(),
        primary: Location {
            machine: target,
            path: copy.path,
        },
        primary_created_by_ukai: copy.created_by_ukai,
    };
    state.write(vec![
        (copy_key(target), Body::Tombstone),
        (copy_key(project.primary.machine), Body::Copy(former)),
        (project_key(id), Body::Project(promoted)),
    ])?;
    info(state, id)
}

/// Follows a primary folder that was moved on this machine. The user picked the new folder, so ukai
/// will never delete it.
pub(crate) fn relocate(state: &State, id: &str, path: &Path) -> Result<ProjectInfo, ProjectError> {
    let project = find(state, id)?;
    if project.primary.machine != state.node {
        return Err(ProjectError::PrimaryElsewhere(project.name));
    }
    let path = folder(state, path)?;
    state.forget_made_folder(&path)?;
    let moved = Project {
        primary: Location {
            machine: state.node,
            path,
        },
        primary_created_by_ukai: false,
        ..project
    };
    state.write(vec![(project_key(id), Body::Project(moved))])?;
    info(state, id)
}

#[cfg(test)]
mod tests {
    use test_case::test_case;
    use ukai_store::UkaiStore;

    use super::*;
    use crate::folders::{is_there, tests::hanging};

    const LAPTOP: NodeId = NodeId::from_bytes([7; 32]);

    fn entry(state: &State, key: &Key) -> Body {
        state.directory().get(key).unwrap().clone()
    }

    #[test]
    fn a_folder_the_user_added_never_becomes_ukais_by_swapping() {
        let root = tempfile::tempdir().unwrap();
        let store = UkaiStore::open(&root.path().join("ukai")).unwrap();
        let state = State::load(store, "desk", Arc::new(|| 1)).unwrap();
        let folder = root.path().join("app");
        std::fs::create_dir(&folder).unwrap();
        let project = add(&state, &folder, None).unwrap();
        let copy_on = |machine| Key::Copy {
            project: project.id.clone(),
            machine,
        };
        let copy = Copy {
            path: "/copies/app".to_owned(),
            copied_at_ms: 1,
            from: state.node,
            created_by_ukai: true,
        };
        state
            .write(vec![(copy_on(LAPTOP), Body::Copy(copy))])
            .unwrap();

        let swapped = make_primary(&state, &project.id, &LAPTOP.to_string()).unwrap();
        assert_eq!(swapped.primary, place(LAPTOP, "/copies/app"));
        assert_eq!(swapped.copies.len(), 1);
        assert_eq!(swapped.copies[0].place, project.primary);
        let owned = |body: Body| match body {
            Body::Copy(copy) => copy.created_by_ukai,
            Body::Project(project) => project.primary_created_by_ukai,
            _ => panic!("neither a copy nor a project"),
        };
        assert!(!owned(entry(&state, &copy_on(state.node))));
        assert!(owned(entry(&state, &project_key(&project.id))));

        make_primary(&state, &project.id, &state.node.to_string()).unwrap();
        assert!(!owned(entry(&state, &project_key(&project.id))));
        assert!(owned(entry(&state, &copy_on(LAPTOP))));
        assert!(make_primary(&state, &project.id, &state.node.to_string()).is_err());

        make_primary(&state, &project.id, &LAPTOP.to_string()).unwrap();
        let mut laptops = find(&state, &project.id).unwrap();
        assert!(laptops.primary_created_by_ukai);
        laptops.primary.machine = state.node;
        let here = vec![(project_key(&project.id), Body::Project(laptops))];
        state.write(here).unwrap();
        relocate(&state, &project.id, root.path()).unwrap();
        assert!(!owned(entry(&state, &project_key(&project.id))));

        remove(&state, &project.id).unwrap();
        assert!(list(&state).is_empty());
        assert!(state.directory().get(&copy_on(LAPTOP)).is_none());
        assert!(folder.is_dir());
    }

    #[test_case("app", Some("app") ; "its_root")]
    #[test_case("app/crates/one", Some("app") ; "a_folder_in_it")]
    #[test_case("app/vendor/lib/src", Some("lib") ; "in_a_project_in_a_project")]
    #[test_case("app-two", None ; "a_name_that_begins_the_same")]
    #[test_case("copy/src", Some("elsewhere") ; "in_a_copy")]
    fn a_folder_belongs_to_the_innermost_project_around_it(folder: &str, expected: Option<&str>) {
        let root = tempfile::tempdir().unwrap();
        let store = UkaiStore::open(&root.path().join("ukai")).unwrap();
        let state = State::load(store, "desk", Arc::new(|| 1)).unwrap();
        let at = |folder: &str| {
            let path = root.path().join(folder);
            std::fs::create_dir_all(&path).unwrap();
            path
        };
        let app = add(&state, &at("app"), None).unwrap();
        let lib = add(&state, &at("app/vendor/lib"), None).unwrap();
        let elsewhere = add(&state, &at("elsewhere"), None).unwrap();
        let mut far = find(&state, &elsewhere.id).unwrap();
        // What another machine has at a path says nothing about the folder there.
        far.primary = Location {
            machine: LAPTOP,
            path: at("app/crates").to_string_lossy().into_owned(),
        };
        let copy = Copy {
            path: at("copy").to_string_lossy().into_owned(),
            copied_at_ms: 1,
            from: LAPTOP,
            created_by_ukai: true,
        };
        let entries = vec![
            (project_key(&elsewhere.id), Body::Project(far)),
            (copy_key(&elsewhere.id, state.node), Body::Copy(copy)),
        ];
        state.write(entries).unwrap();

        let name = |id| match id {
            id if id == app.id => "app",
            id if id == lib.id => "lib",
            _ => "elsewhere",
        };
        let links = Looks::new(canonicalize_clean);
        let found = smol::block_on(around(&state, &links, &at(folder))).unwrap();
        assert_eq!(found.map(name), expected);
    }

    /// As one on a network drive whose server is away.
    #[test]
    fn a_project_that_hangs_does_not_keep_the_others() {
        let root = tempfile::tempdir().unwrap();
        let store = UkaiStore::open(&root.path().join("ukai")).unwrap();
        let state = State::load(store, "desk", Arc::new(|| 1)).unwrap();
        let folders = ["app", "away"].map(|name| root.path().join(name));
        let [app, _] = folders.each_ref().map(|folder| {
            std::fs::create_dir(folder).unwrap();
            add(&state, folder, None).unwrap()
        });
        let away = canonicalize_clean(&folders[1]);
        let (server, resolve) = hanging(away, canonicalize_clean);
        let links = Looks::new(resolve);
        let found = smol::block_on(look_around(&state, &links, &folders[0]));
        assert_eq!((found.project, found.is_sure), (Some(app.id), false));
        drop(server);
    }

    /// Without its sandbox, its thread could do more than the user allowed.
    #[test]
    fn a_folder_that_hangs_is_not_taken_for_one_without_a_project() {
        let root = tempfile::tempdir().unwrap();
        let store = UkaiStore::open(&root.path().join("ukai")).unwrap();
        let state = State::load(store, "desk", Arc::new(|| 1)).unwrap();
        let app = root.path().join("app");
        std::fs::create_dir(&app).unwrap();
        add(&state, &app, None).unwrap();
        let link = root.path().join("link");
        let (server, resolve) = hanging(link.clone(), move |_| app.clone());
        let links = Looks::new(resolve);
        let found = smol::block_on(around(&state, &links, &link));
        assert_eq!(found.unwrap_err().to_string(), NoAnswer(link).to_string());
        drop(server);
    }

    /// The other one may be an old copy, and a thread that is said to have none can only be read.
    #[test]
    fn a_thread_does_not_leave_a_folder_that_hangs() {
        let root = tempfile::tempdir().unwrap();
        let store = UkaiStore::open(&root.path().join("ukai")).unwrap();
        let state = State::load(store, "desk", Arc::new(|| 1)).unwrap();
        let folder = root.path().join("app");
        std::fs::create_dir(&folder).unwrap();
        let app = add(&state, &folder, None).unwrap();
        let primary = PathBuf::from(&app.primary.path);
        let away = root.path().join("away");
        let project = Some(app.id.as_str());

        let broken = away.clone();
        let folders = Folders::new(Arc::new(move |folder: &Path| match folder == broken {
            true => Err(std::io::ErrorKind::TimedOut.into()),
            false => is_there(folder),
        }));
        let at = |cwd: &Path| smol::block_on(folder_of_thread(&state, &folders, project, cwd));
        assert!(at(&away).is_err());
        assert_eq!(
            at(&root.path().join("gone")).unwrap(),
            Some(primary.clone())
        );

        let gone = |all: &[&PathBuf]| {
            let gone: BTreeSet<PathBuf> = all.iter().map(|path| (*path).clone()).collect();
            let missing = !missing_here(&state, &gone).is_empty();
            (missing, has_no_folder(&state, project, &away, &gone))
        };
        assert_eq!(gone(&[]), (false, false));
        assert_eq!(gone(&[&away]), (false, false));
        assert_eq!(gone(&[&primary]), (true, false));
        assert_eq!(gone(&[&away, &primary]), (true, true));
    }

    /// The folder of the project moved, and a link took its place.
    #[cfg(unix)]
    #[test]
    fn a_folder_behind_a_new_link_is_still_in_its_project() {
        let root = tempfile::tempdir().unwrap();
        let store = UkaiStore::open(&root.path().join("ukai")).unwrap();
        let state = State::load(store, "desk", Arc::new(|| 1)).unwrap();
        let (before, now) = (root.path().join("app"), root.path().join("moved"));
        std::fs::create_dir(&before).unwrap();
        let app = add(&state, &before, None).unwrap();
        std::fs::rename(&before, &now).unwrap();
        std::os::unix::fs::symlink(&now, &before).unwrap();
        let links = Looks::new(canonicalize_clean);
        let found = smol::block_on(around(&state, &links, &now)).unwrap();
        assert_eq!(found, Some(app.id));
    }

    #[test_case("app", "app-0123abcd" ; "plain")]
    #[test_case("my app/../..", "my-app-..-..-0123abcd" ; "separators")]
    #[test_case("..", "-0123abcd" ; "parent")]
    #[test_case(".incoming-x", "incoming-x-0123abcd" ; "hidden")]
    #[test_case("プロジェクト", "プロジェクト-0123abcd" ; "letters_of_any_script")]
    fn a_copy_is_named_after_its_project(name: &str, expected: &str) {
        let project = |name: &str| Project {
            name: name.to_owned(),
            primary: Location {
                machine: LAPTOP,
                path: String::new(),
            },
            primary_created_by_ukai: false,
        };
        assert_eq!(folder_name(&project(name), "prj_0123abcdef01"), expected);
        assert_eq!(folder_name(&project("a"), "../../x"), "a-..-..-x");
        let long = folder_name(&project(&"プ".repeat(200)), "prj_0123abcdef01");
        assert!(long.len() <= MAX_NAME_BYTES + "-0123abcd".len());
    }
}
