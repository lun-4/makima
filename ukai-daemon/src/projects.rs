//! Project records: which folder on which machine is a project's primary, and where its copies are.

use std::path::{Path, PathBuf};

use makima_storage::paths::canonicalize_clean;
use makima_store_remote::protocol::generate_token;
use thiserror::Error;
use ukai_directory::{Body, Copy, Directory, Key, Location, NodeId, Project};
use ukai_protocol::{CopyInfo, NodeInfo, Place, ProjectInfo};

use crate::state::{State, StateError, now_ms};

const PROJECT_PREFIX: &str = "prj_";
const PROJECT_ID_CHARS: usize = 12;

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

pub(crate) fn nodes(state: &State) -> Vec<NodeInfo> {
    state
        .directory()
        .live()
        .filter_map(|(key, body)| match (key, body) {
            (Key::Node { node }, Body::Node(entry)) => Some(NodeInfo {
                id: node.to_string(),
                name: entry.name.clone(),
                online: *node == state.node,
                this: *node == state.node,
            }),
            _ => None,
        })
        .collect()
}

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
    let here = place(state.node, &path.to_string_lossy());
    let taken = projects(&state.directory()).into_iter().find(|project| {
        project.primary == here || project.copies.iter().any(|copy| copy.place == here)
    });
    match taken {
        Some(project) => Err(ProjectError::AlreadyAdded {
            path: here.path,
            name: project.name,
        }),
        None => Ok(here.path),
    }
}

fn project_key(id: &str) -> Key {
    Key::Project {
        project: id.to_owned(),
    }
}

fn find(state: &State, id: &str) -> Result<Project, ProjectError> {
    match state.directory().get(&project_key(id)) {
        Some(Body::Project(project)) => Ok(project.clone()),
        _ => Err(ProjectError::Unknown(id.to_owned())),
    }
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
    let copy_key = |machine| Key::Copy {
        project: id.to_owned(),
        machine,
    };
    let copy = match state.directory().get(&copy_key(target)) {
        Some(Body::Copy(copy)) => copy.clone(),
        _ => return Err(no_copy()),
    };
    let former = Copy {
        path: project.primary.path.clone(),
        copied_at_ms: now_ms(),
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

/// Follows a primary folder that was moved on this machine.
pub(crate) fn relocate(state: &State, id: &str, path: &Path) -> Result<ProjectInfo, ProjectError> {
    let project = find(state, id)?;
    if project.primary.machine != state.node {
        return Err(ProjectError::PrimaryElsewhere(project.name));
    }
    let path = folder(state, path)?;
    let moved = Project {
        primary: Location {
            machine: state.node,
            path,
        },
        ..project
    };
    state.write(vec![(project_key(id), Body::Project(moved))])?;
    info(state, id)
}

#[cfg(test)]
mod tests {
    use makima_storage::store::UkaiStore;

    use super::*;

    const LAPTOP: NodeId = NodeId::from_bytes([7; 32]);

    fn entry(state: &State, key: &Key) -> Body {
        state.directory().get(key).unwrap().clone()
    }

    #[test]
    fn a_folder_the_user_added_never_becomes_ukais_by_swapping() {
        let root = tempfile::tempdir().unwrap();
        let store = UkaiStore::open(&root.path().join("ukai")).unwrap();
        let state = State::load(store, "desk").unwrap();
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
        assert!(relocate(&state, &project.id, root.path()).is_ok());

        remove(&state, &project.id).unwrap();
        assert!(list(&state).is_empty());
        assert!(state.directory().get(&copy_on(LAPTOP)).is_none());
        assert!(folder.is_dir());
    }
}
