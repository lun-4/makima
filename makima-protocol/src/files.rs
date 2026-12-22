//! Files of the worker's working directory, and files a client sends.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FilesListParams {
    /// The client picks it. The first request that names it starts the walk.
    pub walk: u64,
    pub dir: String,
    /// The most paths that one answer has.
    pub limit: usize,
}

/// Answered once the walk found something or is over. Paths are relative and
/// `/` separated, and directories end in `/`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FilesList {
    pub paths: Vec<String>,
    /// The walk is over and all of its paths were sent.
    pub done: bool,
}

/// The client reads no more of a walk, over or not.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct FilesCancel {
    pub walk: u64,
}

/// Asks for the entries of the one directory that an explicit path leads to.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FilesCompleteParams {
    /// What a relative path starts from.
    pub dir: String,
    /// The path as typed; `~` is the worker's home.
    pub query: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FilesCompletion {
    pub candidates: Vec<PathCandidate>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PathCandidate {
    /// Spelled like the query.
    pub path: String,
    pub directory: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FilesExistParams {
    /// What a relative path starts from.
    pub dir: String,
    pub paths: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FilesExist {
    /// One per path that was asked for: whether it is a file or a directory.
    pub exist: Vec<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttachParams {
    pub media_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file_name: Option<String>,
    /// Base64.
    pub data: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttachResult {
    /// What a prompt's ACP resource link names.
    pub uri: String,
}
