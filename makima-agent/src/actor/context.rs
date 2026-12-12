use std::path::{Path, PathBuf};
use std::sync::Arc;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentContextSnapshot {
    cwd: Arc<PathBuf>,
    generation: u64,
}

impl AgentContextSnapshot {
    pub fn new(cwd: PathBuf) -> Self {
        Self {
            cwd: Arc::new(cwd),
            generation: 0,
        }
    }

    pub fn cwd(&self) -> &Path {
        &self.cwd
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub(super) fn change_directory(&self, cwd: PathBuf) -> Self {
        Self {
            cwd: Arc::new(cwd),
            generation: self.generation.wrapping_add(1),
        }
    }
}
