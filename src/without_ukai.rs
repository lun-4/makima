//! In place of `ukai.rs` in a makima without the feature `ukai`: nobody else runs sessions.

use std::ffi::OsString;
use std::sync::Arc;

use color_eyre::Result;
use makima_lua::SessionsElsewhere;
use makima_storage::StateDir;

use crate::cli::Cli;

pub fn run_as(_arguments: &[OsString]) -> Option<Result<()>> {
    None
}

pub fn sessions(_cli: &Cli, _state: &StateDir) -> Option<Arc<dyn SessionsElsewhere>> {
    None
}
