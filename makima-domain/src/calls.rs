//! What every crate knows of tool calls.

use serde::{Deserialize, Serialize};

/// What the calls a tool makes are to those who look at it. A tool that says
/// nothing makes steps.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChildCalls {
    /// They are what the tool has to show.
    Result,
    /// They are how the tool got to its result.
    Steps,
}
