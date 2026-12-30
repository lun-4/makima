//! The home screen. A client says that it shows it and how large, and the
//! worker draws it into a buffer, one frame at a time.

use serde::{Deserialize, Serialize};

use crate::buffer::BufferUpdate;

/// The named style of the field behind the text. Each of its glyphs stands
/// for a brightness, which the client paints in its own colours, and a space
/// stays unpainted.
pub const FIELD_STYLE: &str = "splash_field";

/// Shows the splash in place of the one this client showed before. The worker
/// draws at least one frame for it, and the first is a snapshot.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SplashShow {
    /// Chosen by the client and never used twice on a connection, so that a
    /// frame drawn for another size is not taken for one of this.
    pub show: u64,
    pub width: u16,
    pub height: u16,
    /// How long the splash is up already. The worker counts on from there.
    pub elapsed_secs: f32,
    /// Without it, the worker stops once the splash has faded in.
    pub animate: bool,
}

/// One frame. The next one waits for [`SplashTaken`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SplashUpdate {
    pub show: u64,
    pub update: BufferUpdate,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SplashTaken {
    pub show: u64,
    /// The version the client has now, absent when the update did not fit.
    /// The next frame is a snapshot then.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SplashHide {
    pub show: u64,
}
