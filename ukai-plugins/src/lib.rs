//! What ukai's plugins are made of: the contracts that the daemon offers, declared once in Rust, the
//! bundled entries, and the composition that `ukai.luau` changes.

mod check;
mod composition;
pub mod contracts;
mod files;
mod luau;
mod outline;

pub use self::{
    check::{CheckConfigError, CheckReport, check, check_config},
    composition::{
        COMPOSITION_FILE, GRANTS_IN_INCLUDE, PROTECTED, SPAWNER, TRANSFER_POLICY, defaults,
        evaluate, fail_safe,
    },
    files::{BUNDLED, PLUGIN_DIR, ReadError, Sources, USER, bundled},
    luau::{List, LuauType, Types},
    outline::{GUARD, MAKIMA_LAUNCHER, WorkersConfig, allowed_launchers, outline, recompose},
};
pub use ukai_lua::Package;
