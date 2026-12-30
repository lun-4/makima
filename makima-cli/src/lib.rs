//! What every command line on makima's state needs: choosing and opening the store, serving it, the
//! log, signals, and how things are printed.

pub mod logging;
mod output;
mod serving;
mod stopping;
pub mod storage_setup;

pub use output::{is_yes, print_lines};
pub use serving::{
    ALREADY_SERVING_ERR, DEFAULT_LISTEN, SERVING_MSG, Serving, UNSPECIFIED_LISTEN_ERR,
    prepare_serve,
};
pub use stopping::{SHUTDOWN_SIGNALS, flush_defaults, run_until_stopped};
