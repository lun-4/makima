use std::borrow::Cow;
use std::sync::Arc;

use makima_lua::{FileFeed, LuaPort, WalkStatus};
use nucleo::{Config, Nucleo, Utf32String};

pub(super) const WALKER_CRASHED_MSG: &str = "File scanner crashed";

/// Feeds every path of a project into `nucleo` while the worker finds them.
/// Shared by the file picker and the `@` completion menu. Dropping it stops
/// the walk.
pub(super) struct FileWalker {
    pub(super) nucleo: Nucleo<()>,
    feed: FileFeed,
}

impl FileWalker {
    /// A walker that is done when {done_rx} hears of it, and crashed when that
    /// closes.
    #[cfg(test)]
    pub(super) fn new(nucleo: Nucleo<()>, done_rx: flume::Receiver<()>) -> Self {
        Self {
            nucleo,
            feed: FileFeed::for_test(done_rx),
        }
    }

    pub(super) fn spawn(worker: &LuaPort, cwd: &str) -> Self {
        let nucleo = Nucleo::new(Config::DEFAULT.match_paths(), Arc::new(|| {}), None, 1);
        let injector = nucleo.injector();
        let feed = worker.walk_files(cwd.to_owned(), move |paths| {
            for path in paths {
                injector.push((), |_, cols| {
                    cols[0] = Utf32String::from(path.as_str());
                });
            }
        });
        Self { nucleo, feed }
    }

    pub(super) fn status(&self) -> WalkStatus {
        self.feed.status()
    }
}

/// A query in the walker's `/` separators.
pub(super) fn normalize_file_query(query: &str) -> Cow<'_, str> {
    if cfg!(windows) && query.contains('\\') {
        Cow::Owned(query.replace('\\', "/"))
    } else {
        Cow::Borrowed(query)
    }
}
