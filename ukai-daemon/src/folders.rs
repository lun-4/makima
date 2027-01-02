//! Looks at folders. Any of them may be on a network drive whose server is away. Then the look does not
//! end, or ends with an error, and neither says that the folder is gone.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs, io,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use futures_lite::FutureExt;
use makima_domain::LockExt;
use makima_storage::paths::canonicalize_clean;
use smol::{Timer, lock::Semaphore};
use thiserror::Error;

use ukai_client::work_not_known;

use crate::work;

/// How long a list waits for the folders in it.
const LIST_LIMIT: Duration = Duration::from_secs(1);
/// How long a thread that starts waits for its folder. Some drives are mounted only then.
const START_LIMIT: Duration = Duration::from_secs(10);
/// How long git may look at a copy before it is removed.
const WORK_LIMIT: Duration = Duration::from_secs(10);
/// Fewer than the threads that [`smol::unblock`] has, which others need too.
const MOST_LOOKS: usize = 256;
const NO_ANSWER: &str = "it does not answer";

/// Whether a folder is there. An error is why that is not known.
pub type IsThere = Arc<dyn Fn(&Path) -> io::Result<bool> + Send + Sync>;

/// For [`IsThere`].
pub fn is_there(folder: &Path) -> io::Result<bool> {
    match fs::metadata(folder) {
        Ok(found) => Ok(found.is_dir()),
        Err(error) if says_gone(&error) => Ok(false),
        Err(error) => Err(error),
    }
}

/// Whether there is nothing at `path`, not even a link that leads nowhere.
pub(crate) fn is_free(path: &Path) -> io::Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(false),
        Err(error) if says_gone(&error) => Ok(true),
        Err(error) => Err(error),
    }
}

/// Any other error may be one of the drive.
fn says_gone(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
    )
}

#[derive(Debug, Error)]
#[error("it is not known whether {} is there: {why}", .folder.display())]
pub struct NotKnown {
    folder: PathBuf,
    why: String,
}

struct UnderWay<T> {
    since: Instant,
    waiting: Vec<flume::Sender<(PathBuf, T)>>,
}

/// Asks one thing of folders, each folder once at a time: whoever asks meanwhile gets the same answer.
/// So one that hangs holds up one thread, however often somebody asks.
pub(crate) struct Looks<T> {
    look: Box<dyn Fn(&Path) -> T + Send + Sync>,
    under_way: Mutex<BTreeMap<PathBuf, UnderWay<T>>>,
    room: Semaphore,
}

impl<T: Clone + Send + 'static> Looks<T> {
    pub(crate) fn new(look: impl Fn(&Path) -> T + Send + Sync + 'static) -> Arc<Self> {
        Arc::new(Self {
            look: Box::new(look),
            under_way: Mutex::default(),
            room: Semaphore::new(MOST_LOOKS),
        })
    }

    /// What there is to say of each folder. One is left out that says nothing until its look is under
    /// way for `limit`, so nobody waits again for one that hangs.
    pub(crate) async fn at(
        self: &Arc<Self>,
        folders: BTreeSet<PathBuf>,
        limit: Duration,
    ) -> BTreeMap<PathBuf, T> {
        let (tell, news) = flume::unbounded();
        let waits: Vec<Instant> = folders
            .into_iter()
            .filter_map(|folder| self.join(folder, limit, &tell))
            .collect();
        drop(tell);
        let mut said = BTreeMap::new();
        let Some(latest) = waits.iter().max() else {
            return said;
        };
        let mut limit = Timer::at(*latest);
        while said.len() < waits.len() {
            let next = async { news.recv_async().await.ok() };
            let late = async {
                (&mut limit).await;
                None
            };
            let Some((folder, answer)) = next.or(late).await else {
                tracing::warn!(open = waits.len() - said.len(), "folders do not answer");
                break;
            };
            said.insert(folder, answer);
        }
        said
    }

    /// Until when to wait for the look at a folder, which begins unless it is under way.
    fn join(
        self: &Arc<Self>,
        folder: PathBuf,
        limit: Duration,
        tell: &flume::Sender<(PathBuf, T)>,
    ) -> Option<Instant> {
        let now = Instant::now();
        let mut under_way = self.under_way.lock_unpoisoned();
        if let Some(look) = under_way.get_mut(&folder) {
            let until = look.since + limit;
            if until <= now {
                return None;
            }
            look.waiting.push(tell.clone());
            return Some(until);
        }
        let look = UnderWay {
            since: now,
            waiting: vec![tell.clone()],
        };
        under_way.insert(folder.clone(), look);
        drop(under_way);
        let looks = Arc::clone(self);
        smol::spawn(async move {
            let _room = looks.room.acquire().await;
            let looks = Arc::clone(&looks);
            smol::unblock(move || looks.look_at(folder)).await;
        })
        .detach();
        Some(now + limit)
    }

    fn look_at(&self, folder: PathBuf) {
        let answer = (self.look)(&folder);
        // Whoever asks from here on wants to hear how it is then.
        let look = self.under_way.lock_unpoisoned().remove(&folder);
        for waiting in look.into_iter().flat_map(|look| look.waiting) {
            let _ = waiting.send((folder.clone(), answer.clone()));
        }
    }
}

/// What the daemon asks of folders.
pub(crate) struct Folders {
    there: Arc<Looks<Result<bool, String>>>,
    links: Arc<Looks<PathBuf>>,
    work: Arc<Looks<String>>,
}

impl Folders {
    pub(crate) fn new(is_there: IsThere) -> Self {
        Self {
            there: Looks::new(move |folder| is_there(folder).map_err(|error| error.to_string())),
            links: Looks::new(canonicalize_clean),
            work: Looks::new(|folder| work::unsaved_work(folder, WORK_LIMIT)),
        }
    }

    /// Those that are gone for certain, for a list.
    pub(crate) async fn gone(&self, folders: BTreeSet<PathBuf>) -> BTreeSet<PathBuf> {
        let said = self.there.at(folders, LIST_LIMIT).await.into_iter();
        said.filter(|(_, is_there)| *is_there == Ok(false))
            .map(|(folder, _)| folder)
            .collect()
    }

    /// Whether a folder is there, for whoever is about to use it.
    pub(crate) async fn has(&self, folder: &Path) -> Result<bool, NotKnown> {
        self.has_within(folder, START_LIMIT).await
    }

    async fn has_within(&self, folder: &Path, limit: Duration) -> Result<bool, NotKnown> {
        let folder = folder.to_owned();
        let mut said = self.there.at([folder.clone()].into(), limit).await;
        said.remove(&folder)
            .unwrap_or_else(|| Err(NO_ANSWER.to_owned()))
            .map_err(|why| NotKnown { folder, why })
    }

    /// What the copy in {folder} has that may be nowhere else, in words.
    pub(crate) async fn work(&self, folder: &Path) -> String {
        let folder = folder.to_owned();
        let mut said = self.work.at([folder.clone()].into(), WORK_LIMIT).await;
        said.remove(&folder)
            .unwrap_or_else(|| work_not_known(NO_ANSWER))
    }

    /// Where each folder really is.
    pub(crate) fn links(&self) -> &Arc<Looks<PathBuf>> {
        &self.links
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    /// A look at `away` does not end before the sender is gone.
    pub(crate) fn hanging<T>(
        away: PathBuf,
        look: impl Fn(&Path) -> T + Send + Sync + 'static,
    ) -> (
        flume::Sender<()>,
        impl Fn(&Path) -> T + Send + Sync + 'static,
    ) {
        let (server, answers) = flume::bounded::<()>(0);
        let look = move |folder: &Path| {
            if folder == away {
                let _ = answers.recv();
            }
            look(folder)
        };
        (server, look)
    }

    fn paths<const N: usize>(names: [&str; N]) -> BTreeSet<PathBuf> {
        names.map(PathBuf::from).into()
    }

    #[test]
    fn a_folder_that_hangs_is_looked_at_once_and_is_not_gone() {
        let count = Arc::new(AtomicUsize::new(0));
        let counting = Arc::clone(&count);
        let (server, look) = hanging("away".into(), move |_| {
            counting.fetch_add(1, Ordering::Relaxed);
            Ok(false)
        });
        let folders = Folders::new(Arc::new(look));
        smol::block_on(async {
            for _ in 0..3 {
                let gone = folders.gone(paths(["away", "other"])).await;
                assert_eq!(gone, paths(["other"]));
            }
            let refused = folders.has_within(Path::new("away"), Duration::ZERO);
            let refused = refused.await.unwrap_err();
            assert!(refused.to_string().contains(NO_ANSWER), "{refused}");
            // The other one each time.
            assert_eq!(count.load(Ordering::Relaxed), 3);

            drop(server);
            assert!(!folders.has(Path::new("away")).await.unwrap());
        });
    }

    #[test]
    fn a_drive_with_an_error_does_not_say_that_a_folder_is_gone() {
        let folders = Folders::new(Arc::new(|_| Err(io::ErrorKind::TimedOut.into())));
        smol::block_on(async {
            assert!(folders.gone(paths(["away"])).await.is_empty());
            assert!(folders.has(Path::new("away")).await.is_err());
        });
    }

    #[test]
    fn a_folder_that_was_deleted_is_gone() {
        let root = tempfile::tempdir().unwrap();
        let folder = root.path().join("app");
        assert!(!is_there(&folder).unwrap());
        assert!(is_free(&folder).unwrap());
        fs::write(&folder, "").unwrap();
        assert!(!is_there(&folder).unwrap());
        assert!(!is_there(&folder.join("src")).unwrap());
        assert!(!is_free(&folder).unwrap());
        assert!(is_there(root.path()).unwrap());
    }
}
