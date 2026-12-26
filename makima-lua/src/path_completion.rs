//! Candidates for paths, read from the disk one directory at a time.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use makima_commands::{
    ArgumentKind, CancellationToken, CommandCompletion, CommandFuture, CompletionContext,
    CompletionError, CompletionItem, CompletionItemNavigation, CompletionPublisher,
    MAX_COMPLETION_CANDIDATES,
};
use makima_match::{CompletionMatchOptions, completion_match};
use nucleo_matcher::pattern::{CaseMatching, Normalization};

const PATH_COMPLETION_BATCH_SIZE: usize = 64;
/// The separator completion inserts into a prompt, not the one the filesystem
/// uses: the same text then means the same path wherever the agent runs, and
/// every platform accepts `/`.
pub const DIRECTORY_SUFFIX: char = '/';

pub fn ends_with_path_separator(value: &str) -> bool {
    value.ends_with(std::path::is_separator)
}

#[derive(Debug, Clone)]
pub struct FileCandidate {
    pub path: String,
    pub is_directory: bool,
}

pub trait FileResolver: Send + Sync {
    fn read_dir(&self, path: &Path) -> io::Result<Vec<FileCandidate>>;

    fn visit_dir(
        &self,
        path: &Path,
        visitor: &mut dyn FnMut(FileCandidate) -> bool,
    ) -> io::Result<()> {
        for candidate in self.read_dir(path)? {
            if !visitor(candidate) {
                break;
            }
        }
        Ok(())
    }
}

#[derive(Debug, Default)]
struct RealFileResolver;

impl FileResolver for RealFileResolver {
    fn read_dir(&self, path: &Path) -> io::Result<Vec<FileCandidate>> {
        discover_one_level(path)
    }

    fn visit_dir(
        &self,
        path: &Path,
        visitor: &mut dyn FnMut(FileCandidate) -> bool,
    ) -> io::Result<()> {
        visit_one_level(path, visitor)
    }
}

#[derive(Clone)]
pub struct PathDiscovery {
    resolver: Arc<dyn FileResolver>,
    home: Option<PathBuf>,
}

impl PathDiscovery {
    pub fn new(home: Option<PathBuf>) -> Self {
        Self {
            resolver: Arc::new(RealFileResolver),
            home,
        }
    }

    #[cfg(debug_assertions)]
    pub fn with_resolver(resolver: Arc<dyn FileResolver>, home: Option<PathBuf>) -> Self {
        Self { resolver, home }
    }

    fn read_dir(&self, path: &Path) -> io::Result<Vec<FileCandidate>> {
        self.resolver.read_dir(path)
    }

    fn reference_query(&self, cwd: &Path, value: &str) -> (PathBuf, String, String) {
        let path = if value == "~" {
            self.home
                .as_deref()
                .map_or_else(|| PathBuf::from(value), Path::to_path_buf)
        } else if let Some(rest) = value.strip_prefix("~/") {
            self.home
                .as_deref()
                .map(|home| home.join(rest))
                .unwrap_or_else(|| PathBuf::from(value))
        } else {
            PathBuf::from(value)
        };
        let path = if path.is_relative() {
            cwd.join(path)
        } else {
            path
        };
        let lists_path = ends_with_path_separator(value) || matches!(value, "~" | "." | "..");
        if lists_path {
            let display_prefix = if ends_with_path_separator(value) {
                value.to_string()
            } else {
                format!("{value}{DIRECTORY_SUFFIX}")
            };
            return (path, String::new(), display_prefix);
        }
        let leaf = path
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_default();
        let display_prefix = value.strip_suffix(&leaf).unwrap_or(value).to_string();
        (
            path.parent().unwrap_or(cwd).to_path_buf(),
            leaf,
            display_prefix,
        )
    }

    pub fn explicit_candidates(&self, cwd: &Path, value: &str) -> Vec<FileCandidate> {
        if value.starts_with('~') && self.home.is_none() {
            return Vec::new();
        }
        let (parent, leaf, display_prefix) = self.reference_query(cwd, value);
        self.read_dir(&parent)
            .unwrap_or_default()
            .into_iter()
            .filter(|candidate| {
                leaf.is_empty()
                    || completion_match(
                        &leaf,
                        &candidate.path,
                        CompletionMatchOptions {
                            case_matching: CaseMatching::Smart,
                            normalization: Normalization::Smart,
                        },
                    )
                    .is_some()
            })
            .map(|candidate| FileCandidate {
                path: format!("{display_prefix}{}", candidate.path),
                is_directory: candidate.is_directory,
            })
            .collect()
    }

    #[cfg(debug_assertions)]
    pub fn typed_candidates(
        &self,
        cwd: &Path,
        value: &str,
        directory_only: bool,
    ) -> io::Result<Vec<(String, bool)>> {
        let mut candidates = Vec::new();
        self.visit_typed_candidates(cwd, value, directory_only, &|| false, &mut |candidate| {
            candidates.push(candidate);
            true
        })?;
        Ok(candidates)
    }

    pub fn visit_typed_candidates(
        &self,
        cwd: &Path,
        value: &str,
        directory_only: bool,
        cancelled: &dyn Fn() -> bool,
        visitor: &mut dyn FnMut((String, bool)) -> bool,
    ) -> io::Result<()> {
        let (parent, prefix, display_prefix) = self
            .typed_query(cwd, value)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error.to_string()))?;
        self.resolver.visit_dir(&parent, &mut |candidate| {
            if cancelled() {
                return false;
            }
            if (directory_only && !candidate.is_directory)
                || (!prefix.is_empty() && !candidate.path.starts_with(&prefix))
            {
                return true;
            }
            let is_directory = candidate.is_directory;
            visitor((format!("{display_prefix}{}", candidate.path), is_directory))
        })
    }

    fn typed_query(
        &self,
        cwd: &Path,
        value: &str,
    ) -> Result<(PathBuf, String, String), makima_commands::PathResolutionError> {
        if value.is_empty() {
            return Ok((cwd.to_path_buf(), String::new(), String::new()));
        }
        let path = makima_commands::resolve_path(cwd, self.home.as_deref(), value)?;
        let lists_path = ends_with_path_separator(value)
            || value == "~"
            || matches!(value.rsplit(['/', '\\']).next(), Some("." | ".."));
        if lists_path {
            let display_prefix = if ends_with_path_separator(value) {
                value.to_string()
            } else {
                format!("{value}{DIRECTORY_SUFFIX}")
            };
            return Ok((path, String::new(), display_prefix));
        }
        let prefix = path
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_default();
        let display_prefix = value.strip_suffix(&prefix).unwrap_or(value).to_owned();
        Ok((
            path.parent().unwrap_or(cwd).to_path_buf(),
            prefix,
            display_prefix,
        ))
    }
}

fn discover_one_level(path: &Path) -> io::Result<Vec<FileCandidate>> {
    let mut entries = Vec::new();
    visit_one_level(path, &mut |candidate| {
        entries.push(candidate);
        true
    })?;
    entries.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(entries)
}

fn visit_one_level(path: &Path, visitor: &mut dyn FnMut(FileCandidate) -> bool) -> io::Result<()> {
    for entry in std::fs::read_dir(path)? {
        let entry = match entry {
            Ok(entry) => entry,
            Err(_) => continue,
        };
        let metadata = match std::fs::metadata(entry.path()) {
            Ok(metadata) => metadata,
            Err(_) => continue,
        };
        if !metadata.is_file() && !metadata.is_dir() {
            continue;
        }
        if !visitor(FileCandidate {
            path: entry.file_name().to_string_lossy().into_owned(),
            is_directory: metadata.is_dir(),
        }) {
            break;
        }
    }
    Ok(())
}

pub struct PathArgSource {
    discovery: PathDiscovery,
}

impl PathArgSource {
    pub fn new(home: Option<PathBuf>) -> Self {
        Self {
            discovery: PathDiscovery::new(home),
        }
    }

    #[cfg(debug_assertions)]
    pub fn with_discovery(discovery: PathDiscovery) -> Self {
        Self { discovery }
    }

    #[cfg(debug_assertions)]
    pub fn typed_items(
        &self,
        cwd: &str,
        value: &str,
        directory_only: bool,
    ) -> io::Result<Vec<(String, bool)>> {
        self.discovery
            .typed_candidates(Path::new(cwd), value, directory_only)
    }
}

impl CommandCompletion for PathArgSource {
    fn complete(
        &self,
        context: CompletionContext,
        cancellation: CancellationToken,
    ) -> CommandFuture<Result<Vec<CompletionItem>, CompletionError>> {
        let cwd = PathBuf::from(context.cwd.as_ref());
        let discovery = self.discovery.clone();
        let query = context.argument.to_string();
        let directory_only = matches!(context.argument_kind, Some(ArgumentKind::Directory));
        Box::pin(async move {
            smol::unblock(move || {
                let mut items = Vec::new();
                discovery
                    .visit_typed_candidates(
                        &cwd,
                        &query,
                        directory_only,
                        &|| cancellation.is_cancelled(),
                        &mut |candidate| {
                            if items.len() == MAX_COMPLETION_CANDIDATES {
                                return false;
                            }
                            items.push(path_completion_item(candidate));
                            true
                        },
                    )
                    .map_err(|_| CompletionError::Unavailable)?;
                Ok(items)
            })
            .await
        })
    }

    fn navigation(
        &self,
        _context: &CompletionContext,
        item: &CompletionItem,
    ) -> CompletionItemNavigation {
        if item.insertion.ends_with(['/', std::path::MAIN_SEPARATOR]) {
            CompletionItemNavigation::Directory
        } else {
            CompletionItemNavigation::Terminal
        }
    }

    fn complete_incremental(
        &self,
        context: CompletionContext,
        cancellation: CancellationToken,
        publisher: CompletionPublisher,
    ) -> CommandFuture<Result<(), CompletionError>> {
        let cwd = PathBuf::from(context.cwd.as_ref());
        let discovery = self.discovery.clone();
        let query = context.argument.to_string();
        let directory_only = matches!(context.argument_kind, Some(ArgumentKind::Directory));
        Box::pin(async move {
            if cancellation.is_cancelled() {
                return Ok(());
            }
            smol::unblock(move || {
                let mut items = Vec::new();
                discovery
                    .visit_typed_candidates(
                        &cwd,
                        &query,
                        directory_only,
                        &|| cancellation.is_cancelled(),
                        &mut |candidate| {
                            if items.len() == MAX_COMPLETION_CANDIDATES {
                                return false;
                            }
                            items.push(path_completion_item(candidate));
                            if items.len().is_multiple_of(PATH_COMPLETION_BATCH_SIZE) {
                                items.sort_by(|left, right| left.insertion.cmp(&right.insertion));
                                if publisher.publish(items.clone()).is_err() {
                                    return false;
                                }
                            }
                            true
                        },
                    )
                    .map_err(|_| CompletionError::Unavailable)?;
                if !cancellation.is_cancelled() {
                    items.sort_by(|left, right| left.insertion.cmp(&right.insertion));
                    publisher.finish_with(items)?;
                }
                Ok(())
            })
            .await
        })
    }
}

fn path_completion_item((mut insertion, is_directory): (String, bool)) -> CompletionItem {
    if is_directory {
        insertion.push(DIRECTORY_SUFFIX);
    }
    CompletionItem {
        label: Arc::from(insertion.as_str()),
        insertion: Arc::from(insertion),
        description: None,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Mutex, mpsc};
    use std::thread;

    use makima_commands::{
        CommandArguments, CommandBehavior, CommandDocs, CommandError, CommandHost,
        CommandInvocation, CommandOutcome, CommandRegistry, CommandSpec, CompletionInput,
        CompletionKind, CompletionProviders, CompletionResult, CompletionSession,
        CompletionSnapshotSink, HostRequest, HostResponse, PositionalArgument, ProducerPrecedence,
        Registration, TargetCapabilities,
    };
    use test_case::test_case;

    use super::*;

    struct NoBehavior;

    impl CommandBehavior for NoBehavior {
        fn execute(
            &self,
            _invocation: CommandInvocation,
        ) -> CommandFuture<Result<CommandOutcome, CommandError>> {
            Box::pin(async { Ok(CommandOutcome::Completed) })
        }
    }

    impl CommandHost for NoBehavior {
        fn request(
            &self,
            _request: HostRequest,
        ) -> CommandFuture<Result<HostResponse, CommandError>> {
            Box::pin(async { Ok(HostResponse::Completed) })
        }
    }

    struct FixtureResolver {
        reads: Mutex<Vec<PathBuf>>,
        entries: Vec<FileCandidate>,
    }

    impl FileResolver for FixtureResolver {
        fn read_dir(&self, path: &Path) -> io::Result<Vec<FileCandidate>> {
            self.reads.lock().unwrap().push(path.to_path_buf());
            Ok(self.entries.clone())
        }
    }

    fn fixture_source(
        entries: Vec<FileCandidate>,
        home: Option<PathBuf>,
    ) -> (Arc<FixtureResolver>, PathArgSource) {
        let resolver = Arc::new(FixtureResolver {
            reads: Mutex::new(Vec::new()),
            entries,
        });
        let source = PathArgSource::with_discovery(PathDiscovery::with_resolver(
            Arc::clone(&resolver) as Arc<dyn FileResolver>,
            home,
        ));
        (resolver, source)
    }

    fn file(name: &str) -> FileCandidate {
        FileCandidate {
            path: name.into(),
            is_directory: false,
        }
    }

    fn directory(name: &str) -> FileCandidate {
        FileCandidate {
            path: name.into(),
            is_directory: true,
        }
    }

    fn session_fixture(
        source: Arc<PathArgSource>,
        cwd: &str,
        kind: ArgumentKind,
    ) -> CompletionSession {
        let registry = CommandRegistry::new();
        let producer = registry.create_producer(ProducerPrecedence::Application);
        producer
            .replace(vec![Registration {
                spec: CommandSpec {
                    name: Arc::from("/cd"),
                    aliases: Vec::new().into(),
                    arguments: CommandArguments::Positional(Arc::from([
                        PositionalArgument::optional("path", kind),
                    ])),
                    docs: CommandDocs {
                        summary: Arc::from("Change working directory."),
                        argument_hint: None,
                    },
                    required_capabilities: TargetCapabilities::default(),
                },
                behavior: Arc::new(NoBehavior),
                argument_completions: vec![None],
            }])
            .unwrap();
        let target = registry.bind_target(TargetCapabilities::default(), Arc::new(NoBehavior));
        let command = registry.resolve_for(&target, "/cd").unwrap();
        let defaults = CompletionProviders::default()
            .with(
                CompletionKind::Directory,
                Arc::clone(&source) as Arc<dyn CommandCompletion>,
            )
            .with(CompletionKind::File, source as Arc<dyn CommandCompletion>);
        registry
            .open_completion_with_defaults(command, target.id(), defaults, Arc::from(cwd))
            .unwrap()
    }

    fn candidates(session: &CompletionSession, argument: &str) -> Vec<CompletionItem> {
        match smol::block_on(session.complete(
            Arc::from(argument),
            Arc::from(argument),
            0,
            Arc::from("default"),
        )) {
            CompletionResult::Items(items) => items
                .into_iter()
                .map(|candidate| candidate.item().clone())
                .collect(),
            other => panic!("unexpected completion result: {other:?}"),
        }
    }

    #[test]
    fn typed_path_prefix_filters_relative_and_marks_directories() {
        let tmp = Arc::new(tempfile::tempdir().unwrap());
        let cwd = tmp.path().to_string_lossy().to_string();
        std::fs::create_dir_all(tmp.path().join("release apple")).unwrap();
        std::fs::write(tmp.path().join("release.txt"), b"x").unwrap();
        let source = Arc::new(PathArgSource::new(None));
        let session = session_fixture(source, &cwd, ArgumentKind::Directory);

        let mut items = candidates(&session, "./release ");
        let names: Vec<&str> = items
            .iter_mut()
            .map(|item| item.insertion.as_ref())
            .collect();
        assert!(names.contains(&"./release apple/"));
        assert!(!names.contains(&"./release.txt"));
    }

    #[cfg(unix)]
    #[test]
    fn typed_file_with_trailing_backslash_has_terminal_navigation() {
        let (resolver, source) = fixture_source(vec![file("report\\")], None);
        let session = session_fixture(source.into(), "/workspace/project", ArgumentKind::File);

        let result = smol::block_on(session.complete(
            Arc::from("report"),
            Arc::from("report"),
            0,
            Arc::from("default"),
        ));
        let CompletionResult::Items(items) = result else {
            panic!("unexpected completion result: {result:?}");
        };
        assert_eq!(items.len(), 1);
        assert_eq!(
            resolver.reads.lock().unwrap().as_slice(),
            &[PathBuf::from("/workspace/project")]
        );
        assert_eq!(items[0].item().insertion.as_ref(), "report\\");
        assert_eq!(items[0].navigation(), CompletionItemNavigation::Terminal);
    }

    #[test]
    fn typed_path_uses_shared_resolver_and_excludes_files_for_directories() {
        let cwd = PathBuf::from("/workspace/project");
        let (resolver, source) = fixture_source(
            vec![
                file("alpha.txt"),
                file("archive"),
                directory("archive"),
                directory("beta"),
            ],
            None,
        );
        let session = session_fixture(source.into(), "/workspace/project", ArgumentKind::Directory);

        let mut items = candidates(&session, "ar");
        let names: Vec<&str> = items
            .iter_mut()
            .map(|item| item.insertion.as_ref())
            .collect();
        assert_eq!(names, vec!["archive/"]);
        assert_eq!(resolver.reads.lock().unwrap().as_slice(), &[cwd]);

        let _ = candidates(&session, "other");
        assert!(resolver.reads.lock().unwrap().len() == 2);
    }

    #[test]
    fn typed_path_home_and_absolute_namespaces_use_shared_resolution() {
        let home = PathBuf::from("/home/tester");
        let resolver = Arc::new(FixtureResolver {
            reads: Mutex::new(Vec::new()),
            entries: vec![file("notes.txt")],
        });
        let source = Arc::new(PathArgSource::with_discovery(PathDiscovery::with_resolver(
            Arc::clone(&resolver) as Arc<dyn FileResolver>,
            Some(home.clone()),
        )));

        let items = source
            .typed_items("/workspace/project", "~/not", false)
            .expect("home discovery must not fail");
        assert_eq!(
            items[0].0, "~/notes.txt",
            "tilde namespace must be preserved"
        );
        assert_eq!(resolver.reads.lock().unwrap().as_slice(), &[home]);

        let items = source
            .typed_items("/workspace/project", "/tmp/not", false)
            .expect("absolute discovery must not fail");
        assert_eq!(items[0].0, "/tmp/notes.txt");
        assert_eq!(
            resolver.reads.lock().unwrap().last().unwrap(),
            &PathBuf::from("/tmp")
        );
    }

    #[test]
    fn typed_path_provider_stops_at_materialization_limit() {
        let entries = (0..MAX_COMPLETION_CANDIDATES + 100)
            .map(|index| directory(&format!("entry-{index}")))
            .collect();
        let (_resolver, source) = fixture_source(entries, None);
        let session = session_fixture(source.into(), "/workspace/project", ArgumentKind::Directory);

        let items = candidates(&session, "");

        assert_eq!(items.len(), MAX_COMPLETION_CANDIDATES);
    }

    struct GatedResolver {
        visited: AtomicUsize,
        reached_batch: mpsc::SyncSender<()>,
        release: Mutex<mpsc::Receiver<()>>,
        directories: bool,
    }

    impl FileResolver for GatedResolver {
        fn read_dir(&self, _path: &Path) -> io::Result<Vec<FileCandidate>> {
            unreachable!()
        }

        fn visit_dir(
            &self,
            _path: &Path,
            visitor: &mut dyn FnMut(FileCandidate) -> bool,
        ) -> io::Result<()> {
            for index in 0..MAX_COMPLETION_CANDIDATES {
                if index == PATH_COMPLETION_BATCH_SIZE {
                    self.reached_batch.send(()).unwrap();
                    self.release.lock().unwrap().recv().unwrap();
                }
                self.visited.fetch_add(1, Ordering::Relaxed);
                let candidate = if self.directories {
                    directory(&format!("entry-{index}"))
                } else {
                    file(&format!("entry-{index}"))
                };
                if !visitor(candidate) {
                    break;
                }
            }
            Ok(())
        }
    }

    #[test_case("", true, true; "matching_entries")]
    #[test_case("no-match", true, false; "nonmatching_prefix")]
    #[test_case("", false, false; "directory_only_rejects_files")]
    fn typed_path_stops_after_cancellation(query: &str, directories: bool, expects_snapshot: bool) {
        let (reached_tx, reached_rx) = mpsc::sync_channel(1);
        let (release_tx, release_rx) = mpsc::sync_channel(1);
        let resolver = Arc::new(GatedResolver {
            visited: AtomicUsize::new(0),
            reached_batch: reached_tx,
            release: Mutex::new(release_rx),
            directories,
        });
        let source = Arc::new(PathArgSource::with_discovery(PathDiscovery::with_resolver(
            Arc::clone(&resolver) as Arc<dyn FileResolver>,
            None,
        )));
        let session = session_fixture(source, "/workspace/project", ArgumentKind::Directory);
        let (snapshots_tx, snapshots_rx) = mpsc::channel();
        let query: Arc<str> = Arc::from(query);
        let worker = {
            let session = session.clone();
            thread::spawn(move || {
                smol::block_on(session.complete_input_with_sink(
                    CompletionInput {
                        arguments: Arc::clone(&query),
                        argument: query,
                        argument_index: 0,
                        argument_range: Some(0..0),
                        mode: Arc::from("default"),
                    },
                    Some(CompletionSnapshotSink::new(move |snapshot| {
                        snapshots_tx.send(snapshot).unwrap();
                    })),
                ))
            })
        };

        reached_rx.recv().unwrap();
        if expects_snapshot {
            let first = snapshots_rx.recv().unwrap();
            assert_eq!(first.candidates.len(), PATH_COMPLETION_BATCH_SIZE);
        } else {
            assert!(snapshots_rx.try_recv().is_err());
        }
        session.cancel().unwrap();
        release_tx.send(()).unwrap();

        assert!(matches!(
            worker.join().unwrap(),
            CompletionResult::Cancelled
        ));
        assert_eq!(
            resolver.visited.load(Ordering::Relaxed),
            PATH_COMPLETION_BATCH_SIZE + 1
        );
    }

    #[test]
    fn cancelled_typed_path_request_returns_empty_without_io() {
        let (resolver, source) = fixture_source(vec![file("alpha.txt")], None);
        let session = session_fixture(source.into(), "/workspace/project", ArgumentKind::Directory);
        session.cancel().unwrap();

        let result = smol::block_on(session.complete(
            Arc::from("al"),
            Arc::from("al"),
            0,
            Arc::from("default"),
        ));
        assert!(matches!(
            result,
            CompletionResult::Cancelled | CompletionResult::Stale
        ));
        assert!(resolver.reads.lock().unwrap().is_empty());
    }

    #[test]
    #[cfg(unix)]
    fn discover_one_level_follows_symlinks() {
        let dir = tempfile::TempDir::new().unwrap();
        let tmp = dir.path();
        std::fs::create_dir_all(tmp.join("real_dir")).unwrap();
        std::fs::write(tmp.join("real.txt"), "x").unwrap();
        std::os::unix::fs::symlink(tmp.join("real.txt"), tmp.join("link_file")).unwrap();
        std::os::unix::fs::symlink(tmp.join("real_dir"), tmp.join("link_dir")).unwrap();
        std::os::unix::fs::symlink(tmp.join("missing_target"), tmp.join("dangling")).unwrap();

        let candidates = discover_one_level(tmp).unwrap();

        let by_name = |name: &str| {
            candidates
                .iter()
                .find(|candidate| candidate.path == name)
                .unwrap_or_else(|| panic!("missing candidate {name:?}"))
        };
        assert!(
            !by_name("link_file").is_directory,
            "file symlink must classify as file"
        );
        assert!(
            by_name("link_dir").is_directory,
            "dir symlink must classify as directory"
        );
        assert!(
            candidates.iter().all(|c| c.path != "dangling"),
            "dangling symlink must be skipped"
        );
    }
}
