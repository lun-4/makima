//! `makima storage serve | export | prune-archive`.

use std::fs;
use std::io::{self, BufRead, BufWriter, ErrorKind, Write};
use std::net::SocketAddr;
use std::path::Path;

use async_signal::Signals;
use color_eyre::Result;
use color_eyre::eyre::Context;
use futures_lite::StreamExt;
use makima_cli::{SHUTDOWN_SIGNALS, is_yes, prepare_serve, print_lines};
use makima_storage::StateDir;
use makima_storage::sessions::{ARCHIVE_DIR, SESSIONS_DIR};
use makima_storage::store::LOAD_PAGE_BYTES;
use makima_ui::format_size;

pub const REMOTE_PRUNE_ERR: &str =
    "this makima uses a storage server; run `makima storage prune-archive` on the host";
pub const STOPPED_MSG: &str = "storage server stopped";
pub const NOTHING_TO_PRUNE_MSG: &str = "nothing to prune: there is no sessions/archive/";
pub const PRUNE_PROMPT: &str = "delete it? [y/N] ";
pub const PRUNE_DECLINED_MSG: &str = "kept the archive";
pub const PRUNED_MSG: &str = "deleted the archive, freed";
/// `serve` with signals: runs until SIGINT or SIGTERM (Ctrl-C on Windows).
pub fn serve(dir: &StateDir, listen: SocketAddr, advertise: Option<String>) -> Result<()> {
    let serving = prepare_serve(dir, listen, advertise, &mut io::stderr())?;
    let mut signals = Signals::new(SHUTDOWN_SIGNALS).context("listen for shutdown signals")?;
    serving.run(async move {
        signals.next().await;
    })?;
    eprintln!("{STOPPED_MSG}");
    Ok(())
}

/// Every record of the session, one JSON line each, header first: what
/// `load_jsonl` reads.
pub fn export(dir: &StateDir, session_id: &str, out: &mut dyn Write) -> Result<()> {
    let store = dir.store()?;
    let mut out = BufWriter::new(out);
    let mut after = None;
    loop {
        let page = store.records(session_id, after, LOAD_PAGE_BYTES)?;
        let payloads = page.records.iter().map(|record| &record.payload);
        if !print_lines(&mut out, payloads)? {
            return Ok(());
        }
        match page.next_after {
            Some(next) => after = Some(next),
            None => break,
        }
    }
    match out.flush() {
        Err(error) if error.kind() == ErrorKind::BrokenPipe => Ok(()),
        result => Ok(result?),
    }
}

/// Deletes `sessions/archive/`, the import's originals, after asking on
/// `input` unless `yes`.
pub fn prune_archive(
    dir: &StateDir,
    yes: bool,
    input: &mut dyn BufRead,
    out: &mut dyn Write,
) -> Result<()> {
    let archive = dir.path().join(SESSIONS_DIR).join(ARCHIVE_DIR);
    let size = match tree_size(&archive) {
        Ok(size) => size,
        Err(error) if error.kind() == ErrorKind::NotFound => {
            writeln!(out, "{NOTHING_TO_PRUNE_MSG}")?;
            return Ok(());
        }
        Err(error) => {
            return Err(error).with_context(|| format!("measure {}", archive.display()));
        }
    };
    writeln!(out, "{} holds {}", archive.display(), format_size(size))?;
    if !yes {
        write!(out, "{PRUNE_PROMPT}")?;
        out.flush()?;
        let mut answer = String::new();
        input.read_line(&mut answer)?;
        if !is_yes(&answer) {
            writeln!(out, "{PRUNE_DECLINED_MSG}")?;
            return Ok(());
        }
    }
    fs::remove_dir_all(&archive).with_context(|| format!("delete {}", archive.display()))?;
    writeln!(out, "{PRUNED_MSG} {}", format_size(size))?;
    Ok(())
}

/// Bytes under `path`, without following symlinks.
fn tree_size(path: &Path) -> io::Result<u64> {
    let metadata = fs::symlink_metadata(path)?;
    if !metadata.is_dir() {
        return Ok(metadata.len());
    }
    fs::read_dir(path)?.try_fold(0, |total, entry| Ok(total + tree_size(&entry?.path())?))
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use makima_domain::id::MakimaId;
    use makima_providers::{Message, ModelId};
    use makima_storage::sessions::load_jsonl;
    use makima_ui::AppSession;
    use test_case::test_case;

    use super::*;

    const MODEL: &str = "openai/gpt-4.1";
    const CWD: &str = "/work/project";
    const PROMPT: &str = "hello";
    const ARCHIVED: &[u8] = b"archived log";
    const NO: &str = "n\n";
    const YES: &str = "y\n";

    fn state_dir(tmp: &tempfile::TempDir) -> StateDir {
        StateDir::from_path(tmp.path().to_path_buf())
    }

    #[test]
    fn export_round_trips_through_load_jsonl() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = state_dir(&tmp);
        let mut session = AppSession::new(ModelId::parse(MODEL).unwrap(), CWD);
        session.push_message(Message::user(PROMPT.to_owned()));
        session.save(&dir).unwrap();
        let mut out = Vec::new();

        export(&dir, &session.id.to_string(), &mut out).unwrap();

        let stored: String = dir
            .store()
            .unwrap()
            .load_all(&session.id.to_string())
            .unwrap()
            .into_iter()
            .map(|record| record.payload + "\n")
            .collect();
        assert_eq!(String::from_utf8(out.clone()).unwrap(), stored);
        let exported: AppSession = load_jsonl(&out, "export").unwrap();
        let loaded = AppSession::load(session.id, &dir).unwrap();
        assert_eq!(exported.id, loaded.id);
        assert_eq!(exported.title, loaded.title);
        assert_eq!(exported.cwd, loaded.cwd);
        assert_eq!(exported.created_at, loaded.created_at);
        assert_eq!(
            serde_json::to_value(exported.messages()).unwrap(),
            serde_json::to_value(loaded.messages()).unwrap()
        );
    }

    struct GoneReader;

    impl Write for GoneReader {
        fn write(&mut self, _: &[u8]) -> io::Result<usize> {
            Err(io::Error::from(ErrorKind::BrokenPipe))
        }

        fn flush(&mut self) -> io::Result<()> {
            Err(io::Error::from(ErrorKind::BrokenPipe))
        }
    }

    /// A reader that goes away, as `head` does, ends the export quietly.
    #[test]
    fn export_stops_quietly_when_the_reader_goes_away() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = state_dir(&tmp);
        let mut session = AppSession::new(ModelId::parse(MODEL).unwrap(), CWD);
        session.push_message(Message::user(PROMPT.to_owned()));
        session.save(&dir).unwrap();

        export(&dir, &session.id.to_string(), &mut GoneReader).unwrap();
    }

    #[test]
    fn export_of_unknown_session_fails() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = state_dir(&tmp);
        assert!(export(&dir, &MakimaId::generate().to_string(), &mut Vec::new()).is_err());
    }

    fn plant_archive(dir: &StateDir) -> std::path::PathBuf {
        let archive = dir.path().join(SESSIONS_DIR).join(ARCHIVE_DIR);
        for file in ["id/v3.jsonl", "state/model"] {
            let path = archive.join(file);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, ARCHIVED).unwrap();
        }
        archive
    }

    #[test_case(true, "" ; "yes_flag")]
    #[test_case(false, YES ; "confirmed")]
    fn prune_archive_with_yes_deletes(yes: bool, answer: &str) {
        let tmp = tempfile::tempdir().unwrap();
        let dir = state_dir(&tmp);
        let archive = plant_archive(&dir);
        let mut out = Vec::new();

        prune_archive(&dir, yes, &mut Cursor::new(answer), &mut out).unwrap();

        assert!(!archive.exists());
        let freed = format_size(2 * ARCHIVED.len() as u64);
        assert!(
            String::from_utf8(out)
                .unwrap()
                .ends_with(&format!("{PRUNED_MSG} {freed}\n"))
        );
    }

    #[test]
    fn prune_archive_declined_keeps_files() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = state_dir(&tmp);
        let archive = plant_archive(&dir);
        let mut out = Vec::new();

        prune_archive(&dir, false, &mut Cursor::new(NO), &mut out).unwrap();

        assert_eq!(fs::read(archive.join("state/model")).unwrap(), ARCHIVED);
        assert!(
            String::from_utf8(out)
                .unwrap()
                .ends_with(&format!("{PRUNE_DECLINED_MSG}\n"))
        );
    }
}
