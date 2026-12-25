use std::collections::HashSet;
use std::sync::{Arc, Once};

use color_eyre::eyre::eyre;
use color_eyre::{Report, Result};
use makima_agent::McpConfigErrors;
use makima_agent::journal::SessionJournalSnapshot;
use makima_agent::mcp::{UNKNOWN_TOOL_WARNING, unknown_tools_warning};
use makima_agent::session::PrepareOptions;
use makima_agent::session::recovery::OpenSessionError;
use makima_providers::{Model, PreparedProvider};
use makima_storage::StateDir;
use tracing::warn;

use crate::AppSession;
use crate::agent::pending::PendingProvider;
use crate::app::{App, Notice};
use crate::theme::ThemesProvider;

use super::StartupSessions;
use super::models::StartupPrepare;
use super::runtime::{
    SessionRuntime, disconnected_flash, rollback_startup_runtimes, session_store_disconnected,
};
use super::spawn::SpawnCtx;

const NO_SESSIONS_ERR: &str = "event loop needs at least one session";
const RELOAD_ACTION: &str = "reload the open sessions";
const MCP_CONFIG_ERROR_KEY: &str = "mcp_config_error";
const MCP_UNKNOWN_DISALLOWED_KEY: &str = "mcp_unknown_disallowed";
const STARTUP_NOTICE_KEY: &str = "startup_notice";
const STARTUP_WARNINGS_KEY: &str = "startup_warnings";
const WARNING_SEPARATOR: &str = "; ";

static PROCESS_WARMUP: Once = Once::new();

/// Applies the config theme, seeds the highlight palette and starts the
/// once-per-process warmup, in that order.
pub(super) fn apply_config_theme(theme: Option<&str>, warnings: &mut Vec<String>) {
    // Installing a theme reads the saved name first; on this, the UI thread,
    // it must come from the cache.
    #[cfg(not(test))]
    crate::theme::default_provider().preload_persisted();
    // Before the warmup thread spawns, or warmup could bake the syntax palette
    // from the old theme. Only the in-memory name is set, so the user's saved
    // pick survives.
    if let Some(name) = theme {
        let provider = crate::theme::default_provider();
        match provider.install(name) {
            Ok(()) => provider.select(name),
            Err(e) => warnings.push(format!("config ui.theme: {e}")),
        }
    }

    // For a saved (non-config) theme `install` never runs, so without this the
    // palette only lands on the warmup thread and plugins that cache
    // `theme_color` at load (e.g. the splash) bake the fallback instead of the
    // real theme. The expensive syntax-set build stays on the warmup thread.
    crate::highlight::refresh_syntax_theme();

    PROCESS_WARMUP.call_once(|| {
        makima_highlight::pool::spawn(crate::highlight::warmup);
        crate::update::spawn_check();
    });
}

/// The session {tab} showed.
fn reload_tab(tab: &SessionJournalSnapshot, storage: &StateDir) -> Result<AppSession> {
    match tab.unsaved_session()? {
        Some(session) => Ok(session),
        None => Ok(AppSession::load_header(tab.id, storage)?),
    }
}

fn is_unreadable(error: &Report) -> bool {
    matches!(error.downcast_ref(), Some(OpenSessionError::Load(error)) if !session_store_disconnected(error))
}

/// Opens a runtime per startup session and plans the provider prepares they
/// wait on: sessions on the startup `model` share `startup_pending`, the
/// rest get one prepare each. A failure releases the runtimes opened so far.
pub(super) fn open_runtimes(
    ctx: &SpawnCtx,
    sessions: StartupSessions,
    model: &Model,
    startup_pending: Option<Arc<PendingProvider>>,
) -> Result<(Vec<SessionRuntime>, Vec<StartupPrepare>)> {
    let latest = matches!(sessions, StartupSessions::Latest(_));
    let (sessions, reloading) = match sessions {
        StartupSessions::Open(session) | StartupSessions::Latest(session) => {
            (vec![*session], false)
        }
        StartupSessions::Reload(tabs) => {
            let storage = ctx.storage.clone();
            let loaded = smol::block_on(smol::unblock(move || {
                tabs.iter()
                    .map(|tab| reload_tab(tab, &storage))
                    .collect::<Result<Vec<_>>>()
            }));
            let sessions = loaded.map_err(|error| {
                if error.downcast_ref().is_some_and(session_store_disconnected) {
                    eyre!(disconnected_flash(RELOAD_ACTION))
                } else {
                    error
                }
            })?;
            (sessions, true)
        }
    };
    let mut runtimes = Vec::with_capacity(sessions.len());
    let mut on_startup_provider = Vec::new();
    let mut prepares = Vec::new();
    for session in sessions {
        let pending = Arc::new(PendingProvider::default());
        let open = |session| {
            ctx.prepare_runtime_with_options(
                session,
                None,
                PrepareOptions {
                    expected_cwd: (!reloading).then(|| ctx.workspace_cwd.clone()),
                    ..Default::default()
                },
                Some(Arc::clone(&pending)),
            )
            .and_then(|prepared| prepared.activate(&ctx.model_slot, None))
        };
        let runtime = open(session).or_else(|error| {
            if !latest || !is_unreadable(&error) {
                return Err(error);
            }
            warn!(%error, "failed to load latest session, starting new");
            open(AppSession::new(model.id.clone(), &ctx.workspace_cwd))
        });
        let runtime = match runtime {
            Ok(runtime) => runtime,
            Err(error) => {
                rollback_startup_runtimes(runtimes);
                return Err(error);
            }
        };
        if let Some(config) = runtime.config() {
            let seeded = (
                runtime.id(),
                PreparedProvider {
                    model: config.model.clone(),
                    provider: Arc::clone(&config.provider),
                },
            );
            if config.model.id == model.id {
                on_startup_provider.push(seeded);
            } else {
                prepares.push(StartupPrepare {
                    model: config.model.id.clone(),
                    pending,
                    root: false,
                    targets: vec![seeded],
                });
            }
        }
        runtimes.push(runtime);
    }
    if let Some(pending) = startup_pending {
        prepares.push(StartupPrepare {
            model: model.id.clone(),
            pending,
            root: true,
            targets: on_startup_provider,
        });
    }
    if runtimes.is_empty() {
        return Err(eyre!(NO_SESSIONS_ERR));
    }
    Ok((runtimes, prepares))
}

/// What the user must see on the first frame of the focused session. Each
/// kind has its own key, so no notice replaces another.
pub(super) fn flash_notices(
    app: &mut App,
    needs_login: bool,
    mcp_config_errors: &McpConfigErrors,
    notice: Option<String>,
    warnings: Vec<String>,
) {
    if needs_login {
        app.login_picker.open();
    }
    if !mcp_config_errors.is_empty() {
        app.notify(
            Notice::error(format!("MCP config error: {mcp_config_errors}"))
                .key(MCP_CONFIG_ERROR_KEY),
        );
    }
    if let Some(notice) = notice {
        app.notify(Notice::info(notice).key(STARTUP_NOTICE_KEY));
    }
    if !warnings.is_empty() {
        app.notify(Notice::warn(warnings.join(WARNING_SEPARATOR)).key(STARTUP_WARNINGS_KEY));
    }
}

/// Warns about the blocked MCP tools that a connected server turned out not to
/// publish, each name once however often its server reconnects. Returns
/// whether it raised a notice.
pub(super) fn notice_unknown_blocked_tools(
    app: &mut App,
    unknown: &[&str],
    reported: &mut HashSet<String>,
) -> bool {
    let fresh: Vec<&str> = unknown
        .iter()
        .copied()
        .filter(|tool| !reported.contains(*tool))
        .collect();
    if fresh.is_empty() {
        return false;
    }
    for tool in &fresh {
        reported.insert((*tool).to_owned());
        warn!(tool, "{UNKNOWN_TOOL_WARNING}");
    }
    app.notify(Notice::warn(unknown_tools_warning(&fresh)).key(MCP_UNKNOWN_DISALLOWED_KEY));
    true
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use makima_agent::journal::SessionJournal;
    use makima_lua::NoticeLevel;
    use makima_providers::Message;

    use super::*;

    const STARTUP_NOTICE: &str = "resumed";
    const FIRST_WARNING: &str = "first";
    const SECOND_WARNING: &str = "second";
    const UNKNOWN_TOOL: &str = "srv.missing";
    const OTHER_UNKNOWN_TOOL: &str = "srv.gone";

    #[test]
    fn unknown_blocked_tools_are_noticed_once_per_name() {
        let mut app = crate::app::tests::test_app();
        let mut reported = HashSet::new();
        assert!(notice_unknown_blocked_tools(
            &mut app,
            &[UNKNOWN_TOOL],
            &mut reported
        ));
        assert!(!notice_unknown_blocked_tools(
            &mut app,
            &[UNKNOWN_TOOL],
            &mut reported
        ));
        assert!(notice_unknown_blocked_tools(
            &mut app,
            &[UNKNOWN_TOOL, OTHER_UNKNOWN_TOOL],
            &mut reported
        ));
        let shown: Vec<_> = app
            .notices()
            .iter()
            .map(|notice| (notice.key, notice.level, notice.text.clone()))
            .collect();
        assert_eq!(
            shown,
            [UNKNOWN_TOOL, OTHER_UNKNOWN_TOOL].map(|tool| (
                Some(MCP_UNKNOWN_DISALLOWED_KEY),
                NoticeLevel::Warn,
                format!("{UNKNOWN_TOOL_WARNING}: '{tool}'")
            ))
        );
    }

    #[test]
    fn reload_reads_no_history() {
        let tmp = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(tmp.path().to_path_buf());
        let mut session = AppSession::new(crate::components::test_model().id, "/project");
        session.push_message(Message::user(STARTUP_NOTICE.into()));
        session.save(&storage).unwrap();
        let tab = SessionJournal::from_session(&session).unwrap().projection();
        let reloaded = reload_tab(&tab, &storage).unwrap();
        assert_eq!(reloaded.id, session.id);
        assert!(reloaded.messages().is_empty());
    }

    #[test]
    fn flash_notices_keep_each_kind_apart() {
        let mut app = crate::app::tests::test_app();
        flash_notices(
            &mut app,
            false,
            &McpConfigErrors::new(PathBuf::new()),
            Some(STARTUP_NOTICE.into()),
            vec![FIRST_WARNING.into(), SECOND_WARNING.into()],
        );
        let shown: Vec<_> = app
            .notices()
            .iter()
            .map(|notice| (notice.key, notice.level, notice.text.as_str()))
            .collect();
        let warnings = format!("{FIRST_WARNING}{WARNING_SEPARATOR}{SECOND_WARNING}");
        assert_eq!(
            shown,
            [
                (Some(STARTUP_NOTICE_KEY), NoticeLevel::Info, STARTUP_NOTICE),
                (
                    Some(STARTUP_WARNINGS_KEY),
                    NoticeLevel::Warn,
                    warnings.as_str()
                ),
            ]
        );
    }
}
