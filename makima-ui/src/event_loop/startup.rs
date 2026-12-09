use std::sync::{Arc, Once};

use color_eyre::Result;
use color_eyre::eyre::eyre;
use makima_agent::McpConfigErrors;
use makima_agent::session::PrepareOptions;
use makima_providers::{Model, PreparedProvider};

use crate::AppSession;
use crate::agent::pending::PendingProvider;
use crate::app::App;
use crate::theme::ThemesProvider;

use super::StartupSessions;
use super::models::StartupPrepare;
use super::runtime::{SessionRuntime, rollback_startup_runtimes};
use super::spawn::SpawnCtx;

const NO_SESSIONS_ERR: &str = "event loop needs at least one session";

static PROCESS_WARMUP: Once = Once::new();

/// Applies the config theme, seeds the highlight palette and starts the
/// once-per-process warmup, in that order.
pub(super) fn apply_config_theme(theme: Option<&str>, warnings: &mut Vec<String>) {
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

/// Opens a runtime per startup session and plans the provider prepares they
/// wait on: sessions on the startup `model` share `startup_pending`, the
/// rest get one prepare each. A failure releases the runtimes opened so far.
pub(super) fn open_runtimes(
    ctx: &SpawnCtx,
    sessions: StartupSessions,
    model: &Model,
    startup_pending: Option<Arc<PendingProvider>>,
) -> Result<(Vec<SessionRuntime>, Vec<StartupPrepare>)> {
    let (sessions, reloading) = match sessions {
        StartupSessions::Open(session) => (vec![*session], false),
        StartupSessions::Reload(ids) => (
            ids.into_iter()
                .map(|id| AppSession::load(id, &ctx.storage))
                .collect::<Result<Vec<_>, _>>()?,
            true,
        ),
    };
    let mut runtimes = Vec::with_capacity(sessions.len());
    let mut on_startup_provider = Vec::new();
    let mut prepares = Vec::new();
    for session in sessions {
        let pending = Arc::new(PendingProvider::default());
        let runtime = ctx
            .prepare_runtime_with_options(
                session,
                None,
                PrepareOptions {
                    expected_cwd: (!reloading).then(|| ctx.workspace_cwd.clone()),
                    ..Default::default()
                },
                Some(Arc::clone(&pending)),
            )
            .and_then(|prepared| prepared.activate(&ctx.model_slot, None));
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
            let spec = config.model.spec();
            if spec == model.spec() {
                on_startup_provider.push(seeded);
            } else {
                prepares.push(StartupPrepare {
                    spec: Arc::from(spec),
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
            spec: Arc::from(model.spec()),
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

/// What the user must see on the first frame of the focused session.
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
        app.flash(format!("MCP config error: {mcp_config_errors}"));
    }
    if let Some(notice) = notice {
        app.flash(notice);
    }
    for warning in warnings {
        app.flash(warning);
    }
}
