use std::sync::Once;

use color_eyre::Result;
use color_eyre::eyre::eyre;
use makima_lua::{OpenParams, OpenReason, OpenSession};

use crate::app::{App, Notice};
use crate::theme::ThemesProvider;

use super::StartupSessions;
use super::runtime::SessionRuntime;
use super::spawn::TabCtx;

const NO_SESSIONS_ERR: &str = "event loop needs at least one session";
const MCP_CONFIG_ERROR_KEY: &str = "mcp_config_error";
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

/// Opens the sessions this client starts with, one after the other so the tabs
/// keep their order. When one fails, the worker releases the others once this
/// client is gone.
pub(super) fn open_runtimes(
    ctx: &TabCtx,
    sessions: StartupSessions,
) -> Result<Vec<SessionRuntime>> {
    let wanted = match sessions {
        StartupSessions::New => vec![(OpenSession::New { model: None }, OpenReason::Startup)],
        StartupSessions::Resume(id) => vec![(OpenSession::Stored { id }, OpenReason::Startup)],
        StartupSessions::Reload(ids) => ids
            .into_iter()
            .map(|id| (OpenSession::Stored { id }, OpenReason::Reload))
            .collect(),
    };
    let mut runtimes = Vec::with_capacity(wanted.len());
    for (session, reason) in wanted {
        let opened = ctx.open(OpenParams {
            session,
            reason,
            in_place_of: None,
            beside: None,
        });
        runtimes.push(*smol::block_on(opened).map_err(|refusal| eyre!(refusal.message))?);
    }
    if runtimes.is_empty() {
        return Err(eyre!(NO_SESSIONS_ERR));
    }
    Ok(runtimes)
}

/// What the user must see on the first frame of the focused session. Each
/// kind has its own key, so no notice replaces another.
pub(super) fn flash_notices(
    app: &mut App,
    needs_login: bool,
    mcp_config_error: Option<&str>,
    notice: Option<String>,
    warnings: Vec<String>,
) {
    if needs_login {
        app.login_picker.open();
    }
    if let Some(error) = mcp_config_error {
        app.notify(Notice::error(format!("MCP config error: {error}")).key(MCP_CONFIG_ERROR_KEY));
    }
    if let Some(notice) = notice {
        app.notify(Notice::info(notice).key(STARTUP_NOTICE_KEY));
    }
    if !warnings.is_empty() {
        app.notify(Notice::warn(warnings.join(WARNING_SEPARATOR)).key(STARTUP_WARNINGS_KEY));
    }
}

#[cfg(test)]
mod tests {
    use makima_lua::NoticeLevel;

    use super::*;

    const STARTUP_NOTICE: &str = "resumed";
    const FIRST_WARNING: &str = "first";
    const SECOND_WARNING: &str = "second";

    #[test]
    fn flash_notices_keep_each_kind_apart() {
        let mut app = crate::app::tests::test_app();
        flash_notices(
            &mut app,
            false,
            None,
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
