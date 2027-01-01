use std::mem;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use makima_agent::journal::{SessionJournal, SessionJournalSnapshot};
use makima_agent::permissions::{PermissionManager, PermissionSnapshot};
use makima_agent::session::writer::SessionWriter;
use makima_agent::{AgentActorHandle, AgentConfig};
use makima_config::UiConfig;
use makima_domain::ModelPolicy;
use makima_domain::id::MakimaId;
use makima_lua::{
    BarReader, HintReader, KeymapReader, LuaPort, McpReader, ShownConfig, ToastReader,
};
use makima_providers::Model;
use makima_storage::StateDir;

use crate::AppSession;
use crate::app::asked::Asks;
use crate::app::saved::saved_in;
use crate::app::session_state::SessionState;
use crate::app::{App, Notice, Status};
use crate::chat::Chat;
use crate::command_runtime::CommandRuntime;
use crate::components::{Action, Overlay, SessionReplacementKind};
use crate::theme::ThemesProvider;

/// Stands in for the runtime provider in fixtures that build an app without
/// spawning an agent. Nothing streams through it; it only lets the starting
/// config resolve to the same shape a live runtime would hand the app.
struct DetachedProvider;

impl makima_providers::provider::Provider for DetachedProvider {
    fn stream_message<'a>(
        &'a self,
        _model: &'a Model,
        _messages: &'a [makima_providers::Message],
        _system: &'a str,
        _tools: &'a serde_json::Value,
        _event_tx: &'a flume::Sender<makima_providers::ProviderEvent>,
        _opts: makima_providers::ModelSettings,
        _session_id: Option<&'a makima_domain::id::SessionRef>,
        _invocation: &'a makima_providers::Invocation,
        _delivery: makima_providers::RequestDelivery,
    ) -> makima_providers::provider::BoxFuture<
        'a,
        Result<makima_providers::StreamResponse, makima_agent::AgentError>,
    > {
        Box::pin(async { std::future::pending().await })
    }
}

impl App {
    /// All that the journal has, which the app may not have heard yet.
    pub(crate) fn typed_journal(&self) -> Arc<SessionJournalSnapshot> {
        if !self.follows_worker {
            return self.journal().unwrap().projection();
        }
        let host = self.lua_event_handle.sessions_for_test();
        host.with_runtime(self.state.id, |runtime| runtime.projection())
            .unwrap()
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        model: &Model,
        session: AppSession,
        storage: StateDir,
        mcp_reader: McpReader,
        keymap_reader: KeymapReader,
        hint_reader: HintReader,
        bar_reader: BarReader,
        toast_reader: ToastReader,
        session_writer: Option<SessionWriter>,
        ui_config: UiConfig,
        input_history_size: usize,
        permissions: Arc<PermissionManager>,
        lua_event_handle: LuaPort,
        model_policy: Arc<ModelPolicy>,
        theme_provider: Arc<dyn ThemesProvider>,
        command_runtime: Arc<CommandRuntime>,
    ) -> Self {
        let projection = SessionJournal::from_session(&session).unwrap().projection();
        let config = SessionState::from_session(&session)
            .unwrap()
            .starting_config(
                Arc::new(DetachedProvider),
                model,
                PathBuf::from(&session.cwd),
                &lua_event_handle.host_for_test().mode_registry(),
                &storage,
                makima_config::SessionDefaults::default(),
            )
            .unwrap();
        let view = session.latest_state().unwrap();
        let snapshot = view
            .scopes
            .get(&None)
            .map_or_else(
                || PermissionSnapshot::from_stored(&session.meta.session_rules, session.meta.yolo),
                |scope| PermissionSnapshot::from_stored(&scope.rules, scope.yolo),
            )
            .unwrap();
        permissions.restore(snapshot);
        let journal = Arc::new(SessionJournal::from_session(&session).unwrap());
        if let Some(writer) = session_writer {
            journal.bind_writer(writer).unwrap();
        }
        lua_event_handle
            .sessions_for_test()
            .keep_state_for_test(storage);
        // Preparing runs on the UI thread, where a guarded test store refuses
        // every call.
        let ui = makima_agent::test_util::ForbidStoreCalls::on_this_thread();
        let mut app = Self::prepare(
            Arc::new(ShownConfig::new(0, &config)),
            &AgentConfig::default(),
            session.id,
            (&saved_in(&projection)).into(),
            SessionState::plan_missing(&journal.projection()),
            mcp_reader,
            keymap_reader,
            hint_reader,
            bar_reader,
            toast_reader,
            ui_config,
            input_history_size,
            lua_event_handle,
            model_policy,
            theme_provider,
            command_runtime,
        )
        .unwrap();
        drop(ui);
        app.fixture.keep(journal.projection());
        app.fixture.journal = Some(journal);
        app.renew_palette();
        app.wait_for_stored_state();
        app.fixture.permissions = Some(permissions);
        app.follow_saved();
        app
    }

    pub(crate) fn wait_for_stored_state(&mut self) {
        self.input_box.wait_for_history();
        if let Some(stored) = &self.stored_recents {
            let recents = stored.recv().expect("stored recent models");
            self.adopt_recents(recents);
        }
    }

    pub(crate) fn notices(&self) -> &[Notice] {
        &self.fixture.notices
    }

    /// The text of the latest notice, if any was raised.
    pub(crate) fn last_notice(&self) -> Option<&str> {
        self.fixture
            .notices
            .last()
            .map(|notice| notice.text.as_str())
    }

    pub(in crate::app) fn renew_palette(&mut self) {
        self.command_palette.finish_theme_preview(false);
        self.command_palette.close();
        self.command_palette = self.fixture.command_runtime.palette();
        let target = self.fixture.command_runtime.bind_target();
        self.command_palette.connect(
            self.fixture
                .command_runtime
                .completer(&target, &self.focused_cwd().to_string_lossy()),
        );
        self.fixture.target = Some(target);
    }

    /// Where the worker keeps the state of its clients.
    pub(crate) fn storage(&self) -> StateDir {
        self.lua_event_handle.sessions_for_test().state_for_test()
    }

    pub(crate) fn root_actor(&self) -> Option<AgentActorHandle> {
        self.fixture.root.as_ref()?.actor().ok()
    }

    pub(crate) fn reset_ui_chrome(&mut self) {
        let _ = self.screen.pointer.cancel_middle();
        let splash_frame = self.chats.first().and_then(Chat::splash_frame).cloned();
        let root = self.chats.first().and_then(|chat| chat.agent_id);
        self.chats.clear();
        let mut main = Chat::new(
            "Main".into(),
            self.ui_config.clone(),
            self.lua_event_handle.clone(),
            Arc::clone(&self.theme_provider),
        );
        main.set_body_sink(self.body_sink.clone());
        main.set_splash_frame(splash_frame);
        main.agent_id = root;
        self.chats.push(main);
        self.active_chat = 0;
        self.chat_index.clear();
        self.agent_chat_index.clear();
        self.status = Status::Idle;
        self.clear_exit_request();
        if let Some(root) = self.root_actor() {
            root.clear_user_work();
        }
        self.queue.unfocus_root();
        self.close_all_overlays();
        self.permission_prompt.close();
        self.question = None;
        self.asks = Asks::default();
        self.pending_auth.clear();
        self.fixture.notices.clear();
        self.task_picker_original = None;
        self.last_esc = None;
        self.restoring = Arc::new(AtomicBool::new(false));
        self.plan_form.reset();
        self.plan_approval_pending = false;
        self.stand_in_replays();
    }

    pub(crate) fn set_session_fixture(&mut self, session: &AppSession) {
        let journal = Arc::new(SessionJournal::from_session(session).unwrap());
        self.state.id = session.id;
        self.session_key = session.id.to_string();
        self.fixture.keep(journal.projection());
        self.fixture.journal = Some(journal);
        self.stand_in_replays();
    }

    pub(crate) fn session_fixture(&self) -> AppSession {
        let snapshot = self.journal().unwrap().projection();
        let mut session = AppSession::new(
            snapshot
                .model()
                .cloned()
                .expect("fixture session has a model"),
            snapshot.cwd(),
        );
        session.id = snapshot.id;
        session.updated_at = snapshot.updated_at;
        session.meta = snapshot.seed_meta().clone();
        session.set_parent(snapshot.parent().cloned());
        session.replace_agent_revisions(snapshot.agent_revisions.to_vec());
        session.replace_state(snapshot.state.to_vec());
        snapshot.apply_to(&mut session).unwrap();
        if let Some(history) = snapshot.root_history() {
            session.adopt_history(history);
        }
        for record in snapshot.fold().unwrap().agents.into_values() {
            if record.parent.is_some()
                && let Some(history) = snapshot.histories.get(&record.id)
            {
                session.adopt_subagent_history(record.transcript_key, history);
            }
        }
        session.replace_context_events(snapshot.context_events().clone());
        let draft = snapshot.draft(None);
        session.meta.input_draft = draft.map(|draft| draft.text().to_owned());
        session.meta.draft_images = draft.map_or_else(Vec::new, |draft| draft.images().to_vec());
        session
    }

    pub(crate) fn edit_session_fixture<T>(&mut self, edit: impl FnOnce(&mut AppSession) -> T) -> T {
        let mut session = self.session_fixture();
        let result = edit(&mut session);
        self.set_session_fixture(&session);
        result
    }

    pub(crate) fn apply_loaded_session(&mut self, session: AppSession, _fallback_model: &Model) {
        self.renew_palette();
        let view = session.latest_state().unwrap();
        let snapshot = view
            .scopes
            .get(&None)
            .map_or_else(
                || PermissionSnapshot::from_stored(&session.meta.session_rules, session.meta.yolo),
                |scope| PermissionSnapshot::from_stored(&scope.rules, scope.yolo),
            )
            .unwrap();
        if let Some(permissions) = &self.fixture.permissions {
            permissions.restore(snapshot);
        }
        self.hear_until_now();
        self.fixture.journal = Some(Arc::new(SessionJournal::from_session(&session).unwrap()));
        self.state = SessionState::from_session(&session).unwrap();
        self.session_key = session.id.to_string();
        for warning in mem::take(&mut self.state.warnings) {
            self.notify(Notice::warn(warning));
        }
        self.reset_ui_chrome();
        self.restore_display();
        self.restore_draft();
        self.follows_worker = false;
    }

    /// Asks for stored session {id} in place of this one.
    pub(crate) fn load_stored_session(&mut self, id: MakimaId) -> Vec<Action> {
        vec![Action::ReplaceSession(SessionReplacementKind::Planning {
            id,
        })]
    }
}
