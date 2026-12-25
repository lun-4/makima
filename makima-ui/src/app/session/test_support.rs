use std::mem;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use makima_agent::journal::SessionJournal;
use makima_agent::permissions::PermissionSnapshot;
use makima_providers::Model;

use crate::AppSession;
use crate::app::session_state::SessionState;
use crate::app::{App, Notice, Status};
use crate::chat::Chat;
use crate::components::{Action, SessionReplacementKind, SessionReplacementRequest};

impl App {
    pub(crate) fn reset_ui_chrome(&mut self) {
        let _ = self.cancel_middle_scroll();
        let splash_frame = self.chats.first().and_then(Chat::splash_frame).cloned();
        let root = self.chats.first().and_then(|chat| chat.agent_id);
        self.chats.clear();
        let mut main = Chat::new(
            "Main".into(),
            self.ui_config.clone(),
            self.lua_event_handle.clone(),
            Arc::clone(&self.theme_provider),
        );
        main.set_restore_channel(self.restore_event_tx.clone());
        main.set_splash_frame(splash_frame);
        main.agent_id = root;
        self.chats.push(main);
        self.active_chat = 0;
        self.chat_index.clear();
        self.agent_chat_index.clear();
        self.status = Status::Idle;
        self.clear_exit_request();
        self.queue.clear_root_user_work();
        self.close_all_overlays();
        self.pending_auth.clear();
        self.notices.clear();
        self.task_picker_original = None;
        self.last_esc = None;
        self.restoring = Arc::new(AtomicBool::new(false));
        self.plan_form.reset();
        self.plan_approval_pending = false;
    }

    pub(crate) fn set_session_fixture(&mut self, session: &AppSession) {
        let journal = Arc::new(SessionJournal::from_session(session).unwrap());
        self.state.projection = journal.projection();
        self.session_key = self.state.projection.id.to_string();
        self.fixture_journal = Some(journal);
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
        session.replace_context_events(snapshot.context_events().to_vec());
        session.meta.input_draft = snapshot.draft(None).map(str::to_owned);
        session
    }

    pub(crate) fn edit_session_fixture<T>(&mut self, edit: impl FnOnce(&mut AppSession) -> T) -> T {
        let mut session = self.session_fixture();
        let result = edit(&mut session);
        self.set_session_fixture(&session);
        result
    }

    pub(crate) fn apply_loaded_session(&mut self, session: AppSession, _fallback_model: &Model) {
        self.rotate_command_target();
        let view = session.latest_state().unwrap();
        let snapshot = view
            .scopes
            .get(&None)
            .map_or_else(
                || PermissionSnapshot::from_stored(&session.meta.session_rules, session.meta.yolo),
                |scope| PermissionSnapshot::from_stored(&scope.rules, scope.yolo),
            )
            .unwrap();
        self.permissions.restore(snapshot);
        self.fixture_journal = Some(Arc::new(SessionJournal::from_session(&session).unwrap()));
        self.state = SessionState::from_session(&session).unwrap();
        self.session_key = self.state.projection.id.to_string();
        for warning in mem::take(&mut self.state.warnings) {
            self.notify(Notice::warn(warning));
        }
        self.reset_ui_chrome();
        self.restore_display();
        self.shared_history = None;
    }

    /// Applies an already-loaded session, for callers that loaded it
    /// themselves (e.g. to run their own checks first).
    pub(crate) fn load_loaded_session(&mut self, session: AppSession) -> Vec<Action> {
        vec![Action::ReplaceSession(Box::new(
            SessionReplacementRequest {
                session,
                kind: SessionReplacementKind::Load,
                provider: None,
            },
        ))]
    }
}
