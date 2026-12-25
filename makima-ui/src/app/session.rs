use std::collections::HashMap;
use std::mem;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};

use crate::call_rows::{CallRows, RunningCalls, running_calls};
use crate::chat::{Chat, history_to_display_with_notes, history_to_display_with_target};
use crate::components::DisplayRole;
use crate::components::{Action, SessionReplacementKind, SessionReplacementRequest};
use crate::repaint::Dirty;
use makima_agent::actor::HistoryChange;
use makima_agent::journal::{SessionJournal, SessionJournalSnapshot};
use makima_agent::{AgentId, AgentRef, HistorySnapshot};
use makima_domain::id::MakimaId;
use makima_providers::estimate_message_tokens;
use makima_storage::session_state::{StoredAgentLifecycle, StoredScopeState};
use makima_storage::sessions::{ContextEntry, StoredPost, context_entries};

use crate::AppSession;
use makima_providers::ModelSettings;

use super::shell::keep_shell_rows;
use super::{App, Mode, Notice};

#[cfg(test)]
mod test_support;

/// How long typing has to stop before the draft is saved.
pub(super) const DRAFT_SAVE_PAUSE: Duration = Duration::from_millis(300);
/// How long typing without such a pause can stay unsaved.
pub(super) const DRAFT_SAVE_LIMIT: Duration = Duration::from_millis(900);

const CLOSED_AGENT_TEXT: &str = "Closed";
const RETIRED_AGENT_TEXT: &str = "Retired";

/// Typing that is not saved yet.
pub(super) struct UnsavedTyping {
    since: Instant,
    last_edit: Instant,
    text_version: (u64, u64),
}

impl App {
    pub(crate) fn journal(&self) -> Option<Arc<SessionJournal>> {
        let journal = self
            .root_agent
            .as_ref()
            .map(|root| root.manager().journal());
        #[cfg(test)]
        let journal = journal
            .filter(|journal| journal.session_id() == Some(self.state.projection.id))
            .or_else(|| self.fixture_journal.clone());
        journal
    }

    pub(crate) fn session_projection(&self) -> Arc<SessionJournalSnapshot> {
        Arc::clone(&self.state.projection)
    }

    pub(crate) fn refresh_session_projection(&mut self) -> bool {
        let Some(journal) = self.journal() else {
            return false;
        };
        let projection = journal.projection();
        if Arc::ptr_eq(&self.state.projection, &projection) {
            return false;
        }
        self.state.projection = projection;
        true
    }

    /// Whether the session is still as a new one starts: no content, no
    /// draft, and the default mode.
    pub(crate) fn is_blank(&self) -> bool {
        !self.state.projection.has_content()
            && self.state.projection.draft(None).is_none()
            && self.root_mode() == Mode::Build
    }

    pub(crate) fn sync_writer_warning(&mut self) -> Dirty {
        let warning = self
            .journal()
            .and_then(|journal| journal.persistence_error());
        if self.writer_warning == warning {
            return Dirty::NO;
        }
        self.writer_warning = warning;
        Dirty::YES
    }

    /// Saves the drafts once typing pauses, or has gone on for a while. Every
    /// save writes a whole draft to the log, so not every key gets one.
    pub(crate) fn persist_typing(&mut self, now: Instant) {
        let Some(journal) = self.journal() else {
            return;
        };
        if self.unsaved_drafts(&journal.projection()).next().is_none() {
            self.unsaved_typing = None;
            return;
        }
        let buffer = &self.input_box.buffer;
        let text_version = (buffer.generation(), buffer.version());
        let typing = self.unsaved_typing.get_or_insert(UnsavedTyping {
            since: now,
            last_edit: now,
            text_version,
        });
        if typing.text_version != text_version {
            typing.text_version = text_version;
            typing.last_edit = now;
        }
        if now.duration_since(typing.last_edit) >= DRAFT_SAVE_PAUSE
            || now.duration_since(typing.since) >= DRAFT_SAVE_LIMIT
        {
            self.persist_input();
        }
    }

    /// Saves every draft that changed, at once.
    pub(crate) fn persist_input(&mut self) {
        // The rewind saves its prompt as the draft before the input shows it.
        if self.restore_in_progress || self.rewind_pending {
            return;
        }
        if let Some(journal) = self.journal() {
            for (chat, draft) in self.unsaved_drafts(&journal.projection()) {
                journal.set_draft(chat, Some(draft));
            }
        }
        self.unsaved_typing = None;
    }

    fn unsaved_drafts<'a>(
        &'a self,
        saved: &'a SessionJournalSnapshot,
    ) -> impl Iterator<Item = (Option<AgentId>, String)> + 'a {
        let saved = |chat| saved.draft(chat).unwrap_or_default();
        let typed = self.input_box.unsaved_draft(saved(self.loaded_chat));
        let parked = self
            .parked_inputs
            .iter()
            .filter_map(move |(chat, input)| Some((*chat, input.unsaved_draft(saved(*chat))?)));
        typed
            .map(|draft| (self.loaded_chat, draft))
            .into_iter()
            .chain(parked)
    }

    pub(super) fn session_cost(&self) -> Option<f64> {
        self.state.projection.usage().cost
    }

    pub(crate) fn title(&self) -> String {
        self.state.projection.title().to_owned()
    }

    pub(crate) fn set_title(&mut self, title: String) {
        if let Some(journal) = self.journal() {
            journal.set_title(title);
            self.refresh_session_projection();
        }
    }

    /// Read this before the projection, so that a call which ends in between is
    /// in one of the two.
    pub(super) fn running_calls(&self) -> RunningCalls {
        running_calls(self.root_agent.as_ref())
    }

    fn call_rows<'a>(&'a self, running: &'a RunningCalls) -> CallRows<'a> {
        CallRows {
            saved: &self.state.projection.calls,
            running,
        }
    }

    fn fork_notes(&self, agent: Option<AgentId>) -> HashMap<MakimaId, String> {
        agent
            .and_then(|agent| context_entries(self.state.projection.context_events(), agent).ok())
            .unwrap_or_default()
            .into_iter()
            .filter_map(|entry| match entry {
                ContextEntry::Note { id, note } => Some((id, note)),
                ContextEntry::Message { .. } => None,
            })
            .collect()
    }

    fn root_fork_notes(&self) -> HashMap<MakimaId, String> {
        self.fork_notes(
            self.state
                .projection
                .root_agent_id()
                .or_else(|| self.state.projection.id.to_string().parse().ok()),
        )
    }

    pub(crate) fn finish_child_rewind(
        &mut self,
        agent: AgentRef,
        history: HistorySnapshot,
        draft: String,
    ) {
        let running = self.running_calls();
        self.refresh_session_projection();
        self.finish_rewind_input(Some(agent.id()), draft);
        if let Some(&index) = self.agent_chat_index.get(&agent.id()) {
            self.show_history(index, &history, &running);
        }
    }

    pub(crate) fn finish_root_rewind(&mut self, draft: String) {
        let running = self.running_calls();
        self.refresh_session_projection();
        self.queue.unfocus_root();
        let history = self
            .state
            .projection
            .root_history()
            .cloned()
            .unwrap_or_default();
        self.show_history(0, &history, &running);
        self.finish_rewind_input(None, draft);
    }

    /// Redraws the chat at {index} from {history} and the {running} calls.
    pub(super) fn show_history(
        &mut self,
        index: usize,
        history: &HistorySnapshot,
        running: &RunningCalls,
    ) {
        let child = self.chats[index].agent_id.filter(|_| index != 0);
        let (notes, target) = match child {
            Some(id) => (
                self.fork_notes(child),
                self.root_agent
                    .as_ref()
                    .map(|root| root.manager().reference(id)),
            ),
            None => (self.root_fork_notes(), self.root_agent.clone()),
        };
        let (display, items) = history_to_display_with_notes(
            &history.messages,
            self.call_rows(running),
            &self.ui_config.tool_output_lines,
            &posts_for(&self.state.projection.posts, child),
            target,
            (&history.ids, &notes),
        );
        let display = keep_shell_rows(self.chats[index].messages(), display);
        self.chats[index].load_messages(display);
        self.chats[index].retry_info = None;
        self.fire_restore_items(items);
    }

    /// Another chat may have come to the front while the rewind was saved.
    fn finish_rewind_input(&mut self, chat: Option<AgentId>, draft: String) {
        if chat == self.loaded_chat {
            self.refresh_at_ref_labels(&draft);
            self.input_box.set_draft(draft);
        } else if let Some(input) = self.parked_inputs.get_mut(&chat) {
            self.input_box
                .with_parked(input, |input| input.set_draft(draft));
        }
        self.pending_dirty |= Dirty::YES;
    }

    pub(crate) fn restore_display(&mut self) {
        let running = self.running_calls();
        self.refresh_session_projection();
        let restoring = Arc::new(AtomicBool::new(true));
        self.restoring = restoring.clone();

        let view = self.state.projection.fold().unwrap_or_else(|error| {
            tracing::warn!(%error, "could not fold restored child configuration");
            Default::default()
        });
        let cost = self.session_cost();
        let root_id = self.state.projection.root_agent_id();
        let context_size = root_id
            .and_then(|root| view.scopes.get(&Some(root)))
            .and_then(StoredScopeState::last_run)
            .map_or(
                self.state.projection.seed_meta().context_size,
                |(_, result)| result.outcome.context_size,
            );
        let main = self.main_chat();
        main.agent_id = root_id.or(main.agent_id);
        main.cost = cost;
        main.context_size = context_size;
        if let Some(id) = main.agent_id {
            self.agent_chat_index.insert(id, 0);
        }
        if let Some(draft) = self.state.projection.draft(None).map(str::to_owned) {
            self.refresh_at_ref_labels(&draft);
            self.input_box.set_draft(draft);
        }

        let mut children: Vec<_> = view
            .agents
            .values()
            .filter(|record| record.parent.is_some())
            .collect();
        children.sort_by_key(|record| record.created_seq);
        for record in children {
            let idx = self.chats.len();
            self.chat_index.insert(record.transcript_key.clone(), idx);
            self.agent_chat_index.insert(record.id, idx);
            let mut chat = Chat::new(
                record
                    .label
                    .clone()
                    .unwrap_or_else(|| record.id.to_string()),
                self.ui_config.clone(),
                self.lua_event_handle.clone(),
                Arc::clone(&self.theme_provider),
            );
            chat.set_restore_channel(self.restore_event_tx.clone());
            chat.subagent_id = Some(record.transcript_key.clone());
            chat.agent_id = Some(record.id);
            chat.parent_agent_id = record.parent;
            let scope = view.scopes.get(&Some(record.id));
            let last_turn = scope.and_then(|scope| {
                scope
                    .admitted
                    .keys()
                    .chain(scope.results.iter().map(|(turn, _)| turn))
                    .max()
                    .copied()
            });
            let started_at = last_turn
                .and_then(|turn| turn.created_at())
                .or_else(|| record.id.created_at());
            chat.restore_turn(last_turn, started_at);
            chat.context_size = scope
                .and_then(StoredScopeState::last_run)
                .map_or(0, |(_, result)| result.outcome.context_size);
            if let Some(config) = scope.and_then(|scope| scope.config.as_ref()) {
                chat.model_id = Some(config.model.clone());
                chat.opts = Some(ModelSettings {
                    thinking: config.thinking.map(Into::into).unwrap_or_default(),
                    fast: config.fast,
                });
            } else if let Some(spec) = &record.spec {
                chat.model_id = spec.model.model_id();
                chat.opts = spec.model.settings.thinking.map(|thinking| ModelSettings {
                    thinking,
                    fast: spec.model.settings.fast.unwrap_or_default(),
                });
            }
            self.chats.push(chat);
        }

        for chat in &mut self.chats {
            let target = chat.agent_id.and_then(|id| {
                self.root_agent
                    .as_ref()
                    .map(|root| root.manager().reference(id))
            });
            chat.set_restore_target(target);
        }

        let projection = self.session_projection();
        let posts = &projection.posts;
        let notes = self.root_fork_notes();
        let (messages, ids) = history_display_parts(self.state.projection.root_history());
        let (display, items) = history_to_display_with_notes(
            messages,
            self.call_rows(&running),
            &self.ui_config.tool_output_lines,
            &posts_for(posts, None),
            self.chats[0].agent_id.and_then(|id| {
                self.root_agent
                    .as_ref()
                    .map(|root| root.manager().reference(id))
            }),
            (ids, &notes),
        );
        self.chats[0].load_messages(display);
        self.fire_restore_items(items);

        for index in 1..self.chats.len() {
            let history = self.chats[index]
                .agent_id
                .and_then(|id| self.state.projection.histories.get(&id));
            let (messages, ids) = history_display_parts(history);
            let notes = self.fork_notes(self.chats[index].agent_id);
            let (display, items) = history_to_display_with_notes(
                messages,
                self.call_rows(&running),
                &self.ui_config.tool_output_lines,
                &posts_for(posts, self.chats[index].agent_id),
                self.chats[index].agent_id.and_then(|id| {
                    self.root_agent
                        .as_ref()
                        .map(|root| root.manager().reference(id))
                }),
                (ids, &notes),
            );
            self.chats[index].load_messages(display);
            self.fire_restore_items(items);
            let ended = match self.chats[index]
                .agent_id
                .and_then(|id| view.agents.get(&id))
                .map(|record| &record.lifecycle)
            {
                Some(StoredAgentLifecycle::Open) => None,
                Some(StoredAgentLifecycle::Closed) | None => Some(CLOSED_AGENT_TEXT),
                Some(StoredAgentLifecycle::Retired) => Some(RETIRED_AGENT_TEXT),
            };
            match ended {
                Some(text) => self.chats[index].mark_finished(DisplayRole::Done, text),
                None => self.chats[index].finish(),
            }
        }

        let eh = &self.lua_event_handle;
        if eh.is_disconnected() {
            self.restoring
                .store(false, std::sync::atomic::Ordering::Relaxed);
        } else {
            eh.send_restore_complete(restoring);
        }
    }

    fn fire_restore_items(&self, items: Vec<makima_lua::RestoreItem>) {
        let Some(tx) = &self.restore_event_tx else {
            return;
        };
        let eh = &self.lua_event_handle;
        let theme_gen = self.theme_provider.generation();
        for mut item in items {
            item.theme_gen = Some(theme_gen);
            eh.request_restore(item, tx.clone());
        }
    }

    pub(crate) fn restore_resumed_session(&mut self) {
        self.restore_display();
        for warning in mem::take(&mut self.state.warnings) {
            self.notify(Notice::warn(warning));
        }
    }

    pub(super) fn reset_session(&mut self) -> Vec<Action> {
        let ended_id = self.state.projection.id;
        let config = self.root_config();
        let session = AppSession::new(
            config.model.id.clone(),
            &config.context.cwd().to_string_lossy(),
        );
        vec![Action::ReplaceSession(Box::new(
            SessionReplacementRequest {
                session,
                kind: SessionReplacementKind::Reset { ended_id },
                provider: None,
            },
        ))]
    }

    pub(crate) fn apply_history_change(&mut self, change: HistoryChange) {
        let Some(index) = self
            .chats
            .iter()
            .position(|chat| chat.agent_id == Some(change.agent_id))
        else {
            return;
        };
        let draft = change.draft.user_text().unwrap_or("").to_owned();
        let config = self
            .chat_config(index)
            .unwrap_or_else(|| self.root_config());
        let limits = &config.model.image_limits;
        let previous_history = self.state.projection.histories.get(&change.agent_id);
        let previous_tokens = previous_history.map_or(0, |history| {
            estimate_message_tokens(&history.messages, limits)
        });
        let context_size = self.chats[index]
            .context_size
            .saturating_sub(previous_tokens)
            .saturating_add(estimate_message_tokens(&change.messages, limits));
        let running = self.running_calls();
        self.refresh_session_projection();
        let target = self
            .root_agent
            .as_ref()
            .map(|root| root.manager().reference(change.agent_id));
        let projection = self.session_projection();
        let ids = projection
            .histories
            .get(&change.agent_id)
            .filter(|history| history.epoch == change.epoch)
            .map_or(&[][..], |history| history.ids.as_slice());
        let (display, items) = history_to_display_with_target(
            &change.messages,
            CallRows {
                saved: &projection.calls,
                running: &running,
            },
            &self.ui_config.tool_output_lines,
            &posts_for(&projection.posts, (index != 0).then_some(change.agent_id)),
            target,
            ids,
        );
        self.chats[index].load_messages(display);
        self.chats[index].context_size = context_size;
        self.fire_restore_items(items);
        self.refresh_at_ref_labels(&draft);
        self.input_box.set_input(draft);
        self.input_box.buffer.move_to_end();
    }
}

fn history_display_parts(
    history: Option<&HistorySnapshot>,
) -> (&[makima_providers::Message], &[MakimaId]) {
    history.map_or((&[], &[]), |history| (&history.messages, &history.ids))
}

fn posts_for(posts: &[StoredPost], agent: Option<AgentId>) -> Vec<&StoredPost> {
    posts
        .iter()
        .filter(|stored| stored.agent == agent)
        .collect()
}

#[cfg(test)]
mod tests {
    use makima_agent::actor::{ConfigChange, ConfigPatch, HistoryChange};
    use makima_agent::journal::SessionJournal;
    use makima_agent::permissions::PermissionSnapshot;
    use makima_agent::{AgentId, HistorySnapshot, SubagentInfo, ToolOutput};
    use makima_domain::{Post, PostLevel};
    use makima_providers::{ContentBlock, Effort, Message, ModelSettings, Role, ThinkingConfig};

    use crate::model_id;

    use makima_storage::session_state::{
        StateChange, StoredAgentConfig, StoredAgentLifecycle, StoredAgentSpec, StoredModeCeiling,
        StoredModeSnapshot, StoredStateRecord,
    };
    use makima_storage::sessions::{StoredEffect, StoredRule};

    use super::{CLOSED_AGENT_TEXT, DisplayRole, RETIRED_AGENT_TEXT};

    const TRANSCRIPT: &str = "configured-child";
    const STORED_CHILD_TEXT: &str = "stored child history";
    const CONFIG_MODEL: &str = "provider/committed";
    const SPAWN_MODEL: &str = "provider/spawn";

    #[test_case::test_case(false; "root")]
    #[test_case::test_case(true; "child")]
    fn journal_post_anchor_survives_display_restore_and_history_change(child: bool) {
        const PROMPT: &str = "original prompt";
        const POST: &str = "review result";
        let mut app = super::super::tests::test_app();
        let root = AgentId::generate();
        let child_id = AgentId::generate();
        let mut session = app.session_fixture();
        session.bind_root_id(root).unwrap();
        if child {
            let mut record = session.agents()[&root].clone();
            record.id = child_id;
            record.parent = Some(root);
            record.depth = 1;
            record.transcript_key = TRANSCRIPT.into();
            let seq = session.next_state_seq();
            record.created_seq = seq;
            record.updated_seq = seq;
            session.push_agent_revision(seq, record);
            session.replace_journal_histories(
                &[(
                    child_id,
                    HistorySnapshot::new(vec![Message::user(PROMPT.into())]),
                )]
                .into(),
            );
        } else {
            session.push_message(Message::user(PROMPT.into()));
        }
        let agent = if child { child_id } else { root };
        let journal = SessionJournal::from_session(&session).unwrap();
        journal.record_post(
            agent,
            Post {
                text: POST.into(),
                level: PostLevel::Info,
                agent: None,
            },
        );
        journal.snapshot().apply_to(&mut session).unwrap();
        let history = if child {
            session.subagent_history_snapshot(TRANSCRIPT).unwrap()
        } else {
            session.history_snapshot()
        };
        app.set_session_fixture(&session);
        app.restore_display();
        let index = app.agent_chat_index[&agent];
        assert_eq!(app.chats[index].message_at(0).unwrap().text, PROMPT);
        assert_eq!(app.chats[index].message_at(1).unwrap().text, POST);
        app.apply_history_change(HistoryChange {
            agent_id: agent,
            epoch: history.epoch,
            messages: history.messages,
            draft: Message::user(PROMPT.into()),
        });
        assert_eq!(app.chats[index].message_at(1).unwrap().text, POST);
    }

    #[test]
    fn restored_tool_renders_the_projected_output() {
        const TOOL_ID: &str = "restore-tool";
        const OUTPUT: &str = "complete output from the journal";
        let mut app = super::super::tests::test_app();
        let mut session = app.session_fixture();
        session.push_message(Message {
            role: Role::Assistant,
            content: vec![ContentBlock::tool_use(
                TOOL_ID,
                "bash",
                serde_json::json!({}),
            )],
            ..Default::default()
        });
        session.push_message(Message {
            role: Role::User,
            content: vec![ContentBlock::ToolResult {
                tool_use_id: TOOL_ID.into(),
                content: "provider preview".into(),
                is_error: false,
            }],
            ..Default::default()
        });
        let mut snapshot = SessionJournal::from_session(&session).unwrap().snapshot();
        snapshot
            .calls
            .insert_output(TOOL_ID, ToolOutput::Plain(OUTPUT.into()));
        snapshot.apply_to(&mut session).unwrap();
        app.set_session_fixture(&session);
        app.restore_display();
        let tool = app.chats[0].message_at(0).unwrap();
        assert!(matches!(&tool.role, DisplayRole::Tool(role) if role.id == TOOL_ID));
        assert_eq!(tool.tool_output.as_deref().unwrap().as_text(), OUTPUT);
    }

    fn stored_config() -> StoredAgentConfig {
        StoredAgentConfig {
            cwd: "/tmp".into(),
            model: model_id(CONFIG_MODEL),
            thinking: Some(ThinkingConfig::Effort(Effort::High).into()),
            fast: true,
            workflow: true,
            compaction: None,
            mode: StoredModeSnapshot {
                id: "build".into(),
                label: "Build".into(),
                system_prompt: None,
                restrict_write_to: None,
                tools: None,
            },
            options: Default::default(),
        }
    }

    #[test]
    fn persisting_draft_does_not_change_live_config_or_permissions() {
        let mut app = super::super::tests::test_app();
        app.state.plan = super::super::mode::PlanState::Drafting(TRANSCRIPT.into());
        let actor = app.queue.root_actor().unwrap();
        smol::block_on(
            actor
                .reserve_prepared_operation(None)
                .unwrap()
                .commit_when_ready(Some(ConfigChange::Patch(ConfigPatch {
                    thinking: Some(ThinkingConfig::Effort(Effort::High)),
                    workflow: Some(true),
                    ..Default::default()
                }))),
        )
        .unwrap();
        let rules = vec![StoredRule {
            tool: "bash".into(),
            scope: None,
            effect: StoredEffect::Allow,
        }];
        app.permissions
            .restore(PermissionSnapshot::from_stored(&rules, Some(true)).unwrap());
        app.input_box.set_input(TRANSCRIPT.into());
        let before = app.session_projection().state.to_vec();
        app.persist_input();
        assert!(app.refresh_session_projection());
        assert_eq!(app.session_projection().draft(None), Some(TRANSCRIPT));
        assert_eq!(app.session_projection().state.to_vec(), before);
        assert_eq!(
            app.root_config().thinking,
            ThinkingConfig::Effort(Effort::High)
        );
        assert!(app.root_config().workflow);
        assert_eq!(app.permissions.snapshot().stored_rules(), rules);
        assert_eq!(app.permissions.snapshot().yolo, Some(true));
    }

    #[test_case::test_case(false; "folded_config")]
    #[test_case::test_case(true; "folded_default_thinking")]
    fn restored_child_config_beats_spawn(default_thinking: bool) {
        let mut app = super::super::tests::test_app();
        let root = app
            .session_projection()
            .root_agent_id()
            .unwrap_or_else(AgentId::generate);
        let child = AgentId::generate();
        let mut session = app.session_fixture();
        session.bind_root_id(root).unwrap();
        let mut record = session.agents()[&root].clone();
        record.id = child;
        record.parent = Some(root);
        record.depth = 1;
        record.transcript_key = TRANSCRIPT.into();
        record.spec = Some(StoredAgentSpec {
            model: model_id(SPAWN_MODEL).into(),
            system: String::new(),
            replace_system: false,
            tools: Vec::new(),
            audience: "all".into(),
            mcp: false,
            output_schema: None,
            name: None,
            silent: false,
            auto_deliver: false,
            inherit_provider: false,
            mode_ceiling: StoredModeCeiling {
                restrict_write_to: None,
                tools: None,
            },
            plugin: None,
            fork: None,
        });
        let seq = session.agent_revisions().last().unwrap().0 + 1;
        record.created_seq = seq;
        record.updated_seq = seq;
        session.push_agent_revision(seq, record);
        let mut config = stored_config();
        if default_thinking {
            config.thinking = None;
        }
        session.push_state(StoredStateRecord {
            seq: seq + 1,
            agent: Some(child),
            generation: 0,
            change: StateChange::Config(config.clone()),
        });
        app.set_session_fixture(&session);
        app.restore_display();
        let chat = &app.chats[1];
        assert_eq!(chat.agent_id, Some(child));
        assert_eq!(chat.model_id, Some(model_id(CONFIG_MODEL)));
        assert_eq!(
            chat.opts,
            Some(ModelSettings {
                thinking: if default_thinking {
                    ThinkingConfig::Off
                } else {
                    ThinkingConfig::Effort(Effort::High)
                },
                fast: true,
            })
        );
    }

    #[test]
    fn reactivated_agent_reuses_restored_transcript_tab() {
        const TRANSCRIPT: &str = "reactivated-child";
        let mut app = super::super::tests::test_app();
        let root = app
            .session_projection()
            .root_agent_id()
            .unwrap_or_else(AgentId::generate);
        let child = AgentId::generate();
        let mut session = app.session_fixture();
        session.bind_root_id(root).unwrap();
        let mut record = session.agents()[&root].clone();
        record.id = child;
        record.parent = Some(root);
        record.depth = 1;
        record.transcript_key = TRANSCRIPT.into();
        record.label = Some(TRANSCRIPT.into());
        let seq = session.agent_revisions().last().unwrap().0 + 1;
        record.created_seq = seq;
        record.updated_seq = seq;
        session.push_agent_revision(seq, record);
        app.set_session_fixture(&session);
        app.restore_display();
        let index = app.agent_chat_index[&child];
        let chat_count = app.chats.len();
        let info = SubagentInfo {
            agent_id: child,
            parent_agent_id: Some(root),
            parent_tool_use_id: TRANSCRIPT.into(),
            name: TRANSCRIPT.into(),
            prompt: None,
            model: None,
            opts: None,
            cancel: None,
        };
        assert_eq!(app.resolve_or_create_chat(&info), index);
        assert_eq!(app.chats.len(), chat_count);
        assert_eq!(app.agent_chat_index[&child], index);
        assert!(!app.chats[index].is_finished());
    }

    #[test_case::test_case(StoredAgentLifecycle::Open, STORED_CHILD_TEXT; "dormant")]
    #[test_case::test_case(StoredAgentLifecycle::Closed, CLOSED_AGENT_TEXT; "closed")]
    #[test_case::test_case(StoredAgentLifecycle::Retired, RETIRED_AGENT_TEXT; "retired")]
    fn restored_graph_tabs_use_durable_identity_and_parent(
        lifecycle: StoredAgentLifecycle,
        expected: &str,
    ) {
        const TRANSCRIPT: &str = "restored-child";
        let mut app = super::super::tests::test_app();
        let root = app
            .session_projection()
            .root_agent_id()
            .unwrap_or_else(AgentId::generate);
        let child = AgentId::generate();
        let mut session = app.session_fixture();
        session.bind_root_id(root).unwrap();
        let mut record = session.agents()[&root].clone();
        record.id = child;
        record.parent = Some(root);
        record.depth = 1;
        record.transcript_key = TRANSCRIPT.into();
        record.lifecycle = lifecycle;
        record.label = Some(TRANSCRIPT.into());
        let seq = session.agent_revisions().last().unwrap().0 + 1;
        record.created_seq = seq;
        record.updated_seq = seq;
        session.push_agent_revision(seq, record);
        session.replace_journal_histories(
            &[(
                child,
                HistorySnapshot::new(vec![Message::user(STORED_CHILD_TEXT.into())]),
            )]
            .into(),
        );
        app.set_session_fixture(&session);
        app.restore_display();
        assert_eq!(app.chats[0].agent_id, Some(root));
        let index = app.agent_chat_index[&child];
        assert_eq!(app.chats[index].agent_id, Some(child));
        assert_eq!(app.chats[index].parent_agent_id, Some(root));
        assert!(app.chats[index].is_finished());
        assert_eq!(app.chats[index].last_message_text(), expected);
        let info = SubagentInfo {
            agent_id: child,
            parent_agent_id: Some(root),
            parent_tool_use_id: TRANSCRIPT.into(),
            name: TRANSCRIPT.into(),
            prompt: None,
            model: None,
            opts: None,
            cancel: None,
        };
        app.display_post(
            Some(&info),
            &Post {
                text: STORED_CHILD_TEXT.into(),
                level: Default::default(),
                agent: None,
            },
        );
        assert!(app.chats[index].is_finished());
        assert_eq!(app.chats[index].last_message_text(), STORED_CHILD_TEXT);
        assert!(app.session_projection().posts.is_empty());
        assert_eq!(app.agent_chat_index[&root], 0);
        assert!(app.queue.is_empty());
    }
}
