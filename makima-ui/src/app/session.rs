use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};
use std::{mem, slice};

use crate::call_rows::CallRows;
use crate::chat::{Chat, KnownCalls, ToolHeadings, history_to_display_with_notes};
use crate::components::{Action, SessionReplacementKind};
use crate::components::{DisplayMessage, DisplayRole};
use crate::repaint::Dirty;
use makima_agent::actor::HistoryChange;
use makima_agent::calls::RunningCalls;
#[cfg(test)]
use makima_agent::journal::SessionJournal;
use makima_agent::journal::SessionJournalSnapshot;
use makima_agent::{AgentId, HistorySnapshot};
use makima_client::view::SessionPart;
use makima_domain::id::MakimaId;
use makima_lua::RestoreBatch;
use makima_lua::{SessionCalls, ToolHeader, TurnStatus};
use makima_providers::{Message, ModelId, ModelTier, estimate_message_tokens};
use makima_storage::session_state::{StoredAgentLifecycle, StoredScopeState};
use makima_storage::sessions::{ContextEntry, StoredPost};

use makima_providers::ModelSettings;

use super::shell::{is_shell_row, keep_shell_rows};
use super::{App, Mode, Notice};

#[cfg(test)]
mod test_support;

/// How long typing has to stop before the draft is saved.
pub(super) const DRAFT_SAVE_PAUSE: Duration = Duration::from_millis(300);
/// How long typing without such a pause can stay unsaved.
pub(super) const DRAFT_SAVE_LIMIT: Duration = Duration::from_millis(900);

/// The `t` of the record that a rewind leaves.
const FORK_RECORD: &str = "fork";
const CLOSED_AGENT_TEXT: &str = "Closed";
const RETIRED_AGENT_TEXT: &str = "Retired";

/// Typing that is not saved yet.
pub(super) struct UnsavedTyping {
    pub(super) since: Instant,
    pub(super) last_edit: Instant,
    pub(super) text_version: (u64, u64),
}

impl App {
    #[cfg(test)]
    pub(crate) fn journal(&self) -> Option<Arc<SessionJournal>> {
        self.fixture
            .root
            .as_ref()
            .filter(|_| self.fixture.follows_root)
            .map(|root| root.manager().journal())
            .filter(|journal| journal.session_id() == Some(self.state.projection.id))
            .or_else(|| self.fixture.journal.clone())
    }

    pub(crate) fn session_projection(&self) -> Arc<SessionJournalSnapshot> {
        Arc::clone(&self.state.projection)
    }

    pub(crate) fn refresh_session_projection(&mut self) -> bool {
        let known = self.state.projection.context_events().len();
        let changed = match &self.session_client {
            Some(client) => {
                self.message_labels.release();
                let changed = client.refresh(&mut self.state.projection);
                self.message_labels.hold(&self.state.projection);
                changed
            }
            None => self.refresh_from_fixture(),
        };
        if changed {
            self.follow_draft();
            self.show_forks(known);
        }
        changed
    }

    /// No event tells of a rewind, and another client may have made it.
    fn show_forks(&mut self, known: usize) {
        let projection = self.session_projection();
        let events = projection.context_events();
        let new = events.iter().rev().take(events.len().saturating_sub(known));
        let forks = new.filter(|event| event["t"] == FORK_RECORD);
        let agents: HashSet<AgentId> = forks
            .filter_map(|fork| fork["agent"].as_str()?.parse().ok())
            .collect();
        for agent in agents {
            if self.root_id() == Some(agent) {
                let history = projection.root_history().cloned().unwrap_or_default();
                self.show_history(0, &history);
            } else if let Some(index) = self.agent_chat_index.get(&agent)
                && let Some(history) = projection.histories.get(&agent)
            {
                self.show_history(*index, history);
            }
        }
    }

    #[cfg(not(test))]
    fn refresh_from_fixture(&mut self) -> bool {
        false
    }

    #[cfg(test)]
    fn refresh_from_fixture(&mut self) -> bool {
        let Some(journal) = self.journal() else {
            return false;
        };
        let projection = journal.projection();
        if Arc::ptr_eq(&self.state.projection, &projection) {
            return false;
        }
        self.state.projection = projection;
        self.stand_in_replays();
        true
    }

    /// Whether the session is still as a new one starts: no content, no
    /// draft, and the default mode.
    pub(crate) fn is_blank(&self) -> bool {
        !self.state.projection.has_content()
            && self.state.projection.draft(None).is_none()
            && self.root_mode() == Mode::Build
    }

    pub(super) fn session_cost(&self) -> Option<f64> {
        self.state.projection.usage().cost
    }

    pub(crate) fn title(&self) -> String {
        self.state.projection.title().to_owned()
    }

    pub(crate) fn set_title(&mut self, title: String) {
        if self.session_client.is_some() {
            self.tell(|calls| calls.set_title(title));
            // Nobody answers it, but everything after it.
            self.ask(SessionCalls::sync, Self::on_told);
            self.refresh_session_projection();
        }
    }

    /// Makes {model} the one of {tier}, or takes that back.
    pub(crate) fn assign_tier(&mut self, model: ModelId, tier: ModelTier, is_assigned: bool) {
        self.tell(|calls| calls.assign_tier(model, tier, is_assigned));
        self.ask(SessionCalls::sync, Self::on_told);
    }

    /// Tells the user of a change that did not reach the worker.
    fn on_told(&mut self, told: Result<(), String>) {
        if let Err(error) = told {
            self.notify(Notice::error(error));
        }
    }

    fn call_rows<'a>(&'a self, headings: &'a ToolHeadings) -> CallRows<'a> {
        CallRows {
            saved: &self.state.projection.calls,
            running: &self.running,
            headings,
        }
    }

    fn fork_notes(&self, agent: Option<AgentId>) -> HashMap<MakimaId, String> {
        agent
            .and_then(|agent| self.state.projection.context_events().entries(agent).ok())
            .unwrap_or_default()
            .into_iter()
            .filter_map(|entry| match entry {
                ContextEntry::Note { id, note } => Some((id, note.to_owned())),
                ContextEntry::Message { .. } => None,
            })
            .collect()
    }

    fn root_fork_notes(&self) -> HashMap<MakimaId, String> {
        self.fork_notes(self.root_id())
    }

    pub(super) fn root_id(&self) -> Option<AgentId> {
        let projection = &self.state.projection;
        let by_session = || projection.id.to_string().parse().ok();
        projection.root_agent_id().or_else(by_session)
    }

    pub(crate) fn finish_child_rewind(&mut self, id: AgentId, draft: String) {
        self.refresh_session_projection();
        self.show_rewound(self.chat_key(id), draft);
        let history = self.state.projection.histories.get(&id).cloned();
        if let (Some(&index), Some(history)) = (self.agent_chat_index.get(&id), history) {
            self.show_history(index, &history);
        }
    }

    pub(crate) fn finish_root_rewind(&mut self, draft: String) {
        self.refresh_session_projection();
        self.queue.unfocus_root();
        let history = self
            .state
            .projection
            .root_history()
            .cloned()
            .unwrap_or_default();
        self.show_history(0, &history);
        self.show_rewound(None, draft);
    }

    /// Redraws the chat at {index} from {history} and the calls that run.
    pub(super) fn show_history(&mut self, index: usize, history: &HistorySnapshot) {
        self.chats[index].retry_info = None;
        if self.chats[index].has_items() {
            return self.chats[index].clear_own_rows();
        }
        let child = self.chats[index].agent_id.filter(|_| index != 0);
        let notes = match child {
            Some(_) => self.fork_notes(child),
            None => self.root_fork_notes(),
        };
        let headers = self.headings(&history.messages);
        let (display, bodies) = history_to_display_with_notes(
            &history.messages,
            self.call_rows(&headers),
            &posts_for(&self.state.projection.posts, child),
            (&history.ids, &notes),
        );
        let display = keep_shell_rows(self.chats[index].messages(), display);
        self.chats[index].load_messages(display);
        self.request_bodies(index, bodies, None);
    }

    pub(crate) fn restore_display(&mut self) {
        self.draw_chats(&HashMap::new(), None, HashMap::new());
    }

    /// Draws every chat from the projection. {shown} is what the chats of the
    /// agents showed until now, and {unsaved} what the root agent said last.
    fn draw_chats(
        &mut self,
        shown: &HashMap<AgentId, Vec<DisplayMessage>>,
        unsaved: Option<&Message>,
        mut followed: HashMap<AgentId, Chat>,
    ) {
        self.refresh_session_projection();
        self.restoring = Arc::new(AtomicBool::new(true));
        let batch = RestoreBatch::new(Arc::clone(&self.restoring));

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
            chat.set_body_sink(self.body_sink.clone());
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
            if let Some(known) = followed.remove(&record.id) {
                chat.take_items(known);
                chat.clear_own_rows();
            }
            self.chats.push(chat);
            self.give_items_to(idx);
        }

        for chat in &mut self.chats {
            chat.set_restore_agent(chat.agent_id);
        }

        let projection = self.session_projection();
        let posts = &projection.posts;
        let rows_of = |chat: &Chat| chat.agent_id.and_then(|agent| shown.get(&agent));
        let (saved, ids) = history_display_parts(projection.root_history());
        if self.chats[0].has_items() {
            self.chats[0].clear_own_rows();
            self.know_all_calls(0, saved, &batch);
        } else {
            let notes = self.root_fork_notes();
            let messages: Cow<'_, [Message]> = match unsaved {
                Some(message) => [saved, slice::from_ref(message)].concat().into(),
                None => saved.into(),
            };
            let headers = self.headings(&messages);
            let (display, bodies) = history_to_display_with_notes(
                &messages,
                self.call_rows(&headers),
                &posts_for(posts, None),
                (ids, &notes),
            );
            let rows = rows_of(&self.chats[0]).map_or(&[][..], Vec::as_slice);
            self.chats[0].load_messages(keep_shell_rows(rows, display));
            self.request_bodies(0, bodies, Some(&batch));
        }

        for index in 1..self.chats.len() {
            let history = self.chats[index]
                .agent_id
                .and_then(|id| projection.histories.get(&id));
            let (messages, ids) = history_display_parts(history);
            if self.chats[index].has_items() {
                self.know_all_calls(index, messages, &batch);
            } else {
                let notes = self.fork_notes(self.chats[index].agent_id);
                let headers = self.headings(messages);
                let (display, bodies) = history_to_display_with_notes(
                    messages,
                    self.call_rows(&headers),
                    &posts_for(posts, self.chats[index].agent_id),
                    (ids, &notes),
                );
                let rows = rows_of(&self.chats[index]).map_or(&[][..], Vec::as_slice);
                self.chats[index].load_messages(keep_shell_rows(rows, display));
                self.request_bodies(index, bodies, Some(&batch));
            }
            let agent = self.chats[index].agent_id;
            let runs = agent
                .and_then(|agent| self.queue.input(agent))
                .is_some_and(|input| input.status != TurnStatus::Idle);
            if runs {
                continue;
            }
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
    }

    fn know_all_calls(&mut self, index: usize, messages: &[Message], batch: &Arc<RestoreBatch>) {
        let projection = self.session_projection();
        let headings = ToolHeadings::default();
        let rows = CallRows {
            saved: &projection.calls,
            running: &self.running,
            headings: &headings,
        };
        self.chats[index].know_all_calls(&KnownCalls::of(rows, messages), batch);
    }

    /// The conversation of a new chat, as far as it is here already.
    pub(super) fn give_items_to(&mut self, index: usize) {
        if self.queue.outbox.is_some() {
            self.chats[index].follow_items();
            let dirty = self.go_on_in(index);
            self.pending_dirty |= dirty;
        }
    }

    /// Goes on with the conversations of the agents, as far as they have a chat.
    pub(super) fn follow_conversations(&mut self) -> Dirty {
        let root = self.queue.root();
        if let Some(outbox) = self.queue.outbox.as_mut() {
            outbox.follow_conversations(root);
        }
        let chats = 0..self.chats.len();
        Dirty::any(chats.map(|index| self.go_on_in(index)))
    }

    fn go_on_in(&mut self, index: usize) -> Dirty {
        let chat = &self.chats[index];
        let agent = chat.agent_id.filter(|_| index > 0);
        let is_nameless = index > 0 && agent.is_none();
        let Some(outbox) = self.queue.outbox.as_mut() else {
            return Dirty::NO;
        };
        if !chat.has_items() || is_nameless {
            return Dirty::NO;
        }
        let parts = outbox.items_for(agent);
        let dirty = Dirty::from(!parts.is_empty());
        for (part, was_saved) in parts {
            self.show_part(index, part, was_saved);
            for place in self.chats[index].take_wanted_pictures() {
                let outbox = self.queue.outbox.as_ref();
                let agent = agent.or(self.queue.root());
                let picture = outbox.and_then(|outbox| outbox.picture(agent, place));
                if let Some(picture) = picture {
                    self.chats[index].have_picture(place, picture);
                }
            }
        }
        dirty
    }

    fn show_part(&mut self, index: usize, part: SessionPart, was_saved: bool) {
        let agent = self.chats[index].agent_id;
        if let SessionPart::Live(live) = &part
            && !live.is_anew
            && agent.is_some_and(|agent| self.agent_closed(agent))
        {
            return;
        }
        if !self.chats[index].has_unknown_calls(&part) {
            return self.chats[index].show_items(part, None, was_saved);
        }
        self.refresh_session_projection();
        let projection = self.session_projection();
        let history = match agent.filter(|_| index > 0) {
            Some(agent) => projection.histories.get(&agent),
            None => projection.root_history(),
        };
        let headings = ToolHeadings::default();
        let rows = CallRows {
            saved: &projection.calls,
            running: &self.running,
            headings: &headings,
        };
        let known = KnownCalls::of(rows, history_display_parts(history).0);
        self.chats[index].show_items(part, Some(&known), was_saved);
    }

    pub(crate) fn know_tool_headers(&mut self, headers: Vec<ToolHeader>) {
        self.tool_headers.extend(headers);
    }

    /// How the calls in {messages} are headed. Calls the client has not seen
    /// yet are asked for. When the worker is busy, they go by their names until
    /// it answers.
    fn headings(&mut self, messages: &[Message]) -> ToolHeadings {
        let mut known = self.tool_headers.clone();
        let unknown = known.missing(messages, &self.state.projection.calls);
        if unknown.is_empty() || self.session_client.is_none() {
            return known;
        }
        let headed = |app: &mut Self, headers: Result<Vec<ToolHeader>, String>| match headers {
            Ok(headers) => {
                app.know_tool_headers(headers);
                app.redraw_session();
            }
            Err(error) => tracing::warn!(%error, "tool calls are headed by their names"),
        };
        match self.ask_soon(|calls| calls.tool_headers(Some(unknown)), headed) {
            Some((Ok(headers), _)) => known.extend(headers),
            Some((refused, headed)) => headed(self, refused),
            None => {}
        }
        known
    }

    fn request_bodies(&self, chat: usize, calls: Vec<String>, batch: Option<&Arc<RestoreBatch>>) {
        if !self.lua_event_handle.is_disconnected() {
            self.chats[chat].request_bodies(calls, batch);
        }
    }

    pub(crate) fn restore_resumed_session(&mut self) {
        self.restore_display();
        self.restore_draft();
        for warning in mem::take(&mut self.state.warnings) {
            self.notify(Notice::warn(warning));
        }
    }

    /// Goes on with a session whose events were missed for a while. {running}
    /// are the calls that run now.
    pub(crate) fn resume_session(&mut self, running: RunningCalls) {
        self.running = running;
        self.doubt_draft();
        self.redraw_session();
        self.join_run();
        let saved = &self.state.projection.calls;
        for call in &mut self.background_calls {
            if call.finished.is_none() && self.running.get(&call.id).is_none() {
                let end = saved.get(&call.id).and_then(|call| call.end.as_ref());
                call.finished = Some(end.is_none_or(|end| end.is_error));
            }
        }
        self.sync_task_picker();
    }

    /// Draws every chat again from the projection, after events were missed.
    /// What the user types and looks at stays.
    pub(crate) fn redraw_session(&mut self) {
        self.redraw_session_with(None);
    }

    /// {unsaved} is what the root agent said last, if the projection does not have it.
    pub(super) fn redraw_session_with(&mut self, unsaved: Option<&Message>) {
        let in_front = self.chats[self.active_chat].agent_id;
        let shown = self
            .chats
            .iter_mut()
            .filter_map(|chat| {
                // What streamed in so far would come once more after what is drawn.
                chat.flush();
                let has_shell_rows = chat.messages().iter().any(is_shell_row);
                Some((
                    chat.agent_id.filter(|_| has_shell_rows)?,
                    chat.messages().to_vec(),
                ))
            })
            .collect();
        let followed = self
            .chats
            .drain(1..)
            .filter(Chat::has_items)
            .filter_map(|chat| Some((chat.agent_id?, chat)))
            .collect();
        self.chat_index.clear();
        self.agent_chat_index.clear();
        self.active_chat = 0;
        self.draw_chats(&shown, unsaved, followed);
        self.active_chat = in_front
            .and_then(|agent| self.agent_chat_index.get(&agent).copied())
            .unwrap_or_default();
        self.pending_dirty |= Dirty::YES;
    }

    pub(super) fn reset_session(&mut self) -> Vec<Action> {
        vec![Action::ReplaceSession(SessionReplacementKind::Reset)]
    }

    pub(crate) fn apply_history_change(&mut self, change: HistoryChange) {
        let Some(index) = self
            .chats
            .iter()
            .position(|chat| chat.agent_id == Some(change.agent_id))
        else {
            return;
        };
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
        self.refresh_session_projection();
        let projection = self.session_projection();
        let ids = projection
            .histories
            .get(&change.agent_id)
            .filter(|history| *history.messages == *change.messages)
            .map_or(&[][..], |history| history.ids.as_slice());
        let headers = self.headings(&change.messages);
        let (display, bodies) = history_to_display_with_notes(
            &change.messages,
            CallRows {
                saved: &projection.calls,
                running: &self.running,
                headings: &headers,
            },
            &posts_for(&projection.posts, (index != 0).then_some(change.agent_id)),
            (ids, &HashMap::new()),
        );
        self.chats[index].context_size = context_size;
        #[cfg(test)]
        self.stand_in_rewrites(change.agent_id, &change.messages);
        if self.chats[index].has_items() {
            self.chats[index].clear_own_rows();
        } else {
            self.chats[index].load_messages(display);
            self.request_bodies(index, bodies, None);
        }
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
    use makima_agent::journal::{Draft, SessionJournal};
    use makima_agent::permissions::PermissionSnapshot;
    use makima_agent::{AgentEvent, AgentId, Envelope, HistorySnapshot, SubagentInfo, ToolOutput};
    use makima_domain::{Post, PostLevel};
    use makima_providers::{ContentBlock, Effort, Message, ModelSettings, Role, ThinkingConfig};

    use crate::model_id;

    use makima_storage::session_state::{
        StateChange, StoredAgentConfig, StoredAgentLifecycle, StoredAgentSpec, StoredModeCeiling,
        StoredModeSnapshot, StoredStateRecord,
    };
    use makima_storage::sessions::{StoredEffect, StoredRule};

    use super::{CLOSED_AGENT_TEXT, DisplayRole, RETIRED_AGENT_TEXT};
    use crate::app::Msg;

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
        let actor = app.root_actor().unwrap();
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
        let permissions = app.fixture.permissions.clone().unwrap();
        permissions.restore(PermissionSnapshot::from_stored(&rules, Some(true)).unwrap());
        app.input_box.set_input(TRANSCRIPT.into());
        let before = app.session_projection().state.to_vec();
        app.persist_input();
        assert!(app.refresh_session_projection());
        assert_eq!(
            app.session_projection().draft(None).map(Draft::text),
            Some(TRANSCRIPT)
        );
        assert_eq!(app.session_projection().state.to_vec(), before);
        assert_eq!(
            app.root_config().settings.thinking,
            ThinkingConfig::Effort(Effort::High)
        );
        assert!(app.root_config().workflow);
        assert_eq!(permissions.snapshot().stored_rules(), rules);
        assert_eq!(permissions.snapshot().yolo, Some(true));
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
        };
        app.update(Msg::Agent(Box::new(Envelope {
            event: AgentEvent::Post(Post {
                text: STORED_CHILD_TEXT.into(),
                level: Default::default(),
                agent: None,
            }),
            subagent: Some(info),
            identity: None,
        })));
        assert!(app.chats[index].is_finished());
        assert_eq!(app.chats[index].last_message_text(), STORED_CHILD_TEXT);
        assert!(app.session_projection().posts.is_empty());
        assert_eq!(app.agent_chat_index[&root], 0);
        assert!(app.queue.is_empty());
    }
}
