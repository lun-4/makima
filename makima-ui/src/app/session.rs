use std::collections::HashMap;
use std::mem;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use crate::chat::{Chat, ToolHeadings, history_to_display_with_notes};
use crate::components::DisplayRole;
use crate::components::{Action, SessionReplacementKind};
use crate::repaint::Dirty;
use crate::text_buffer::TextBuffer;
use makima_agent::actor::HistoryChange;
#[cfg(test)]
use makima_agent::journal::SessionJournal;
use makima_agent::journal::SessionJournalSnapshot;
use makima_agent::{AgentId, HistorySnapshot};
use makima_domain::id::MakimaId;
use makima_lua::RestoreBatch;
use makima_lua::ToolHeader;
use makima_lua::session_host::session_has_content;
use makima_providers::{ImageSource, Message, estimate_message_tokens};
use makima_storage::session_state::StoredAgentLifecycle;
use makima_storage::sessions::{ContextEntry, StoredPost, context_entries};
use serde::Deserialize;
use serde_json::{Value, json};

use makima_providers::ModelSettings;

use super::late::Sent;
use super::{App, Notice, Phase};

#[cfg(test)]
mod test_support;

const DORMANT_AGENT_TEXT: &str = "Dormant";
const CLOSED_AGENT_TEXT: &str = "Closed";
const RETIRED_AGENT_TEXT: &str = "Retired";
pub(super) const MAYBE_SENT: &str = "This may not have arrived. Look before you send it again";
const KEPT_AS_DRAFT: &str = "This was not sent yet, and is the draft of its session now";
const IMAGE_NOT_KEPT: &str =
    "An image that you pasted was not read in time, and is not in the draft";
const NOT_KEPT: &str = "This was not sent and could not be kept";

/// The draft as this client wrote it last, or found it.
#[derive(Default)]
pub(super) struct KeptDraft {
    text: String,
    images: Vec<ImageSource>,
    /// Since this client wrote it, with the images. What it only found is of
    /// somebody else.
    own: Option<MakimaId>,
    /// The session had it since. Whatever is there later is newer.
    has_arrived: bool,
    may_be_lost: bool,
}

pub(super) fn with_images(count: usize) -> String {
    match count {
        0 => String::new(),
        count => format!(" (with images: {count})"),
    }
}

impl App {
    #[cfg(test)]
    pub(crate) fn journal(&self) -> Option<Arc<SessionJournal>> {
        self.root_agent
            .as_ref()
            .map(|root| root.manager().journal())
            .filter(|journal| journal.session_id() == Some(self.state.projection.id))
            .or_else(|| self.fixture_journal.clone())
    }

    pub(crate) fn session_projection(&self) -> Arc<SessionJournalSnapshot> {
        Arc::clone(&self.state.projection)
    }

    pub(crate) fn refresh_session_projection(&mut self) -> bool {
        let changed = match &self.session_client {
            Some(client) => {
                self.message_labels.release();
                let changed = client.refresh(&mut self.state.projection);
                self.message_labels.hold(&self.state.projection);
                changed
            }
            None => self.refresh_from_fixture(),
        };
        if changed && !self.kept_draft.has_arrived {
            let draft = self.state.projection.draft();
            let (text, images) =
                draft.map_or(("", 0), |draft| (draft.text(), draft.images().len()));
            let kept = &self.kept_draft;
            self.kept_draft.has_arrived = text == kept.text && images == kept.images.len();
        }
        changed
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
        true
    }

    /// Whether an image that the user pasted is not here yet.
    pub(crate) fn reads_images(&self) -> bool {
        !self.image_paste_rx.is_empty()
    }

    pub(crate) fn has_images(&self) -> bool {
        self.reads_images() || !self.input_box.pending_images().is_empty()
    }

    pub(crate) fn has_content(&self) -> bool {
        session_has_content(&self.state.projection)
    }

    /// Keeps what is typed, after what was sent and only this client knows of.
    ///
    /// Compares with what this client kept last, and not with the draft of the
    /// session: another client that shows it writes one too, and one that types
    /// nothing must not empty that.
    pub(crate) fn persist_input(&mut self) {
        self.keep_draft(false);
    }

    /// {with_images} is for when they are not here much longer. They are large,
    /// so they are not kept with every key.
    pub(super) fn keep_draft(&mut self, with_images: bool) {
        if !self.phase.has_draft() {
            return;
        }
        let images: Vec<ImageSource> = self
            .late
            .unsent()
            .flat_map(|sent| &sent.images)
            .chain(self.input_box.pending_images())
            .cloned()
            .collect();
        let KeptDraft {
            text,
            images: kept,
            own,
            may_be_lost,
            ..
        } = &self.kept_draft;
        let is_same = |(one, two): (&ImageSource, &ImageSource)| Arc::ptr_eq(&one.data, &two.data);
        let has_images = images.len() == kept.len() && images.iter().zip(kept).all(is_same);
        let changes_images = !has_images && (with_images || images.is_empty());
        let is_changed = changes_images || !text.split('\n').eq(self.draft_lines());
        if !is_changed && !may_be_lost {
            return;
        }
        // Another client may have put its draft there since this one looked.
        let writes_images = changes_images || *may_be_lost || own.is_none();
        let id = own.unwrap_or_else(MakimaId::generate);
        let text = self.draft_lines().collect::<Vec<_>>().join("\n");
        let draft = (!text.is_empty()).then(|| text.clone());
        let written = writes_images.then(|| images.iter().map(|image| json!(image)).collect());
        match &self.session_client {
            Some(client) => client.set_draft(id, draft, written),
            None => self.save_fixture_draft(id, draft, written),
        }
        self.kept_draft = KeptDraft {
            text,
            images: if writes_images {
                images
            } else {
                mem::take(&mut self.kept_draft.images)
            },
            own: Some(id),
            has_arrived: false,
            may_be_lost: false,
        };
    }

    /// What this client wrote last may have got lost with the connection, unless
    /// it was seen there.
    pub(crate) fn doubt_draft(&mut self) {
        let KeptDraft {
            own, has_arrived, ..
        } = &self.kept_draft;
        self.kept_draft.may_be_lost = own.is_some() && !has_arrived;
    }

    fn restore_draft(&mut self) {
        let projection = Arc::clone(&self.state.projection);
        let Some(draft) = projection.draft() else {
            return;
        };
        let text = draft.text().to_owned();
        self.refresh_at_ref_labels(&text);
        self.input_box.set_input(text.clone());
        self.input_box.buffer.move_to_end();
        let images = draft.images().iter().filter_map(|image| {
            ImageSource::deserialize(image)
                .inspect_err(
                    |error| tracing::warn!(%error, "an image of the draft is not readable"),
                )
                .ok()
        });
        let images: Vec<ImageSource> = images.collect();
        self.input_box.replace_pending_images(images.clone());
        self.kept_draft = KeptDraft {
            text,
            images,
            ..KeptDraft::default()
        };
    }

    fn draft_lines(&self) -> impl Iterator<Item = &str> {
        let unsent = self.late.unsent();
        let is_empty = matches!(self.input_box.buffer.lines(), [only] if only.is_empty());
        let shows_typed = !is_empty || unsent.clone().next().is_none();
        let typed = shows_typed.then(|| self.input_box.buffer.lines());
        let typed = typed.into_iter().flatten().map(String::as_str);
        unsent.flat_map(|sent| sent.text.split('\n')).chain(typed)
    }

    #[cfg(not(test))]
    fn save_fixture_draft(&self, _: MakimaId, _: Option<String>, _: Option<Vec<Value>>) {}

    #[cfg(test)]
    fn save_fixture_draft(&self, id: MakimaId, draft: Option<String>, images: Option<Vec<Value>>) {
        if let Some(journal) = self.journal() {
            journal.set_draft(id, draft, images);
        }
    }

    /// For when the tab goes. Everything that did not reach the worker becomes
    /// the draft, with its images, which are too large to be kept with every
    /// key. Hands out what the user has to know: a message that may have
    /// arrived or not is no draft, or it would be sent twice.
    ///
    /// {is_connected} is false for a session that goes on without this client,
    /// and that it does not reach now.
    pub(crate) fn leave_input(&mut self, is_connected: bool) -> Vec<String> {
        if self.phase == Phase::Unshown {
            return Vec::new();
        }
        self.take_late_answers();
        let _ = self.poll_image_paste();
        let unsent = self.late.unsent().map(|sent| sent.text.as_str());
        let unsent = unsent.collect::<Vec<_>>().join("\n");
        let delivered = self.take_back_sent().into_iter();
        let mut told: Vec<String> = delivered
            .map(|Sent { text, images, .. }| {
                format!("{MAYBE_SENT}{}:\n{text}", with_images(images.len()))
            })
            .collect();
        if self.phase.is_over() || !is_connected {
            told.extend(self.not_kept());
            return told;
        }
        if !unsent.is_empty() {
            told.push(format!("{KEPT_AS_DRAFT}:\n{unsent}"));
        }
        self.keep_draft(true);
        if self.reads_images() {
            told.push(IMAGE_NOT_KEPT.to_owned());
        }
        told
    }

    /// What is typed, for when no draft can be kept.
    pub(crate) fn not_kept(&self) -> Option<String> {
        let typed = self.input_box.buffer.value();
        let images = with_images(self.input_box.pending_images().len());
        (!self.input_box.is_empty()).then(|| format!("{NOT_KEPT}{images}:\n{typed}"))
    }

    pub(super) fn session_cost(&self) -> Option<f64> {
        self.state.projection.usage().cost
    }

    pub(crate) fn title(&self) -> String {
        self.state.projection.title().to_owned()
    }

    pub(crate) fn set_title(&mut self, title: String) {
        if let Some(client) = &self.session_client {
            client.set_title(title);
            self.refresh_session_projection();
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

    pub(crate) fn finish_child_rewind(&mut self, id: AgentId, draft: String) {
        self.refresh_session_projection();
        self.finish_rewind_input(draft);
        let Some(&index) = self.agent_chat_index.get(&id) else {
            return;
        };
        let Some(history) = self.state.projection.histories.get(&id).cloned() else {
            return;
        };
        let notes = self.fork_notes(Some(id));
        let headers = self.headings(&history.messages);
        let (display, bodies) = history_to_display_with_notes(
            &history.messages,
            &headers,
            &self.state.projection.tool_outputs,
            &self.ui_config.tool_output_lines,
            &posts_for(&self.state.projection.posts, Some(id)),
            (&history.ids, &notes),
        );
        self.chats[index].load_messages(display);
        self.chats[index].retry_info = None;
        self.request_bodies(index, bodies, None);
    }

    pub(crate) fn finish_root_rewind(&mut self, draft: String) {
        self.refresh_session_projection();
        self.queue.unfocus_root();
        let notes = self.root_fork_notes();
        let projection = self.session_projection();
        let (messages, ids) = history_display_parts(projection.root_history());
        let headers = self.headings(messages);
        let (display, bodies) = history_to_display_with_notes(
            messages,
            &headers,
            &self.state.projection.tool_outputs,
            &self.ui_config.tool_output_lines,
            &posts_for(&self.state.projection.posts, None),
            (ids, &notes),
        );
        self.chats[0].load_messages(display);
        self.request_bodies(0, bodies, None);
        self.finish_rewind_input(draft);
    }

    fn finish_rewind_input(&mut self, draft: String) {
        self.refresh_at_ref_labels(&draft);
        self.input_box.set_input(draft);
        self.input_box.buffer.move_to_end();
        self.pending_dirty |= Dirty::YES;
    }

    pub(crate) fn restore_display(&mut self) {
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
            .and_then(|scope| scope.results.back())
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
        self.restore_draft();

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
                .and_then(|scope| scope.results.back())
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
            chat.set_restore_agent(chat.agent_id);
        }

        let projection = self.session_projection();
        let posts = &projection.posts;
        let notes = self.root_fork_notes();
        let projection = self.session_projection();
        let (messages, ids) = history_display_parts(projection.root_history());
        let headers = self.headings(messages);
        let (display, bodies) = history_to_display_with_notes(
            messages,
            &headers,
            &self.state.projection.tool_outputs,
            &self.ui_config.tool_output_lines,
            &posts_for(posts, None),
            (ids, &notes),
        );
        self.chats[0].load_messages(display);
        self.request_bodies(0, bodies, Some(&batch));

        for index in 1..self.chats.len() {
            let history = self.chats[index]
                .agent_id
                .and_then(|id| projection.histories.get(&id));
            let (messages, ids) = history_display_parts(history);
            let notes = self.fork_notes(self.chats[index].agent_id);
            let headers = self.headings(messages);
            let (display, bodies) = history_to_display_with_notes(
                messages,
                &headers,
                &self.state.projection.tool_outputs,
                &self.ui_config.tool_output_lines,
                &posts_for(posts, self.chats[index].agent_id),
                (ids, &notes),
            );
            self.chats[index].load_messages(display);
            self.request_bodies(index, bodies, Some(&batch));
            let status = self.chats[index]
                .agent_id
                .and_then(|id| view.agents.get(&id))
                .map_or(CLOSED_AGENT_TEXT, |record| match record.lifecycle {
                    StoredAgentLifecycle::Open => DORMANT_AGENT_TEXT,
                    StoredAgentLifecycle::Closed => CLOSED_AGENT_TEXT,
                    StoredAgentLifecycle::Retired => RETIRED_AGENT_TEXT,
                });
            self.chats[index].mark_finished(DisplayRole::Done, status);
        }
    }

    pub(crate) fn know_tool_headers(&mut self, headers: Vec<ToolHeader>) {
        self.tool_headers.extend(headers);
    }

    /// How the calls in {messages} are headed. Calls the client has not seen
    /// yet are asked for. When the worker is busy, they go by their names until
    /// it answers.
    fn headings(&mut self, messages: &[Message]) -> ToolHeadings {
        let mut known = self.tool_headers.clone();
        let unknown = known.missing(messages);
        if !unknown.is_empty()
            && let Some(client) = &self.session_client
        {
            match client.headers_of(unknown) {
                Ok(headers) => known.extend(headers),
                late => self.once_answered(late, |app, headers| match headers {
                    Ok(headers) => {
                        app.know_tool_headers(headers);
                        app.redraw_session();
                    }
                    Err(error) => tracing::warn!(%error, "tool calls are headed by their names"),
                }),
            }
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
        for warning in mem::take(&mut self.state.warnings) {
            self.notify(Notice::warn(warning));
        }
    }

    /// Draws every chat again from the projection, after events were missed.
    /// What the user types and looks at stays.
    pub(crate) fn redraw_session(&mut self) {
        let shown = self.chats[self.active_chat].agent_id;
        let typed = mem::replace(&mut self.input_box.buffer, TextBuffer::new(String::new()));
        let images = self.input_box.take_pending_images();
        let kept = mem::take(&mut self.kept_draft);
        self.chats.truncate(1);
        // What streamed in so far would come once more after what is drawn.
        self.chats[0].flush();
        self.chat_index.clear();
        self.agent_chat_index.clear();
        self.active_chat = 0;
        self.restore_display();
        self.input_box.buffer = typed;
        self.input_box.replace_pending_images(images);
        self.kept_draft = kept;
        self.active_chat = shown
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
        let draft = change.draft.user_text().unwrap_or("").to_owned();
        let previous_history = self.state.projection.histories.get(&change.agent_id);
        let previous_tokens =
            previous_history.map_or(0, |history| estimate_message_tokens(&history.messages));
        let context_size = self.chats[index]
            .context_size
            .saturating_sub(previous_tokens)
            .saturating_add(estimate_message_tokens(&change.messages));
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
            &headers,
            &projection.tool_outputs,
            &self.ui_config.tool_output_lines,
            &posts_for(&projection.posts, (index != 0).then_some(change.agent_id)),
            (ids, &HashMap::new()),
        );
        self.chats[index].load_messages(display);
        self.chats[index].context_size = context_size;
        self.request_bodies(index, bodies, None);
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
    use makima_agent::journal::{Draft, SessionJournal};
    use makima_agent::permissions::PermissionSnapshot;
    use makima_agent::{AgentId, HistorySnapshot, SubagentInfo, ToolOutput};
    use makima_domain::{Post, PostLevel};
    use makima_providers::{
        ContentBlock, Effort, ImageMediaType, Message, ModelSettings, Role, ThinkingConfig,
    };
    use std::sync::Arc;

    use crate::model_id;

    use makima_storage::session_state::{
        StateChange, StoredAgentConfig, StoredAgentLifecycle, StoredAgentSpec, StoredModeCeiling,
        StoredModeSnapshot, StoredStateRecord,
    };
    use makima_storage::sessions::{StoredEffect, StoredRule};

    use super::{
        CLOSED_AGENT_TEXT, DORMANT_AGENT_TEXT, DisplayRole, ImageSource, MakimaId,
        RETIRED_AGENT_TEXT, json, session_has_content,
    };

    const TRANSCRIPT: &str = "configured-child";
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
        Arc::make_mut(&mut snapshot.tool_outputs)
            .insert(TOOL_ID.into(), Arc::new(ToolOutput::Plain(OUTPUT.into())));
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
        let actor = app.root_actor.clone().unwrap();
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
        let permissions = app.fixture_permissions.clone().unwrap();
        permissions.restore(PermissionSnapshot::from_stored(&rules, Some(true)).unwrap());
        app.input_box.set_input(TRANSCRIPT.into());
        let before = app.session_projection().state.to_vec();
        app.persist_input();
        assert!(app.refresh_session_projection());
        assert_eq!(
            app.session_projection().draft().map(Draft::text),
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

    /// Two clients show the same thread, and one of them types.
    #[test]
    fn a_client_that_types_nothing_leaves_the_draft_of_another_alone() {
        let mut app = super::super::tests::test_app();
        app.persist_input();
        let journal = app.journal().unwrap();
        let other = MakimaId::generate();
        journal.set_draft(other, Some(TRANSCRIPT.into()), None);
        app.refresh_session_projection();
        app.persist_input();
        assert!(app.leave_input(true).is_empty());
        let kept = journal.projection();
        assert_eq!(kept.draft().map(Draft::text), Some(TRANSCRIPT));

        app.input_box.set_input("mine".into());
        app.persist_input();
        // As if that got lost on the way.
        journal.set_draft(other, None, None);
        app.persist_input();
        assert!(journal.projection().draft().is_none());
        app.doubt_draft();
        app.persist_input();
        let kept = journal.projection();
        assert_eq!(kept.draft().map(Draft::text), Some("mine"));

        // The other one goes on writing, and then the connection breaks.
        app.refresh_session_projection();
        journal.set_draft(other, Some("newer".into()), None);
        app.doubt_draft();
        app.persist_input();
        let kept = journal.projection();
        assert_eq!(kept.draft().map(Draft::text), Some("newer"));
    }

    fn screenshot(data: &str) -> ImageSource {
        ImageSource::new(ImageMediaType::Png, data.into())
    }

    /// Two clients show the same thread, and both write.
    #[test]
    fn a_draft_never_has_the_image_of_another_client() {
        let mut app = super::super::tests::test_app();
        let journal = app.journal().unwrap();
        let other = MakimaId::generate();
        let theirs = vec![json!(screenshot("dGhlaXJz"))];
        let mine = screenshot("bWluZQ==");
        let kept = |text: &str| {
            let snapshot = journal.projection();
            let draft = snapshot.draft().unwrap();
            assert_eq!(draft.text(), text);
            draft.images().to_vec()
        };
        journal.set_draft(other, Some("caption".into()), Some(theirs.clone()));
        app.input_box.set_input("unrelated".into());
        app.persist_input();
        assert!(
            kept("unrelated").is_empty(),
            "it was sent with the next one"
        );
        assert!(app.leave_input(true).is_empty());
        assert!(kept("unrelated").is_empty());

        // Neither loses its own when they take turns, which are not sent again.
        app.input_box.attach_image(mine.clone());
        assert!(app.leave_input(true).is_empty());
        journal.set_draft(other, Some("caption 2".into()), Some(theirs.clone()));
        app.input_box.set_input("mine".into());
        app.persist_input();
        assert_eq!(kept("mine"), [json!(mine)]);
        journal.set_draft(other, Some("caption 3".into()), None);
        assert_eq!(kept("caption 3"), theirs);

        // And what this client found is not what it writes over later.
        let mut late = super::super::tests::test_app();
        let journal = late.journal().unwrap();
        journal.set_draft(other, Some("found".into()), Some(vec![json!(mine)]));
        late.refresh_session_projection();
        late.restore_draft();
        journal.set_draft(other, Some("caption".into()), Some(theirs));
        late.input_box.set_input("found, and changed".into());
        late.persist_input();
        let snapshot = journal.projection();
        assert_eq!(snapshot.draft().unwrap().images(), [json!(mine)]);
    }

    #[test]
    fn content_check_ignores_blank_root_but_keeps_folded_mode_and_children() {
        let mut session = crate::AppSession::new(model_id(CONFIG_MODEL), "/tmp");
        session.meta.mode = None;
        assert!(!session_has_content(
            &SessionJournal::from_session(&session).unwrap().projection()
        ));
        let root = AgentId::generate();
        session.bind_root_id(root).unwrap();
        let mut config = stored_config();
        session.push_state(StoredStateRecord {
            seq: 1,
            agent: Some(root),
            generation: 0,
            change: StateChange::Config(config.clone()),
        });
        assert!(!session_has_content(
            &SessionJournal::from_session(&session).unwrap().projection()
        ));
        config.mode.id = "plan".into();
        session.push_state(StoredStateRecord {
            seq: 2,
            agent: Some(root),
            generation: 0,
            change: StateChange::Config(config.clone()),
        });
        assert!(session_has_content(
            &SessionJournal::from_session(&session).unwrap().projection()
        ));
        config.mode.id = "build".into();
        session.push_state(StoredStateRecord {
            seq: 3,
            agent: Some(root),
            generation: 0,
            change: StateChange::Config(config),
        });
        session.meta.mode = Some(makima_storage::sessions::StoredMode::Plan);
        assert!(!session_has_content(
            &SessionJournal::from_session(&session).unwrap().projection()
        ));
        let seq = session.next_state_seq();
        let mut child = session.agents()[&root].clone();
        child.id = AgentId::generate();
        child.parent = Some(root);
        child.depth = 1;
        child.transcript_key = TRANSCRIPT.into();
        child.created_seq = seq;
        child.updated_seq = seq;
        session.push_agent_revision(seq, child);
        assert!(session_has_content(
            &SessionJournal::from_session(&session).unwrap().projection()
        ));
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

    #[test_case::test_case(StoredAgentLifecycle::Open, DORMANT_AGENT_TEXT; "dormant")]
    #[test_case::test_case(StoredAgentLifecycle::Closed, CLOSED_AGENT_TEXT; "closed")]
    #[test_case::test_case(StoredAgentLifecycle::Retired, RETIRED_AGENT_TEXT; "retired")]
    fn restored_graph_tabs_use_durable_identity_and_parent(
        lifecycle: StoredAgentLifecycle,
        expected: &str,
    ) {
        const TRANSCRIPT: &str = "restored-child";
        const CHILD_TEXT: &str = "stored child history";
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
                HistorySnapshot::new(vec![Message::user(CHILD_TEXT.into())]),
            )]
            .into(),
        );
        app.set_session_fixture(&session);
        app.restore_display();
        assert_eq!(app.chats[0].agent_id, Some(root));
        let index = app.agent_chat_index[&child];
        assert_eq!(app.chats[index].agent_id, Some(child));
        assert_eq!(app.chats[index].parent_agent_id, Some(root));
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
                text: CHILD_TEXT.into(),
                level: Default::default(),
                agent: None,
            },
        );
        assert!(app.chats[index].is_finished());
        assert_eq!(app.chats[index].last_message_text(), CHILD_TEXT);
        assert!(app.session_projection().posts.is_empty());
        assert_eq!(app.agent_chat_index[&root], 0);
        assert!(app.queue.is_empty());
    }
}
