use std::collections::HashMap;
use std::mem;
use std::slice;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};

use crate::call_rows::CallRows;
use crate::chat::Chat;
use crate::components::{Action, SessionReplacementKind};
use crate::components::{DisplayMessage, DisplayRole};
use crate::repaint::Dirty;
use makima_agent::AgentId;
#[cfg(test)]
use makima_agent::actor::HistoryChange;
#[cfg(test)]
use makima_agent::journal::SessionJournal;
use makima_client::view::{Item, SessionPart};
use makima_client::{CallNews, Shown};
use makima_domain::id::MakimaId;
use makima_lua::RestoreBatch;
use makima_lua::{SessionCalls, TurnStatus};
use makima_providers::{ModelId, ModelTier};
use makima_storage::now_epoch;
use makima_storage::session_state::StoredAgentLifecycle;

use makima_providers::ModelSettings;

use super::outbox::Outbox;
use super::saved::SavedSession;
use super::shell::SHELL_ID_PREFIX;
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
            .filter(|journal| journal.session_id() == Some(self.state.id))
            .or_else(|| self.fixture.journal.clone())
    }

    /// What the session has saved, as of all that this tab heard.
    pub(crate) fn saved(&self) -> SavedSession<'_> {
        #[cfg(test)]
        if !self.follows_worker {
            return (&self.fixture.saved).into();
        }
        let outbox = self.queue.outbox.as_ref();
        outbox.map(Outbox::saved).unwrap_or_default()
    }

    /// Follows what is saved, and tells whether that changed.
    pub(crate) fn follow_saved(&mut self) -> bool {
        let version = self.saved().version();
        let changed = match self.follows_worker {
            true => mem::replace(&mut self.saved_version, version) != version,
            false => self.refresh_from_fixture(),
        };
        if changed {
            self.changed_at = Some(now_epoch());
            self.follow_draft();
        }
        changed
    }

    /// As [`Self::follow_saved`], with all that came and that no turn of the event loop had room for yet.
    pub(crate) fn hear_saved(&mut self) -> bool {
        if let Some(outbox) = self.queue.outbox.as_mut().filter(|_| self.follows_worker) {
            outbox.hear_all();
        }
        self.follow_saved()
    }

    /// The agent goes on from an earlier message, and another client may have taken it there.
    pub(super) fn went_back(&mut self, agent: AgentId) {
        let index = (self.root_id() == Some(agent)).then_some(0);
        if let Some(index) = index.or_else(|| self.agent_chat_index.get(&agent).copied()) {
            self.cut(index);
        }
    }

    #[cfg(not(test))]
    fn refresh_from_fixture(&mut self) -> bool {
        false
    }

    #[cfg(test)]
    fn refresh_from_fixture(&mut self) -> bool {
        let journal = self.journal();
        let is_another = journal.is_some_and(|journal| self.fixture.keep(journal.projection()));
        if is_another {
            self.stand_in_replays();
        }
        is_another
    }

    /// Whether the session is still as a new one starts: no content, no
    /// draft, and the default mode.
    pub(crate) fn is_blank(&self) -> bool {
        Self::is_blank_as(self.saved(), self.root_mode())
    }

    /// As [`Self::is_blank`], before the app has the session.
    pub(crate) fn is_blank_as(saved: SavedSession<'_>, mode: Mode) -> bool {
        !saved.has_content() && saved.draft(None).is_none() && mode == Mode::Build
    }

    pub(super) fn session_cost(&self) -> Option<f64> {
        self.saved().cost()
    }

    /// As the user sees it: with the text that plugins draw for each intent token in it.
    pub(crate) fn title(&self) -> String {
        let saved = self.saved();
        match &self.queue.outbox {
            Some(outbox) => outbox.plain(saved.title()).into_owned(),
            None => saved.title().to_owned(),
        }
    }

    pub(crate) fn set_title(&mut self, title: String) {
        if self.follows_worker {
            self.tell(|calls| calls.set_title(title));
            // Nobody answers it, but everything after it.
            self.ask(SessionCalls::sync, Self::on_told);
            self.follow_saved();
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

    pub(super) fn root_id(&self) -> Option<AgentId> {
        let by_session = || self.state.id.to_string().parse().ok();
        self.saved().root().or_else(by_session)
    }

    pub(crate) fn finish_child_rewind(&mut self, id: AgentId, draft: String) {
        self.follow_saved();
        self.show_rewound(self.chat_key(id), draft);
        if let Some(&index) = self.agent_chat_index.get(&id) {
            self.cut(index);
        }
    }

    pub(crate) fn finish_root_rewind(&mut self, draft: String) {
        self.follow_saved();
        self.queue.unfocus_root();
        self.cut(0);
        self.show_rewound(None, draft);
    }

    /// The end of the chat at {index} goes. What only the chat knew of it goes too.
    pub(super) fn cut(&mut self, index: usize) {
        self.chats[index].retry_info = None;
        self.chats[index].clear_own_rows();
    }

    pub(crate) fn restore_display(&mut self) {
        self.draw_chats(HashMap::new());
    }

    /// Makes a chat for every agent that is saved. {followed} are those that were there until now.
    fn draw_chats(&mut self, mut followed: HashMap<AgentId, Chat>) {
        self.follow_saved();
        self.restoring = Arc::new(AtomicBool::new(true));
        let batch = RestoreBatch::new(Arc::clone(&self.restoring));

        let saved = self.saved();
        let view = saved.view();
        let cost = saved.cost();
        let root_id = saved.root();
        let context_size = saved.context_size(root_id);
        let children = view.agents.values();
        let children = children.filter(|record| record.parent.is_some());
        let mut children: Vec<_> = children
            .map(|record| {
                let (turn, size) = (
                    saved.last_turn(record.id),
                    saved.context_size(Some(record.id)),
                );
                (record, turn, size)
            })
            .collect();
        children.sort_by_key(|(record, ..)| record.created_seq);
        let main = self.main_chat();
        main.agent_id = root_id.or(main.agent_id);
        main.cost = cost;
        main.context_size = context_size;
        if let Some(id) = main.agent_id {
            self.agent_chat_index.insert(id, 0);
        }

        for (record, last_turn, context_size) in children {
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
            let started_at = last_turn
                .and_then(|turn| turn.created_at())
                .or_else(|| record.id.created_at());
            chat.restore_turn(last_turn, started_at);
            chat.context_size = context_size;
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
            chat.set_restore_agent(chat.agent_id);
            self.chats.push(chat);
            let _ = self.go_on_in(idx, false);
        }
        let main = &mut self.chats[0];
        main.set_restore_agent(main.agent_id);

        self.chats[0].clear_own_rows();
        self.know_all_calls(0, &batch);

        for index in 1..self.chats.len() {
            self.know_all_calls(index, &batch);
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

    fn know_all_calls(&mut self, index: usize, batch: &Arc<RestoreBatch>) {
        let wanted = self.chats[index].calls();
        let agent = self.chats[index].agent_id.filter(|_| index > 0);
        let rows = self.rows_of(agent, &wanted);
        self.chats[index].know_all_calls(rows, batch);
    }

    /// The rows of those {calls} of {agent}, or of the main one, that the worker saved or runs.
    fn rows_of(&self, agent: Option<AgentId>, calls: &[String]) -> Vec<(String, DisplayMessage)> {
        let Some(outbox) = &self.queue.outbox else {
            return Vec::new();
        };
        self.call_rows().of(outbox.calls_of(agent), calls)
    }

    fn call_rows(&self) -> CallRows<'_> {
        CallRows {
            saved: self.saved(),
            running: &self.running,
        }
    }

    /// The conversation of a new chat, as far as it is here already.
    pub(super) fn give_items_to(&mut self, index: usize) {
        let dirty = self.go_on_in(index, true);
        self.pending_dirty |= dirty;
    }

    /// Goes on with the conversations of the agents, as far as they have a chat.
    pub(super) fn follow_conversations(&mut self, resting: &[(AgentId, u64)]) -> Dirty {
        let chats = 0..self.chats.len();
        let dirty = Dirty::any(chats.map(|index| self.go_on_in(index, true)));
        let root = self.queue.root();
        for (index, chat) in self.chats.iter_mut().enumerate() {
            let agent = root.filter(|_| index == 0).or(chat.agent_id);
            let rests = resting.iter().find(|(it, _)| Some(*it) == agent);
            if let Some((_, presentation)) = rests {
                chat.rests(*presentation);
            }
        }
        // A row can come behind the event about its call.
        if dirty == Dirty::YES {
            self.sync_task_picker();
        }
        dirty
    }

    /// Asks for the bodies of saved calls if it `asks`, unless somebody does that for all calls after it.
    fn go_on_in(&mut self, index: usize, asks: bool) -> Dirty {
        let chat = &self.chats[index];
        let agent = chat.agent_id.filter(|_| index > 0);
        let is_nameless = index > 0 && agent.is_none();
        let Some(outbox) = self.queue.outbox.as_mut() else {
            return Dirty::NO;
        };
        if is_nameless {
            return Dirty::NO;
        }
        let parts = outbox.items_for(agent);
        let dirty = Dirty::from(!parts.is_empty());
        for (shown, was_saved) in parts {
            let part = match shown {
                Shown::Part(part) => part,
                Shown::Call(news) => {
                    self.show_call(index, news);
                    continue;
                }
            };
            let commands = match &part {
                SessionPart::Items { items, .. } => commands_in(items),
                _ => Vec::new(),
            };
            self.show_part(index, part, was_saved && asks);
            self.show_said(index, commands);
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

    fn show_call(&mut self, index: usize, news: CallNews) {
        let wanted = self.chats[index].unknown_made(&news);
        let rows = match wanted.is_empty() {
            true => Vec::new(),
            false => self.call_rows().of_made(wanted.iter().map(String::as_str)),
        };
        let commands = commands_in(slice::from_ref(&news.item));
        self.chats[index].show_call(news, rows);
        self.show_said(index, commands);
    }

    /// All that these commands of the user said, as an item has only a few lines.
    fn show_said(&mut self, index: usize, commands: Vec<String>) {
        for command in commands {
            let outbox = self.queue.outbox.as_ref();
            if let Some((said, is_over)) = outbox.and_then(|it| it.shell_said(&command)) {
                self.chats[index].show_said(&command, said, is_over);
            }
        }
    }

    fn show_part(&mut self, index: usize, part: SessionPart, was_saved: bool) {
        let agent = self.chats[index].agent_id;
        if let SessionPart::Live(live) = &part
            && !live.is_anew
            && agent.is_some_and(|agent| self.agent_closed(agent))
        {
            return;
        }
        // The restore has all calls of a chat at once, and asks for their bodies.
        let is_restored_later = !self.is_shown();
        let wanted = self.chats[index].unknown_calls(&part);
        let rows = (!wanted.is_empty() && !is_restored_later).then(|| {
            let agent = agent.filter(|_| index > 0);
            self.rows_of(agent, &wanted)
        });
        self.chats[index].show_items(part, rows, was_saved);
    }

    pub(crate) fn restore_resumed_session(&mut self) {
        self.restore_display();
        self.restore_draft();
        for warning in mem::take(&mut self.state.warnings) {
            self.notify(Notice::warn(warning));
        }
    }

    /// Goes on with a session whose events were missed for a while. What the worker told since it is
    /// back is known by now, such as the calls that run.
    pub(crate) fn resume_session(&mut self) {
        self.doubt_draft();
        self.redraw_session();
        self.join_run();
        let mut calls = mem::take(&mut self.background_calls);
        for call in &mut calls {
            if call.finished.is_none() && self.running.get(&call.id).is_none() {
                let end = self.saved().call(&call.id).and_then(|call| call.end);
                call.finished = Some(end.is_none_or(|end| end.is_error));
            }
        }
        self.background_calls = calls;
        self.sync_task_picker();
    }

    /// Draws every chat again from what is saved, after events were missed.
    /// What the user types and looks at stays.
    pub(crate) fn redraw_session(&mut self) {
        let in_front = self.chats[self.active_chat].agent_id;
        let followed = self.chats.drain(1..);
        let followed = followed
            .filter_map(|chat| Some((chat.agent_id?, chat)))
            .collect();
        self.chat_index.clear();
        self.agent_chat_index.clear();
        self.active_chat = 0;
        self.draw_chats(followed);
        self.active_chat = in_front
            .and_then(|agent| self.agent_chat_index.get(&agent).copied())
            .unwrap_or_default();
        self.pending_dirty |= Dirty::YES;
    }

    pub(super) fn reset_session(&mut self) -> Vec<Action> {
        vec![Action::ReplaceSession(SessionReplacementKind::Reset)]
    }

    /// {agent} begins anew, without what was said.
    pub(crate) fn has_new_history(&mut self, agent: AgentId) {
        let mut chats = self.chats.iter_mut();
        if let Some(chat) = chats.find(|chat| chat.agent_id == Some(agent)) {
            chat.clear_own_rows();
        }
    }

    #[cfg(test)]
    pub(crate) fn apply_history_change(&mut self, change: HistoryChange) {
        self.follow_saved();
        self.stand_in_rewrites(change.agent_id, &change.messages);
        self.has_new_history(change.agent_id);
    }

    pub(crate) fn session_id(&self) -> MakimaId {
        self.state.id
    }

    /// In seconds, as far as this client knows: records do not say when they were written.
    pub(crate) fn updated_at(&self) -> u64 {
        self.changed_at.unwrap_or_else(|| self.saved().written_at())
    }
}

/// Those that the user ran, not the model.
fn commands_in(items: &[Item]) -> Vec<String> {
    let calls = items.iter().filter_map(|item| match item {
        Item::Tool { call, .. } if call.starts_with(SHELL_ID_PREFIX) => Some(call.clone()),
        _ => None,
    });
    calls.collect()
}

#[cfg(test)]
mod tests {
    use makima_agent::actor::{ConfigChange, ConfigPatch, HistoryChange};
    use makima_agent::journal::SessionJournal;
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

    /// Its tool can draw it again when the session is opened once more.
    #[test]
    fn a_call_from_before_a_compaction_has_its_input() {
        const CALL: &str = "before";
        let input = serde_json::json!({ "command": "ls" });
        let mut app = super::super::tests::test_app();
        let worker = app.far_end();
        let agent = app.agent_in(None);
        let said = |role: &str, block: serde_json::Value| serde_json::json!({ "t": "msg", "id": role, "agent": agent, "d": { "role": role, "content": [block] } });
        let call =
            serde_json::json!({ "type": "tool_use", "id": CALL, "name": "bash", "input": input });
        let result =
            serde_json::json!({ "type": "tool_result", "tool_use_id": CALL, "content": "out" });
        let summary = serde_json::json!({ "role": "assistant", "content": [] });
        let compaction = serde_json::json!({ "t": "compaction", "agent": agent, "ids": ["summary"], "messages": [summary] });
        for record in [
            serde_json::json!({ "t": "agent", "d": { "id": agent } }),
            said("assistant", call),
            said("user", result),
            compaction,
        ] {
            worker.records(&record);
        }
        app.follow_lines();
        app.restore_display();
        let mut rows = (0..).map_while(|at| app.chats[0].message_at(at));
        let is_it = |row: &&crate::components::DisplayMessage| matches!(&row.role, DisplayRole::Tool(role) if role.id == CALL);
        let row = rows.find(is_it).unwrap();
        assert_eq!(row.tool_raw_input.as_deref(), Some(&input));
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
        app.hear_until_now();
        let rules = vec![StoredRule {
            tool: "bash".into(),
            scope: None,
            effect: StoredEffect::Allow,
        }];
        let permissions = app.fixture.permissions.clone().unwrap();
        permissions.restore(PermissionSnapshot::from_stored(&rules, Some(true)).unwrap());
        app.input_box.set_input(TRANSCRIPT.into());
        let before = app.typed_journal().state.to_vec();
        app.persist_input();
        assert!(app.follow_saved());
        assert_eq!(
            app.saved().draft(None).map(|draft| draft.text()),
            Some(TRANSCRIPT)
        );
        assert_eq!(app.typed_journal().state.to_vec(), before);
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
            .typed_journal()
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
            .typed_journal()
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
            .typed_journal()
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
        assert!(app.typed_journal().posts.is_empty());
        assert_eq!(app.agent_chat_index[&root], 0);
        assert!(app.queue.is_empty());
    }
}
