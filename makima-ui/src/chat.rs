//! The chat of an agent on screen: its conversation, which the client's session has, and what a tab knows of
//! its agent.

use std::borrow::Cow;
use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;
#[cfg(test)]
use std::time::Duration;
use std::time::SystemTime;

use makima_agent::tools::WRITE_TOOL_NAME;
use makima_agent::{
    AgentEvent, AgentId, BufferSnapshot, CompactionStatus, RetryInfo, ToolDoneEvent, TurnId,
    TurnOutcome,
};
use makima_client::CallNews;
use makima_client::view::{Item, SessionPart, ToolState};
use makima_config::UiConfig;
#[cfg(test)]
use makima_lua::SplashLines;
use makima_lua::{BodySink, RestoreBatch, WinView};
use makima_providers::{EMPTY_RESPONSE_MARKER, ImageSource, ModelId};
use ratatui::Frame;
use ratatui::layout::Rect;
use ratatui::style::Color;

use crate::app::shell::SHELL_ID_PREFIX;
use crate::call_rows::drawn_by_tools;
use crate::components::event_rows::parse_agent_link;
pub(crate) use crate::components::event_rows::{CANCELLED_TEXT, COMPLETION_TRUNCATED};
#[cfg(test)]
pub(crate) use crate::components::event_rows::{
    COMPACTED_TEXT, COMPACTING_TEXT, COMPACTION_CANCELLED, COMPLETION_PREVIEW_CHARS,
};
use crate::components::messages::{MessagesPanel, PromptProgress};
use crate::components::talk::{Talk, calls_in};
use crate::components::{DisplayMessage, DisplayRole, ToolStatus};
use crate::repaint::{Cadence, Dirty};
use crate::selection::Selection;
use crate::theme::ThemesProvider;
#[cfg(test)]
use crate::update::LatestVersion;

/// The argument of the write tool that is the whole file.
const CONTENT_ARGUMENT: &str = "content";
pub(crate) const ERROR_TEXT: &str = "Error";
/// One notice per streak: a wedged model can spend twenty nudges, and twenty
/// identical bubbles bury the conversation they are about.
const NUDGE_TEXT: &str = "Model stalled after tool calls, nudging...";

pub enum ChatEventResult {
    Continue,
    Done,
    ControlComplete,
    /// A compaction settled; `error` says why a failed one failed.
    CompactionDone {
        status: CompactionStatus,
        error: Option<String>,
    },
    QueueItemConsumed {
        mcp_startup_notice: Option<usize>,
    },
    Error(String),
}

pub struct Chat {
    pub name: String,
    pub cost: Option<f64>,
    pub context_size: u32,
    pub(crate) retry_info: Option<RetryInfo>,
    pub model_id: Option<ModelId>,
    /// Compatibility identity retained for display and persistence.
    pub subagent_id: Option<String>,
    pub agent_id: Option<AgentId>,
    pub(crate) parent_agent_id: Option<AgentId>,
    /// A subagent's own settings; `None` on the main chat, which reads the
    /// session's.
    pub opts: Option<makima_providers::ModelSettings>,
    talk: Talk,
    /// Calls that nobody went on with when the session was opened, and that have no end yet. A plugin draws them
    /// once they do.
    unfinished: HashSet<String>,
    finished: bool,
    started_at: Option<SystemTime>,
    turn: Option<TurnId>,
}

/// The whole file that {done} wrote, `None` for a tool that changes a part.
fn written_content(done: &ToolDoneEvent) -> Option<String> {
    if &*done.tool != WRITE_TOOL_NAME {
        return None;
    }
    let input = &done.run.as_ref()?.input;
    input.get(CONTENT_ARGUMENT)?.as_str().map(str::to_owned)
}

impl Chat {
    pub(crate) fn new(
        name: String,
        ui_config: UiConfig,
        lua_event_handle: makima_lua::LuaPort,
        theme_provider: Arc<dyn ThemesProvider>,
    ) -> Self {
        Self {
            name,
            cost: None,
            context_size: 0,
            retry_info: None,
            model_id: None,
            subagent_id: None,
            agent_id: None,
            parent_agent_id: None,
            opts: None,
            talk: Talk::of(
                ui_config.clock_format,
                MessagesPanel::new(ui_config, lua_event_handle, theme_provider),
            )
            .with_coming_rows(),
            unfinished: HashSet::new(),
            finished: false,
            started_at: None,
            turn: None,
        }
    }

    pub fn started_at(&self) -> Option<SystemTime> {
        self.started_at
    }

    pub(crate) fn set_started_at_now(&mut self) {
        self.started_at = Some(SystemTime::now());
    }

    pub(crate) fn restore_turn(&mut self, turn: Option<TurnId>, started_at: Option<SystemTime>) {
        self.turn = turn;
        self.started_at = started_at;
    }

    pub(crate) fn set_body_sink(&mut self, sink: Option<BodySink>) {
        self.talk.panel.set_body_sink(sink);
    }

    pub(crate) fn set_restore_agent(&mut self, agent: Option<AgentId>) {
        self.talk.panel.set_restore_agent(agent);
    }

    /// {rows} are those of calls that the chat did not know. Of a session that `was_saved`, plugins draw the bodies again.
    pub(crate) fn show_items(
        &mut self,
        part: SessionPart,
        rows: Option<Vec<(String, DisplayMessage)>>,
        was_saved: bool,
    ) {
        match part {
            SessionPart::Items { total, at, items } => {
                let mut calls = calls_in(&items);
                let ended = self.ended_since(&items);
                self.talk.follows(!was_saved);
                self.talk.show(total, at, items);
                if let Some(rows) = rows {
                    let is_known = self.talk.panel.known_calls();
                    calls.retain(|id| !is_known.contains(id.as_str()));
                    self.know_calls(calls, rows, was_saved, None);
                }
                self.unfinished.retain(|id| !ended.contains(id));
                self.request_bodies(&ended, None);
            }
            SessionPart::Live(live) => {
                let is_written = !live.text.is_empty() || !live.thinking.is_empty();
                if is_written {
                    self.talk.panel.clear_prompt_progress();
                }
                self.talk.live(&live);
            }
            _ => {}
        }
    }

    /// As [`Self::show_items`], for a call that runs.
    pub(crate) fn show_call(&mut self, news: CallNews, rows: Vec<(String, DisplayMessage)>) {
        self.talk.follows(true);
        self.talk.show_call(news);
        if !rows.is_empty() {
            self.talk.panel.know_made(rows);
        }
    }

    /// All that a command of the user said so far.
    pub(crate) fn show_said(&mut self, call: &str, said: &str, is_over: bool) {
        match is_over {
            true => self.talk.panel.set_output(call, Some(said.to_owned())),
            false => self.talk.panel.tool_output(call, said),
        }
    }

    /// Everything that is known of the calls on screen, after events were missed.
    pub(crate) fn know_all_calls(
        &mut self,
        rows: Vec<(String, DisplayMessage)>,
        batch: &Arc<RestoreBatch>,
    ) {
        self.know_calls(self.talk.calls(), rows, true, Some(batch));
    }

    fn know_calls(
        &mut self,
        calls: Vec<String>,
        rows: Vec<(String, DisplayMessage)>,
        was_saved: bool,
        batch: Option<&Arc<RestoreBatch>>,
    ) {
        let running = Some(ToolStatus::InProgress);
        let rests = rows
            .iter()
            .filter(|(_, row)| row.role.tool_status() != running);
        let rests: Vec<String> = rests.map(|(id, _)| id.clone()).collect();
        let panel = &mut self.talk.panel;
        panel.know_calls(rows.into_iter().collect());
        if was_saved {
            let is_unfinished = |id: &String| panel.tool_in_progress(id);
            self.unfinished
                .extend(rests.into_iter().filter(is_unfinished));
            self.request_bodies(&calls.into_iter().collect(), batch);
        }
    }

    fn request_bodies(&mut self, calls: &HashSet<String>, batch: Option<&Arc<RestoreBatch>>) {
        if calls.is_empty() {
            return;
        }
        let panel = &mut self.talk.panel;
        let mut bodies = drawn_by_tools(panel.messages());
        bodies.retain(|id| calls.contains(id));
        panel.request_bodies(bodies, batch);
    }

    /// Calls that no process went on with when the session was opened, and that have an end now.
    fn ended_since(&self, items: &[Item]) -> HashSet<String> {
        if self.unfinished.is_empty() {
            return HashSet::new();
        }
        let mut ended = HashSet::new();
        for item in items {
            let Item::Tool {
                call, state, made, ..
            } = item
            else {
                continue;
            };
            let made = made.iter().map(|made| (&made.call, made.state));
            let calls = [(call, *state)].into_iter().chain(made);
            let calls = calls.filter(|(call, state)| {
                *state != ToolState::Running && self.unfinished.contains(*call)
            });
            ended.extend(calls.map(|(call, _)| call.clone()));
        }
        ended
    }

    #[cfg(test)]
    pub(crate) fn asked_bodies(&self) -> Vec<String> {
        self.talk.panel.asked_bodies.borrow().clone()
    }

    /// Those that this one made, and of which there is more to know than what the news say.
    pub(crate) fn unknown_made(&self, news: &CallNews) -> Vec<String> {
        let made = news.made.iter().map(|made| made.call.as_str());
        let unknown = made.filter(|id| !self.talk.panel.knows_call(id));
        unknown.map(str::to_owned).collect()
    }

    /// The calls of the model that have no row yet, or of which there is more to know now.
    pub(crate) fn unknown_calls(&self, part: &SessionPart) -> Vec<String> {
        let SessionPart::Items { items, .. } = part else {
            return Vec::new();
        };
        let ended = self.ended_since(items);
        let is_new = |id: &String| ended.contains(id) || !self.talk.panel.knows_call(id);
        let mut calls = calls_in(items);
        calls.retain(|id| !id.starts_with(SHELL_ID_PREFIX) && is_new(id));
        calls
    }

    pub(crate) fn calls(&self) -> Vec<String> {
        self.talk.calls()
    }

    /// Of items that came since the last time: the place of the item, and which of its pictures.
    pub(crate) fn take_wanted_pictures(&mut self) -> Vec<(u32, u32)> {
        self.talk.take_wanted()
    }

    pub(crate) fn have_picture(&mut self, place: (u32, u32), picture: ImageSource) {
        self.talk.have_picture(place, picture);
    }

    /// What only this chat said, as that nobody runs its agent any more.
    pub(crate) fn clear_own_rows(&mut self) {
        self.talk.clear_own();
    }

    /// The conversation of the same agent in {other}, which goes.
    pub(crate) fn take_items(&mut self, other: Self) {
        self.talk = other.talk;
    }

    /// The rows are those of the client's session. An event brings what a tool draws into them, and what is
    /// no part of the conversation.
    pub fn handle_event(&mut self, event: AgentEvent, plan_path: Option<&Path>) -> ChatEventResult {
        let panel = &mut self.talk.panel;
        match event {
            AgentEvent::ToolStart(start) => panel.started(*start),
            AgentEvent::ToolDone(done) => {
                let plan = plan_path.filter(|path| done.wrote_to(path));
                let plan = plan.map(|path| (written_content(&done), path));
                panel.ended(*done);
                if let Some((content, path)) = plan {
                    let (content, path) = (content.unwrap_or_default(), path.display());
                    self.push(DisplayMessage::plan(content, path.to_string()));
                }
            }
            // The call may have a record of its end by now.
            AgentEvent::LiveToolBuf { call, body } => panel.draws_into(call.id, body),
            AgentEvent::ToolBodyCleared { call } => panel.clear_tool_body(&call.id),
            AgentEvent::ToolSnapshot {
                call,
                snapshot,
                theme_gen,
            } => panel.tool_snapshot(&call.id, snapshot, theme_gen),
            AgentEvent::ToolHeaderSnapshot {
                call,
                snapshot,
                theme_gen,
                agent,
            } => {
                let link = parse_agent_link(agent.as_deref());
                panel.tool_header_snapshot(&call.id, snapshot, theme_gen, link);
            }
            AgentEvent::ToolAgentLink { call, agent } => {
                if let Some(link) = parse_agent_link(Some(&agent)) {
                    panel.tool_agent_link(&call.id, link);
                }
            }
            AgentEvent::PromptProgress {
                processed,
                total,
                cache,
            } => panel.set_prompt_progress((processed < total).then_some(PromptProgress {
                processed,
                total,
                cache,
            })),
            AgentEvent::Nudge => {
                // Between two of them the model may have said that it says nothing.
                let mut texts = panel.messages().iter().rev().map(|it| it.text.as_str());
                let last = texts.find(|text| *text != EMPTY_RESPONSE_MARKER);
                if last != Some(NUDGE_TEXT) {
                    let role = DisplayRole::Assistant;
                    self.push(DisplayMessage::new(role, NUDGE_TEXT.into()));
                }
            }
            AgentEvent::CompactionDone { status, error, .. } => {
                return ChatEventResult::CompactionDone { status, error };
            }
            AgentEvent::QueueItemConsumed {
                mcp_startup_notice, ..
            } => return ChatEventResult::QueueItemConsumed { mcp_startup_notice },
            AgentEvent::TurnOutcome(outcome) => {
                panel.clear_prompt_progress();
                return match outcome {
                    TurnOutcome::Completed { .. } | TurnOutcome::Cancelled { .. } => {
                        ChatEventResult::Done
                    }
                    TurnOutcome::Failed { failure, .. } => {
                        ChatEventResult::Error(failure.user_message)
                    }
                };
            }
            AgentEvent::ControlComplete { .. } => return ChatEventResult::ControlComplete,
            AgentEvent::ControlError { message } => {
                panel.clear_prompt_progress();
                return ChatEventResult::Error(message);
            }
            AgentEvent::Retry { .. } => unreachable!("handled before handle_event"),
            // The session or the app has these.
            AgentEvent::ThinkingDelta { .. }
            | AgentEvent::ThinkingBlockEnd
            | AgentEvent::TextDelta { .. }
            | AgentEvent::ToolPending { .. }
            | AgentEvent::ToolExecutionStart { .. }
            | AgentEvent::ToolMoved { .. }
            | AgentEvent::TurnComplete(_)
            | AgentEvent::ToolResultsSubmitted { .. }
            | AgentEvent::CompactionStarted { .. }
            | AgentEvent::ModelSwitched { .. }
            | AgentEvent::QueueSettled
            | AgentEvent::PermissionRequest { .. }
            | AgentEvent::PermissionWithdrawn { .. }
            | AgentEvent::Question { .. }
            | AgentEvent::AuthRequired { .. }
            | AgentEvent::HistoryRewound { .. }
            | AgentEvent::SubagentHistory { .. }
            | AgentEvent::SubagentClosed
            | AgentEvent::Post(_)
            | AgentEvent::StreamClosed => {}
        }
        ChatEventResult::Continue
    }

    pub(crate) fn show_all_thinking(&mut self) {
        self.talk.panel.show_all_thinking();
    }

    pub(crate) fn collapse_all_thinking(&mut self) {
        self.talk.panel.collapse_all_thinking();
    }

    pub fn scroll(&mut self, delta: i32) {
        self.talk.panel.scroll(delta);
    }

    pub fn set_scroll_top(&mut self, top: u32) {
        self.talk.panel.set_scroll_top(top);
    }

    pub fn return_to_line(&mut self, top: u32) {
        self.talk.panel.return_to_line(top);
    }

    pub fn half_page(&self) -> i32 {
        self.talk.panel.half_page()
    }

    pub fn win_view(&self) -> WinView {
        self.talk.panel.win_view()
    }

    pub fn auto_scroll(&self) -> bool {
        self.talk.panel.auto_scroll()
    }

    pub fn scroll_to_top(&mut self) {
        self.talk.panel.scroll_to_top();
    }

    pub fn enable_auto_scroll(&mut self) {
        self.talk.panel.enable_auto_scroll();
    }

    pub fn panel_mut(&mut self) -> &mut MessagesPanel {
        &mut self.talk.panel
    }

    #[cfg(test)]
    pub fn restore_scroll(&mut self, scroll_top: u32, auto_scroll: bool) {
        self.talk.panel.restore_scroll(scroll_top, auto_scroll);
    }

    pub fn set_accent(&mut self, color: Color) {
        self.talk.panel.set_accent(color);
    }

    pub fn tick(&mut self) -> Dirty {
        self.talk.panel.tick()
    }

    pub(crate) fn hide_splash(&mut self) {
        self.talk.panel.hide_splash();
    }

    pub fn take_splash_event(&mut self) -> Option<bool> {
        self.talk.panel.take_splash_event()
    }

    #[cfg(test)]
    pub fn splash_frame(&self) -> Option<&SplashLines> {
        self.talk.panel.splash_frame()
    }

    #[cfg(test)]
    pub(crate) fn set_splash_frame(&mut self, frame: Option<SplashLines>) {
        self.talk.panel.set_splash_frame(frame);
    }

    #[cfg(test)]
    pub(crate) fn advance_splash_past_fade(&mut self) {
        self.talk.panel.advance_splash_past_fade();
    }

    #[cfg(test)]
    pub(crate) fn advance_splash(&mut self, by: Duration) {
        self.talk.panel.advance_splash(by);
    }

    #[cfg(test)]
    pub(crate) fn set_latest_version(&mut self, latest_version: LatestVersion) {
        self.talk.panel.set_latest_version(latest_version);
    }

    #[cfg(test)]
    pub(crate) fn await_splash_reply(&mut self, timeout: Duration) {
        self.talk.panel.await_splash_reply(timeout);
    }

    pub fn cadence(&self) -> Cadence {
        self.talk.panel.cadence()
    }

    pub fn view(
        &mut self,
        frame: &mut Frame,
        area: Rect,
        has_selection: bool,
        images_visible: bool,
    ) {
        self.talk
            .panel
            .view(frame, area, has_selection, images_visible);
    }

    pub fn scroll_top(&self) -> u32 {
        self.talk.panel.scroll_top()
    }

    pub fn scrollbar_hit(&self) -> Option<crate::components::scrollbar::ScrollbarHit> {
        self.talk.panel.scrollbar_hit()
    }

    pub fn content_len(&self) -> u32 {
        self.talk.panel.content_len()
    }

    pub fn scroll_to_line(&mut self, line: u32) {
        self.talk.panel.scroll_to_line(line);
    }

    pub fn extract_selection_text(&self, sel: &Selection, msg_area: Rect) -> String {
        self.talk.panel.extract_selection_text(sel, msg_area)
    }

    #[cfg(test)]
    pub fn message_at_row(&self, row: u16, area: Rect) -> Option<&DisplayMessage> {
        self.talk.panel.message_at_row(row, area)
    }

    pub fn is_text_at(&self, row: u16, col: u16, area: Rect) -> bool {
        self.talk.panel.is_text_at(row, col, area)
    }

    pub fn result_navigation_at(&self, row: u16, area: Rect) -> Option<AgentId> {
        self.talk.panel.result_navigation_at(row, area)
    }

    pub fn agent_link_at(&self, row: u16, area: Rect) -> Option<AgentId> {
        self.talk.panel.agent_link_at(row, area)
    }

    pub fn handle_click(&mut self, row: u16, area: Rect) {
        self.talk.panel.handle_click(row, area);
    }

    pub fn has_tool(&self, tool_id: &str) -> bool {
        self.talk.panel.has_tool(tool_id)
    }

    pub fn tool_snapshot(
        &mut self,
        tool_id: &str,
        snapshot: BufferSnapshot,
        theme_gen: Option<u64>,
    ) {
        self.talk.panel.tool_snapshot(tool_id, snapshot, theme_gen);
    }

    pub fn tool_header_snapshot(
        &mut self,
        tool_id: &str,
        snapshot: BufferSnapshot,
        theme_gen: Option<u64>,
        agent: Option<&str>,
    ) {
        self.talk
            .panel
            .tool_header_snapshot(tool_id, snapshot, theme_gen, parse_agent_link(agent));
    }

    pub fn cancel_in_progress(&mut self) {
        self.talk.panel.clear_prompt_progress();
        self.talk.panel.cancel_in_progress();
    }

    /// Ends what the closed agent of this chat had running.
    pub fn stop_all(&mut self) {
        self.cancel_in_progress();
        self.talk.panel.stop_all_calls();
    }

    pub fn fail_in_progress_except(&mut self, message: String, excluded: &HashSet<String>) {
        self.talk.panel.fail_in_progress_except(message, excluded);
    }

    /// A row that only this chat knows of.
    pub fn push(&mut self, msg: DisplayMessage) {
        self.talk.push_own(msg);
    }

    /// Marks the chat running for {turn}. The age restarts only for a new
    /// turn or a finished chat, and a turn's age counts from its admission.
    pub fn reopen(&mut self, turn: Option<TurnId>) {
        let new_turn = turn.is_some() && turn != self.turn;
        if self.finished || new_turn || self.started_at.is_none() {
            self.started_at = Some(
                turn.and_then(|turn| turn.created_at())
                    .unwrap_or_else(SystemTime::now),
            );
        }
        self.turn = turn.or(self.turn);
        self.finished = false;
    }

    pub fn finish(&mut self) {
        self.talk.panel.clear_prompt_progress();
        self.finished = true;
    }

    pub fn mark_finished(&mut self, role: DisplayRole, text: &str) {
        if self.finished {
            return;
        }
        self.finish();
        self.push(DisplayMessage::new(role, text.into()));
    }

    pub fn mark_failed(&mut self, text: &str) {
        self.finish();
        self.push(DisplayMessage::new(DisplayRole::Error, text.into()));
    }

    pub fn is_finished(&self) -> bool {
        self.finished
    }

    pub fn mark_tool_backgrounded(&mut self, tool_id: &str) {
        self.talk.panel.mark_backgrounded(tool_id);
    }

    pub fn messages(&self) -> &[DisplayMessage] {
        self.talk.panel.messages()
    }

    /// What the model writes right now, as rows.
    #[cfg(debug_assertions)]
    pub(crate) fn written(&self) -> impl Iterator<Item = DisplayMessage> {
        let panel = &self.talk.panel;
        let thinking = (DisplayRole::Thinking, panel.streaming_thinking.text());
        let text = (DisplayRole::Assistant, panel.streaming_text.text());
        let written = [thinking, text].into_iter();
        let written = written.filter(|(_, text)| !text.is_empty());
        written.map(|(role, text)| DisplayMessage::new(role, text.to_owned()))
    }

    #[cfg(test)]
    pub fn push_user_message(&mut self, text: impl Into<String>) {
        self.push(DisplayMessage::new(DisplayRole::User, text.into()));
    }

    /// What streamed in so far becomes a message, as if its answer was over.
    #[cfg(test)]
    pub(crate) fn settle(&mut self) {
        self.talk.panel.flush();
    }

    /// The agent goes on to implement the plan in {content}, with {prompt}.
    pub(crate) fn show_implementation(&mut self, content: String, path: String, prompt: String) {
        let plan = DisplayMessage::plan(content, path);
        self.talk.push_own_before(&prompt, plan);
        self.enable_auto_scroll();
    }

    pub fn annotate_last_user_message(&mut self, notice: String) {
        self.talk.panel.annotate_last_user_message(notice);
    }

    /// No prompt is on its way any more.
    pub(crate) fn forget_sent(&mut self) {
        self.talk.forget_early_prompts();
    }

    /// What was shown early is no part of the conversation, and something else follows.
    pub(crate) fn settle_sent(&mut self) {
        self.talk.settle_early();
    }

    /// What the user just sent, until the conversation has it.
    pub(crate) fn show_sent(&mut self, text: String, images: Vec<ImageSource>, presentation: u64) {
        let message = DisplayMessage::with_images(DisplayRole::User, text, images);
        self.talk.push_early(message, presentation);
        self.enable_auto_scroll();
    }

    /// Until the conversation has it, if it ever does: nothing has to have run. It may be there already.
    pub fn show_cancel_notice(&mut self, text: &str, presentation: u64) {
        if !self.talk.ends_with_stop() {
            let message = DisplayMessage::new(DisplayRole::Error, text.into());
            self.talk.push_early(message, presentation);
        }
    }

    /// See [`Talk::rests`].
    pub(crate) fn rests(&mut self, presentation: u64) {
        self.talk.rests(presentation);
    }

    /// Nobody goes on with what the agent writes.
    pub(crate) fn settle_written(&mut self) {
        self.talk.settle_written();
    }

    pub fn message_count(&self) -> usize {
        self.talk.panel.message_count()
    }

    #[cfg(test)]
    pub fn message_at(&self, index: usize) -> Option<&DisplayMessage> {
        self.talk.panel.message_at(index)
    }

    #[cfg(test)]
    pub fn in_progress_count(&self) -> usize {
        self.talk.panel.in_progress_count()
    }

    #[cfg(test)]
    pub fn last_message_text(&self) -> &str {
        self.talk.panel.last_message_text()
    }

    pub fn last_snippet(&self) -> Cow<'_, str> {
        self.talk.panel.last_snippet()
    }

    #[cfg(test)]
    pub fn last_message_is_plan(&self) -> bool {
        self.talk.panel.last_message_is_plan()
    }

    #[cfg(test)]
    pub fn last_message_role(&self) -> Option<&DisplayRole> {
        self.talk.panel.last_message_role()
    }

    #[cfg(test)]
    pub fn streaming_text_is_empty(&self) -> bool {
        self.talk.panel.streaming_text_is_empty()
    }

    #[cfg(test)]
    pub fn tool_turn_usage(&self, tool_id: &str) -> Option<&str> {
        self.talk.panel.tool_turn_usage(tool_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::theme::InMemoryThemesProvider;
    use makima_agent::{ToolOutput, ToolRun, ToolStartEvent};
    use makima_config::UiConfig;
    use makima_lua::test_support::EventHandleTestExt;
    use serde_json::json;

    fn chat() -> Chat {
        Chat::new(
            "Main".into(),
            UiConfig::default(),
            makima_lua::LuaPort::disconnected_for_test(),
            Arc::new(InMemoryThemesProvider::bundled()),
        )
    }

    fn tool_start(id: &str, tool: &str) -> AgentEvent {
        AgentEvent::ToolStart(Box::new(ToolStartEvent {
            call: id.into(),
            tool: tool.into(),
            summary: String::new(),
            annotation: None,
            input: None,
            raw_input: None,
            output: None,
            render_header: None,
            children: None,
        }))
    }

    fn tool_done(id: &str, tool: &str, output: ToolOutput) -> AgentEvent {
        tool_done_with_written_path(id, tool, output, None)
    }

    fn tool_done_with_written_path(
        id: &str,
        tool: &str,
        output: ToolOutput,
        written_path: Option<String>,
    ) -> AgentEvent {
        AgentEvent::ToolDone(Box::new(ToolDoneEvent {
            call: id.into(),
            tool: tool.into(),
            output,
            is_error: false,
            annotation: None,
            written_path,
            run: None,
            cut_short: false,
            answers: Default::default(),
        }))
    }

    fn write_output(path: &str) -> (ToolOutput, Option<String>) {
        (
            ToolOutput::Plain(format!("wrote 42 bytes to {path}").into()),
            Some(path.to_owned()),
        )
    }

    fn edit_output(path: &str) -> ToolOutput {
        ToolOutput::Diff {
            path: path.into(),
            before: String::new(),
            after: String::new(),
            summary: String::new(),
        }
    }

    #[test]
    fn plan_write_renders_file_content() {
        const PLAN: &str = "# My Plan\n\n- Step 1";
        let mut chat = chat();
        // The file is the worker's, so there is none here.
        let plan_path = Path::new("/plans/123.md");
        chat.handle_event(tool_start("w1", "write"), Some(plan_path));
        let (output, wp) = write_output("/plans/123.md");
        let AgentEvent::ToolDone(mut done) = tool_done_with_written_path("w1", "write", output, wp)
        else {
            unreachable!();
        };
        done.run = Some(ToolRun {
            input: Arc::new(json!({ "path": plan_path, "content": PLAN })),
            duration: Duration::ZERO,
        });

        chat.handle_event(AgentEvent::ToolDone(done), Some(plan_path));

        assert!(chat.last_message_is_plan());
        assert!(chat.last_message_text().contains(PLAN));
    }

    #[test]
    fn a_model_that_stalls_again_is_told_so_once() {
        let mut chat = chat();
        for _ in 0..3 {
            let nothing = EMPTY_RESPONSE_MARKER.into();
            chat.push(DisplayMessage::new(DisplayRole::Assistant, nothing));
            chat.handle_event(AgentEvent::Nudge, None);
        }
        let texts = chat.messages().iter().map(|it| it.text.as_str());
        assert_eq!(texts.filter(|text| *text == NUDGE_TEXT).count(), 1);
    }

    #[test]
    fn plan_write_ignores_different_path() {
        let mut chat = chat();
        let plan_path = Path::new("/plans/123.md");
        chat.handle_event(tool_start("w1", "write"), Some(plan_path));
        let (output, wp) = write_output("src/main.rs");
        chat.handle_event(
            tool_done_with_written_path("w1", "write", output, wp),
            Some(plan_path),
        );
        assert!(!chat.last_message_is_plan());
    }

    #[test]
    fn plan_edit_shows_path_only() {
        let mut chat = chat();
        let dir = tempfile::tempdir().unwrap();
        let plan_path = dir.path().join("plan.md");
        std::fs::write(&plan_path, "# My Plan\n\n- Step 1").unwrap();
        let plan_str = plan_path.to_str().unwrap();

        chat.handle_event(tool_start("e1", "edit"), Some(plan_path.as_path()));
        chat.handle_event(
            tool_done("e1", "edit", edit_output(plan_str)),
            Some(plan_path.as_path()),
        );

        assert!(chat.last_message_is_plan());
        assert!(chat.last_message_text().is_empty());
    }
}
