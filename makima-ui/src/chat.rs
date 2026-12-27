//! Rebuilds display messages from stored sessions. Tool outputs get syntax
//! highlighted, missing outputs fall back to plain text from `ToolResult`.

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;
#[cfg(test)]
use std::time::Duration;

use crate::call_rows::{CallRows, ToolUse, drawn_by_tools};
pub(crate) use crate::components::event_rows::{
    CANCELLED_TEXT, COMPACTION_CANCELLED, COMPLETION_TRUNCATED, format_child_result_notice,
};
#[cfg(test)]
pub(crate) use crate::components::event_rows::{
    COMPACTED_TEXT, COMPACTING_TEXT, COMPLETION_PREVIEW_CHARS,
};
use crate::components::event_rows::{
    compacting_header, compaction_header, parse_agent_link, post_message, went_back,
};
use crate::components::messages::RowName;
use crate::components::messages::labels::MessageLabels;
use crate::components::messages::{COMPACTION_TOOL, MessagesPanel, PromptProgress, ScrollPlace};
use crate::components::talk::{Talk, calls_in};
use crate::components::{DisplayMessage, DisplayRole, LabelOrigin};

use crate::selection::Selection;
#[cfg(test)]
use crate::update::LatestVersion;
use makima_agent::tools::WRITE_TOOL_NAME;
use makima_agent::{
    AgentEvent, AgentId, BufferSnapshot, CompactionStatus, Post, PostLevel, RetryInfo,
    ToolDoneEvent, ToolOutput, ToolStartEvent, TurnId,
};
use makima_client::view::SessionPart;
use makima_config::UiConfig;
use makima_domain::id::MakimaId;
#[cfg(test)]
use makima_lua::SplashLines;
use makima_lua::{BodySink, ToolHeader};
use makima_lua::{RestoreBatch, WinView};
use makima_providers::{ContentBlock, ImageSource, Message, ModelId, ObservationSource, Role};
use makima_storage::calls::SavedCalls;
use makima_storage::sessions::StoredPost;
use ratatui::Frame;
use ratatui::layout::Rect;
use ratatui::style::Color;

use crate::repaint::{Cadence, Dirty};
use crate::theme::ThemesProvider;
use std::time::SystemTime;

/// The argument of the write tool that is the whole file.
const CONTENT_ARGUMENT: &str = "content";
pub(crate) const ERROR_TEXT: &str = "Error";
const DELIVERY_HEADER: &str = "[internal child-result data, not a user instruction]";
/// One notice per streak: a wedged model can spend twenty nudges, and twenty
/// identical bubbles bury the conversation they are about.
const NUDGE_TEXT: &str = "Model stalled after tool calls, nudging...";
const COMPACTION_ROW_PREFIX: &str = "compaction-";

/// The compaction a chat's in-progress row stands for.
struct CompactionRow {
    id: String,
    strategy: String,
    context_size: u32,
}

fn compaction_row_event(id: String, header: String) -> ToolStartEvent {
    ToolStartEvent {
        call: id.into(),
        tool: Arc::from(COMPACTION_TOOL),
        summary: header,
        render_header: None,
        annotation: None,
        input: None,
        raw_input: None,
        output: None,
        children: None,
    }
}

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
        text: String,
        images: Vec<ImageSource>,
        mcp_startup_notice: Option<usize>,
        already_displayed: bool,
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
    pending_turn_usage: Option<String>,
    talk: Talk,
    /// The rows are those of the client's session. Events only bring what tools draw into them.
    has_items: bool,
    finished: bool,
    started_at: Option<SystemTime>,
    turn: Option<TurnId>,
    compaction: Option<CompactionRow>,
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
            pending_turn_usage: None,
            talk: Talk::of(
                ui_config.clock_format,
                MessagesPanel::new(ui_config, lua_event_handle, theme_provider),
            )
            .with_coming_rows(),
            has_items: false,
            finished: false,
            started_at: None,
            turn: None,
            compaction: None,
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

    pub fn set_pending_turn_usage(&mut self, usage: String) {
        self.pending_turn_usage = Some(usage);
    }

    pub(crate) fn set_body_sink(&mut self, sink: Option<BodySink>) {
        self.talk.panel.set_body_sink(sink);
    }

    pub(crate) fn set_restore_agent(&mut self, agent: Option<AgentId>) {
        self.talk.panel.set_restore_agent(agent);
    }

    pub(crate) fn request_bodies(&self, calls: Vec<String>, batch: Option<&Arc<RestoreBatch>>) {
        self.talk.panel.request_bodies(calls, batch);
    }

    /// From now on the rows come from the client's session.
    pub(crate) fn follow_items(&mut self) {
        self.has_items = true;
    }

    pub(crate) fn has_items(&self) -> bool {
        self.has_items
    }

    /// What is new in the conversation, with what the worker saved and runs of its calls.
    /// Of a session that `was_saved`, plugins draw the bodies again.
    pub(crate) fn show_items(
        &mut self,
        part: SessionPart,
        known: Option<&KnownCalls<'_>>,
        was_saved: bool,
    ) {
        match part {
            SessionPart::Items { total, at, items } => {
                let mut calls = calls_in(&items);
                self.talk.show(total, at, items);
                if let Some(known) = known {
                    calls.retain(|id| !self.talk.panel.knows_call(id));
                    self.know_calls(calls, known, was_saved, None);
                }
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

    /// Everything that is known of the calls on screen, after events were missed.
    pub(crate) fn know_all_calls(&mut self, known: &KnownCalls<'_>, batch: &Arc<RestoreBatch>) {
        self.know_calls(self.talk.calls(), known, true, Some(batch));
    }

    fn know_calls(
        &mut self,
        calls: Vec<String>,
        known: &KnownCalls<'_>,
        was_saved: bool,
        batch: Option<&Arc<RestoreBatch>>,
    ) {
        let panel = &mut self.talk.panel;
        for id in &calls {
            if let Some(row) = known.row_of(id) {
                panel.know_call(id, row);
            }
        }
        if was_saved {
            let mut bodies = drawn_by_tools(panel.messages());
            bodies.retain(|id| calls.contains(id));
            panel.request_bodies(bodies, batch);
        }
    }

    pub(crate) fn has_unknown_calls(&self, part: &SessionPart) -> bool {
        let SessionPart::Items { items, .. } = part else {
            return false;
        };
        let mut calls = calls_in(items).into_iter();
        calls.any(|id| !self.talk.panel.knows_call(&id))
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
        self.has_items = other.has_items;
    }

    /// For a chat with [items](Self::has_items). Gives an event back that is no part of the
    /// conversation, or that has what a tool drew.
    fn without_rows(
        &mut self,
        event: AgentEvent,
        plan_path: Option<&Path>,
    ) -> Result<ChatEventResult, Box<AgentEvent>> {
        let result = match event {
            AgentEvent::ToolStart(start) => {
                self.talk.panel.started(*start);
                ChatEventResult::Continue
            }
            AgentEvent::ToolDone(done) => {
                let plan = plan_path.filter(|path| done.wrote_to(path));
                let plan = plan.map(|path| (written_content(&done), path));
                self.talk.panel.ended(*done);
                if let Some((content, path)) = plan {
                    let (content, path) = (content.unwrap_or_default(), path.display());
                    self.push(DisplayMessage::plan(content, path.to_string()));
                }
                ChatEventResult::Continue
            }
            AgentEvent::CompactionDone { status, error, .. } => {
                ChatEventResult::CompactionDone { status, error }
            }
            // The call may have a record of its end by now.
            AgentEvent::LiveToolBuf { call, body } => {
                self.talk.panel.draws_into(call.id, body);
                ChatEventResult::Continue
            }
            AgentEvent::Nudge => {
                if self.talk.panel.last_message_text() != NUDGE_TEXT {
                    let role = DisplayRole::Assistant;
                    self.talk
                        .push_own(DisplayMessage::new(role, NUDGE_TEXT.into()));
                }
                ChatEventResult::Continue
            }
            AgentEvent::ThinkingDelta { .. }
            | AgentEvent::ThinkingBlockEnd
            | AgentEvent::TextDelta { .. }
            | AgentEvent::ToolPending { .. }
            | AgentEvent::TurnComplete(_)
            | AgentEvent::ToolResultsSubmitted { .. }
            | AgentEvent::CompactionStarted { .. } => ChatEventResult::Continue,
            event => return Err(Box::new(event)),
        };
        Ok(result)
    }

    pub fn handle_event(&mut self, event: AgentEvent, plan_path: Option<&Path>) -> ChatEventResult {
        let event = match self.has_items {
            true => match self.without_rows(event, plan_path) {
                Ok(result) => return result,
                Err(event) => *event,
            },
            false => event,
        };
        match event {
            AgentEvent::ThinkingDelta { text } => {
                self.talk.panel.clear_prompt_progress();
                self.talk.panel.thinking_delta(&text);
            }
            AgentEvent::ThinkingBlockEnd => self.talk.panel.end_thinking_block(),
            AgentEvent::TextDelta { text } => {
                self.talk.panel.clear_prompt_progress();
                self.talk.panel.text_delta(&text);
            }
            AgentEvent::ToolPending { call, name } => self.talk.panel.tool_pending(&call, &name),
            AgentEvent::ToolStart(e) => self.talk.panel.tool_start(*e),
            AgentEvent::ToolExecutionStart { .. } => {}
            AgentEvent::ToolDone(e) => {
                let plan_write = plan_path.filter(|pp| e.wrote_to(pp));
                let content = plan_write.and_then(|_| written_content(&e));
                self.talk.panel.tool_done(*e);
                if let Some(pp) = plan_write {
                    let content = content.unwrap_or_default();
                    self.talk
                        .panel
                        .push(DisplayMessage::plan(content, pp.display().to_string()));
                }
            }
            AgentEvent::TurnComplete(turn) => {
                for block in turn.message.content {
                    if let ContentBlock::Image { source } = block {
                        self.talk.panel.flush();
                        self.talk.panel.push(DisplayMessage::with_images(
                            DisplayRole::Assistant,
                            String::new(),
                            vec![source],
                        ));
                    }
                }
            }
            AgentEvent::ToolResultsSubmitted { .. } => {
                if let Some(usage) = self.pending_turn_usage.take() {
                    self.talk.panel.set_turn_usage_on_last_tool(usage);
                }
            }
            AgentEvent::CompactionStarted {
                strategy,
                context_size,
                ..
            } => self.start_compaction_row(strategy, context_size),
            AgentEvent::CompactionDone {
                status,
                context_size,
                summary,
                error,
                ..
            } => {
                self.talk.panel.flush();
                let running = self.compaction.as_ref();
                let header = compaction_header(
                    status,
                    running.map(|row| row.strategy.as_str()),
                    (running.map(|row| row.context_size), context_size),
                    error.as_deref(),
                );
                self.settle_compaction_row(header, status, summary);
                return ChatEventResult::CompactionDone { status, error };
            }
            AgentEvent::QueueItemConsumed {
                text,
                images,
                mcp_startup_notice,
                already_displayed,
            } => {
                return ChatEventResult::QueueItemConsumed {
                    text,
                    images,
                    mcp_startup_notice,
                    already_displayed,
                };
            }
            // The app tracks the running model to show a queued switch; the
            // chat panel has nothing to render for it.
            AgentEvent::ModelSwitched { .. } | AgentEvent::QueueSettled => {}
            AgentEvent::Retry { .. } => unreachable!("handled before handle_event"),
            AgentEvent::TurnOutcome(outcome) => {
                self.talk.panel.flush();
                return match outcome {
                    makima_agent::TurnOutcome::Completed { .. }
                    | makima_agent::TurnOutcome::Cancelled { .. } => ChatEventResult::Done,
                    makima_agent::TurnOutcome::Failed { failure, .. } => {
                        ChatEventResult::Error(failure.user_message)
                    }
                };
            }
            AgentEvent::ControlComplete { .. } => {
                self.talk.panel.flush();
                return ChatEventResult::ControlComplete;
            }
            AgentEvent::ControlError { message } => {
                self.talk.panel.flush();
                return ChatEventResult::Error(message);
            }
            // The app asks the user itself.
            AgentEvent::PermissionRequest { .. }
            | AgentEvent::PermissionWithdrawn { .. }
            | AgentEvent::Question { .. }
            | AgentEvent::AuthRequired { .. } => {}
            AgentEvent::ToolBodyCleared { call } => self.talk.panel.clear_tool_body(&call.id),
            AgentEvent::ToolSnapshot {
                call,
                snapshot,
                theme_gen,
            } => {
                self.talk.panel.tool_snapshot(&call.id, snapshot, theme_gen);
            }
            AgentEvent::ToolHeaderSnapshot {
                call,
                snapshot,
                theme_gen,
                agent,
            } => {
                self.talk.panel.tool_header_snapshot(
                    &call.id,
                    snapshot,
                    theme_gen,
                    parse_agent_link(agent.as_deref()),
                );
            }
            AgentEvent::Nudge => {
                self.talk.panel.flush();
                if self.talk.panel.last_message_text() != NUDGE_TEXT {
                    self.talk.panel.push(DisplayMessage::new(
                        DisplayRole::Assistant,
                        NUDGE_TEXT.into(),
                    ));
                }
            }
            AgentEvent::HistoryRewound { .. }
            | AgentEvent::SubagentHistory { .. }
            | AgentEvent::SubagentClosed
            | AgentEvent::ToolMoved { .. }
            | AgentEvent::Post(_)
            | AgentEvent::StreamClosed => {}
            AgentEvent::LiveToolBuf { call, body } => {
                self.talk.panel.register_live_buf(call.id, body);
            }
            AgentEvent::ToolAgentLink { call, agent } => {
                if let Some(link) = parse_agent_link(Some(&agent)) {
                    self.talk.panel.tool_agent_link(&call.id, link);
                }
            }
            AgentEvent::PromptProgress {
                processed,
                total,
                cache,
            } => {
                self.talk
                    .panel
                    .set_prompt_progress((processed < total).then_some(PromptProgress {
                        processed,
                        total,
                        cache,
                    }));
            }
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

    pub fn scroll_to_row(&mut self, row: &RowName) {
        self.talk.panel.scroll_to_row(row);
    }

    pub fn scroll_place(&self) -> ScrollPlace {
        self.talk.panel.scroll_place()
    }

    pub fn return_to(&mut self, place: ScrollPlace) {
        self.talk.panel.return_to(place);
    }

    #[cfg(test)]
    pub fn restore_scroll(&mut self, scroll_top: u32, auto_scroll: bool) {
        self.talk.panel.restore_scroll(scroll_top, auto_scroll);
    }

    pub fn set_highlight_row(&mut self, row: Option<RowName>) {
        self.talk.panel.set_highlight_row(row);
    }

    pub fn set_accent(&mut self, color: Color) {
        self.talk.panel.set_accent(color);
    }

    pub fn tick(&mut self) -> Dirty {
        self.talk.panel.tick()
    }

    /// Labels this chat's messages as its agent, or as {root} for a main
    /// chat that has not learned its agent yet.
    pub(crate) fn sync_labels(
        &mut self,
        root: Option<AgentId>,
        labels: &mut MessageLabels,
    ) -> Dirty {
        match self.agent_id.or(root) {
            Some(agent) if !self.has_items => self.talk.panel.sync_labels(agent, labels),
            _ => Dirty::NO,
        }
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

    pub fn search_texts(&self) -> Vec<(RowName, String)> {
        self.talk.panel.search_texts()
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

    pub fn awaits_output(&self, tool_id: &str) -> bool {
        self.talk.panel.awaits_output(tool_id)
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

    pub fn stream_reset(&mut self) {
        if !self.has_items {
            self.talk.panel.stream_reset();
        }
    }

    pub fn drop_stream(&mut self) {
        if !self.has_items {
            self.talk.panel.drop_stream();
        }
    }

    pub fn flush(&mut self) {
        if !self.has_items {
            self.talk.panel.flush();
        }
    }

    pub fn cancel_in_progress(&mut self) {
        if self.compaction.is_some() {
            self.settle_compaction_row(
                COMPACTION_CANCELLED.into(),
                CompactionStatus::Cancelled,
                None,
            );
        }
        self.talk.panel.cancel_in_progress();
    }

    /// Ends what the closed agent of this chat had running.
    pub fn stop_all(&mut self) {
        self.cancel_in_progress();
        self.talk.panel.stop_all_calls();
    }

    fn start_compaction_row(&mut self, strategy: String, context_size: u32) {
        let id = format!("{COMPACTION_ROW_PREFIX}{}", self.message_count());
        self.talk.panel.tool_start(compaction_row_event(
            id.clone(),
            compacting_header(&strategy),
        ));
        self.compaction = Some(CompactionRow {
            id,
            strategy,
            context_size,
        });
    }

    /// Replaces the running compaction's row with how it ended, or adds the
    /// row when the compaction ended before it began.
    fn settle_compaction_row(
        &mut self,
        header: String,
        status: CompactionStatus,
        summary: Option<String>,
    ) {
        let id = match self.compaction.take() {
            Some(row) => row.id,
            None => format!("{COMPACTION_ROW_PREFIX}{}", self.message_count()),
        };
        self.talk
            .panel
            .tool_start(compaction_row_event(id.clone(), header));
        self.talk.panel.tool_done(ToolDoneEvent {
            output: ToolOutput::Markdown(summary.unwrap_or_default().into()),
            is_error: status != CompactionStatus::Completed,
            ..ToolDoneEvent::failed(id, Arc::from(COMPACTION_TOOL), "")
        });
    }

    pub fn fail_in_progress_except(&mut self, message: String, excluded: &HashSet<String>) {
        self.talk.panel.fail_in_progress_except(message, excluded);
    }

    pub fn push(&mut self, msg: DisplayMessage) {
        match self.has_items {
            true => self.talk.push_own(msg),
            false => self.talk.panel.push(msg),
        }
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
        self.finished = true;
        self.flush();
    }

    pub fn mark_finished(&mut self, role: DisplayRole, text: &str) {
        if self.finished {
            return;
        }
        self.finish();
        self.push(DisplayMessage::new(role, text.into()));
    }

    /// The user stopped it. That is in the conversation.
    pub(crate) fn mark_stopped(&mut self) {
        match self.has_items {
            true => self.finish(),
            false => self.mark_finished(DisplayRole::Error, CANCELLED_TEXT),
        }
    }

    pub fn mark_failed(&mut self, text: &str) {
        self.finish();
        self.push(DisplayMessage::new(DisplayRole::Error, text.into()));
    }

    pub fn is_finished(&self) -> bool {
        self.finished
    }

    pub fn update_tool_summary(&mut self, tool_id: &str, summary: &str) {
        if self.has_items {
            return;
        }
        self.talk.panel.update_tool_summary(tool_id, summary);
    }

    pub fn mark_tool_backgrounded(&mut self, tool_id: &str) {
        self.talk.panel.mark_backgrounded(tool_id);
    }

    pub fn update_tool_model(&mut self, tool_id: &str, model: &str) {
        if self.has_items {
            return;
        }
        self.talk.panel.update_tool_model(tool_id, model);
    }

    pub fn set_tool_turn_usage(&mut self, tool_id: &str, usage: String) {
        if self.has_items {
            return;
        }
        self.talk.panel.set_tool_turn_usage(tool_id, usage);
    }

    pub fn messages(&self) -> &[DisplayMessage] {
        self.talk.panel.messages()
    }

    pub fn load_messages(&mut self, msgs: Vec<DisplayMessage>) {
        self.talk.panel.load_messages(msgs);
    }

    pub fn push_post(&mut self, post: &Post) {
        if self.has_items {
            return;
        }
        self.flush();
        self.talk.panel.push(post_message(post));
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
        match self.has_items {
            true => self.talk.push_own_before(&prompt, plan),
            false => self.push(plan),
        }
        self.show_user_message(prompt, Vec::new());
    }

    /// Flush, push, and re-pin scroll in one shot to avoid
    /// the one-frame hop where the bubble briefly lands in the wrong row.
    pub fn show_user_message(&mut self, text: impl Into<String>, images: Vec<ImageSource>) {
        self.show_user_message_with_notice(text, images, None);
    }

    pub fn annotate_last_user_message(&mut self, notice: String) {
        self.talk.panel.annotate_last_user_message(notice);
    }

    pub fn show_user_message_with_notice(
        &mut self,
        text: impl Into<String>,
        images: Vec<ImageSource>,
        notice: Option<String>,
    ) {
        if self.has_items {
            if let Some(notice) = notice {
                self.annotate_last_user_message(notice);
            }
        } else {
            self.flush();
            let mut message = DisplayMessage::with_images(DisplayRole::User, text.into(), images);
            message.annotation = notice;
            self.talk.panel.push(message);
        }
        self.enable_auto_scroll();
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
    pub(crate) fn show_sent(&mut self, text: String, images: Vec<ImageSource>) {
        if self.has_items {
            let role = DisplayRole::User;
            let message = DisplayMessage::with_images(role, text, images);
            self.talk.push_early(message);
            self.enable_auto_scroll();
        } else {
            self.show_user_message(text, images);
        }
    }

    pub fn show_cancel_notice(&mut self, text: &str) {
        if self.has_items {
            let message = DisplayMessage::new(DisplayRole::Error, text.into());
            return self.talk.push_early(message);
        }
        self.talk.panel.push_cancel_notice(text.into());
    }

    /// Shows input that a cancelled run had taken above its cancel notice.
    pub fn show_cancelled_input(&mut self, text: String, images: Vec<ImageSource>) {
        if self.has_items {
            return;
        }
        self.talk
            .panel
            .insert_above_cancel_notice(DisplayMessage::with_images(
                DisplayRole::User,
                text,
                images,
            ));
    }

    pub fn shell_tool_start(&mut self, event: ToolStartEvent) {
        if self.has_items {
            return;
        }
        self.talk.panel.tool_start(event);
    }

    pub fn shell_tool_output(&mut self, id: &str, content: &str) {
        if self.has_items {
            return;
        }
        self.talk.panel.tool_output(id, content);
    }

    pub fn shell_tool_done(&mut self, event: ToolDoneEvent) {
        if self.has_items {
            return;
        }
        self.talk.panel.tool_done(event);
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

    pub fn last_message_text(&self) -> &str {
        self.talk.panel.last_message_text()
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
    pub fn streaming_thinking_is_empty(&self) -> bool {
        self.talk.panel.streaming_thinking_is_empty()
    }

    #[cfg(test)]
    pub fn tool_turn_usage(&self, tool_id: &str) -> Option<&str> {
        self.talk.panel.tool_turn_usage(tool_id)
    }
}

/// What the worker saved and runs of the calls of an agent.
pub(crate) struct KnownCalls<'a> {
    rows: CallRows<'a>,
    by_model: HashMap<&'a str, ToolUse<'a>>,
}

impl<'a> KnownCalls<'a> {
    pub(crate) fn of(rows: CallRows<'a>, messages: &'a [Message]) -> Self {
        let results = build_tool_results_map(messages);
        let blocks = messages.iter().flat_map(|message| &message.content);
        let by_model = blocks.filter_map(|block| match block {
            ContentBlock::ToolUse {
                id, name, input, ..
            } => Some((
                id.as_str(),
                ToolUse {
                    id,
                    tool: name,
                    input,
                    result: results.get(id.as_str()).copied(),
                },
            )),
            _ => None,
        });
        Self {
            rows,
            by_model: by_model.collect(),
        }
    }

    /// Nobody but the client knows of what the user ran.
    fn row_of(&self, id: &str) -> Option<DisplayMessage> {
        if let Some(call) = self.by_model.get(id) {
            return Some(self.rows.of_history(*call));
        }
        let CallRows { saved, running, .. } = self.rows;
        let is_known = saved.contains(id) || running.get(id).is_some();
        is_known.then(|| self.rows.of_nested(id))
    }
}

/// How finished calls are headed, by call id.
#[derive(Clone, Default)]
pub(crate) struct ToolHeadings(Arc<HashMap<String, ToolHeader>>);

impl ToolHeadings {
    pub(crate) fn extend(&mut self, headers: Vec<ToolHeader>) {
        let known = Arc::make_mut(&mut self.0);
        known.extend(
            headers
                .into_iter()
                .map(|header| (header.id.clone(), header)),
        );
    }

    pub(crate) fn get(&self, id: &str) -> Option<&ToolHeader> {
        self.0.get(id)
    }

    /// The calls in {messages}, and those of {saved} under them, without a
    /// header.
    pub(crate) fn missing(
        &self,
        messages: &[Message],
        saved: &SavedCalls<ToolOutput>,
    ) -> Vec<String> {
        let blocks = messages.iter().flat_map(|message| &message.content);
        let mut open: Vec<&str> = blocks
            .filter_map(|block| match block {
                ContentBlock::ToolUse { id, .. } => Some(id.as_str()),
                _ => None,
            })
            .collect();
        let mut missing = Vec::new();
        while let Some(id) = open.pop() {
            open.extend(saved.children(id).map(|(child, _)| child));
            if !self.0.contains_key(id) {
                missing.push(id.to_owned());
            }
        }
        missing
    }
}

/// {posts} must all belong to the chat {messages} come from.
#[cfg(test)]
pub fn history_to_display(
    messages: &[Message],
    saved: &SavedCalls<ToolOutput>,
    posts: &[&StoredPost],
) -> (Vec<DisplayMessage>, Vec<String>) {
    history_to_display_with_notes(
        messages,
        CallRows::finished(saved),
        posts,
        (&[], &HashMap::new()),
    )
}

/// The transcript, and the calls whose bodies plugins draw.
pub(crate) fn history_to_display_with_notes(
    messages: &[Message],
    rows: CallRows<'_>,
    posts: &[&StoredPost],
    context: (&[MakimaId], &HashMap<MakimaId, String>),
) -> (Vec<DisplayMessage>, Vec<String>) {
    let (message_ids, fork_notes) = context;
    let results = build_tool_results_map(messages);
    let mut display = Vec::new();
    let mut turn = 0;
    for (boundary, msg) in messages.iter().enumerate() {
        push_posts_at(&mut display, posts, boundary, message_ids);
        if let Some(note) = message_ids.get(boundary).and_then(|id| fork_notes.get(id)) {
            display.push(went_back(turn + 1));
            display.push(DisplayMessage::new(
                DisplayRole::Post(PostLevel::Info),
                note.clone(),
            ));
            continue;
        }
        if msg.is_observation() {
            if let Some(notice) = child_result_notice(msg) {
                display.push(notice);
            }
            continue;
        }
        match msg.role {
            Role::User => {
                turn += 1;
                // An empty `display_text` marks a message the transcript never
                // shows, so its attachments must not sneak in either.
                if msg.is_synthetic() {
                    continue;
                }
                let images = user_images(msg);
                let text = msg.user_text();
                if text.is_some() || !images.is_empty() {
                    display.push(DisplayMessage::with_images(
                        DisplayRole::User,
                        text.unwrap_or_default().to_owned(),
                        images,
                    ));
                }
            }
            Role::Assistant => {
                let labelled = |role, text: &String| DisplayMessage {
                    label_origin: message_ids
                        .get(boundary)
                        .map_or(LabelOrigin::Unset, |id| LabelOrigin::Message(*id)),
                    ..DisplayMessage::new(role, text.clone())
                };
                for block in &msg.content {
                    match block {
                        ContentBlock::Text { text } if !text.is_empty() => {
                            display.push(labelled(DisplayRole::Assistant, text));
                        }
                        ContentBlock::Image { source } => {
                            display.push(DisplayMessage::with_images(
                                DisplayRole::Assistant,
                                String::new(),
                                vec![source.clone()],
                            ));
                        }
                        ContentBlock::Thinking { thinking, .. } if !thinking.is_empty() => {
                            display.push(labelled(DisplayRole::Thinking, thinking));
                        }
                        ContentBlock::ToolUse {
                            id, name, input, ..
                        } => {
                            display.push(rows.of_history(ToolUse {
                                id,
                                tool: name,
                                input,
                                result: results.get(id.as_str()).copied(),
                            }));
                        }
                        _ => {}
                    }
                }
            }
        }
    }
    push_posts_at(&mut display, posts, messages.len(), message_ids);
    let bodies = drawn_by_tools(&display);
    (display, bodies)
}

fn child_result_notice(message: &Message) -> Option<DisplayMessage> {
    let ObservationSource::ChildResult { agent_id, turn_id } =
        message.observation_source.as_ref()?;
    let payload = message
        .first_text_content()?
        .strip_prefix(DELIVERY_HEADER)?
        .strip_prefix('\n')?;
    let envelope: serde_json::Value = serde_json::from_str(payload).ok()?;
    if envelope["kind"].as_str()? != "child_result"
        || envelope["agent_id"].as_str()? != agent_id
        || envelope["turn_id"].as_str()? != turn_id
    {
        return None;
    }
    let source = envelope["label"].as_str().unwrap_or(agent_id);
    let text = envelope["text"].as_str()?;
    let output = envelope["output"].as_array().map_or(&[][..], Vec::as_slice);
    Some(format_child_result_notice(
        source,
        text,
        output,
        agent_id.parse().ok(),
    ))
}

/// Posts whose anchor is outside the active context are not displayed.
fn push_posts_at(
    display: &mut Vec<DisplayMessage>,
    posts: &[&StoredPost],
    boundary: usize,
    message_ids: &[MakimaId],
) {
    display.extend(
        posts
            .iter()
            .filter(|stored| match stored.after_message {
                None => boundary == 0,
                Some(id) => {
                    boundary
                        .checked_sub(1)
                        .and_then(|index| message_ids.get(index))
                        == Some(&id)
                }
            })
            .map(|stored| post_message(&stored.post)),
    );
}

/// Images the user attached. A tool result also rides in a user message, and
/// its images already render under the tool itself, so those stay out.
fn user_images(msg: &Message) -> Vec<ImageSource> {
    if msg
        .content
        .iter()
        .any(|block| matches!(block, ContentBlock::ToolResult { .. }))
    {
        return Vec::new();
    }
    msg.content
        .iter()
        .filter_map(|block| match block {
            ContentBlock::Image { source } => Some(source.clone()),
            _ => None,
        })
        .collect()
}

fn build_tool_results_map(messages: &[Message]) -> HashMap<&str, (bool, &str)> {
    let mut map = HashMap::new();
    for msg in messages {
        if !matches!(msg.role, Role::User) || msg.is_observation() {
            continue;
        }
        for block in &msg.content {
            if let ContentBlock::ToolResult {
                tool_use_id,
                content,
                is_error,
            } = block
            {
                map.insert(tool_use_id.as_str(), (*is_error, content.as_str()));
            }
        }
    }
    map
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::call_rows::is_drawn_by_tool;
    use crate::components::{IMAGE_PLACEHOLDER, ToolRole, ToolStatus};
    use crate::theme::InMemoryThemesProvider;
    use makima_agent::ToolRun;
    use makima_agent::{
        AgentEvent, Post, PostLevel, TextOutput, ToolDoneEvent, ToolOutput, ToolStartEvent,
        TurnCompleteEvent,
    };
    use makima_config::UiConfig;
    use makima_lua::test_support::EventHandleTestExt;
    use makima_providers::ImageMediaType;
    use makima_storage::calls::{CallEnd, CallOp, CallStart};
    use serde_json::json;
    use test_case::test_case;

    const IMAGE_DATA: &str = "dGVzdA==";
    const EXPECTED_QUEUE_DELIVERY: &str = "a consumed queue item must carry its images";
    const USER_TEXT: &str = "look at this";
    const TASK_ID: &str = "call_t1";
    const REPLY_TEXT: &str = "i see it";

    #[test]
    fn fork_notes_render_without_cut_off_messages() {
        const NOTE: &str = "Files may differ. Existing tasks keep running.";
        let first = MakimaId::generate();
        let note = MakimaId::generate();
        let messages = vec![
            Message::user(USER_TEXT.into()),
            Message::observation(NOTE.into()),
        ];
        let notes = HashMap::from([(note, NOTE.to_owned())]);
        let (display, _) = history_to_display_with_notes(
            &messages,
            CallRows::finished(&empty_outputs()),
            &[],
            (&[first, note], &notes),
        );
        assert_eq!(display.len(), 3);
        assert_eq!(display[0].text, USER_TEXT);
        assert_eq!(display[1].role, DisplayRole::Done);
        assert_eq!(display[1].text, "Rewound from turn 2");
        assert_eq!(display[2].text, NOTE);
    }

    fn image() -> ImageSource {
        ImageSource::new(ImageMediaType::Png, Arc::from(IMAGE_DATA))
    }

    fn chat() -> Chat {
        Chat::new(
            "Main".into(),
            UiConfig::default(),
            makima_lua::LuaPort::disconnected_for_test(),
            Arc::new(InMemoryThemesProvider::bundled()),
        )
    }

    fn text_delta(chat: &mut Chat, text: &str) {
        if !text.is_empty() {
            chat.handle_event(
                AgentEvent::TextDelta {
                    text: text.to_string(),
                },
                None,
            );
        }
    }

    #[test_case(USER_TEXT, USER_TEXT ; "captioned")]
    #[test_case("", IMAGE_PLACEHOLDER ; "image_only")]
    fn history_delivers_images_without_synthetic_or_tool_attachments(text: &str, expected: &str) {
        let mut hidden = Message::synthetic(USER_TEXT.into());
        hidden.content.push(ContentBlock::Image { source: image() });
        let mut observation = Message::observation(USER_TEXT.into());
        observation
            .content
            .push(ContentBlock::Image { source: image() });
        let tool_result = Message {
            role: Role::User,
            content: vec![
                ContentBlock::ToolResult {
                    tool_use_id: TASK_ID.into(),
                    content: USER_TEXT.into(),
                    is_error: false,
                },
                ContentBlock::Image { source: image() },
            ],
            ..Default::default()
        };
        let assistant = Message {
            role: Role::Assistant,
            content: vec![ContentBlock::Image { source: image() }],
            ..Default::default()
        };
        let (display, _) = history_to_display(
            &[
                Message::user_with_images(text.into(), vec![image()]),
                hidden,
                observation,
                tool_result,
                assistant,
            ],
            &empty_outputs(),
            &[],
        );
        assert_eq!(display.len(), 2);
        assert_eq!(display[0].role, DisplayRole::User);
        assert_eq!(display[0].text, expected);
        assert_eq!(display[1].role, DisplayRole::Assistant);
        assert_eq!(display[1].text, IMAGE_PLACEHOLDER);
        for message in display {
            assert_eq!(message.images.len(), 1);
            assert_eq!(&*message.images[0].data, IMAGE_DATA);
        }
    }

    #[test]
    fn queued_user_images_reach_display() {
        let mut chat = chat();
        let result = chat.handle_event(
            AgentEvent::QueueItemConsumed {
                text: String::new(),
                images: vec![image()],
                mcp_startup_notice: None,
                already_displayed: false,
            },
            None,
        );
        let ChatEventResult::QueueItemConsumed { text, images, .. } = result else {
            panic!("{EXPECTED_QUEUE_DELIVERY}");
        };
        chat.show_user_message(text, images);
        let message = chat.message_at(0).unwrap();
        assert_eq!(message.role, DisplayRole::User);
        assert_eq!(message.text, IMAGE_PLACEHOLDER);
        assert_eq!(message.images.len(), 1);
        assert_eq!(&*message.images[0].data, IMAGE_DATA);
    }

    #[test_case("" ; "image_only")]
    #[test_case(REPLY_TEXT ; "streamed_text")]
    fn turn_complete_delivers_images_without_replaying_text(text: &str) {
        let mut chat = chat();
        text_delta(&mut chat, text);
        chat.handle_event(
            AgentEvent::TurnComplete(Box::new(TurnCompleteEvent {
                message: Message {
                    role: Role::Assistant,
                    content: vec![
                        ContentBlock::Text { text: text.into() },
                        ContentBlock::Image { source: image() },
                    ],
                    ..Default::default()
                },
                usage: Default::default(),
                model: crate::components::test_model().id,
                cost: None,
                context_size: None,
                context_window: 0,
            })),
            None,
        );
        let image_index = usize::from(!text.is_empty());
        assert_eq!(chat.message_count(), image_index + 1);
        if !text.is_empty() {
            assert_eq!(chat.message_at(0).unwrap().text, text);
            assert!(chat.message_at(0).unwrap().images.is_empty());
        }
        let message = chat.message_at(image_index).unwrap();
        assert_eq!(message.role, DisplayRole::Assistant);
        assert_eq!(message.text, IMAGE_PLACEHOLDER);
        assert_eq!(message.images.len(), 1);
        assert_eq!(&*message.images[0].data, IMAGE_DATA);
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

    fn empty_outputs() -> SavedCalls<ToolOutput> {
        SavedCalls::default()
    }

    #[test]
    fn tool_lifecycle() {
        let mut chat = Chat::new(
            "Main".into(),
            UiConfig::default(),
            makima_lua::LuaPort::disconnected_for_test(),
            Arc::new(InMemoryThemesProvider::bundled()),
        );
        chat.handle_event(tool_start("t1", "bash"), None);
        assert_eq!(chat.in_progress_count(), 1);

        chat.handle_event(
            tool_done("t1", "bash", ToolOutput::Plain("ok".into())),
            None,
        );
        assert_eq!(chat.in_progress_count(), 0);
    }

    #[test]
    fn plan_write_renders_file_content() {
        const PLAN: &str = "# My Plan\n\n- Step 1";
        let mut chat = Chat::new(
            "Main".into(),
            UiConfig::default(),
            makima_lua::LuaPort::disconnected_for_test(),
            Arc::new(InMemoryThemesProvider::bundled()),
        );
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
    fn plan_write_ignores_different_path() {
        let mut chat = Chat::new(
            "Main".into(),
            UiConfig::default(),
            makima_lua::LuaPort::disconnected_for_test(),
            Arc::new(InMemoryThemesProvider::bundled()),
        );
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
        let mut chat = Chat::new(
            "Main".into(),
            UiConfig::default(),
            makima_lua::LuaPort::disconnected_for_test(),
            Arc::new(InMemoryThemesProvider::bundled()),
        );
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

    #[test]
    fn history_skips_empty_text() {
        let msgs = vec![Message {
            role: Role::User,
            content: vec![ContentBlock::Text {
                text: String::new(),
            }],
            ..Default::default()
        }];
        assert!(
            history_to_display(&msgs, &empty_outputs(), &[])
                .0
                .is_empty()
        );
    }

    #[test_case(0, 0 ; "before_first_message")]
    #[test_case(1, 1 ; "between_messages")]
    #[test_case(2, 2 ; "after_last_message")]
    #[test_case(5, 0 ; "anchor_outside_active_context")]
    fn restored_post_lands_at_its_message_boundary(after_message: usize, expected_index: usize) {
        const POST_TEXT: &str = "reviewer started";
        let agent_id = AgentId::generate();
        let msgs = vec![
            Message::user(USER_TEXT.into()),
            Message {
                role: Role::Assistant,
                content: vec![ContentBlock::Text {
                    text: REPLY_TEXT.into(),
                }],
                ..Default::default()
            },
        ];
        let message_ids = vec![MakimaId::generate(), MakimaId::generate()];
        let post = StoredPost {
            agent: None,
            after_message: after_message.checked_sub(1).map(|index| {
                message_ids
                    .get(index)
                    .copied()
                    .unwrap_or_else(MakimaId::generate)
            }),
            post: Post {
                text: POST_TEXT.into(),
                level: PostLevel::Warn,
                agent: Some(agent_id.to_string()),
            },
        };
        let display = history_to_display_with_notes(
            &msgs,
            CallRows::finished(&empty_outputs()),
            &[&post],
            (&message_ids, &HashMap::new()),
        )
        .0;
        if after_message > message_ids.len() {
            assert_eq!(display.len(), 2);
            return;
        }
        assert_eq!(display.len(), 3);
        assert_eq!(
            display[expected_index].role,
            DisplayRole::Post(PostLevel::Warn)
        );
        assert_eq!(display[expected_index].text, POST_TEXT);
        assert_eq!(display[expected_index].agent_link, Some(agent_id));
    }

    #[test]
    fn restored_child_result_preserves_order_and_lookup() {
        const LABEL: &str = "reviewer";
        const TEXT: &str = "界";
        let agent_id = AgentId::generate();
        let turn_id = makima_agent::TurnId::generate();
        let reference = serde_json::json!({"truncated": true, "full_result": {"lookup": "retained turn result"}});
        let envelope = serde_json::json!({"kind": "child_result", "agent_id": agent_id.to_string(), "turn_id": turn_id.to_string(), "label": LABEL, "text": TEXT.repeat(COMPLETION_PREVIEW_CHARS + 1), "output": [reference]});
        let observation = Message {
            observation_source: Some(ObservationSource::ChildResult {
                agent_id: agent_id.to_string(),
                turn_id: turn_id.to_string(),
            }),
            ..Message::observation(format!("{DELIVERY_HEADER}\n{envelope}"))
        };
        let post = StoredPost {
            agent: None,
            after_message: Some(MakimaId::generate()),
            post: Post {
                text: REPLY_TEXT.into(),
                level: PostLevel::Warn,
                agent: None,
            },
        };
        let messages = [
            Message::user(USER_TEXT.into()),
            observation,
            Message::user(REPLY_TEXT.into()),
        ];
        let display = history_to_display_with_notes(
            &messages,
            CallRows::finished(&empty_outputs()),
            &[&post],
            (&[post.after_message.unwrap()], &HashMap::new()),
        )
        .0;
        assert_eq!(display.len(), 4);
        assert_eq!(display[0].text, USER_TEXT);
        assert_eq!(display[1].text, REPLY_TEXT);
        assert_eq!(display[2].role, DisplayRole::Done);
        assert_eq!(display[2].result_agent, Some(agent_id));
        assert!(!display[2].result_expanded);
        let full = &display[2].text;
        let preview = display[2].result_preview.as_ref().unwrap();
        let suffix = format!(
            "{COMPLETION_TRUNCATED}\n[Full result lookup: {reference}]\n[click to expand or collapse]\n[View child transcript]"
        );
        assert_eq!(
            *full,
            format!(
                "[Result from {LABEL}] {}{suffix}",
                TEXT.repeat(COMPLETION_PREVIEW_CHARS + 1)
            )
        );
        assert_eq!(
            *preview,
            format!(
                "[Result from {LABEL}] {}{suffix}",
                TEXT.repeat(COMPLETION_PREVIEW_CHARS)
            )
        );
        assert_eq!(display[3].text, REPLY_TEXT);
    }

    #[test_case("wrong_agent"; "mismatched_agent")]
    #[test_case("wrong_turn"; "mismatched_turn")]
    #[test_case("malformed"; "malformed_payload")]
    fn restored_child_result_rejects_untrusted_payload(case: &str) {
        let agent_id = AgentId::generate().to_string();
        let turn_id = makima_agent::TurnId::generate().to_string();
        let envelope = serde_json::json!({"kind": "child_result", "agent_id": if case == "wrong_agent" { "other" } else { &agent_id }, "turn_id": if case == "wrong_turn" { "other" } else { &turn_id }, "text": USER_TEXT});
        let payload = if case == "malformed" {
            "{".into()
        } else {
            envelope.to_string()
        };
        let observation = Message {
            observation_source: Some(ObservationSource::ChildResult { agent_id, turn_id }),
            ..Message::observation(format!("{DELIVERY_HEADER}\n{payload}"))
        };
        assert!(
            history_to_display(&[observation], &empty_outputs(), &[])
                .0
                .is_empty()
        );
    }

    #[test]
    fn history_hides_observations_but_keeps_the_reply() {
        let msgs = vec![
            Message::observation("build failed".into()),
            Message {
                role: Role::Assistant,
                content: vec![ContentBlock::Text {
                    text: "I will fix it".into(),
                }],
                ..Default::default()
            },
        ];
        let display = history_to_display(&msgs, &empty_outputs(), &[]).0;
        assert_eq!(display.len(), 1);
        assert_eq!(display[0].role, DisplayRole::Assistant);
        assert_eq!(display[0].text, "I will fix it");
    }

    fn tool_use_pair(
        tool: &str,
        input: serde_json::Value,
        result: &str,
        is_error: bool,
    ) -> Vec<Message> {
        vec![
            Message {
                role: Role::Assistant,
                content: vec![ContentBlock::tool_use("t1", tool, input)],
                ..Default::default()
            },
            Message {
                role: Role::User,
                content: vec![ContentBlock::ToolResult {
                    tool_use_id: "t1".into(),
                    content: result.into(),
                    is_error,
                }],
                ..Default::default()
            },
        ]
    }

    #[test_case(false, ToolStatus::Success ; "success")]
    #[test_case(true,  ToolStatus::Error   ; "error")]
    fn history_tool_result_status(is_error: bool, expected: ToolStatus) {
        let msgs = tool_use_pair(
            "bash",
            serde_json::json!({"command": "ls"}),
            "output",
            is_error,
        );
        let display = history_to_display(&msgs, &empty_outputs(), &[]).0;
        assert_eq!(display.len(), 1);
        assert!(matches!(&display[0].role, DisplayRole::Tool(t) if t.status == expected));
    }

    #[test]
    fn a_moved_bash_row_keeps_its_command_under_the_receipt() {
        const COMMAND: &str = "cargo test --all";
        const RECEIPT: &str =
            "Running in the background. Its result will arrive as a message when it finishes.";
        let mut chat = chat();
        let AgentEvent::ToolStart(mut start) = tool_start("t1", "bash") else {
            unreachable!()
        };
        start.summary = COMMAND.into();
        chat.handle_event(AgentEvent::ToolStart(start), None);
        chat.handle_event(
            tool_done("t1", "bash", ToolOutput::Plain(RECEIPT.into())),
            None,
        );

        let text = chat.last_message_text();
        assert!(
            text.contains(COMMAND),
            "the command stays on the row: {text}"
        );
        assert!(text.contains(RECEIPT), "the receipt is the body: {text}");
    }

    #[test]
    fn history_mixed_conversation() {
        let msgs = vec![
            Message::user("do something".into()),
            Message {
                role: Role::Assistant,
                content: vec![
                    ContentBlock::Text {
                        text: "Sure, let me help.".into(),
                    },
                    ContentBlock::tool_use("t1", "bash", serde_json::json!({"command": "echo hi"})),
                ],
                ..Default::default()
            },
            Message {
                role: Role::User,
                content: vec![ContentBlock::ToolResult {
                    tool_use_id: "t1".into(),
                    content: "hi".into(),
                    is_error: false,
                }],
                ..Default::default()
            },
            Message {
                role: Role::Assistant,
                content: vec![ContentBlock::Text {
                    text: "Done!".into(),
                }],
                ..Default::default()
            },
        ];
        let display = history_to_display(&msgs, &empty_outputs(), &[]).0;
        assert_eq!(display.len(), 4);
        assert_eq!(display[0].role, DisplayRole::User);
        assert_eq!(display[1].role, DisplayRole::Assistant);
        assert!(matches!(display[2].role, DisplayRole::Tool(_)));
        assert_eq!(display[3].role, DisplayRole::Assistant);
        assert_eq!(display[3].text, "Done!");
    }

    #[test]
    fn history_stored_output_variants_pass_through() {
        let variants: Vec<(&str, serde_json::Value, ToolOutput)> = vec![
            (
                "edit",
                serde_json::json!({"path": "a", "old_string": "x", "new_string": "y"}),
                ToolOutput::Diff {
                    path: "a".into(),
                    before: "x\n".into(),
                    after: "y\n".into(),
                    summary: "edited a".into(),
                },
            ),
            (
                "read",
                serde_json::json!({"path": "/src/main.rs"}),
                ToolOutput::ReadCode {
                    path: "/src/main.rs".into(),
                    start_line: 1,
                    lines: vec!["fn main() {}".into()],
                    total_lines: 1,
                    instructions: None,
                },
            ),
            (
                "grep",
                serde_json::json!({"pattern": "TODO"}),
                ToolOutput::GrepResult { entries: vec![] },
            ),
            (
                "todo_write",
                serde_json::json!({"todos": []}),
                ToolOutput::Plain("Todos cleared".into()),
            ),
        ];
        for (tool_name, input_json, output) in variants {
            let discriminant = std::mem::discriminant(&output);
            let msgs = tool_use_pair(tool_name, input_json, "ok", false);
            let mut outputs = empty_outputs();
            outputs.insert_output("t1", output);
            let display = history_to_display(&msgs, &outputs, &[]).0;
            assert_eq!(
                std::mem::discriminant(display[0].tool_output.as_deref().unwrap()),
                discriminant,
                "stored {tool_name} output should pass through"
            );
        }
    }

    #[test]
    fn history_bash_output_truncated() {
        let long_output = (0..200).map(|i| format!("line {i}")).collect::<Vec<_>>();
        let joined = long_output.join("\n");
        let msgs = tool_use_pair(
            "bash",
            serde_json::json!({"command": "cmd"}),
            &joined,
            false,
        );
        let display = history_to_display(&msgs, &empty_outputs(), &[]).0;
        let line_count = display[0].text.lines().count();
        assert!(
            line_count < long_output.len(),
            "output should be truncated, got {line_count} lines for {} input lines",
            long_output.len()
        );
    }
    #[test]
    fn history_no_stored_output_falls_back_to_plain_text() {
        let msgs = tool_use_pair(
            "read",
            serde_json::json!({"path": "/src/main.rs"}),
            "1: fn main() {}",
            false,
        );
        let display = history_to_display(&msgs, &empty_outputs(), &[]).0;
        let output = display[0].tool_output.as_deref().unwrap();
        assert_eq!(output.as_text(), "1: fn main() {}");
    }

    /// Its state holds the children that its plugin drew, which nothing reads.
    #[test]
    fn a_batch_from_an_older_version_shows_its_text() {
        const TEXT: &str = "## read\nfn main() {}\n\nAll 1 tools executed successfully.";
        let input = serde_json::json!({ "tool_calls": [{ "tool": "read", "path": "main.rs" }] });
        let msgs = tool_use_pair("batch", input, TEXT, false);
        let mut saved = empty_outputs();
        let state = serde_json::json!({ "children": [{ "tool": "read", "status": "success" }] });
        let output = TextOutput {
            state: Some(state),
            ..TEXT.into()
        };
        saved.insert_output("t1", ToolOutput::Plain(output));
        let display = history_to_display(&msgs, &saved, &[]).0;
        assert!(display[0].calls.is_empty());
        assert_eq!(display[0].tool_output.as_ref().unwrap().as_text(), TEXT);
        assert!(!display[0].cut_short);
    }

    /// A provider that counts its calls from zero in each message gets a suffix
    /// from the second one on, so each row has its own output and calls.
    #[test]
    fn calls_with_a_repeated_provider_id_keep_apart() {
        let mut msgs = Vec::new();
        let mut saved = empty_outputs();
        for id in ["call_0", "call_0-2"] {
            let mut pair = tool_use_pair("script", serde_json::json!({}), id, false);
            pair[0].content = vec![ContentBlock::tool_use(id, "script", serde_json::json!({}))];
            pair[1].content = vec![ContentBlock::ToolResult {
                tool_use_id: id.into(),
                content: id.into(),
                is_error: false,
            }];
            msgs.extend(pair);
            let child = format!("child of {id}");
            let open = |parent: Option<&str>| {
                CallOp::Opened(CallStart {
                    parent: parent.map(str::to_owned),
                    ..CallStart::default()
                })
            };
            saved.apply(id, open(None));
            saved.apply(&child, open(Some(id)));
            for ended in [id, &child] {
                let output = ToolOutput::Plain(format!("output of {ended}").into());
                saved.apply(ended, CallOp::Ended(CallEnd::of(output)));
            }
        }
        let display = history_to_display(&msgs, &saved, &[]).0;
        let said = |msg: &DisplayMessage| msg.tool_output.as_ref().unwrap().as_text();
        let rows: Vec<_> = display
            .iter()
            .map(|row| (said(row), row.calls.iter().map(said).collect::<Vec<_>>()))
            .collect();
        let expected = ["call_0", "call_0-2"].map(|id| {
            let calls = vec![format!("output of child of {id}")];
            (format!("output of {id}"), calls)
        });
        assert_eq!(rows, expected);
    }

    #[test]
    fn history_to_display_thinking_blocks() {
        let msgs = vec![Message {
            role: Role::Assistant,
            content: vec![
                ContentBlock::Thinking {
                    thinking: "reasoning".into(),
                    signature: None,
                },
                ContentBlock::Text {
                    text: "answer".into(),
                },
                ContentBlock::RedactedThinking { data: "x".into() },
            ],
            ..Default::default()
        }];
        let display = history_to_display(&msgs, &empty_outputs(), &[]).0;
        assert_eq!(display.len(), 2);
        assert_eq!(display[0].role, DisplayRole::Thinking);
        assert_eq!(display[0].text, "reasoning");
        assert_eq!(display[1].role, DisplayRole::Assistant);
    }

    #[test]
    fn history_to_display_splits_consecutive_thinking_blocks() {
        let msgs = vec![Message {
            role: Role::Assistant,
            content: vec![
                ContentBlock::Thinking {
                    thinking: "first".into(),
                    signature: None,
                },
                ContentBlock::Thinking {
                    thinking: "second".into(),
                    signature: None,
                },
                ContentBlock::Text {
                    text: "answer".into(),
                },
            ],
            ..Default::default()
        }];
        let display = history_to_display(&msgs, &empty_outputs(), &[]).0;
        assert_eq!(display.len(), 3);
        assert_eq!(display[0].role, DisplayRole::Thinking);
        assert_eq!(display[0].text, "first");
        assert_eq!(display[1].role, DisplayRole::Thinking);
        assert_eq!(display[1].text, "second");
        assert_eq!(display[2].role, DisplayRole::Assistant);
        assert_eq!(display[2].text, "answer");
    }

    const RESTORE_OUTPUT: &str = "rendered output";

    fn tool_msg_with_input(tool: &str) -> DisplayMessage {
        let mut msg = DisplayMessage::new(DisplayRole::User, String::new());
        msg.role = DisplayRole::Tool(Box::new(ToolRole {
            id: "t1".into(),
            status: ToolStatus::Success,
            name: tool.into(),
        }));
        msg.tool_raw_input = Some(Arc::new(serde_json::json!({ "q": tool })));
        msg.tool_output = Some(Arc::new(ToolOutput::Plain(RESTORE_OUTPUT.into())));
        msg
    }

    #[test_case(edit_output("a") ; "a_diff_for_its_header")]
    #[test_case(ToolOutput::Plain("edited a".into()) ; "text")]
    fn the_tool_draws_a_finished_call_again(output: ToolOutput) {
        let msgs = tool_use_pair(
            "edit",
            serde_json::json!({"path": "a", "old_string": "x", "new_string": "y"}),
            "edited a",
            false,
        );
        let mut outputs = empty_outputs();
        outputs.insert_output("t1", output);
        let (_, items) = history_to_display(&msgs, &outputs, &[]);
        assert_eq!(items, ["t1"]);
    }

    #[test]
    fn restore_item_for_returns_none_when_data_missing() {
        let plain = DisplayMessage::new(DisplayRole::Assistant, "hi".into());
        assert!(!is_drawn_by_tool(&plain));

        let mut no_input = tool_msg_with_input("bash");
        no_input.tool_raw_input = None;
        assert!(!is_drawn_by_tool(&no_input));

        let mut no_output = tool_msg_with_input("bash");
        no_output.tool_output = None;
        assert!(!is_drawn_by_tool(&no_output));
    }

    #[test]
    fn compaction_done_flushes_streaming_buffers() {
        let mut chat = Chat::new(
            "Main".into(),
            UiConfig::default(),
            makima_lua::LuaPort::disconnected_for_test(),
            Arc::new(InMemoryThemesProvider::bundled()),
        );

        chat.handle_event(
            AgentEvent::CompactionStarted {
                strategy: String::new(),
                context_size: 0,
                context_window: 0,
            },
            None,
        );
        assert_eq!(chat.message_count(), 1);

        chat.handle_event(
            AgentEvent::TextDelta {
                text: "summary".into(),
            },
            None,
        );
        chat.handle_event(
            AgentEvent::ThinkingDelta {
                text: "thinking".into(),
            },
            None,
        );
        assert!(!chat.streaming_text_is_empty());
        assert!(!chat.streaming_thinking_is_empty());

        chat.handle_event(
            AgentEvent::CompactionDone {
                status: CompactionStatus::Completed,
                context_size: None,
                summary: None,
                error: None,
                cost: None,
                reported: false,
            },
            None,
        );
        assert!(chat.streaming_text_is_empty());
        assert!(chat.streaming_thinking_is_empty());
        assert_eq!(chat.message_count(), 3);

        chat.handle_event(AgentEvent::TextDelta { text: "new".into() }, None);
        chat.flush();
        assert_eq!(chat.message_count(), 4);
        assert_eq!(chat.last_message_text(), "new");
    }

    #[test]
    fn chat_thinking_block_end_flushes_panel() {
        let mut chat = Chat::new(
            "Main".into(),
            UiConfig::default(),
            makima_lua::LuaPort::disconnected_for_test(),
            Arc::new(InMemoryThemesProvider::bundled()),
        );

        chat.handle_event(
            AgentEvent::ThinkingDelta {
                text: "first".into(),
            },
            None,
        );
        chat.handle_event(AgentEvent::ThinkingBlockEnd, None);
        chat.handle_event(
            AgentEvent::ThinkingDelta {
                text: "second".into(),
            },
            None,
        );
        chat.flush();

        assert_eq!(chat.message_count(), 2);
        assert_eq!(chat.last_message_text(), "second");
    }
}
