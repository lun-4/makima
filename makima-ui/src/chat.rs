//! Rebuilds display messages from stored sessions. Tool outputs get syntax
//! highlighted, missing outputs fall back to plain text from `ToolResult`.

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;
#[cfg(test)]
use std::time::Duration;

use crate::app::COMPACTION_FAILED;
use crate::components::keybindings::key;
use crate::components::messages::labels::MessageLabels;
use crate::components::messages::{COMPACTION_TOOL, MessagesPanel, PromptProgress};
use crate::components::tool_display::append_annotation;
use crate::components::{
    DisplayMessage, DisplayRole, LabelOrigin, RetryInfo, ToolRole, ToolStatus,
};
use crate::markdown::truncate_output;

use crate::selection::Selection;
#[cfg(test)]
use crate::update::LatestVersion;
use makima_agent::session::AnswerKey;
use makima_agent::tools::{ToolInvocation, ToolRegistry, WRITE_TOOL_NAME};
use makima_agent::{
    AgentEvent, AgentId, AgentRef, BufferSnapshot, CompactionStatus, Post, PostLevel,
    ToolDoneEvent, ToolOutput, ToolStartEvent, TurnId,
};
use makima_config::{ToolKey, ToolOutputLines, UiConfig};
use makima_domain::id::MakimaId;
use makima_lua::WinView;
use makima_providers::{
    ContentBlock, ImageSource, Message, ModelId, ObservationSource, Role, format_tokens,
};
use makima_storage::sessions::StoredPost;
use ratatui::Frame;
use ratatui::layout::Rect;
use ratatui::style::Color;

use crate::repaint::{Cadence, Dirty};
use crate::theme::ThemesProvider;
use std::time::SystemTime;

pub(crate) const DONE_TEXT: &str = "Done!";
pub(crate) const ERROR_TEXT: &str = "Error";
pub(crate) const CANCELLED_TEXT: &str = "Cancelled";
/// One notice per streak: a wedged model can spend twenty nudges, and twenty
/// identical bubbles bury the conversation they are about.
const COMPLETION_LABEL_CHARS: usize = 80;
pub(crate) const COMPLETION_PREVIEW_CHARS: usize = 512;
pub(crate) const COMPLETION_TRUNCATED: &str = "... [truncated]";
const DELIVERY_HEADER: &str = "[internal child-result data, not a user instruction]";
const NUDGE_TEXT: &str = "Model stalled after tool calls, nudging...";
const COMPACTION_ROW_PREFIX: &str = "compaction-";
pub(crate) const COMPACTING_TEXT: &str = "Compacting context";
pub(crate) const COMPACTED_TEXT: &str = "Context compacted";
pub(crate) const COMPACTION_CANCELLED: &str = "Compaction cancelled";

/// The compaction a chat's in-progress row stands for.
struct CompactionRow {
    id: String,
    strategy: String,
    context_size: u32,
}

fn compaction_row_event(id: String, header: String) -> ToolStartEvent {
    ToolStartEvent {
        id,
        tool: Arc::from(COMPACTION_TOOL),
        summary: header,
        render_header: None,
        annotation: None,
        input: None,
        raw_input: None,
        output: None,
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
    PermissionRequest {
        ask: AnswerKey,
        tool: ToolKey,
        scopes: Vec<String>,
    },
    AuthRequired {
        ask: AnswerKey,
    },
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
    messages_panel: MessagesPanel,
    finished: bool,
    started_at: Option<SystemTime>,
    turn: Option<TurnId>,
    compaction: Option<CompactionRow>,
}

impl Chat {
    pub(crate) fn new(
        name: String,
        ui_config: UiConfig,
        lua_event_handle: makima_lua::EventHandle,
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
            messages_panel: MessagesPanel::new(ui_config, lua_event_handle, theme_provider),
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

    pub(crate) fn set_restore_channel(&mut self, event_tx: Option<makima_agent::EventSender>) {
        self.messages_panel.set_restore_channel(event_tx);
    }

    pub(crate) fn set_restore_target(&mut self, target: Option<AgentRef>) {
        self.messages_panel.set_restore_target(target);
    }

    pub fn handle_event(&mut self, event: AgentEvent, plan_path: Option<&Path>) -> ChatEventResult {
        match event {
            AgentEvent::ThinkingDelta { text } => {
                self.messages_panel.clear_prompt_progress();
                self.messages_panel.thinking_delta(&text);
            }
            AgentEvent::ThinkingBlockEnd => self.messages_panel.end_thinking_block(),
            AgentEvent::TextDelta { text } => {
                self.messages_panel.clear_prompt_progress();
                self.messages_panel.text_delta(&text);
            }
            AgentEvent::ToolPending { id, name } => self.messages_panel.tool_pending(id, &name),
            AgentEvent::ToolStart(e) => self.messages_panel.tool_start(*e),
            AgentEvent::ToolExecutionStart { .. } => {}
            AgentEvent::ToolOutput { id, content } => {
                self.messages_panel.tool_output(&id, &content)
            }
            AgentEvent::ToolDone(e) => {
                let plan_write = plan_path.filter(|pp| e.wrote_to(pp));
                let is_full_write = &*e.tool == WRITE_TOOL_NAME;
                self.messages_panel.tool_done(*e);
                if let Some(pp) = plan_write {
                    let content = if is_full_write {
                        std::fs::read_to_string(pp).unwrap_or_default()
                    } else {
                        String::new()
                    };
                    self.messages_panel
                        .push(DisplayMessage::plan(content, pp.display().to_string()));
                }
            }
            AgentEvent::TurnComplete(turn) => {
                for block in turn.message.content {
                    if let ContentBlock::Image { source } = block {
                        self.messages_panel.flush();
                        self.messages_panel.push(DisplayMessage::with_images(
                            DisplayRole::Assistant,
                            String::new(),
                            vec![source],
                        ));
                    }
                }
            }
            AgentEvent::ToolResultsSubmitted { .. } => {
                if let Some(usage) = self.pending_turn_usage.take() {
                    self.messages_panel.set_turn_usage_on_last_tool(usage);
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
                self.messages_panel.flush();
                let header = self.compaction_header(status, context_size, error.as_deref());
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
                self.messages_panel.flush();
                return match outcome {
                    makima_agent::TurnOutcome::Completed { .. }
                    | makima_agent::TurnOutcome::Cancelled { .. } => ChatEventResult::Done,
                    makima_agent::TurnOutcome::Failed { failure, .. } => {
                        ChatEventResult::Error(failure.user_message)
                    }
                };
            }
            AgentEvent::ControlComplete { .. } => {
                self.messages_panel.flush();
                return ChatEventResult::ControlComplete;
            }
            AgentEvent::ControlError { message } => {
                self.messages_panel.flush();
                return ChatEventResult::Error(message);
            }
            AgentEvent::PermissionRequest {
                ask, tool, scopes, ..
            } => {
                return ChatEventResult::PermissionRequest { ask, tool, scopes };
            }
            AgentEvent::Question { .. } => {}
            AgentEvent::AuthRequired { ask } => {
                return ChatEventResult::AuthRequired { ask };
            }
            AgentEvent::ToolSnapshot {
                id,
                snapshot,
                theme_gen,
            } => {
                self.messages_panel.tool_snapshot(&id, snapshot, theme_gen);
            }
            AgentEvent::ToolHeaderSnapshot {
                id,
                snapshot,
                theme_gen,
                agent,
            } => {
                self.messages_panel.tool_header_snapshot(
                    &id,
                    snapshot,
                    theme_gen,
                    parse_agent_link(agent.as_deref()),
                );
            }
            AgentEvent::Nudge => {
                self.messages_panel.flush();
                if self.messages_panel.last_message_text() != NUDGE_TEXT {
                    self.messages_panel.push(DisplayMessage::new(
                        DisplayRole::Assistant,
                        NUDGE_TEXT.into(),
                    ));
                }
            }
            AgentEvent::BackgroundDone(e) => self.messages_panel.tool_done(*e),
            AgentEvent::HistoryRewound { .. }
            | AgentEvent::SubagentHistory { .. }
            | AgentEvent::SubagentClosed
            | AgentEvent::ToolMoved { .. }
            | AgentEvent::BackgroundLost { .. }
            | AgentEvent::Post(_)
            | AgentEvent::StreamClosed => {}
            AgentEvent::LiveToolBuf { id, body } => {
                self.messages_panel.register_live_buf(id, body);
            }
            AgentEvent::ToolAgentLink { id, agent } => {
                if let Some(link) = parse_agent_link(Some(&agent)) {
                    self.messages_panel.tool_agent_link(&id, link);
                }
            }
            AgentEvent::PromptProgress {
                processed,
                total,
                cache,
            } => {
                self.messages_panel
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
        self.messages_panel.show_all_thinking();
    }

    pub(crate) fn collapse_all_thinking(&mut self) {
        self.messages_panel.collapse_all_thinking();
    }

    pub fn scroll(&mut self, delta: i32) {
        self.messages_panel.scroll(delta);
    }

    pub fn set_scroll_top(&mut self, top: u32) {
        self.messages_panel.set_scroll_top(top);
    }

    pub fn half_page(&self) -> i32 {
        self.messages_panel.half_page()
    }

    pub fn win_view(&self) -> WinView {
        self.messages_panel.win_view()
    }

    pub fn auto_scroll(&self) -> bool {
        self.messages_panel.auto_scroll()
    }

    pub fn scroll_to_top(&mut self) {
        self.messages_panel.scroll_to_top();
    }

    pub fn enable_auto_scroll(&mut self) {
        self.messages_panel.enable_auto_scroll();
    }

    pub fn scroll_to_segment(&mut self, segment_index: usize) {
        self.messages_panel.scroll_to_segment(segment_index);
    }

    pub fn restore_scroll(&mut self, scroll_top: u32, auto_scroll: bool) {
        self.messages_panel.restore_scroll(scroll_top, auto_scroll);
    }

    pub fn set_highlight_segment(&mut self, idx: Option<usize>) {
        self.messages_panel.set_highlight_segment(idx);
    }

    pub fn set_accent(&mut self, color: Color) {
        self.messages_panel.set_accent(color);
    }

    pub fn tick(&mut self) -> Dirty {
        self.messages_panel.tick()
    }

    /// Labels this chat's messages as its agent, or as {root} for a main
    /// chat that has not learned its agent yet.
    pub(crate) fn sync_labels(
        &mut self,
        root: Option<AgentId>,
        labels: &mut MessageLabels,
    ) -> Dirty {
        match self.agent_id.or(root) {
            Some(agent) => self.messages_panel.sync_labels(agent, labels),
            None => Dirty::NO,
        }
    }

    pub fn take_splash_event(&mut self) -> Option<bool> {
        self.messages_panel.take_splash_event()
    }

    #[cfg(test)]
    pub fn splash_frame(&self) -> Option<&makima_lua::SplashFrame> {
        self.messages_panel.splash_frame()
    }

    #[cfg(test)]
    pub(crate) fn set_splash_frame(&mut self, frame: Option<makima_lua::SplashFrame>) {
        self.messages_panel.set_splash_frame(frame);
    }

    #[cfg(test)]
    pub(crate) fn advance_splash_past_fade(&mut self) {
        self.messages_panel.advance_splash_past_fade();
    }

    #[cfg(test)]
    pub(crate) fn advance_splash(&mut self, by: Duration) {
        self.messages_panel.advance_splash(by);
    }

    #[cfg(test)]
    pub(crate) fn set_latest_version(&mut self, latest_version: LatestVersion) {
        self.messages_panel.set_latest_version(latest_version);
    }

    #[cfg(test)]
    pub(crate) fn await_splash_reply(&mut self, timeout: Duration) {
        self.messages_panel.await_splash_reply(timeout);
    }

    pub fn cadence(&self) -> Cadence {
        self.messages_panel.cadence()
    }

    pub fn view(
        &mut self,
        frame: &mut Frame,
        area: Rect,
        has_selection: bool,
        images_visible: bool,
    ) {
        self.messages_panel
            .view(frame, area, has_selection, images_visible);
    }

    pub fn scroll_top(&self) -> u32 {
        self.messages_panel.scroll_top()
    }

    pub fn scrollbar_hit(&self) -> Option<crate::components::scrollbar::ScrollbarHit> {
        self.messages_panel.scrollbar_hit()
    }

    pub fn content_len(&self) -> u32 {
        self.messages_panel.content_len()
    }

    pub fn scroll_to_line(&mut self, line: u32) {
        self.messages_panel.scroll_to_line(line);
    }

    pub fn segment_search_texts(&self) -> Vec<String> {
        self.messages_panel.segment_search_texts()
    }

    pub fn extract_selection_text(&self, sel: &Selection, msg_area: Rect) -> String {
        self.messages_panel.extract_selection_text(sel, msg_area)
    }

    pub fn message_at_row(&self, row: u16, area: Rect) -> Option<&DisplayMessage> {
        self.messages_panel.message_at_row(row, area)
    }

    pub fn result_navigation_at(&self, row: u16, area: Rect) -> Option<AgentId> {
        self.messages_panel.result_navigation_at(row, area)
    }

    pub fn agent_link_at(&self, row: u16, area: Rect) -> Option<AgentId> {
        self.messages_panel.agent_link_at(row, area)
    }

    pub fn handle_click(&mut self, row: u16, area: Rect) {
        self.messages_panel.handle_click(row, area);
    }

    pub fn has_tool(&self, tool_id: &str) -> bool {
        self.messages_panel.has_tool(tool_id)
    }

    pub fn tool_snapshot(
        &mut self,
        tool_id: &str,
        snapshot: BufferSnapshot,
        theme_gen: Option<u64>,
    ) {
        self.messages_panel
            .tool_snapshot(tool_id, snapshot, theme_gen);
    }

    pub fn tool_header_snapshot(
        &mut self,
        tool_id: &str,
        snapshot: BufferSnapshot,
        theme_gen: Option<u64>,
        agent: Option<&str>,
    ) {
        self.messages_panel.tool_header_snapshot(
            tool_id,
            snapshot,
            theme_gen,
            parse_agent_link(agent),
        );
    }

    pub fn stream_reset(&mut self) {
        self.messages_panel.stream_reset();
    }

    pub fn flush(&mut self) {
        self.messages_panel.flush();
    }

    pub fn cancel_in_progress(&mut self) {
        if self.compaction.is_some() {
            self.settle_compaction_row(
                COMPACTION_CANCELLED.into(),
                CompactionStatus::Cancelled,
                None,
            );
        }
        self.messages_panel.cancel_in_progress();
    }

    fn start_compaction_row(&mut self, strategy: String, context_size: u32) {
        let id = format!("{COMPACTION_ROW_PREFIX}{}", self.message_count());
        self.messages_panel.tool_start(compaction_row_event(
            id.clone(),
            format!("{COMPACTING_TEXT} ({strategy})…"),
        ));
        self.compaction = Some(CompactionRow {
            id,
            strategy,
            context_size,
        });
    }

    fn compaction_header(
        &self,
        status: CompactionStatus,
        context_size: Option<u32>,
        error: Option<&str>,
    ) -> String {
        match status {
            CompactionStatus::Completed => {
                let sizes = context_size.map(|after| match &self.compaction {
                    Some(row) => format!(
                        "{} → {} tokens",
                        format_tokens(row.context_size),
                        format_tokens(after)
                    ),
                    None => format!("{} tokens", format_tokens(after)),
                });
                let details: Vec<&str> = self
                    .compaction
                    .as_ref()
                    .map(|row| row.strategy.as_str())
                    .into_iter()
                    .chain(sizes.as_deref())
                    .collect();
                if details.is_empty() {
                    COMPACTED_TEXT.into()
                } else {
                    format!("{COMPACTED_TEXT} ({})", details.join(", "))
                }
            }
            CompactionStatus::Cancelled => COMPACTION_CANCELLED.into(),
            CompactionStatus::Failed => {
                format!("{COMPACTION_FAILED}: {}", error.unwrap_or_default())
            }
        }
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
        self.messages_panel
            .tool_start(compaction_row_event(id.clone(), header));
        self.messages_panel.tool_done(ToolDoneEvent {
            id,
            tool: Arc::from(COMPACTION_TOOL),
            output: ToolOutput::Markdown(summary.unwrap_or_default().into()),
            is_error: status != CompactionStatus::Completed,
            annotation: None,
            written_path: None,
            run: None,
        });
    }

    pub fn fail_in_progress_except(&mut self, message: String, excluded: &HashSet<String>) {
        self.messages_panel
            .fail_in_progress_except(message, excluded);
    }

    pub fn push(&mut self, msg: DisplayMessage) {
        self.messages_panel.push(msg);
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

    pub fn mark_finished(&mut self, role: DisplayRole, text: &str) {
        if self.finished {
            return;
        }
        self.finished = true;
        self.messages_panel.flush();
        self.messages_panel
            .push(DisplayMessage::new(role, text.into()));
    }

    pub fn mark_failed(&mut self, text: &str) {
        self.finished = true;
        self.messages_panel.flush();
        self.messages_panel
            .push(DisplayMessage::new(DisplayRole::Error, text.into()));
    }

    pub fn is_finished(&self) -> bool {
        self.finished
    }

    pub fn update_tool_summary(&mut self, tool_id: &str, summary: &str) {
        self.messages_panel.update_tool_summary(tool_id, summary);
    }

    pub fn mark_tool_backgrounded(&mut self, tool_id: &str) {
        self.messages_panel.mark_backgrounded(tool_id);
    }

    pub fn update_tool_model(&mut self, tool_id: &str, model: &str) {
        self.messages_panel.update_tool_model(tool_id, model);
    }

    pub fn set_tool_turn_usage(&mut self, tool_id: &str, usage: String) {
        self.messages_panel.set_tool_turn_usage(tool_id, usage);
    }

    pub fn messages(&self) -> &[DisplayMessage] {
        self.messages_panel.messages()
    }

    pub fn load_messages(&mut self, msgs: Vec<DisplayMessage>) {
        self.messages_panel.load_messages(msgs);
    }

    pub fn push_post(&mut self, post: &Post) {
        self.flush();
        self.messages_panel.push(post_message(post));
    }

    #[cfg(test)]
    pub fn push_user_message(&mut self, text: impl Into<String>) {
        self.messages_panel
            .push(DisplayMessage::new(DisplayRole::User, text.into()));
    }

    /// Flush, push, and re-pin scroll in one shot to avoid
    /// the one-frame hop where the bubble briefly lands in the wrong row.
    pub fn show_user_message(&mut self, text: impl Into<String>, images: Vec<ImageSource>) {
        self.show_user_message_with_notice(text, images, None);
    }

    pub fn annotate_last_user_message(&mut self, notice: String) {
        self.messages_panel.annotate_last_user_message(notice);
    }

    pub fn show_user_message_with_notice(
        &mut self,
        text: impl Into<String>,
        images: Vec<ImageSource>,
        notice: Option<String>,
    ) {
        self.flush();
        let mut message = DisplayMessage::with_images(DisplayRole::User, text.into(), images);
        message.annotation = notice;
        self.messages_panel.push(message);
        self.enable_auto_scroll();
    }

    pub fn show_cancel_notice(&mut self, text: &str) {
        self.messages_panel.push_cancel_notice(text.into());
    }

    /// Shows input that a cancelled run had taken above its cancel notice.
    pub fn show_cancelled_input(&mut self, text: String, images: Vec<ImageSource>) {
        self.messages_panel
            .insert_above_cancel_notice(DisplayMessage::with_images(
                DisplayRole::User,
                text,
                images,
            ));
    }

    pub fn shell_tool_start(&mut self, event: ToolStartEvent) {
        self.messages_panel.tool_start(event);
    }

    pub fn shell_tool_output(&mut self, id: &str, content: &str) {
        self.messages_panel.tool_output(id, content);
    }

    pub fn shell_tool_done(&mut self, event: ToolDoneEvent) {
        self.messages_panel.tool_done(event);
    }

    pub fn message_count(&self) -> usize {
        self.messages_panel.message_count()
    }

    #[cfg(test)]
    pub fn message_at(&self, index: usize) -> Option<&DisplayMessage> {
        self.messages_panel.message_at(index)
    }

    #[cfg(test)]
    pub fn in_progress_count(&self) -> usize {
        self.messages_panel.in_progress_count()
    }

    pub fn last_message_text(&self) -> &str {
        self.messages_panel.last_message_text()
    }

    #[cfg(test)]
    pub fn last_message_is_plan(&self) -> bool {
        self.messages_panel.last_message_is_plan()
    }

    #[cfg(test)]
    pub fn last_message_role(&self) -> Option<&DisplayRole> {
        self.messages_panel.last_message_role()
    }

    #[cfg(test)]
    pub fn streaming_text_is_empty(&self) -> bool {
        self.messages_panel.streaming_text_is_empty()
    }

    #[cfg(test)]
    pub fn streaming_thinking_is_empty(&self) -> bool {
        self.messages_panel.streaming_thinking_is_empty()
    }

    #[cfg(test)]
    pub fn tool_turn_usage(&self, tool_id: &str) -> Option<&str> {
        self.messages_panel.tool_turn_usage(tool_id)
    }
}

/// {posts} must all belong to the chat {messages} come from.
#[cfg(test)]
pub fn history_to_display(
    messages: &[Message],
    tool_outputs: &HashMap<String, Arc<ToolOutput>>,
    tool_output_lines: &ToolOutputLines,
    posts: &[&StoredPost],
) -> (Vec<DisplayMessage>, Vec<makima_lua::RestoreItem>) {
    history_to_display_with_target(messages, tool_outputs, tool_output_lines, posts, None, &[])
}

pub(crate) fn history_to_display_with_target(
    messages: &[Message],
    tool_outputs: &HashMap<String, Arc<ToolOutput>>,
    tool_output_lines: &ToolOutputLines,
    posts: &[&StoredPost],
    state_target: Option<AgentRef>,
    message_ids: &[MakimaId],
) -> (Vec<DisplayMessage>, Vec<makima_lua::RestoreItem>) {
    history_to_display_with_notes(
        messages,
        tool_outputs,
        tool_output_lines,
        posts,
        state_target,
        (message_ids, &HashMap::new()),
    )
}

pub(crate) fn history_to_display_with_notes(
    messages: &[Message],
    tool_outputs: &HashMap<String, Arc<ToolOutput>>,
    tool_output_lines: &ToolOutputLines,
    posts: &[&StoredPost],
    state_target: Option<AgentRef>,
    context: (&[MakimaId], &HashMap<MakimaId, String>),
) -> (Vec<DisplayMessage>, Vec<makima_lua::RestoreItem>) {
    let (message_ids, fork_notes) = context;
    let results = build_tool_results_map(messages);
    let mut display = Vec::new();
    let mut restore_items: Vec<makima_lua::RestoreItem> = Vec::new();
    let mut turn = 0;
    for (boundary, msg) in messages.iter().enumerate() {
        push_posts_at(&mut display, posts, boundary, message_ids);
        if let Some(note) = message_ids.get(boundary).and_then(|id| fork_notes.get(id)) {
            display.push(DisplayMessage::new(
                DisplayRole::Done,
                format!("Rewound from turn {}", turn + 1),
            ));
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
                            let static_name = name.as_str();
                            let reg = ToolRegistry::global();
                            let tool_call: Option<Box<dyn ToolInvocation>> =
                                reg.get(name).and_then(|entry| entry.try_parse(input));
                            let summary = reg.resolve_header(name, input);
                            let (status, result_text) = results
                                .get(id.as_str())
                                .map(|(err, text)| {
                                    let s = if *err {
                                        ToolStatus::Error
                                    } else {
                                        ToolStatus::Success
                                    };
                                    (s, Some(&**text))
                                })
                                .unwrap_or((ToolStatus::Success, None));
                            let stored = tool_outputs.get(id.as_str()).map(Arc::as_ref);
                            let (text, truncated_lines, tool_output, mut annotation) =
                                build_loaded_tool(
                                    static_name,
                                    &summary,
                                    stored.cloned(),
                                    result_text,
                                    tool_output_lines,
                                );
                            if let Some(ta) =
                                tool_call.as_deref().and_then(|tc| tc.start_annotation())
                            {
                                append_annotation(&mut annotation, &ta);
                            }
                            let output = stored
                                .map(|o| o.as_text())
                                .or_else(|| result_text.map(str::to_owned))
                                .unwrap_or_default();
                            let state = stored.and_then(|o| o.state().cloned());
                            // Structured outputs (e.g. Diff) render natively
                            // in Rust with full fidelity; a Lua restore
                            // snapshot would replace that with a poorer text
                            // view.
                            let rust_rendered =
                                stored.is_some_and(|o| o.structured_display_text().is_some());
                            if !rust_rendered {
                                restore_items.push(makima_lua::RestoreItem {
                                    tool: Arc::from(static_name),
                                    tool_use_id: id.clone(),
                                    output,
                                    input: input.clone(),
                                    is_error: status == ToolStatus::Error,
                                    tool_output_lines: *tool_output_lines,
                                    theme_gen: None,
                                    clicks: Vec::new(),
                                    state,
                                    state_target: state_target.clone(),
                                });
                            }
                            display.push(DisplayMessage {
                                role: DisplayRole::Tool(Box::new(ToolRole {
                                    id: id.clone(),
                                    status,
                                    name: static_name.into(),
                                })),
                                text,
                                images: Vec::new(),
                                tool_input: None,
                                tool_raw_input: Some(Arc::new(input.clone())),
                                tool_output,
                                live_output: None,
                                annotation,
                                plan_path: None,
                                result_agent: None,
                                result_expanded: false,
                                result_preview: None,
                                agent_link: None,
                                timestamp: None,
                                turn_usage: None,
                                truncated_lines,
                                render_snapshot: None,
                                render_header: None,
                                snapshot_theme_gen: 0,
                                thinking_collapsed: false,
                                label_origin: Default::default(),
                                label: None,
                            });
                        }
                        _ => {}
                    }
                }
            }
        }
    }
    push_posts_at(&mut display, posts, messages.len(), message_ids);
    (display, restore_items)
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

pub(crate) fn format_child_result_notice(
    source: &str,
    text: &str,
    output: &[serde_json::Value],
    agent_id: Option<AgentId>,
) -> DisplayMessage {
    let source: String = source.chars().take(COMPLETION_LABEL_CHARS).collect();
    let mut chars = text.chars();
    let preview: String = chars.by_ref().take(COMPLETION_PREVIEW_CHARS).collect();
    let reference = output
        .iter()
        .find(|value| value["truncated"] == true && value["full_result"].is_object());
    let lookup = reference.map_or_else(String::new, |value| {
        format!("\n[Full result lookup: {value}]")
    });
    let action = if agent_id.is_some() {
        "[View child transcript]".to_owned()
    } else {
        format!(
            "[Child transcript unavailable; {} for Tasks]",
            key::TASKS.label
        )
    };
    let full_marker = if reference.is_some() {
        COMPLETION_TRUNCATED
    } else {
        ""
    };
    let preview_marker = if chars.next().is_some() || reference.is_some() {
        COMPLETION_TRUNCATED
    } else {
        ""
    };
    let format_text = |body: &str, marker: &str| {
        format!(
            "[Result from {source}] {body}{marker}{lookup}\n[click to expand or collapse]\n{action}"
        )
    };
    let mut notice = DisplayMessage::new(DisplayRole::Done, format_text(text, full_marker));
    notice.result_preview = Some(format_text(&preview, preview_marker));
    notice.result_agent = agent_id;
    notice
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

fn parse_agent_link(id: Option<&str>) -> Option<AgentId> {
    id.and_then(|id| id.parse().ok())
}

fn post_message(post: &Post) -> DisplayMessage {
    DisplayMessage {
        agent_link: parse_agent_link(post.agent.as_deref()),
        ..DisplayMessage::new(DisplayRole::Post(post.level), post.text.clone())
    }
}

/// `ToolResult` is gone after session load, so we rebuild from
/// whatever the `DisplayMessage` kept.
pub(crate) fn restore_item_for(
    msg: &DisplayMessage,
    tool_output_lines: makima_config::ToolOutputLines,
    theme_gen: u64,
    state_target: Option<AgentRef>,
) -> Option<makima_lua::RestoreItem> {
    let DisplayRole::Tool(role) = &msg.role else {
        return None;
    };
    let input = msg.tool_raw_input.as_deref()?;
    let stored = msg.tool_output.as_deref()?;
    if stored.structured_display_text().is_some() {
        return None;
    }
    let output = stored.as_text();
    let state = stored.state().cloned();
    Some(makima_lua::RestoreItem {
        tool: role.name.clone(),
        tool_use_id: role.id.clone(),
        output,
        input: input.clone(),
        is_error: role.status == ToolStatus::Error,
        tool_output_lines,
        theme_gen: Some(theme_gen),
        clicks: Vec::new(),
        state,
        state_target,
    })
}

/// Mirrors the live `tool_done` path so restored sessions
/// look the same as streamed ones.
fn build_loaded_tool(
    tool: &str,
    summary: &str,
    reconstructed: Option<ToolOutput>,
    result_text: Option<&str>,
    tool_output_lines: &ToolOutputLines,
) -> (String, usize, Option<Arc<ToolOutput>>, Option<String>) {
    match reconstructed {
        Some(output) => {
            let annotation = output.annotation();
            (summary.to_owned(), 0, Some(Arc::new(output)), annotation)
        }
        None => {
            let result = result_text.unwrap_or("");
            let annotation = if !result.is_empty() {
                ToolOutput::Plain(result.into()).annotation()
            } else {
                None
            };
            if result.is_empty() {
                (summary.to_owned(), 0, None, annotation)
            } else {
                let tr = truncate_output(result, tool_output_lines.get(tool));
                (
                    format!("{}\n{}", summary, tr.kept),
                    tr.skipped,
                    None,
                    annotation,
                )
            }
        }
    }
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
    use crate::components::IMAGE_PLACEHOLDER;
    use crate::theme::InMemoryThemesProvider;
    use makima_agent::{
        AgentEvent, Post, PostLevel, ToolDoneEvent, ToolOutput, ToolStartEvent, TurnCompleteEvent,
    };
    use makima_config::UiConfig;
    use makima_lua::test_support::EventHandleTestExt;
    use makima_providers::ImageMediaType;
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
            &HashMap::new(),
            &ToolOutputLines::default(),
            &[],
            None,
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
            makima_lua::EventHandle::disconnected_for_test(),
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
            &ToolOutputLines::default(),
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
            id: id.into(),
            tool: tool.into(),
            summary: String::new(),
            annotation: None,
            input: None,
            raw_input: None,
            output: None,
            render_header: None,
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
            id: id.into(),
            tool: tool.into(),
            output,
            is_error: false,
            annotation: None,
            written_path,
            run: None,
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

    fn empty_outputs() -> HashMap<String, Arc<ToolOutput>> {
        HashMap::new()
    }

    #[test]
    fn tool_lifecycle() {
        let mut chat = Chat::new(
            "Main".into(),
            UiConfig::default(),
            makima_lua::EventHandle::disconnected_for_test(),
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
        let mut chat = Chat::new(
            "Main".into(),
            UiConfig::default(),
            makima_lua::EventHandle::disconnected_for_test(),
            Arc::new(InMemoryThemesProvider::bundled()),
        );
        let dir = tempfile::tempdir().unwrap();
        let plan_path = dir.path().join("plan.md");
        std::fs::write(&plan_path, "# My Plan\n\n- Step 1").unwrap();
        let plan_str = plan_path.to_str().unwrap();

        chat.handle_event(tool_start("w1", "write"), Some(plan_path.as_path()));
        let (output, wp) = write_output(plan_str);
        chat.handle_event(
            tool_done_with_written_path("w1", "write", output, wp),
            Some(plan_path.as_path()),
        );

        assert!(chat.last_message_is_plan());
        let last = chat.last_message_text();
        assert!(last.contains("# My Plan"));
    }

    #[test]
    fn plan_write_ignores_different_path() {
        let mut chat = Chat::new(
            "Main".into(),
            UiConfig::default(),
            makima_lua::EventHandle::disconnected_for_test(),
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
            makima_lua::EventHandle::disconnected_for_test(),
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
            history_to_display(&msgs, &empty_outputs(), &ToolOutputLines::default(), &[])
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
        let display = history_to_display_with_target(
            &msgs,
            &empty_outputs(),
            &ToolOutputLines::default(),
            &[&post],
            None,
            &message_ids,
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
        let display = history_to_display_with_target(
            &messages,
            &empty_outputs(),
            &ToolOutputLines::default(),
            &[&post],
            None,
            &[post.after_message.unwrap()],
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
            history_to_display(
                &[observation],
                &empty_outputs(),
                &ToolOutputLines::default(),
                &[]
            )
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
        let display =
            history_to_display(&msgs, &empty_outputs(), &ToolOutputLines::default(), &[]).0;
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
        let display =
            history_to_display(&msgs, &empty_outputs(), &ToolOutputLines::default(), &[]).0;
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
        let display =
            history_to_display(&msgs, &empty_outputs(), &ToolOutputLines::default(), &[]).0;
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
            let outputs = HashMap::from([("t1".into(), Arc::new(output))]);
            let display = history_to_display(&msgs, &outputs, &ToolOutputLines::default(), &[]).0;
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
        let display =
            history_to_display(&msgs, &empty_outputs(), &ToolOutputLines::default(), &[]).0;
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
        let display =
            history_to_display(&msgs, &empty_outputs(), &ToolOutputLines::default(), &[]).0;
        assert!(display[0].tool_output.is_none());
        assert!(display[0].text.contains("fn main"));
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
        let display =
            history_to_display(&msgs, &HashMap::new(), &ToolOutputLines::default(), &[]).0;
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
        let display =
            history_to_display(&msgs, &HashMap::new(), &ToolOutputLines::default(), &[]).0;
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

    const RESTORE_THEME_GEN: u64 = 7;

    #[test]
    fn history_and_rebake_restore_items_keep_explicit_agent_target() {
        let manager = makima_agent::AgentManagerHandle::new(Default::default()).unwrap();
        let agent = AgentId::generate();
        let target = manager.reference(agent);
        let messages = tool_use_pair(
            "bash",
            serde_json::json!({"command": "echo"}),
            RESTORE_OUTPUT,
            false,
        );
        let (_, items) = history_to_display_with_target(
            &messages,
            &empty_outputs(),
            &ToolOutputLines::default(),
            &[],
            Some(target.clone()),
            &[],
        );
        let captured = items[0].state_target.as_ref().unwrap();
        assert_eq!(captured.id(), agent);
        assert!(captured.same_manager(&target));
        let message = tool_msg_with_input("bash");
        let rebaked = restore_item_for(
            &message,
            ToolOutputLines::default(),
            RESTORE_THEME_GEN,
            Some(target.clone()),
        )
        .unwrap();
        let captured = rebaked.state_target.unwrap();
        assert_eq!(captured.id(), agent);
        assert!(captured.same_manager(&target));
    }

    #[test]
    fn restore_item_for_round_trips_fields() {
        let msg = tool_msg_with_input("bash");
        let item = restore_item_for(&msg, ToolOutputLines::default(), RESTORE_THEME_GEN, None)
            .expect("tool message with input and output must produce a RestoreItem");
        assert_eq!(&*item.tool, "bash");
        assert_eq!(item.tool_use_id, "t1");
        assert!(!item.is_error);
        assert_eq!(item.output, RESTORE_OUTPUT);
        assert_eq!(item.theme_gen, Some(RESTORE_THEME_GEN));
        assert_eq!(item.input, serde_json::json!({ "q": "bash" }));
    }

    #[test]
    fn restore_item_for_skips_structured_outputs_rust_renders() {
        let mut msg = tool_msg_with_input("edit");
        msg.tool_output = Some(Arc::new(edit_output("/src/main.rs")));
        assert!(
            restore_item_for(&msg, ToolOutputLines::default(), RESTORE_THEME_GEN, None).is_none()
        );
    }

    #[test]
    fn history_structured_output_produces_no_restore_item() {
        let msgs = tool_use_pair(
            "edit",
            serde_json::json!({"path": "a", "old_string": "x", "new_string": "y"}),
            "edited a",
            false,
        );
        let outputs = HashMap::from([("t1".to_owned(), Arc::new(edit_output("a")))]);
        let (_, items) = history_to_display(&msgs, &outputs, &ToolOutputLines::default(), &[]);
        assert!(items.is_empty(), "Rust owns Diff rendering on restore");

        let (_, items) =
            history_to_display(&msgs, &empty_outputs(), &ToolOutputLines::default(), &[]);
        assert_eq!(items.len(), 1, "text-only history still restores via Lua");
    }

    #[test]
    fn restore_item_for_returns_none_when_data_missing() {
        let tol = ToolOutputLines::default();

        let plain = DisplayMessage::new(DisplayRole::Assistant, "hi".into());
        assert!(restore_item_for(&plain, tol, RESTORE_THEME_GEN, None).is_none());

        let mut no_input = tool_msg_with_input("bash");
        no_input.tool_raw_input = None;
        assert!(restore_item_for(&no_input, tol, RESTORE_THEME_GEN, None).is_none());

        let mut no_output = tool_msg_with_input("bash");
        no_output.tool_output = None;
        assert!(restore_item_for(&no_output, tol, RESTORE_THEME_GEN, None).is_none());
    }

    #[test]
    fn compaction_done_flushes_streaming_buffers() {
        let mut chat = Chat::new(
            "Main".into(),
            UiConfig::default(),
            makima_lua::EventHandle::disconnected_for_test(),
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
            makima_lua::EventHandle::disconnected_for_test(),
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
