mod mark;
mod references;
mod render;
mod rows;
mod segment;
mod selection;
#[cfg(test)]
mod tests;

use self::mark::{GUTTER, Marks, content_area};
use self::render::{Decor, RenderCursor};
use self::rows::Row;
pub(crate) use self::segment::RowName;
use self::segment::{Anchor, Segment, SegmentCache};

use super::tool_display::{
    RenderCtx, RoleStyle, ToolLines, append_background_hint, append_right_info, assistant_style,
    build_instructions_lines, build_steps_line, build_tool_lines, done_style, error_style,
    instructions_search_text, post_style, search_text_for, system_note_style, thinking_indicator,
    thinking_style, truncate_to_header, user_style,
};
use super::{
    AGENT_LINK, DisplayMessage, DisplayRole, IMAGE_PLACEHOLDER, ToolStatus, code_view::SectionFlags,
};
use crate::animation::spinner_str;
use crate::call_rows::is_drawn_by_tool;
use crate::components::{event_rows, keybindings};
use crate::markdown::{hr_line, plain_lines, text_to_lines, truncate_output};
use crate::render_worker::RenderWorker;
use crate::selection::Selection;
use crate::splash::{ColorTransition, Splash};
use crate::terminal_image;
use crate::theme::{self, ThemesProvider};
use crate::update::LatestVersion;
use makima_client::view::Reference;
use makima_config::{DEFAULT_THINKING_LINES, ToolOutputLines, UiConfig};
use makima_storage::version;
use ratatui_image::picker::Picker;

use std::borrow::Cow;
#[cfg(test)]
use std::cell::RefCell;
use std::collections::{HashMap, HashSet, VecDeque};
use std::iter;
use std::mem;
use std::ops::Range;
use std::slice;
use std::sync::Arc;
#[cfg(test)]
use std::time::Duration;
use std::time::Instant;

use super::scrollbar::{ScrollbarHit, render_vertical_scrollbar};
use super::streaming_content::StreamingContent;
use makima_agent::{
    AgentId, BufferSnapshot, ImageSource, InstructionBlock, NO_FILES_FOUND, SharedBuf,
    ToolDoneEvent, ToolOutput, ToolStartEvent,
};
use makima_lua::SplashLines;
use makima_lua::{
    BodySink, BuiltinAction, KeymapSnapshot, LuaPort, RestoreBatch, SplashFeed, ToolBodyRequest,
    ToolClickRequest, WARM_TOOL_CAP, WinView,
};

use ratatui::Frame;
use ratatui::layout::Rect;

use crate::repaint::{Cadence, Dirty};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use tracing::warn;

const REFLOW_MARGIN_VIEWPORTS: u32 = 1;
/// How far outside the drawn range an image keeps its encoded protocol.
const IMAGE_KEEP_MARGIN_SEGMENTS: usize = 8;
/// Names the row of a running compaction: the agent runs it, not a call
/// Ctrl+B could move to the background.
pub(crate) const COMPACTION_TOOL: &str = "compact";

#[derive(Clone, Copy)]
pub struct PromptProgress {
    pub processed: u32,
    pub total: u32,
    pub cache: u32,
}

/// Which half of a tool row a snapshot replaces; a header carries its link.
enum SnapshotPart {
    Body,
    Header(Option<AgentId>),
}

/// Where the view stood, to return to after rows opened or closed around it.
#[derive(Default)]
pub struct ScrollPlace {
    top: u32,
    /// Missing on text that still streams, which is no row yet.
    anchor: Option<Anchor>,
    auto_scroll: bool,
}

/// The splash as the worker draws it for this panel.
struct ShownSplash {
    feed: SplashFeed,
    area: Rect,
    /// Its first frame is still on the way.
    awaited: bool,
}

#[derive(Clone, Copy)]
struct CallPlace {
    message: usize,
    /// If the message itself made it: how many calls it made before, also those that have no row any more.
    before: Option<usize>,
}

impl CallPlace {
    /// Which of these `calls` the call {id} is, if it still is where it was put. `before` were made earlier.
    fn among(&self, before: usize, calls: &[DisplayMessage], id: &str) -> Option<usize> {
        let place = self.before?.checked_sub(before)?;
        let call = calls.get(place)?;
        (call.role.tool_id() == Some(id)).then_some(place)
    }
}

pub struct MessagesPanel {
    pub messages: Vec<DisplayMessage>,
    /// Where a call was put last, by the call. It may have moved since.
    owners: HashMap<String, CallPlace>,
    pub streaming_thinking: StreamingContent,
    pub streaming_text: StreamingContent,
    started_at: Instant,
    scroll_top: u32,
    auto_scroll: bool,
    viewport_height: u16,
    /// Columns the text wraps to, without the gutter and the scrollbar.
    viewport_width: u16,
    cache: SegmentCache,
    /// The segments of the last frame.
    drawn: Range<usize>,
    last_total_lines: u32,
    scrollbar_hit: Option<ScrollbarHit>,
    hl_worker: RenderWorker,
    image_picker: Option<Picker>,
    inline_images: bool,
    image_generation: u64,
    provider: Arc<dyn ThemesProvider>,
    theme_generation: u64,
    /// The keymap that hints in the rows were drawn with.
    keymap: Arc<KeymapSnapshot>,
    highlight_row: Option<RowName>,
    idle_splash: Splash,
    accent: ColorTransition,
    expanded_rows: HashMap<RowName, SectionFlags>,
    /// The steps that show more than their header, and the lists of steps that
    /// show their calls.
    open_rows: HashSet<RowName>,
    /// Calls the user already moved, so their running row drops the hint.
    backgrounded_tools: HashSet<String>,
    /// Per-tool log of post-completion click rows, replayed on restore.
    lua_clicks: HashMap<String, Vec<usize>>,
    live_bufs: HashMap<String, Arc<SharedBuf>>,
    /// Bufs of finished tools we keep polling so clicks on the host's warm
    /// copy stay visible. Purely local: the host falls back to a fresh body,
    /// so we never track what it keeps warm.
    watched_bufs: VecDeque<(String, Arc<SharedBuf>)>,
    tool_output_lines: ToolOutputLines,
    /// Without one, whoever has the panel hears of clicks and brings bodies.
    lua_event_handle: Option<LuaPort>,
    body_sink: Option<BodySink>,
    /// Whose chat this is, for the host to find its tool calls.
    restore_agent: Option<AgentId>,
    copy_markdown: bool,
    powerline_arrows: bool,
    thinking_lines: i64,
    default_thinking_collapsed: bool,
    thinking_collapsed: bool,
    streaming_thinking_height: u32,
    latest_version: LatestVersion,
    /// The latest version the Lua store knows of, `None` until it got the
    /// first one, so the splash never shows a blank version.
    seeded_latest: Option<Option<&'static str>>,
    shown_splash: Option<ShownSplash>,
    /// Whether the idle splash is currently shown; transitions queue a
    /// `SplashShown`/`SplashHidden` event for the app to fire.
    splash_shown: bool,
    pending_splash_event: Option<bool>,
    /// Where the splash was last drawn, empty while it is off screen.
    last_splash_area: Rect,
    /// One re-bake per tool per generation; `snapshot_theme_gen`
    /// only bumps when colors actually land.
    rebake_requested: HashMap<String, u64>,
    prompt_progress: Option<PromptProgress>,
    /// The calls whose bodies were asked for, whether anybody was there or not.
    #[cfg(test)]
    pub asked_bodies: RefCell<Vec<String>>,
    /// How many messages were put into the panel, those that it had before included.
    #[cfg(test)]
    pub put: usize,
}

/// A structured output like a diff is drawn here with full fidelity, and a plugin would replace it
/// with less.
fn is_drawn_here(call: &DisplayMessage) -> bool {
    let output = call.tool_output.as_ref();
    output.is_some_and(|output| output.structured_display_text().is_some())
}

impl MessagesPanel {
    pub fn new(
        ui_config: UiConfig,
        lua_event_handle: impl Into<Option<LuaPort>>,
        provider: Arc<dyn ThemesProvider>,
    ) -> Self {
        let thinking = thinking_style();
        let assistant = assistant_style();
        let ms = ui_config.typewriter_ms_per_char;
        let theme_generation = provider.generation();
        Self {
            messages: Vec::new(),
            owners: HashMap::new(),
            streaming_thinking: StreamingContent::new(
                thinking.prefix,
                thinking.text_style,
                thinking.prefix_style,
                ms,
            ),
            streaming_text: StreamingContent::new(
                assistant.prefix,
                assistant.text_style,
                assistant.prefix_style,
                ms,
            ),
            started_at: Instant::now(),
            scroll_top: u32::MAX,
            auto_scroll: true,
            viewport_height: 24,
            viewport_width: crossterm::terminal::size()
                .map_or(80, |(w, _)| w.saturating_sub(1 + GUTTER)),
            cache: SegmentCache::new(),
            drawn: 0..0,
            last_total_lines: 0,
            scrollbar_hit: None,
            hl_worker: RenderWorker::new(),
            image_picker: terminal_image::picker(ui_config.inline_images),
            inline_images: ui_config.inline_images,
            image_generation: terminal_image::generation(),
            provider,
            theme_generation,
            keymap: keybindings::live(),
            highlight_row: None,
            idle_splash: Splash::new(ui_config.splash_animation),
            accent: ColorTransition::new(theme::current().mode_build),
            expanded_rows: HashMap::new(),
            open_rows: HashSet::new(),
            backgrounded_tools: HashSet::new(),
            lua_clicks: HashMap::new(),
            live_bufs: HashMap::new(),
            watched_bufs: VecDeque::new(),
            tool_output_lines: ui_config.tool_output_lines,
            lua_event_handle: lua_event_handle.into(),
            body_sink: None,
            restore_agent: None,
            copy_markdown: ui_config.copy_markdown,
            powerline_arrows: ui_config.powerline_arrows,
            thinking_lines: ui_config.thinking_lines,
            default_thinking_collapsed: ui_config.thinking_lines != -1,
            thinking_collapsed: ui_config.thinking_lines != -1,
            streaming_thinking_height: 0,
            latest_version: LatestVersion::default(),
            seeded_latest: None,
            shown_splash: None,
            splash_shown: false,
            pending_splash_event: None,
            last_splash_area: Rect::default(),
            rebake_requested: HashMap::new(),
            prompt_progress: None,
            #[cfg(test)]
            asked_bodies: RefCell::default(),
            #[cfg(test)]
            put: 0,
        }
    }

    pub fn set_body_sink(&mut self, sink: Option<BodySink>) {
        self.body_sink = sink;
    }

    pub(crate) fn set_restore_agent(&mut self, agent: Option<AgentId>) {
        self.restore_agent = agent;
    }

    pub fn push(&mut self, mut msg: DisplayMessage) {
        if matches!(msg.role, DisplayRole::Thinking) {
            msg.thinking_collapsed = self.default_thinking_collapsed;
        }
        #[cfg(test)]
        {
            self.put += 1;
        }
        own(&msg, self.messages.len(), &mut self.owners);
        self.messages.push(msg);
    }

    pub fn annotate_last_user_message(&mut self, annotation: String) {
        if let Some(message) = self
            .messages
            .iter_mut()
            .rev()
            .find(|message| message.role == DisplayRole::User)
        {
            message.annotation = Some(annotation);
            self.cache.clear();
        }
    }

    /// Puts {msgs} in place of everything from {from} on. What the user
    /// unfolded stays so, and calls that are among them keep their bodies.
    pub fn rewrite(&mut self, from: usize, msgs: Vec<DisplayMessage>) {
        let mut before = HashMap::new();
        let mut changed = Vec::new();
        if from < self.messages.len() {
            for msg in self.messages.split_off(from) {
                disown(&msg, &mut self.owners);
                match msg.role.tool_id().map(str::to_owned) {
                    Some(id) => drop(before.insert(id, msg)),
                    None if self.is_changed(&msg) => changed.push(msg),
                    None => {}
                }
            }
            self.cache.cut(from);
        }
        for mut msg in msgs {
            if let Some(known) = msg.role.tool_id().and_then(|id| before.remove(id)) {
                keep_drawn(known, &mut msg);
            }
            let is_it = |it: &DisplayMessage| it.role == msg.role && it.text == msg.text;
            let known = changed.iter().position(is_it).map(|at| changed.remove(at));
            if let Some(known) = &known {
                msg.annotation = msg.annotation.take().or(known.annotation.clone());
                msg.result_expanded = known.result_expanded;
            }
            self.push(msg);
            if let Some(known) = known.filter(|it| it.role == DisplayRole::Thinking) {
                self.fold_thought(self.messages.len() - 1, known.thinking_collapsed);
            }
        }
    }

    /// Whether the user opened or closed it, or somebody noted something beside it. No conversation has
    /// that.
    fn is_changed(&self, msg: &DisplayMessage) -> bool {
        match msg.role {
            DisplayRole::Thinking => msg.thinking_collapsed != self.default_thinking_collapsed,
            DisplayRole::User => msg.annotation.is_some(),
            _ => msg.result_expanded,
        }
    }

    pub fn fold_thought(&mut self, index: usize, is_folded: bool) {
        if let Some(msg) = self.messages.get_mut(index) {
            msg.thinking_collapsed = is_folded;
            self.redraw(&RowName::Message(index));
        }
    }

    /// Whoever wrote the message at {index} is called this now.
    pub fn set_label(&mut self, index: usize, label: Option<Arc<str>>) {
        if let Some(msg) = self.messages.get_mut(index) {
            msg.label = label;
            self.cache.mark_stale(index);
        }
    }

    /// How plugins draw the intent tokens in the message at {index}.
    pub fn set_references(&mut self, index: usize, references: Vec<Reference>) {
        if let Some(msg) = self.messages.get_mut(index) {
            msg.references = references;
            self.cache.mark_stale(index);
        }
    }

    /// As a click on it does.
    #[cfg(test)]
    pub fn open_written_thought(&mut self) {
        self.thinking_collapsed = false;
    }

    /// Whether the thought that is written is folded, if the user changed that. The next one is as usual.
    pub fn take_thought_fold(&mut self) -> Option<bool> {
        let usual = self.default_thinking_collapsed;
        let is_folded = mem::replace(&mut self.thinking_collapsed, usual);
        Some(is_folded).filter(|it| *it != usual && !self.streaming_thinking.is_empty())
    }

    /// The call as it stands now, with those that it made. What was drawn of them stays.
    pub fn replace_call(&mut self, mut call: DisplayMessage) {
        let Some(id) = call.role.tool_id().map(str::to_owned) else {
            return;
        };
        let Some(known) = self.find_call_mut(&id) else {
            return;
        };
        let mut before = Vec::new();
        name_calls(&known.calls, &mut before);
        let nothing = DisplayMessage::new(DisplayRole::Done, String::new());
        keep_drawn(mem::replace(known, nothing), &mut call);
        let mut after = Vec::new();
        name_calls(&call.calls, &mut after);
        *known = call;
        if let Some((message, _)) = self.place_of(&id) {
            let msg = &self.messages[message];
            own(msg, message, &mut self.owners);
        }
        self.redraw_call(&id);
        for (made, _) in after.iter().filter(|made| !before.contains(made)) {
            self.redraw_call(made);
        }
    }

    /// As [`Self::replace_call`], for one that runs and may have made hundreds of calls. `made` are those that
    /// are not as they were: each takes the place of the one that is there, or comes behind all of them. After
    /// that, the oldest `dropped` go.
    pub fn change_call(
        &mut self,
        mut call: DisplayMessage,
        made: Vec<DisplayMessage>,
        dropped: usize,
    ) {
        let Some(id) = call.role.tool_id().map(str::to_owned) else {
            return;
        };
        let Some((message, _)) = self.place_of(&id) else {
            return;
        };
        let is_outermost = self.messages[message].role.tool_id() == Some(&*id);
        let Some(known) = find_call_mut(slice::from_mut(&mut self.messages[message]), &id) else {
            return;
        };
        let before = known.calls_before;
        let mut calls = mem::take(&mut known.calls);
        let nothing = DisplayMessage::new(DisplayRole::Done, String::new());
        keep_drawn(mem::replace(known, nothing), &mut call);
        let mut changed = Vec::new();
        for mut made in made {
            let Some(made_id) = made.role.tool_id().map(str::to_owned) else {
                continue;
            };
            let place = self.owners.get(&made_id);
            let place = place.and_then(|place| place.among(before, &calls, &made_id));
            let is_it = |it: &DisplayMessage| it.role.tool_id() == Some(&*made_id);
            let place = match place.or_else(|| calls.iter().rposition(is_it)) {
                Some(place) => {
                    let nothing = DisplayMessage::new(DisplayRole::Done, String::new());
                    keep_drawn(mem::replace(&mut calls[place], nothing), &mut made);
                    calls[place] = made;
                    place
                }
                None => {
                    calls.push(made);
                    calls.len() - 1
                }
            };
            let place = CallPlace {
                message,
                before: is_outermost.then_some(before + place),
            };
            self.owners.insert(made_id.clone(), place);
            changed.push(made_id);
        }
        for gone in calls.drain(..dropped.min(calls.len())) {
            disown(&gone, &mut self.owners);
        }
        call.calls = calls;
        *known = call;
        self.redraw_call(&id);
        for made in changed {
            self.redraw_call(&made);
        }
    }

    /// What the call says, for one that has nothing drawn.
    pub fn set_output(&mut self, tool_id: &str, text: Option<String>) {
        let output = text.map(|text| Arc::new(ToolOutput::Plain(text.into())));
        self.update_tool(tool_id, |msg| {
            if output.is_some() {
                truncate_to_header(&mut msg.text);
            }
            msg.tool_output = output;
        });
    }

    pub fn set_images(&mut self, index: usize, images: Vec<ImageSource>) {
        if let Some(msg) = self.messages.get_mut(index) {
            msg.images = images;
            self.cache.clear();
        }
    }

    /// The calls that the last frame drew.
    pub fn drawn_calls(&self) -> impl Iterator<Item = &str> {
        let segments = self.cache.segments().get(self.drawn.clone());
        let segments = segments.unwrap_or_default().iter();
        segments.filter_map(|segment| match segment.name.as_ref()? {
            RowName::Call(id) => Some(id.as_str()),
            _ => None,
        })
    }

    /// The call at {row}, and the line of its body, which counts from 1.
    pub fn call_at(&self, row: u16, area: Rect) -> Option<(&str, Option<usize>)> {
        let (_, segment, start) = self.segment_at(row, area)?;
        let RowName::Call(call) = segment.name.as_ref()? else {
            return None;
        };
        let row = self.doc_row(row, area) - start;
        let line = segment.source_line_at(row, self.viewport_width);
        let line = line.map_or(0, |line| segment.buf_row(line));
        Some((call, (line > 0).then_some(line)))
    }

    pub fn messages(&self) -> &[DisplayMessage] {
        &self.messages
    }

    pub fn load_messages(&mut self, mut msgs: Vec<DisplayMessage>) {
        for msg in &mut msgs {
            if matches!(msg.role, DisplayRole::Thinking) {
                msg.thinking_collapsed = self.default_thinking_collapsed;
            }
        }
        self.messages = msgs;
        self.owners.clear();
        self.cache.clear();
        self.expanded_rows.clear();
        self.open_rows.clear();
        self.backgrounded_tools.clear();
        self.lua_clicks.clear();
        self.live_bufs.clear();
        self.watched_bufs.clear();
        self.rebake_requested.clear();
        self.highlight_row = None;
        self.thinking_collapsed = self.default_thinking_collapsed;
        for msg in &mut self.messages {
            watch_running(msg, &mut self.live_bufs, &mut self.backgrounded_tools);
        }
    }

    pub fn show_all_thinking(&mut self) {
        self.set_all_thinking_collapsed(false);
    }

    pub fn collapse_all_thinking(&mut self) {
        self.set_all_thinking_collapsed(true);
    }

    fn set_all_thinking_collapsed(&mut self, collapsed: bool) {
        self.default_thinking_collapsed = collapsed;
        self.thinking_collapsed = collapsed;
        for msg in &mut self.messages {
            if matches!(msg.role, DisplayRole::Thinking) {
                msg.thinking_collapsed = collapsed;
            }
        }
        self.cache.clear();
    }

    pub fn tool_output(&mut self, tool_id: &str, content: &str) {
        let output_lines = self.tool_output_lines;
        let Some(msg) = self.find_call_mut(tool_id) else {
            return;
        };
        let tool_name = msg.role.tool_name().unwrap_or("");
        truncate_to_header(&mut msg.text);
        let truncated = truncate_output(content, output_lines.get(tool_name));
        msg.truncated_lines = truncated.skipped;
        msg.text.push('\n');
        msg.text.push_str(&truncated.kept);
        msg.live_output = Some(content.to_owned());
        self.redraw_call(tool_id);
    }

    /// Whether the row has what the worker knows of its call.
    pub fn knows_call(&self, tool_id: &str) -> bool {
        self.find_call(tool_id)
            .is_some_and(|msg| msg.tool_raw_input.is_some())
    }

    /// Those of which there is more than what the conversation says.
    pub fn known_calls(&self) -> HashSet<&str> {
        let mut known = HashSet::new();
        collect_known(&self.messages, &mut known);
        known
    }

    /// As [`Self::know_calls`], for a few that other calls made.
    pub fn know_made(&mut self, known: Vec<(String, DisplayMessage)>) {
        for (id, mut row) in known {
            let Some(msg) = self.find_call_mut(&id) else {
                continue;
            };
            let (body, is_backgrounded) = (row.live_body.take(), row.backgrounded);
            know(msg, row);
            if let Some(body) = &body {
                msg.render_snapshot = Some(BufferSnapshot::from_arc(body.read()));
            }
            if is_backgrounded {
                self.backgrounded_tools.insert(id.clone());
            }
            self.live_bufs.extend(body.map(|body| (id.clone(), body)));
            if self.cache.msg_count() > 0 {
                self.redraw_call(&id);
            }
        }
    }

    /// {known} has another row for each of these calls. Those here keep what they say and how far they got.
    /// A long session brings many at once, so this looks for all of them in one pass.
    pub fn know_calls(&mut self, mut known: HashMap<String, DisplayMessage>) {
        let mut found = Vec::new();
        take_known(&mut self.messages, &mut known, &mut found);
        for KnownCall {
            id,
            body,
            is_backgrounded,
        } in found
        {
            if is_backgrounded {
                self.backgrounded_tools.insert(id.clone());
            }
            self.live_bufs.extend(body.map(|body| (id.clone(), body)));
            if self.cache.msg_count() > 0 {
                self.redraw_call(&id);
            }
        }
    }

    /// The event for a call that has its row by other ways.
    pub fn started(&mut self, event: ToolStartEvent) {
        self.update_tool(&event.call.id, |msg| {
            msg.tool_input = event.input.map(Arc::new);
            msg.tool_raw_input = event.raw_input.map(Arc::new);
            msg.tool_output = event.output.map(Arc::new);
            msg.render_header = event.render_header;
        });
    }

    /// As [`Self::started`].
    pub fn ended(&mut self, event: ToolDoneEvent) {
        self.retire_live_buf(&event.call.id);
        self.backgrounded_tools.remove(&event.call.id);
        self.update_tool(&event.call.id, |msg| {
            truncate_to_header(&mut msg.text);
            let nothing_found =
                matches!(&event.output, ToolOutput::GrepResult { entries } if entries.is_empty());
            if nothing_found {
                msg.text = format!("{}\n{NO_FILES_FOUND}", msg.text);
            }
            msg.annotation = msg.annotation.take().or(event.output.annotation());
            msg.tool_output = Some(Arc::new(event.output));
            msg.cut_short = event.cut_short;
        });
    }

    pub fn mark_backgrounded(&mut self, tool_id: &str) {
        self.backgrounded_tools.insert(tool_id.to_owned());
        self.redraw_call(tool_id);
    }

    pub fn has_tool(&self, tool_id: &str) -> bool {
        self.current_snapshot_gen(tool_id).is_some()
    }

    pub fn tool_snapshot(
        &mut self,
        tool_id: &str,
        snapshot: BufferSnapshot,
        theme_gen: Option<u64>,
    ) {
        self.store_snapshot(tool_id, snapshot, SnapshotPart::Body, theme_gen);
    }

    /// The call shows its plain output from here on.
    pub fn clear_tool_body(&mut self, tool_id: &str) {
        self.live_bufs.remove(tool_id);
        self.stop_watching(tool_id);
        self.update_tool(tool_id, |msg| {
            msg.render_snapshot = None;
        });
    }

    pub fn tool_header_snapshot(
        &mut self,
        tool_id: &str,
        snapshot: BufferSnapshot,
        theme_gen: Option<u64>,
        link: Option<AgentId>,
    ) {
        self.store_snapshot(tool_id, snapshot, SnapshotPart::Header(link), theme_gen);
    }

    pub fn tool_agent_link(&mut self, tool_id: &str, link: AgentId) {
        let Some(msg) = self.find_call_mut(tool_id) else {
            return;
        };
        msg.agent_link = Some(link);
        self.redraw_call(tool_id);
    }

    fn update_tool(&mut self, tool_id: &str, update_msg: impl FnOnce(&mut DisplayMessage)) {
        let Some(msg) = self.find_call_mut(tool_id) else {
            return;
        };
        update_msg(msg);
        self.redraw_call(tool_id);
    }

    /// Fails the calls of a turn that ended without waiting for them.
    pub fn fail_in_progress_except(&mut self, message: String, excluded: &HashSet<String>) {
        for (id, tool) in self.running_in_turn() {
            if !excluded.contains(&id) {
                self.stop_call(&id);
                self.ended(ToolDoneEvent::failed(id, tool, message.clone()));
            }
        }
    }

    /// Stops the calls of a turn that was cancelled.
    pub fn cancel_in_progress(&mut self) {
        for (id, _) in self.running_in_turn() {
            self.stop_call(&id);
        }
    }

    /// Stops every call, those in the background too, as closing an agent does.
    pub fn stop_all_calls(&mut self) {
        for (id, _) in self.running().collect::<Vec<_>>() {
            self.stop_call(&id);
        }
    }

    /// The outermost calls that run. What they made ends with them.
    fn running(&self) -> impl Iterator<Item = (String, Arc<str>)> {
        self.messages.iter().filter_map(|msg| match &msg.role {
            DisplayRole::Tool(tool) if tool.status == ToolStatus::InProgress => {
                Some((tool.id.clone(), Arc::clone(&tool.name)))
            }
            _ => None,
        })
    }

    /// A call that moved to the background left its turn, and goes on after it.
    fn running_in_turn(&self) -> Vec<(String, Arc<str>)> {
        self.running()
            .filter(|(id, _)| !self.backgrounded_tools.contains(id))
            .collect()
    }

    fn stop_call(&mut self, id: &str) {
        self.end_calls_under(id);
        self.fail_row(id);
    }

    /// The end of a call can come before that of those it made, when the events
    /// of a turn that was cancelled are dropped.
    fn end_calls_under(&mut self, id: &str) {
        let mut running = Vec::new();
        if let Some(msg) = self.find_call(id) {
            collect_running(&msg.calls, &mut running);
        }
        for id in &running {
            self.fail_row(id);
        }
    }

    fn fail_row(&mut self, id: &str) {
        if let Some(DisplayRole::Tool(tool)) = self.find_call_mut(id).map(|msg| &mut msg.role) {
            tool.status = ToolStatus::Error;
        }
        // The stale-run_id filter can drop the end of this call, so retire its
        // live buf here: keeps it clickable via the warm path and stops it being
        // polled forever.
        self.retire_live_buf(id);
        self.redraw_call(id);
    }

    pub fn in_progress_count(&self) -> usize {
        self.messages
            .iter()
            .filter(
                |m| matches!(&m.role, DisplayRole::Tool(t) if t.status == ToolStatus::InProgress),
            )
            .count()
    }

    #[cfg(test)]
    pub fn toggle_expansion(&mut self, row: &RowName) -> bool {
        let Some(seg) = self.cache.find(row).and_then(|index| self.cache.get(index)) else {
            return false;
        };
        let exp = self.expansion(row);
        if !seg.truncation.any() && !exp.any() {
            return false;
        }
        let entry = self.expanded_rows.entry(row.clone()).or_default();
        entry.script = !entry.script;
        entry.output = !entry.output;
        self.redraw(row);
        true
    }

    pub fn message_count(&self) -> usize {
        self.messages.len()
    }

    #[cfg(test)]
    pub fn message_at(&self, index: usize) -> Option<&DisplayMessage> {
        self.messages.get(index)
    }

    /// The most recent message's text. Empty when no message yet.
    #[cfg(test)]
    pub fn last_message_text(&self) -> &str {
        self.messages.last().map_or("", |msg| &msg.text)
    }

    /// The same for the row of `/tasks`. Of a call it is what stands in its header, wherever that is: what is below
    /// comes and goes, and with it there is no room for either.
    pub fn last_snippet(&self) -> Cow<'_, str> {
        let Some(last) = self.messages.last() else {
            return Cow::Borrowed("");
        };
        let Some(tool) = last.role.tool_name() else {
            return Cow::Borrowed(&last.text);
        };
        let in_text = last.text.lines().next().filter(|line| !line.is_empty());
        let header =
            || Some(last.render_header.as_ref()?.first_line_text()).filter(|it| !it.is_empty());
        let in_text = in_text.map(Cow::Borrowed);
        in_text
            .or_else(|| header().map(Cow::Owned))
            .unwrap_or(Cow::Borrowed(tool))
    }

    #[cfg(test)]
    pub fn last_message_is_plan(&self) -> bool {
        self.messages.last().is_some_and(|m| m.plan_path.is_some())
    }

    #[cfg(test)]
    pub fn last_message_role(&self) -> Option<&DisplayRole> {
        self.messages.last().map(|m| &m.role)
    }

    #[cfg(test)]
    pub fn rebake_requested_gen(&self, tool_id: &str) -> Option<u64> {
        self.rebake_requested.get(tool_id).copied()
    }

    #[cfg(test)]
    pub fn snapshot_gen_of(&self, tool_id: &str) -> Option<u64> {
        self.current_snapshot_gen(tool_id)
    }

    #[cfg(test)]
    pub fn streaming_text_is_empty(&self) -> bool {
        self.streaming_text.is_empty()
    }

    #[cfg(test)]
    pub fn streaming_thinking_is_empty(&self) -> bool {
        self.streaming_thinking.is_empty()
    }

    #[cfg(test)]
    pub fn tool_turn_usage(&self, tool_id: &str) -> Option<&str> {
        self.messages.iter().rev().find_map(|msg| match &msg.role {
            DisplayRole::Tool(tool) if tool.id == tool_id => msg.turn_usage.as_deref(),
            _ => None,
        })
    }

    pub fn set_prompt_progress(&mut self, progress: Option<PromptProgress>) {
        self.prompt_progress = progress;
    }

    pub fn clear_prompt_progress(&mut self) {
        self.prompt_progress = None;
    }

    pub fn flush(&mut self) {
        self.flush_thinking();
        self.prompt_progress = None;
        if !self.streaming_text.is_empty() {
            self.messages.push(DisplayMessage {
                label: Some(Arc::clone(self.streaming_text.prefix())),
                ..DisplayMessage::new(DisplayRole::Assistant, self.streaming_text.take_all())
            });
        }
    }

    pub fn scroll(&mut self, delta: i32) {
        self.set_scroll_top(self.scroll_top.saturating_sub_signed(delta));
    }

    /// Always unpins, and the next `view` re-pins if this lands on the
    /// bottom line.
    pub fn set_scroll_top(&mut self, top: u32) {
        self.scroll_top = top.min(self.max_scroll());
        self.auto_scroll = false;
    }

    /// Goes to line {top}, as far as there is one when it is drawn next.
    pub fn return_to_line(&mut self, top: u32) {
        self.scroll_top = top;
        self.auto_scroll = false;
    }

    pub fn auto_scroll(&self) -> bool {
        self.auto_scroll
    }

    pub fn scroll_to_top(&mut self) {
        self.set_scroll_top(0);
    }

    pub fn enable_auto_scroll(&mut self) {
        self.auto_scroll = true;
    }

    /// Opens what hides {row}, and puts it on top of the screen.
    pub fn scroll_to_row(&mut self, row: &RowName) {
        match row {
            RowName::Message(index) => {
                if let Some(msg) = self.messages.get_mut(*index)
                    && msg.result_preview.is_some()
                    && !msg.result_expanded
                {
                    msg.result_expanded = true;
                    self.redraw(row);
                }
            }
            RowName::Call(id) | RowName::Instructions(id) | RowName::Steps(id) => self.reveal(id),
        }
        if let Some(index) = self.cache.find(row) {
            // Not clamped to the last frame, which can lack the rows that opened.
            self.scroll_top = self.cache.top_of(index, self.viewport_width);
            self.auto_scroll = false;
        }
    }

    fn reveal(&mut self, id: &str) {
        let Some((_, path)) = self.path_to(id) else {
            return;
        };
        let mut hidden = Vec::new();
        let mut step = false;
        for msg in path {
            let Some(id) = msg.role.tool_id() else {
                continue;
            };
            if step {
                hidden.push(RowName::Call(id.to_owned()));
            }
            step = !msg.calls.is_empty() && !rows::shows_calls(msg);
            if step {
                hidden.push(RowName::Steps(id.to_owned()));
            }
        }
        // The list below the call itself does not hide it.
        if step {
            hidden.pop();
        }
        for row in hidden {
            self.open(row);
        }
    }

    pub fn scroll_place(&self) -> ScrollPlace {
        ScrollPlace {
            top: self.scroll_top,
            anchor: self.cache.anchor_at(self.scroll_top, self.viewport_width),
            auto_scroll: self.auto_scroll,
        }
    }

    pub fn return_to(&mut self, place: ScrollPlace) {
        self.scroll_top = place
            .anchor
            .and_then(|anchor| self.cache.anchor_offset(&anchor, self.viewport_width))
            .unwrap_or(place.top);
        self.auto_scroll = place.auto_scroll;
    }

    #[cfg(test)]
    pub fn restore_scroll(&mut self, scroll_top: u32, auto_scroll: bool) {
        self.scroll_top = scroll_top;
        self.auto_scroll = auto_scroll;
    }

    pub fn set_highlight_row(&mut self, row: Option<RowName>) {
        self.highlight_row = row;
    }

    pub fn half_page(&self) -> i32 {
        self.viewport_height as i32 / 2
    }

    pub fn set_accent(&mut self, color: ratatui::style::Color) {
        self.accent.set(color);
    }

    /// The segment drawn at screen row {row}, and the document row it starts on.
    fn segment_at(&self, row: u16, area: Rect) -> Option<(usize, &Segment, u32)> {
        if row < area.y || row >= area.bottom() {
            return None;
        }
        self.cache
            .segment_at_row(self.doc_row(row, area), self.viewport_width)
    }

    #[cfg(test)]
    pub fn message_at_row(&self, row: u16, area: Rect) -> Option<&DisplayMessage> {
        let (_, segment, _) = self.segment_at(row, area)?;
        self.row_message(segment.name.as_ref()?)
            .filter(|msg| !matches!(msg.role, DisplayRole::Tool(_)))
    }

    /// Whether a character of the transcript is drawn on the cell.
    pub fn is_text_at(&self, row: u16, col: u16, area: Rect) -> bool {
        let grapheme = || {
            let col = col.checked_sub(content_area(area).x)?;
            let (_, segment, start) = self.segment_at(row, area)?;
            segment.grapheme_at(self.doc_row(row, area) - start, col, self.viewport_width)
        };
        grapheme().is_some_and(|(_, bytes)| !bytes.is_empty())
    }

    pub fn result_navigation_at(&self, row: u16, area: Rect) -> Option<AgentId> {
        let (_, segment, start) = self.segment_at(row, area)?;
        let agent = self.row_message(segment.name.as_ref()?)?.result_agent?;
        let line = segment.source_line_at(self.doc_row(row, area) - start, self.viewport_width)?;
        (line + 1 == segment.lines().len()).then_some(agent)
    }

    /// A post links from any row; a tool links only from its header row, so
    /// body clicks still expand and collapse it.
    pub fn agent_link_at(&self, row: u16, area: Rect) -> Option<AgentId> {
        let (_, segment, start) = self.segment_at(row, area)?;
        let name = segment.name.as_ref()?;
        match name {
            RowName::Message(_) => {}
            RowName::Call(_) => {
                let row = self.doc_row(row, area) - start;
                if segment.source_line_at(row, self.viewport_width) != Some(0) {
                    return None;
                }
            }
            RowName::Instructions(_) | RowName::Steps(_) => return None,
        }
        self.row_message(name)?.agent_link
    }

    /// The message that {row} draws all or a part of.
    fn row_message(&self, row: &RowName) -> Option<&DisplayMessage> {
        match row {
            RowName::Message(index) => self.messages.get(*index),
            RowName::Call(id) | RowName::Instructions(id) | RowName::Steps(id) => {
                self.find_call(id)
            }
        }
    }

    fn expansion(&self, row: &RowName) -> SectionFlags {
        self.expanded_rows.get(row).copied().unwrap_or_default()
    }

    pub fn handle_click(&mut self, row: u16, area: Rect) -> bool {
        if area.height == 0 {
            return false;
        }
        let doc_row = self.doc_row(row, area);
        let width = self.viewport_width;
        // A row past the cached segments belongs to the still-streaming
        // indicator.
        let Some((seg_idx, seg, seg_start)) = self.cache.segment_at_row(doc_row, width) else {
            return self.try_toggle_collapsed_thinking(doc_row, width);
        };
        let rel = doc_row - seg_start;
        if !seg.images.is_empty() && rel >= seg.text_height(width) {
            return false;
        }
        let Some(name) = seg.name.clone() else {
            return false;
        };
        let tool_id = match &name {
            RowName::Message(index) => return self.click_message(*index, seg_idx, seg_start),
            RowName::Instructions(_) => return self.toggle_truncation(&name, seg_idx),
            RowName::Steps(_) => return self.toggle_open(name, seg_start),
            RowName::Call(_) if seg.step && seg.source_line_at(rel, width) == Some(0) => {
                return self.toggle_open(name, seg_start);
            }
            RowName::Call(id) => id.as_str(),
        };

        if self.has_snapshot(tool_id) {
            let buf_row = seg.source_line_at(rel, width).map_or(0, |l| seg.buf_row(l));
            if self.tool_in_progress(tool_id) {
                if let Some((port, sink)) =
                    self.lua_event_handle.as_ref().zip(self.body_sink.clone())
                {
                    port.click_tool(
                        ToolClickRequest {
                            row: buf_row,
                            body: self.body_request(tool_id, Vec::new(), self.theme_generation),
                            detached: false,
                        },
                        sink,
                    );
                }
                return true;
            }
            // Recorded even when the warm path serves the click: theme
            // rebake and session restore replay the full sequence.
            self.lua_clicks
                .entry(tool_id.to_owned())
                .or_default()
                .push(buf_row);
            let clicks = self.lua_clicks[tool_id].clone();
            let Some((port, sink)) = self.lua_event_handle.as_ref().zip(self.body_sink.clone())
            else {
                return true;
            };
            let restorable = self.has_plugin_body(tool_id);
            // Watching the buf means a click on the runtime's warm copy would
            // be visible here. Without it only a fresh body can show the
            // result.
            let detached = !self.watching(tool_id);
            if restorable || !detached {
                port.click_tool(
                    ToolClickRequest {
                        row: buf_row,
                        body: self.body_request(
                            tool_id,
                            if restorable { clicks } else { Vec::new() },
                            self.theme_generation,
                        ),
                        detached,
                    },
                    sink,
                );
            }
            return true;
        }

        self.toggle_truncation(&name, seg_idx)
    }

    /// Opens a list of steps or a step in it, or closes it again.
    fn toggle_open(&mut self, row: RowName, seg_start: u32) -> bool {
        if self.open_rows.remove(&row) {
            self.scroll_top = self.scroll_top.min(seg_start);
            self.redraw_open(&row);
        } else {
            self.open(row);
        }
        self.auto_scroll = false;
        true
    }

    pub(super) fn open(&mut self, row: RowName) {
        if !self.open_rows.insert(row.clone()) {
            return;
        }
        match &row {
            RowName::Call(id) => self.restore_step(id),
            RowName::Steps(id) => self.restore_step_headers(id),
            RowName::Message(_) | RowName::Instructions(_) => {}
        }
        self.redraw_open(&row);
    }

    fn redraw_open(&mut self, row: &RowName) {
        if let RowName::Call(id) | RowName::Steps(id) = row {
            self.redraw_call(id);
        }
    }

    /// Asks the tool of a step to draw its body, which nobody needed until now.
    fn restore_step(&mut self, id: &str) {
        let theme_gen = self.theme_generation;
        let undrawn = self.find_call(id).is_some_and(|msg| {
            is_drawn_by_tool(msg)
                && (msg.render_snapshot.is_none() || msg.snapshot_is_stale(theme_gen))
        });
        if undrawn {
            self.request_body(self.body_request(id, Vec::new(), theme_gen), None);
        }
    }

    /// Asks the tools of the steps under {id} for the one line that each has.
    fn restore_step_headers(&mut self, id: &str) {
        let Some(msg) = self.find_call(id) else {
            return;
        };
        let gen_now = self.theme_generation;
        let undrawn = |step: &&DisplayMessage| {
            step.render_header.is_none() || step.snapshot_is_stale(gen_now)
        };
        for step in msg.calls.iter().filter(undrawn) {
            if let Some(request) = self.closed_step_request(step, gen_now) {
                self.request_body(request, None);
            }
        }
    }

    /// A body that was drawn before is drawn again with the header, because the
    /// two have one theme.
    fn closed_step_request(&self, step: &DisplayMessage, theme: u64) -> Option<ToolBodyRequest> {
        let id = step.role.tool_id().filter(|_| is_drawn_by_tool(step))?;
        Some(ToolBodyRequest {
            header_only: step.render_snapshot.is_none() || is_drawn_here(step),
            ..self.body_request(id, Vec::new(), theme)
        })
    }

    /// Opens what {row} had no room for, or closes it again.
    fn toggle_truncation(&mut self, row: &RowName, seg_idx: usize) -> bool {
        let Some(truncation) = self.cache.get(seg_idx).map(|seg| seg.truncation) else {
            return false;
        };
        if !truncation.any() && !self.expansion(row).any() {
            return false;
        }
        let entry = self.expanded_rows.entry(row.clone()).or_default();
        if truncation.output || entry.output {
            entry.output = !entry.output;
        } else if truncation.script || entry.script {
            entry.script = !entry.script;
        }
        self.redraw(row);
        true
    }

    /// Toggles a finished message's hidden text: the rest of a result, or
    /// thinking.
    fn click_message(&mut self, index: usize, seg_idx: usize, seg_start: u32) -> bool {
        let width = self.viewport_width;
        let Some(msg) = self.messages.get_mut(index) else {
            return false;
        };
        if msg.result_preview.is_none() {
            return self.try_toggle_cached_thinking(index, seg_start);
        }
        let expanding = !msg.result_expanded;
        msg.result_expanded = expanding;
        let height = |cache: &SegmentCache| cache.get(seg_idx).map_or(0, |seg| seg.height(width));
        let old_height = height(&self.cache);
        self.redraw(&RowName::Message(index));
        let new_height = height(&self.cache);
        let old_end = seg_start.saturating_add(old_height);
        if !expanding && self.scroll_top > seg_start && self.scroll_top < old_end {
            self.scroll_top = seg_start;
        }
        let total = self
            .last_total_lines
            .saturating_sub(old_height)
            .saturating_add(new_height);
        let max_scroll = total.saturating_sub(u32::from(self.viewport_height));
        if self.scroll_top < max_scroll && (new_height > old_height || !expanding) {
            self.auto_scroll = false;
        }
        true
    }

    #[cfg(test)]
    pub fn toggle_expansion_at(&mut self, row: u16, area: Rect) -> bool {
        self.handle_click(row, area)
    }

    /// Drains the highlight worker, every live tool buffer and the finished
    /// image decodes. These used to run inside [`Self::view`], which is why a
    /// running tool had to claim it was animating: it was the only way to keep
    /// them fed.
    pub fn tick(&mut self) -> Dirty {
        let mut dirty = self.drain_highlights() | self.poll_live_bufs() | self.refresh_images();

        let shown_now = self.show_idle_splash();
        if shown_now != self.splash_shown {
            self.splash_shown = shown_now;
            self.pending_splash_event = Some(shown_now);
        }

        if shown_now {
            dirty |= self.follow_splash();
        } else {
            self.hide_splash();
        }
        dirty
    }

    /// A resume can come back to a terminal whose font size changed while we
    /// were suspended, and the picker caches those cell metrics, so rebuild it
    /// and drop every protocol encoded against the old ones.
    fn refresh_images(&mut self) -> Dirty {
        let generation = terminal_image::generation();
        if generation == self.image_generation {
            return Dirty::any(
                self.cache
                    .segments_mut()
                    .iter_mut()
                    .map(Segment::poll_images),
            );
        }
        self.image_generation = generation;
        self.image_picker = terminal_image::picker(self.inline_images);
        for seg in self.cache.segments_mut() {
            seg.release_images();
        }
        Dirty::YES
    }

    /// Rebuilding an encoded protocol costs a decode, a resize and, on kitty, a
    /// retransmit of megabytes. Releasing exactly at the viewport edge would
    /// make a one row scroll thrash, so segments just outside keep theirs.
    fn release_images_outside(&mut self, first_drawn: usize, last_drawn: usize) {
        let keep = first_drawn.saturating_sub(IMAGE_KEEP_MARGIN_SEGMENTS)
            ..=last_drawn.saturating_add(IMAGE_KEEP_MARGIN_SEGMENTS);
        for (i, seg) in self.cache.segments_mut().iter_mut().enumerate() {
            if !keep.contains(&i) {
                seg.release_images();
            }
        }
    }

    /// Shows the splash where the last frame drew it, and takes what the
    /// worker drew since. A new size or version shows it afresh, so a still
    /// splash draws its update notice too.
    fn follow_splash(&mut self) -> Dirty {
        let Some(port) = &self.lua_event_handle else {
            return Dirty::NO;
        };
        let latest = self.latest_version.get();
        if self.seeded_latest != Some(latest) {
            self.seeded_latest = Some(latest);
            port.set_version(version::CURRENT, latest);
            self.shown_splash = None;
        }
        let area = self.last_splash_area;
        if area.width == 0 {
            return Dirty::NO;
        }
        if self
            .shown_splash
            .as_ref()
            .is_none_or(|shown| shown.area != area)
        {
            self.shown_splash = port
                .show_splash(
                    area.width,
                    area.height,
                    self.idle_splash.elapsed_secs(),
                    self.idle_splash.animates(),
                )
                .map(|feed| ShownSplash {
                    feed,
                    area,
                    awaited: true,
                });
            return Dirty::NO;
        }
        let Some(shown) = &mut self.shown_splash else {
            return Dirty::NO;
        };
        let Some(lines) = shown.feed.take() else {
            if shown.feed.is_closed() {
                self.shown_splash = None;
            }
            return Dirty::NO;
        };
        shown.awaited = false;
        self.idle_splash.set_frame(Some(lines));
        Dirty::YES
    }

    /// Nobody sees the splash any more. The next frame that draws it shows it
    /// again.
    pub(crate) fn hide_splash(&mut self) {
        self.shown_splash = None;
        self.last_splash_area = Rect::default();
    }

    /// For whoever has the panel without a worker, and gets the splash in another way: how large it
    /// is, and since when it is up.
    pub fn wanted_splash(&self) -> Option<(u16, u16, f32)> {
        let area = self.last_splash_area;
        let is_drawn = self.show_idle_splash() && area.width > 0;
        is_drawn.then(|| (area.width, area.height, self.idle_splash.elapsed_secs()))
    }

    pub fn set_splash_frame(&mut self, frame: Option<SplashLines>) {
        self.idle_splash.set_frame(frame);
    }

    /// The app drains this each tick and fires the matching autocmd.
    pub fn take_splash_event(&mut self) -> Option<bool> {
        self.pending_splash_event.take()
    }

    #[cfg(test)]
    pub fn splash_frame(&self) -> Option<&SplashLines> {
        self.idle_splash.frame()
    }

    #[cfg(test)]
    pub(crate) fn advance_splash_past_fade(&mut self) {
        self.idle_splash.advance_past_fade();
        self.shown_splash = None;
    }

    #[cfg(test)]
    pub(crate) fn advance_splash(&mut self, by: Duration) {
        self.idle_splash.advance(by);
        self.shown_splash = None;
    }

    #[cfg(test)]
    pub(crate) fn set_latest_version(&mut self, latest_version: LatestVersion) {
        self.latest_version = latest_version;
    }

    /// Blocks until the next splash frame is there for [`Self::tick`].
    #[cfg(test)]
    pub(crate) fn await_splash_reply(&mut self, timeout: Duration) {
        if let Some(shown) = &mut self.shown_splash {
            shown.feed.wait_for_test(timeout);
        }
    }

    pub fn cadence(&self) -> Cadence {
        let smooth = self.streaming_text.is_animating()
            || self.accent.is_animating()
            || (self.streaming_thinking.is_animating()
                && (!self.streaming_thinking_collapsed() || self.thinking_lines != 0));
        Cadence::any([
            // A running tool and a streaming reply pulse, and thinking spins.
            // Output arriving is data, and `tick` reports that separately.
            Cadence::when(
                self.in_progress_count() > 0
                    || !self.streaming_thinking.is_empty()
                    || !self.streaming_text.is_empty(),
                Cadence::SPINNER,
            ),
            Cadence::when(smooth, Cadence::SMOOTH),
            Cadence::when(self.show_idle_splash(), self.idle_splash.cadence()),
            Cadence::when(
                self.show_idle_splash()
                    && self
                        .shown_splash
                        .as_ref()
                        .is_some_and(|shown| shown.awaited),
                Cadence::PENDING,
            ),
        ])
    }

    fn streaming_thinking_collapsed(&self) -> bool {
        self.thinking_collapsed && !self.streaming_thinking.is_empty()
    }

    fn show_idle_splash(&self) -> bool {
        self.messages.is_empty()
            && self.streaming_thinking.is_empty()
            && self.streaming_text.is_empty()
    }

    pub fn view(
        &mut self,
        frame: &mut Frame,
        area: Rect,
        has_selection: bool,
        images_visible: bool,
    ) {
        self.viewport_height = area.height;
        let transcript = Rect {
            width: area.width.saturating_sub(1),
            ..area
        };
        let viewport = content_area(transcript);
        let width = viewport.width;
        let theme_gen = self.provider.generation();
        let theme_changed = self.theme_generation != theme_gen;
        let keymap = keybindings::live();
        let keys_changed = !Arc::ptr_eq(&self.keymap, &keymap);
        self.keymap = keymap;
        let width_changed = self.viewport_width != width || theme_changed || keys_changed;
        if width_changed {
            self.viewport_width = width;
            self.theme_generation = theme_gen;
        }
        if theme_changed {
            self.rebake_stale_snapshots(theme_gen);
        }

        if self.show_idle_splash() {
            self.last_splash_area = area;
            let accent = self.accent.resolve();
            self.idle_splash.render(area, frame.buffer_mut(), accent);
            return;
        }

        if width_changed {
            self.cache.mark_all_width_stale();
            let thinking = thinking_style();
            let assistant = assistant_style();
            self.streaming_thinking.set_style(
                Arc::clone(self.streaming_thinking.prefix()),
                thinking.text_style,
                thinking.prefix_style,
            );
            self.streaming_text.set_style(
                Arc::clone(self.streaming_text.prefix()),
                assistant.text_style,
                assistant.prefix_style,
            );
        }
        self.rebuild_line_cache();
        if self.in_progress_count() > 0 {
            self.update_spinners();
        }

        let cached_count = self.cache.len();
        let spacer_lines: [Line<'static>; 1] = [Line::default()];
        let mut streaming_heights: Vec<u32> = Vec::new();

        let thinking_collapsed = self.streaming_thinking_collapsed();
        let collapsed_thinking_lines = if thinking_collapsed {
            self.build_streaming_collapsed_lines(width, theme_gen)
        } else {
            Vec::new()
        };

        self.streaming_thinking_height = 0;
        if thinking_collapsed {
            if cached_count > 0 || !streaming_heights.is_empty() {
                streaming_heights.push(1);
            }
            self.streaming_thinking_height =
                crate::wrap::total_rows(&collapsed_thinking_lines, width);
            streaming_heights.push(self.streaming_thinking_height);
        } else if !self.streaming_thinking.is_empty() {
            let lines = self.streaming_thinking.render_lines(width, theme_gen);
            if cached_count > 0 || !streaming_heights.is_empty() {
                streaming_heights.push(1);
            }
            self.streaming_thinking_height = crate::wrap::total_rows(lines, width);
            streaming_heights.push(self.streaming_thinking_height);
        }

        if !self.streaming_text.is_empty() {
            let lines = self.streaming_text.render_lines(width, theme_gen);
            if cached_count > 0 || !streaming_heights.is_empty() {
                streaming_heights.push(1);
            }
            streaming_heights.push(crate::wrap::total_rows(lines, width));
        }

        let streaming_sum: u32 = streaming_heights.iter().sum();
        // The reflow window is picked from `scroll_top` and the bottom pin,
        // and the reflow changes the heights both are derived from: resolve
        // before to aim the window, and after to place the result.
        self.resolve_scroll(width, streaming_sum, has_selection);
        self.reflow_viewport(width, has_selection);
        let total_lines = self.resolve_scroll(width, streaming_sum, has_selection);

        let marks = Marks::new(self.started_at.elapsed().as_millis(), self.powerline_arrows);
        let mut cursor = RenderCursor::new(self.scroll_top, viewport);

        let first_drawn = self
            .cache
            .segment_at_row(self.scroll_top, width)
            .map(|(idx, _, _)| idx)
            .unwrap_or(0);
        let mut last_drawn = first_drawn;
        for (i, seg) in self.cache.segments_mut().iter_mut().enumerate() {
            if cursor.past_bottom() {
                break;
            }
            let h = seg.text_height(width);
            let highlight = self.highlight_row.is_some() && self.highlight_row == seg.name;
            let (mark, style) = if let Some(status) = seg.status {
                (Some(marks.tool(status)), Some(theme::current().tool_bg))
            } else if let Some(RowName::Message(index)) = seg.name {
                let msg = &self.messages[index];
                let is_user = msg.role == DisplayRole::User;
                let style = is_user.then(|| theme::current().user_bg);
                (marks.message(msg), style)
            } else {
                // The blank rows inside a call belong to its block.
                (None, (seg.indent > 0).then(|| theme::current().tool_bg))
            };
            let decor = Decor {
                mark,
                style,
                highlight,
                indent: seg.indent,
            };
            cursor.render(seg.lines(), h, decor, frame);
            for image in &mut seg.images {
                cursor.render_image(
                    image,
                    self.image_picker.as_ref(),
                    images_visible,
                    seg.indent,
                    frame,
                );
            }
            last_drawn = i;
        }
        self.release_images_outside(first_drawn, last_drawn);
        self.drawn = first_drawn..(last_drawn + 1).min(self.cache.len());

        let mut height_idx = 0usize;
        let streamed: [(&StreamingContent, DisplayRole, bool); 2] = [
            (
                &self.streaming_thinking,
                DisplayRole::Thinking,
                thinking_collapsed,
            ),
            (&self.streaming_text, DisplayRole::Assistant, false),
        ];
        for (sc, role, collapsed) in streamed {
            if sc.is_empty() || height_idx >= streaming_heights.len() || cursor.past_bottom() {
                continue;
            }
            if cached_count > 0 || height_idx > 0 {
                let h = streaming_heights[height_idx];
                height_idx += 1;
                cursor.render(&spacer_lines, h, Decor::default(), frame);
            }
            if height_idx < streaming_heights.len() {
                let h = streaming_heights[height_idx];
                height_idx += 1;
                let lines = if collapsed {
                    &collapsed_thinking_lines
                } else {
                    sc.cached_lines()
                };
                let decor = Decor {
                    mark: Some(marks.streaming(&role)),
                    ..Decor::default()
                };
                cursor.render(lines, h, decor, frame);
            }
        }

        if let Some(pp) = self.prompt_progress
            && pp.total > 0
        {
            let ratio = pp.processed as f64 / pp.total as f64;
            let bar_width = (transcript.width as f64 * 0.1).round() as u16;
            let label = " Processing ";
            let label_width = label.len() as u16;
            let total_width = label_width + bar_width;
            let bar_x = area.x + transcript.width.saturating_sub(total_width);
            let bar_y = area.y + area.height.saturating_sub(1);
            let bar_area = Rect::new(bar_x, bar_y, total_width, 1);
            crate::components::progress_bar::render(
                frame,
                bar_area,
                &crate::components::progress_bar::ProgressBarConfig {
                    ratio,
                    style: theme::current().progress_bar,
                    cache_ratio: pp.cache as f64 / pp.total as f64,
                    cache_style: Style::new().fg(Color::Green),
                    label: Some(label),
                    label_style: Some(theme::current().tool_dim),
                    bar_width,
                },
            );
        }

        self.scrollbar_hit = if total_lines > u32::from(area.height) {
            render_vertical_scrollbar(frame, area, total_lines, self.scroll_top)
        } else {
            None
        };
    }

    fn max_scroll(&self) -> u32 {
        self.last_total_lines
            .saturating_sub(u32::from(self.viewport_height))
    }

    /// `scroll_top` can sit past the end until the next `view` resolves it
    /// against the current line count.
    fn clamped_scroll_top(&self) -> u32 {
        self.scroll_top.min(self.max_scroll())
    }

    /// The document row drawn at screen row {row}.
    fn doc_row(&self, row: u16, area: Rect) -> u32 {
        self.clamped_scroll_top() + u32::from(row.saturating_sub(area.y))
    }

    pub fn scroll_top(&self) -> u32 {
        self.scroll_top
    }

    pub fn scroll_to_line(&mut self, line: u32) {
        self.set_scroll_top(line);
    }

    pub fn scrollbar_hit(&self) -> Option<ScrollbarHit> {
        self.scrollbar_hit
    }

    pub fn content_len(&self) -> u32 {
        self.last_total_lines
    }

    /// Backs `makima.fn.winsaveview`.
    pub fn win_view(&self) -> WinView {
        WinView {
            scroll_top: self.clamped_scroll_top(),
            line_count: self.last_total_lines,
            height: self.viewport_height,
            auto_scroll: self.auto_scroll,
        }
    }

    #[cfg(test)]
    pub fn segment_heights(&self) -> Vec<u32> {
        let width = self.viewport_width;
        self.cache
            .segments()
            .iter()
            .map(|s| s.height(width))
            .collect()
    }

    /// What `/` searches, by the row it belongs to. Built on demand rather than
    /// retained: a plain-text copy of the whole transcript, sitting beside the
    /// rendered one, was the second largest thing the panel held.
    pub fn search_texts(&self) -> Vec<(RowName, String)> {
        let mut texts = Vec::new();
        for (index, msg) in self.messages.iter().enumerate() {
            if msg.role.tool_id().is_some() {
                push_call_texts(msg, &mut texts);
            } else {
                texts.push((RowName::Message(index), message_search_text(msg)));
            }
        }
        texts
    }

    pub fn extract_selection_text(&self, sel: &Selection, msg_area: Rect) -> String {
        let width = self.viewport_width;
        let text_area = content_area(msg_area);
        if self.copy_markdown {
            selection::extract_markdown(&self.cache, &self.messages, width, sel, text_area)
        } else {
            selection::extract_selection_text(&self.cache, width, sel, text_area)
        }
    }

    pub fn tool_in_progress(&self, tool_id: &str) -> bool {
        self.find_call(tool_id)
            .and_then(|msg| msg.role.tool_status())
            .is_some_and(|status| status == ToolStatus::InProgress)
    }

    fn watching(&self, tool_id: &str) -> bool {
        self.watched_bufs.iter().any(|(id, _)| id == tool_id)
    }

    fn stop_watching(&mut self, tool_id: &str) {
        self.watched_bufs.retain(|(id, _)| id != tool_id);
    }

    /// Moves a finished tool's live buf to the watched set, flushing any
    /// last dirty lines. Called on completion and on cancellation, so
    /// `live_bufs` never leaks entries that outlive their tool, and the capped
    /// watched set keeps what `tick` polls bounded.
    /// Returns whether a live buf existed for this id.
    fn retire_live_buf(&mut self, id: &str) -> bool {
        let Some(buf) = self.live_bufs.remove(id) else {
            return false;
        };
        if let Some(lines) = buf.read_if_dirty() {
            self.store_snapshot(
                id,
                BufferSnapshot::from_arc(lines),
                SnapshotPart::Body,
                None,
            );
        }
        // The runtime keeps no warm handle for a nested call, so nothing would
        // draw into its buf.
        if self
            .messages
            .iter()
            .any(|msg| msg.role.tool_id() == Some(id))
        {
            self.watched_bufs.push_back((id.to_owned(), buf));
            if self.watched_bufs.len() > WARM_TOOL_CAP {
                self.watched_bufs.pop_front();
            }
        }
        true
    }

    pub fn tool_name(&self, tool_id: &str) -> Option<&str> {
        match &self.find_call(tool_id)?.role {
            DisplayRole::Tool(tool) => Some(&tool.name),
            _ => None,
        }
    }

    pub fn has_snapshot(&self, tool_id: &str) -> bool {
        self.find_call(tool_id)
            .is_some_and(|msg| msg.render_snapshot.is_some())
    }

    fn has_plugin_body(&self, tool_id: &str) -> bool {
        self.find_call(tool_id)
            .is_some_and(|msg| is_drawn_by_tool(msg) && !is_drawn_here(msg))
    }

    fn body_request(&self, tool_id: &str, clicks: Vec<usize>, theme: u64) -> ToolBodyRequest {
        ToolBodyRequest {
            id: tool_id.to_owned(),
            agent: self.restore_agent,
            clicks,
            theme,
            header_only: self.find_call(tool_id).is_some_and(is_drawn_here),
        }
    }

    /// Asks for the bodies of {calls} of a transcript just loaded.
    pub(crate) fn request_bodies(&self, calls: Vec<String>, batch: Option<&Arc<RestoreBatch>>) {
        let theme = self.provider.generation();
        for id in calls {
            self.request_body(self.body_request(&id, Vec::new(), theme), batch.cloned());
        }
    }

    /// Without a worker there is nobody to ask.
    fn request_body(&self, request: ToolBodyRequest, batch: Option<Arc<RestoreBatch>>) {
        #[cfg(test)]
        self.asked_bodies.borrow_mut().push(request.id.clone());
        if let Some((port, sink)) = self.lua_event_handle.as_ref().zip(self.body_sink.clone()) {
            port.request_tool_body(request, sink, batch);
        }
    }

    /// Re-restores every snapshot still painted with old-theme colors.
    /// Replies carry a generation so stale ones can't overwrite fresher colors.
    fn rebake_stale_snapshots(&mut self, current_gen: u64) {
        if self.lua_event_handle.is_none() || self.body_sink.is_none() {
            return;
        }
        self.rebake_requested.retain(|_, g| *g >= current_gen);
        let mut stale = Vec::new();
        for msg in &self.messages {
            self.collect_stale(msg, true, current_gen, &mut stale);
        }
        let mut requested = Vec::new();
        for request in stale {
            requested.push(request.id.clone());
            self.request_body(request, None);
        }
        for id in requested {
            // The watched buf still carries old-theme lines; clicks in
            // the rebake window must go through restore, not warm.
            self.stop_watching(&id);
            self.rebake_requested.insert(id, current_gen);
        }
    }

    /// The calls on screen, from {msg} on. The others are restored when the list
    /// they are in is opened. {open} is whether {msg} shows more than its header.
    fn collect_stale(
        &self,
        msg: &DisplayMessage,
        open: bool,
        current_gen: u64,
        stale: &mut Vec<ToolBodyRequest>,
    ) {
        let Some(id) = msg.role.tool_id() else {
            return;
        };
        if self.should_request_rebake(id, msg.snapshot_is_stale(current_gen), current_gen) {
            let request = if open {
                is_drawn_by_tool(msg).then(|| self.body_request(id, Vec::new(), current_gen))
            } else {
                self.closed_step_request(msg, current_gen)
            };
            let clicks = self.lua_clicks.get(id).cloned().unwrap_or_default();
            stale.extend(request.map(|request| ToolBodyRequest { clicks, ..request }));
        }
        let steps = !rows::shows_calls(msg);
        let listed = !steps || self.open_rows.contains(&RowName::Steps(id.to_owned()));
        for call in msg.calls.iter().filter(|_| open && listed) {
            let open = !steps
                || call
                    .role
                    .tool_id()
                    .is_some_and(|id| self.open_rows.contains(&RowName::Call(id.to_owned())));
            self.collect_stale(call, open, current_gen, stale);
        }
    }

    fn should_request_rebake(&self, tool_id: &str, stale: bool, current_gen: u64) -> bool {
        stale && self.rebake_requested.get(tool_id) != Some(&current_gen)
    }

    /// Live snapshots (`None`) get the panel's current generation.
    /// Re-bake replies are monotonic: drop if something newer landed.
    fn resolve_snapshot_gen(&self, tool_id: &str, incoming: Option<u64>) -> Option<u64> {
        let Some(incoming_gen) = incoming else {
            return Some(self.theme_generation);
        };
        match self.current_snapshot_gen(tool_id) {
            Some(applied) if applied > incoming_gen => None,
            _ => Some(incoming_gen),
        }
    }

    fn current_snapshot_gen(&self, tool_id: &str) -> Option<u64> {
        self.find_call(tool_id).map(|msg| msg.snapshot_theme_gen)
    }

    fn store_snapshot(
        &mut self,
        tool_id: &str,
        snapshot: BufferSnapshot,
        part: SnapshotPart,
        theme_gen: Option<u64>,
    ) {
        if theme_gen.is_some() {
            // A generation only comes with restore replies. The restore
            // superseded the old live view (and evicted the runtime's
            // warm handle), so its buf must not overwrite this snapshot.
            self.stop_watching(tool_id);
        }
        let Some(applied_gen) = self.resolve_snapshot_gen(tool_id, theme_gen) else {
            return;
        };
        let is_header = matches!(part, SnapshotPart::Header(_));
        if let Some(msg) = self.find_call_mut(tool_id) {
            match part {
                SnapshotPart::Header(link) => {
                    msg.text = snapshot.first_line_text();
                    msg.render_header = Some(snapshot);
                    msg.agent_link = link;
                }
                SnapshotPart::Body => msg.render_snapshot = Some(snapshot),
            }
            msg.snapshot_theme_gen = applied_gen;
            self.redraw_call(tool_id);
        } else {
            warn!(
                tool_id,
                is_header, "snapshot dropped: no tool message with this id"
            );
        }
    }

    /// The message that the call {id} is drawn in, and which of the calls it is that this made itself. A long
    /// session looks for each of its calls, and a script makes thousands, so this does not go through them as
    /// long as nothing moved.
    fn place_of(&self, id: &str) -> Option<(usize, Option<usize>)> {
        let known = self.owners.get(id).and_then(|place| {
            let msg = self.messages.get(place.message)?;
            let among = place.among(msg.calls_before, &msg.calls, id);
            let is_in_it = among.is_some() || find_call(slice::from_ref(msg), id).is_some();
            is_in_it.then_some((place.message, among))
        });
        known.or_else(|| {
            let has_it = |msg| find_call(slice::from_ref(msg), id).is_some();
            Some((self.messages.iter().rposition(has_it)?, None))
        })
    }

    fn find_call(&self, id: &str) -> Option<&DisplayMessage> {
        let (message, among) = self.place_of(id)?;
        let msg = &self.messages[message];
        match among {
            Some(place) => msg.calls.get(place),
            None => find_call(slice::from_ref(msg), id),
        }
    }

    fn find_call_mut(&mut self, id: &str) -> Option<&mut DisplayMessage> {
        let (message, among) = self.place_of(id)?;
        let msg = &mut self.messages[message];
        match among {
            Some(place) => msg.calls.get_mut(place),
            None => find_call_mut(slice::from_mut(msg), id),
        }
    }

    /// The message that the call {id} is drawn in, and the calls from the
    /// outermost one down to it.
    fn path_to(&self, id: &str) -> Option<(usize, Vec<&DisplayMessage>)> {
        let (owner, among) = self.place_of(id)?;
        let msg = &self.messages[owner];
        if let Some(place) = among {
            return Some((owner, vec![msg, &msg.calls[place]]));
        }
        let mut path = Vec::new();
        push_path(msg, id, &mut path).then_some((owner, path))
    }

    fn rctx(&self, width: u16) -> RenderCtx<'_> {
        RenderCtx {
            started_at: self.started_at,
            width,
            tool_output_lines: &self.tool_output_lines,
        }
    }

    /// As [`Self::register_live_buf`], for a row that knows how far its call got.
    pub fn draws_into(&mut self, id: String, body: Arc<SharedBuf>) {
        if self.find_call(&id).is_some() {
            self.live_bufs.insert(id, body);
        }
    }

    pub fn register_live_buf(&mut self, id: String, body: Arc<SharedBuf>) {
        // A chat that was loaded while the call ran shows it as done.
        self.update_tool(&id, |msg| {
            if let DisplayRole::Tool(tool) = &mut msg.role {
                tool.status = ToolStatus::InProgress;
            }
        });
        if self.find_call(&id).is_some() {
            self.live_bufs.insert(id, body);
        }
    }

    /// Snapshots are baked at the last width `view` saw, and a resize
    /// invalidates every segment anyway (see `width_changed` in `view`), so
    /// polling ahead of the frame that reflows them is safe.
    fn poll_live_bufs(&mut self) -> Dirty {
        let updated: Vec<_> = self
            .live_bufs
            .iter()
            .chain(self.watched_bufs.iter().map(|(id, buf)| (id, buf)))
            .filter_map(|(id, buf)| buf.read_if_dirty().map(|lines| (id.clone(), lines)))
            .collect();
        let dirty = Dirty::from(!updated.is_empty());
        for (tool_id, lines) in updated {
            self.store_snapshot(
                &tool_id,
                BufferSnapshot::from_arc(lines),
                SnapshotPart::Body,
                None,
            );
        }
        dirty
    }

    fn build_tool_segment_lines(
        &self,
        msg: &DisplayMessage,
        status: ToolStatus,
        rctx: &RenderCtx,
        exp: SectionFlags,
    ) -> ToolLines {
        let mut tl = build_tool_lines(msg, status, rctx, exp);
        if let DisplayRole::Tool(tool) = &msg.role
            && status == ToolStatus::InProgress
            && !msg.text.is_empty()
            && &*tool.name != COMPACTION_TOOL
            && !self.backgrounded_tools.contains(&tool.id)
            // Only a call that the model made can leave its turn.
            && msg.timestamp.is_some()
        {
            append_background_hint(&mut tl.lines[0]);
        }
        if let Some(header) = tl.lines.first_mut() {
            let usage = msg.turn_usage.as_deref();
            append_right_info(header, usage, msg.timestamp.as_deref(), rctx.width);
        }
        tl
    }

    pub fn flush_thinking(&mut self) {
        if self.streaming_thinking.is_empty() {
            return;
        }
        let mut msg = DisplayMessage {
            label: Some(Arc::clone(self.streaming_thinking.prefix())),
            ..DisplayMessage::new(DisplayRole::Thinking, self.streaming_thinking.take_all())
        };
        msg.thinking_collapsed = self.thinking_collapsed;
        self.thinking_collapsed = self.default_thinking_collapsed;
        self.messages.push(msg);
    }

    fn thinking_tail_rows(&self) -> usize {
        usize::try_from(self.thinking_lines).unwrap_or(DEFAULT_THINKING_LINES as usize)
    }

    fn build_streaming_collapsed_lines(
        &mut self,
        width: u16,
        theme_gen: u64,
    ) -> Vec<Line<'static>> {
        let mut lines = thinking_indicator(
            self.streaming_thinking.prefix(),
            self.streaming_thinking.line_count(),
        );
        let rows = self.thinking_tail_rows();
        if rows > 0 {
            if let Some(tail) = self.streaming_thinking.render_tail(rows, width, theme_gen) {
                lines.extend_from_slice(tail);
            } else {
                return self
                    .streaming_thinking
                    .render_lines(width, theme_gen)
                    .to_vec();
            }
        }
        lines
    }

    fn build_cached_thinking_indicator(
        &self,
        text: &str,
        prefix: &str,
        width: u16,
    ) -> Vec<Line<'static>> {
        let mut lines = thinking_indicator(prefix, logical_line_count(text));
        let rows = self.thinking_tail_rows();
        if rows > 0 {
            let style = thinking_style();
            if let Some(tail) =
                super::thinking::render_tail(text, rows, width, style.text_style, None)
            {
                lines.extend(tail);
            } else {
                return text_to_lines(
                    text,
                    prefix,
                    style.text_style,
                    style.prefix_style,
                    width,
                    None,
                );
            }
        }
        lines
    }

    fn try_toggle_collapsed_thinking(&mut self, doc_row: u32, width: u16) -> bool {
        if self.streaming_thinking.is_empty() {
            return false;
        }
        let cached_height = self.cache.total_height(width);
        let spacer = if self.cache.len() > 0 { 1 } else { 0 };
        let thinking_start = cached_height + spacer;
        if doc_row >= thinking_start && doc_row < thinking_start + self.streaming_thinking_height {
            self.thinking_collapsed = !self.thinking_collapsed;
            self.anchor_thinking_click(thinking_start);
            return true;
        }
        false
    }

    fn anchor_thinking_click(&mut self, start: u32) {
        self.scroll_top = self.scroll_top.min(start);
        self.auto_scroll = false;
    }

    fn try_toggle_cached_thinking(&mut self, index: usize, start: u32) -> bool {
        let Some(msg) = self.messages.get_mut(index) else {
            return false;
        };
        if !matches!(msg.role, DisplayRole::Thinking) {
            return false;
        }
        msg.thinking_collapsed = !msg.thinking_collapsed;
        self.redraw(&RowName::Message(index));
        self.anchor_thinking_click(start);
        true
    }

    fn update_spinners(&mut self) {
        let spinner_span = Span::styled(
            spinner_str(self.started_at.elapsed().as_millis()),
            theme::current().spinner,
        );
        for seg in self.cache.segments_mut() {
            seg.update_spinners(&spinner_span);
        }
    }

    fn drain_highlights(&mut self) -> Dirty {
        let results = iter::from_fn(|| self.hl_worker.try_recv());
        let mut results: HashMap<u64, _> = results.map(|it| (it.id, it.lines)).collect();
        if results.is_empty() {
            return Dirty::NO;
        }
        let mut dirty = Dirty::NO;
        for seg in self.cache.segments_mut() {
            if let Some(lines) = seg.pending_highlight().and_then(|id| results.remove(&id)) {
                seg.apply_highlight_result(lines);
                dirty = Dirty::YES;
            }
        }
        dirty
    }

    /// Draws the rows of the call {id} again, which can be more or fewer rows
    /// than before. What the reader looks at keeps its place on screen.
    fn redraw_call(&mut self, id: &str) {
        let Some((owner, path)) = self.path_to(id) else {
            return;
        };
        let ids = path.iter().filter_map(|msg| msg.role.tool_id());
        let mut rows: Vec<_> = ids.map(|id| RowName::Steps(id.to_owned())).collect();
        rows.push(RowName::Call(id.to_owned()));
        rows.push(RowName::Instructions(id.to_owned()));
        let width = self.viewport_width;
        let anchor = (!self.auto_scroll)
            .then(|| self.cache.anchor_at(self.scroll_top, width))
            .flatten();
        self.lay_out(owner);
        for row in &rows {
            if let Some(index) = self.cache.find_in(self.cache.rows_of(owner), row) {
                self.redraw_at(index);
            }
        }
        if let Some(anchor) = anchor
            && let Some(offset) = self.cache.anchor_offset(&anchor, width)
        {
            self.scroll_top = offset;
        }
    }

    /// Makes the rows of message {owner} the ones it needs, and draws those that
    /// are new.
    fn lay_out(&mut self, owner: usize) {
        if owner >= self.cache.msg_count() {
            return;
        }
        let rows = rows::of_message(&self.messages[owner], owner, &self.open_rows);
        let range = self.cache.rows_of(owner);
        let drawn = &self.cache.segments()[range.clone()];
        if drawn
            .iter()
            .map(|seg| &seg.name)
            .eq(rows.iter().map(|row| &row.name))
        {
            return;
        }
        self.put_rows(owner, range, rows);
    }

    fn put_rows(&mut self, owner: usize, range: Range<usize>, rows: Vec<Row>) {
        let first = range.start;
        let mut known: HashMap<RowName, Segment> = self
            .cache
            .take(range)
            .into_iter()
            .filter_map(|seg| Some((seg.name.clone()?, seg)))
            .collect();
        let mut new = Vec::new();
        let segments = rows
            .into_iter()
            .enumerate()
            .map(|(index, row)| {
                let mut seg = match row.name {
                    None => Segment::spacer(owner),
                    Some(name) => known.remove(&name).unwrap_or_else(|| {
                        new.push(first + index);
                        Segment::new(name, owner)
                    }),
                };
                seg.indent = row.indent;
                seg.step = row.step;
                seg
            })
            .collect();
        self.cache.insert_all(first, segments);
        for index in new {
            self.redraw_at(index);
        }
    }

    fn redraw(&mut self, row: &RowName) {
        if let Some(index) = self.cache.find(row) {
            self.redraw_at(index);
        }
    }

    /// Lays out the row at {index} from what it shows, for the current width and
    /// theme.
    fn redraw_at(&mut self, index: usize) {
        let Some(seg) = self.cache.get_mut(index) else {
            return;
        };
        // Clear up front so a row that has nothing to draw from anymore costs one
        // frame of old-width lines instead of retrying forever.
        seg.stale = false;
        let Some(name) = seg.name.clone() else {
            return;
        };
        let width = seg.text_width(self.viewport_width);
        let step = seg.step;
        let Some(msg) = self.row_message(&name) else {
            return;
        };
        let theme_gen = self.provider.generation();
        match &name {
            RowName::Message(_) => {
                let lines = if matches!(msg.role, DisplayRole::Thinking) && msg.thinking_collapsed {
                    let prefix = message_prefix(msg, &thinking_style()).to_owned();
                    self.build_cached_thinking_indicator(&msg.text, &prefix, width)
                } else {
                    build_message_lines(msg, width, mark::chip_end(self.powerline_arrows))
                };
                let images: Vec<_> = message_images(msg).collect();
                if let Some(seg) = self.cache.get_mut(index) {
                    seg.set_message_lines(lines, width);
                    seg.set_images(images.into_iter());
                }
            }
            RowName::Call(_) => {
                let status = msg.role.tool_status().unwrap_or(ToolStatus::Error);
                let exp = self.expansion(&name);
                let mut lines = self.build_tool_segment_lines(msg, status, &self.rctx(width), exp);
                // The calls say what there is to say, unless the host cut in.
                let body_in_calls = rows::shows_calls(msg) && !msg.cut_short;
                if step && !self.open_rows.contains(&name) {
                    lines = lines.into_header(width);
                } else if body_in_calls {
                    lines = lines.into_header(u16::MAX);
                }
                let images: Vec<_> = message_images(msg).collect();
                if let Some(seg) = self.cache.get_mut(index) {
                    seg.update_with_reuse(lines, &self.hl_worker, theme_gen);
                    seg.set_images(images.into_iter());
                }
            }
            RowName::Steps(_) => {
                let line = build_steps_line(msg, self.open_rows.contains(&name));
                if let Some(seg) = self.cache.get_mut(index) {
                    seg.set_lines(vec![line]);
                }
            }
            RowName::Instructions(_) => {
                let Some(blocks) = loaded_instructions(msg) else {
                    return;
                };
                let lines = build_instructions_lines(blocks, width, self.expansion(&name).output);
                if let Some(seg) = self.cache.get_mut(index) {
                    seg.update_with_reuse(lines, &self.hl_worker, theme_gen);
                }
            }
        }
    }

    fn rebuild_line_cache(&mut self) {
        if !self.cache.needs_rebuild(self.messages.len()) {
            return;
        }
        for owner in self.cache.msg_count()..self.messages.len() {
            let end = self.cache.len();
            let rows = rows::of_message(&self.messages[owner], owner, &self.open_rows);
            self.put_rows(owner, end..end, rows);
        }
        self.cache.mark_built(self.messages.len());
    }

    /// Clamps `scroll_top` against the document height and applies the bottom
    /// pin, returning the total the scrollbar draws from.
    fn resolve_scroll(&mut self, width: u16, streaming_sum: u32, has_selection: bool) -> u32 {
        let total_lines = self.cache.total_height(width) + streaming_sum;
        self.last_total_lines = total_lines;
        let max_scroll = self.max_scroll();
        self.scroll_top = self.scroll_top.min(max_scroll);
        if !has_selection {
            if self.scroll_top >= max_scroll {
                self.auto_scroll = true;
            }
            if self.auto_scroll {
                self.scroll_top = max_scroll;
            }
        }
        total_lines
    }

    /// Re-lays out the stale segments the viewport plus its margin reaches,
    /// keeping the topmost visible one pinned: `scroll_top` is a line offset,
    /// so re-laying out anything above the viewport would slide the content
    /// the reader is looking at.
    ///
    /// The window is walked outward from an anchor segment, counting heights
    /// only after each segment is reflowed. Document offsets move as the
    /// reflow runs, so a window expressed in them would need repeated passes
    /// to settle; this one is right the first time.
    fn reflow_viewport(&mut self, width: u16, has_selection: bool) {
        // `resolve_scroll` only pins to the bottom when it owns the scroll, so
        // that is exactly when the viewport is the document tail.
        let pinned_to_bottom = self.auto_scroll && !has_selection;
        let anchor = (!pinned_to_bottom)
            .then(|| self.cache.anchor_at(self.scroll_top, width))
            .flatten();
        let viewport = self.viewport_height as u32;
        let margin = viewport.saturating_mul(REFLOW_MARGIN_VIEWPORTS);
        let below = viewport.saturating_add(margin);
        // Pinned to the bottom (or scrolled into the streaming tail): the
        // viewport is the last `below` lines, so the window is all above.
        //
        // Anchored, the first visible row sits `rel` rows into the anchor
        // segment, so the downward window has to clear those before it starts
        // covering the viewport; counting from the segment's start instead
        // leaves stale segments on screen whenever `rel` exceeds the margin.
        let start = anchor
            .as_ref()
            .and_then(|anchor| Some((self.cache.find(&anchor.row)?, anchor.offset)));
        let (start, above, below) = match start {
            Some((index, offset)) => {
                let rel = u32::try_from(offset).unwrap_or(0);
                (index, margin, below.saturating_add(rel))
            }
            None => (self.cache.len().saturating_sub(1), below, below),
        };

        let mut acc = 0;
        let mut i = start;
        while i < self.cache.len() && acc < below {
            acc += self.reflowed_height(i, width);
            i += 1;
        }
        let mut acc = 0;
        let mut i = start;
        while i > 0 && acc < above {
            i -= 1;
            acc += self.reflowed_height(i, width);
        }

        if let Some(anchor) = anchor
            && let Some(offset) = self.cache.anchor_offset(&anchor, width)
        {
            self.scroll_top = offset;
        }
    }

    /// Reflows the row at `index` if it is stale, then reports the height it
    /// draws at.
    fn reflowed_height(&mut self, index: usize, width: u16) -> u32 {
        if self.cache.get(index).is_some_and(|seg| seg.stale) {
            self.redraw_at(index);
        }
        self.cache.get(index).map_or(0, |seg| seg.height(width))
    }
}

fn find_call<'a>(messages: &'a [DisplayMessage], id: &str) -> Option<&'a DisplayMessage> {
    messages.iter().rev().find_map(|msg| {
        if msg.role.tool_id() == Some(id) {
            Some(msg)
        } else {
            find_call(&msg.calls, id)
        }
    })
}

/// {msg} is {message} from now on.
fn own(msg: &DisplayMessage, message: usize, owners: &mut HashMap<String, CallPlace>) {
    if let Some(id) = msg.role.tool_id() {
        let place = CallPlace {
            message,
            before: None,
        };
        owners.insert(id.to_owned(), place);
    }
    for (place, call) in msg.calls.iter().enumerate() {
        let before = Some(msg.calls_before + place);
        own_call(call, CallPlace { message, before }, owners);
    }
}

fn own_call(call: &DisplayMessage, place: CallPlace, owners: &mut HashMap<String, CallPlace>) {
    if let Some(id) = call.role.tool_id() {
        owners.insert(id.to_owned(), place);
    }
    let below = CallPlace {
        before: None,
        ..place
    };
    for call in &call.calls {
        own_call(call, below, owners);
    }
}

/// The calls of a message that goes.
fn disown(msg: &DisplayMessage, owners: &mut HashMap<String, CallPlace>) {
    if let Some(id) = msg.role.tool_id() {
        owners.remove(id);
    }
    for call in &msg.calls {
        disown(call, owners);
    }
}

fn collect_known<'a>(messages: &'a [DisplayMessage], known: &mut HashSet<&'a str>) {
    for msg in messages {
        if msg.tool_raw_input.is_some() {
            known.extend(msg.role.tool_id());
        }
        collect_known(&msg.calls, known);
    }
}

/// What the panel has to keep of a call that it knows now.
struct KnownCall {
    id: String,
    body: Option<Arc<SharedBuf>>,
    is_backgrounded: bool,
}

/// As [`find_call_mut`], the last row of a call is the one that counts.
fn take_known(
    messages: &mut [DisplayMessage],
    known: &mut HashMap<String, DisplayMessage>,
    found: &mut Vec<KnownCall>,
) {
    for msg in messages.iter_mut().rev() {
        if known.is_empty() {
            return;
        }
        let row = msg.role.tool_id().and_then(|id| known.remove_entry(id));
        if let Some((id, mut row)) = row {
            found.push(KnownCall {
                id,
                body: row.live_body.take(),
                is_backgrounded: row.backgrounded,
            });
            know(msg, row);
            if let Some(KnownCall {
                body: Some(body), ..
            }) = found.last()
            {
                msg.render_snapshot = Some(BufferSnapshot::from_arc(body.read()));
            }
        }
        take_known(&mut msg.calls, known, found);
    }
}

fn know(msg: &mut DisplayMessage, known: DisplayMessage) {
    msg.tool_input = known.tool_input;
    msg.tool_raw_input = known.tool_raw_input;
    // One that is about to start is saved as if it had been interrupted.
    let is_over = msg.role.tool_status() != Some(ToolStatus::InProgress);
    if is_over || known.role.tool_status() == Some(ToolStatus::InProgress) {
        msg.annotation = msg.annotation.take().or(known.annotation);
        msg.tool_output = known.tool_output;
        msg.cut_short = known.cut_short;
    }
    msg.render_header = known.render_header.or(msg.render_header.take());
    msg.agent_link = known.agent_link.or(msg.agent_link);
    if msg.tool_output.is_some() {
        truncate_to_header(&mut msg.text);
    }
}

/// What a worker drew of a call, which comes only once.
fn keep_drawn(known: DisplayMessage, now: &mut DisplayMessage) {
    now.render_snapshot = known.render_snapshot;
    now.render_header = known.render_header;
    now.tool_output = now.tool_output.take().or(known.tool_output);
    now.tool_input = now.tool_input.take().or(known.tool_input);
    now.tool_raw_input = now.tool_raw_input.take().or(known.tool_raw_input);
    now.agent_link = now.agent_link.or(known.agent_link);
    now.annotation = now.annotation.take().or(known.annotation);
    now.cut_short |= known.cut_short;
    if now.tool_output.is_some() {
        truncate_to_header(&mut now.text);
    } else if known.live_output.is_some() {
        now.text = known.text;
        now.live_output = known.live_output;
        now.truncated_lines = known.truncated_lines;
    }
    now.snapshot_theme_gen = known.snapshot_theme_gen;
    now.timestamp = now.timestamp.take().or(known.timestamp);
    let mut made = known.calls;
    for call in &mut now.calls {
        let is_it = |made: &DisplayMessage| made.role.tool_id() == call.role.tool_id();
        if let Some(place) = made.iter().position(is_it) {
            keep_drawn(made.swap_remove(place), call);
        }
    }
}

/// The calls, at any depth, each with how far it got.
fn name_calls(calls: &[DisplayMessage], found: &mut Vec<(String, ToolStatus)>) {
    for call in calls {
        if let DisplayRole::Tool(tool) = &call.role {
            found.push((tool.id.clone(), tool.status));
        }
        name_calls(&call.calls, found);
    }
}

fn find_call_mut<'a>(
    messages: &'a mut [DisplayMessage],
    id: &str,
) -> Option<&'a mut DisplayMessage> {
    messages.iter_mut().rev().find_map(|msg| {
        if msg.role.tool_id() == Some(id) {
            Some(msg)
        } else {
            find_call_mut(&mut msg.calls, id)
        }
    })
}

fn push_path<'a>(msg: &'a DisplayMessage, id: &str, path: &mut Vec<&'a DisplayMessage>) -> bool {
    path.push(msg);
    if msg.role.tool_id() == Some(id) || msg.calls.iter().any(|call| push_path(call, id, path)) {
        return true;
    }
    path.pop();
    false
}

/// The calls that run, each after those it made.
fn collect_running(calls: &[DisplayMessage], running: &mut Vec<String>) {
    for call in calls {
        collect_running(&call.calls, running);
        if let DisplayRole::Tool(tool) = &call.role
            && tool.status == ToolStatus::InProgress
        {
            running.push(tool.id.clone());
        }
    }
}

/// Takes over what the running calls in {msg} draw into.
fn watch_running(
    msg: &mut DisplayMessage,
    live_bufs: &mut HashMap<String, Arc<SharedBuf>>,
    backgrounded: &mut HashSet<String>,
) {
    if let Some(id) = msg.role.tool_id() {
        if let Some(body) = msg.live_body.take() {
            msg.render_snapshot = Some(BufferSnapshot::from_arc(body.read()));
            live_bufs.insert(id.to_owned(), body);
        }
        if msg.backgrounded {
            backgrounded.insert(id.to_owned());
        }
    }
    for call in &mut msg.calls {
        watch_running(call, live_bufs, backgrounded);
    }
}

fn push_call_texts(msg: &DisplayMessage, texts: &mut Vec<(RowName, String)>) {
    let Some(id) = msg.role.tool_id() else {
        return;
    };
    texts.push((RowName::Call(id.to_owned()), search_text_for(msg)));
    if let Some(blocks) = loaded_instructions(msg) {
        let row = RowName::Instructions(id.to_owned());
        texts.push((row, instructions_search_text(blocks)));
    }
    for call in &msg.calls {
        push_call_texts(call, texts);
    }
}

fn loaded_instructions(msg: &DisplayMessage) -> Option<&[InstructionBlock]> {
    msg.tool_output
        .as_deref()?
        .instructions()
        .filter(|blocks| !blocks.is_empty())
}

fn message_style(role: &DisplayRole) -> RoleStyle {
    match role {
        DisplayRole::User => user_style(),
        DisplayRole::Assistant => assistant_style(),
        DisplayRole::Thinking => thinking_style(),
        DisplayRole::Error => error_style(),
        DisplayRole::Done => done_style(),
        DisplayRole::Post(level) => post_style(*level),
        DisplayRole::SystemNote => system_note_style(),
        DisplayRole::Tool(_) => unreachable!(),
    }
}

/// A plan message draws its own rule and path instead of the role prefix;
/// a labelled one draws its label.
fn message_prefix<'a>(msg: &'a DisplayMessage, style: &'a RoleStyle) -> &'a str {
    if msg.plan_path.is_some() {
        ""
    } else {
        msg.label.as_deref().unwrap_or(&style.prefix)
    }
}

/// Carries the role prefix so a query can hit either the prose or the "you"
/// and "thinking" markers the reader sees. Collapsed thinking needs no case of
/// its own: its indicator is drawn from the same prefix.
fn message_search_text(msg: &DisplayMessage) -> String {
    let style = message_style(&msg.role);
    let text = makima_client::plain(&msg.text, &msg.references);
    format!("{}{text}", message_prefix(msg, &style))
}

fn is_image_only(msg: &DisplayMessage) -> bool {
    !msg.images.is_empty() && msg.text == IMAGE_PLACEHOLDER
}

fn visible_message_text(msg: &DisplayMessage) -> &str {
    if is_image_only(msg) {
        ""
    } else if !msg.result_expanded {
        msg.result_preview.as_deref().unwrap_or(&msg.text)
    } else {
        &msg.text
    }
}

/// The stored line of the action is drawn anew, as the key it names may
/// have moved since.
fn child_result_lines(text: &str, agent: Option<AgentId>) -> Vec<Line<'static>> {
    let theme = theme::current();
    let Some((content, _)) = text.rsplit_once('\n') else {
        return plain_lines(text, "", theme.tool, theme.tool_dim);
    };
    let Some((content, hint)) = content.rsplit_once('\n') else {
        return plain_lines(text, "", theme.tool, theme.tool_dim);
    };
    let Some((label, body)) = content.split_once("] ") else {
        return plain_lines(text, "", theme.tool, theme.tool_dim);
    };
    let (body, lookup) = body
        .split_once("\n[Full result lookup: ")
        .map_or((body, None), |(body, lookup)| (body, Some(lookup)));
    let (body, truncated) = body
        .strip_suffix(crate::chat::COMPLETION_TRUNCATED)
        .map_or((body, false), |body| (body, true));
    let mut lines = vec![Line::from(Span::styled(format!("{label}]"), theme.accent))];
    lines.push(Line::from(""));
    lines.extend(
        body.split('\n')
            .map(|line| Line::from(Span::styled(line.to_owned(), theme.assistant))),
    );
    if truncated && let Some(line) = lines.last_mut() {
        line.spans.push(Span::styled(
            crate::chat::COMPLETION_TRUNCATED,
            theme.tool_dim,
        ));
    }
    if let Some(lookup) = lookup {
        lines.push(Line::from(Span::styled(
            format!("[Full result lookup: {lookup}"),
            theme.tool_dim,
        )));
    }
    lines.push(Line::from(Span::styled(hint.to_owned(), theme.tool_dim)));
    lines.push(Line::from(""));
    let action = event_rows::child_action(agent);
    let action_style = if action == event_rows::VIEW_CHILD {
        theme.accent.add_modifier(Modifier::UNDERLINED)
    } else {
        theme.tool_dim
    };
    lines.push(Line::from(Span::styled(action, action_style)));
    lines
}

fn logical_line_count(text: &str) -> usize {
    if text.is_empty() {
        0
    } else {
        text.bytes().filter(|&b| b == b'\n').count() + 1
    }
}

/// Builds ratatui lines for a non-Tool, non-collapsed-Thinking message at the
/// given width. Shared by `rebuild_line_cache` (new messages) and
/// `reflow_text_segment` (stale-on-resize messages) so both paths produce
/// identical segments.
fn build_message_lines(
    msg: &DisplayMessage,
    width: u16,
    chip_end: &'static str,
) -> Vec<Line<'static>> {
    let style = message_style(&msg.role);
    let prefix = message_prefix(msg, &style);
    let text = visible_message_text(msg);
    let marked = (msg.role == DisplayRole::User)
        .then(|| references::stand_ins(text, &msg.references, chip_end))
        .flatten();
    let text = marked.as_ref().map_or(text, |(marked, _)| marked.as_str());
    let is_child_result = msg.result_preview.is_some() && msg.role == DisplayRole::Done;
    let mut lines = if is_child_result {
        child_result_lines(text, msg.result_agent)
    } else if style.use_markdown {
        text_to_lines(
            text,
            prefix,
            style.text_style,
            style.prefix_style,
            width,
            style.max_line_bytes,
        )
    } else {
        plain_lines(text, prefix, style.text_style, style.prefix_style)
    };
    if let Some((_, drawn)) = &marked {
        references::put_back(&mut lines, drawn);
    }
    if msg.agent_link.is_some() {
        for line in &mut lines {
            line.style = line.style.add_modifier(AGENT_LINK);
        }
    }
    if let Some(annotation) = &msg.annotation
        && msg.role == DisplayRole::User
    {
        lines.push(Line::from(Span::styled(
            annotation.clone(),
            theme::current().tool_dim,
        )));
    }
    if let Some(pp) = &msg.plan_path {
        if !msg.text.is_empty() {
            let rule = hr_line(width, theme::current().plan_rule);
            lines.insert(0, rule.clone());
            lines.push(rule);
        } else {
            lines.clear();
        }
        if !msg.text.is_empty() {
            lines.push(Line::from(""));
        }
        lines.push(Line::from(Span::styled(
            pp.to_owned(),
            theme::current().plan_path,
        )));
        if let Some(key) = keybindings::key_of(BuiltinAction::PlanEditor) {
            lines.push(Line::from(Span::styled(
                format!("{key} to open in editor ($VISUAL / $EDITOR)"),
                theme::current().tool_dim,
            )));
        }
    }
    lines
}

/// An image the message carries is all there is to see, so a terminal without
/// graphics gets an `[image]` line in its place. A tool's image already has a
/// header naming the file above it, so it needs no stand-in.
fn message_images(
    msg: &DisplayMessage,
) -> impl Iterator<Item = (ImageSource, Option<&'static str>)> + '_ {
    msg.images
        .iter()
        .map(|source| (source.clone(), Some(IMAGE_PLACEHOLDER)))
        .chain(match msg.tool_output.as_deref() {
            Some(ToolOutput::Image { source, .. }) => Some((source.clone(), None)),
            _ => None,
        })
}
