//! The conversation of an agent as makima-client gives it, in the panel that shows it. The client says
//! which items there are; what is unfolded and where the user looks is the panel's. What it lacks it
//! asks its holder for.

use std::collections::{BTreeMap, BTreeSet};
use std::mem::{self, discriminant};
use std::sync::Arc;

use makima_agent::{CompactionStatus, ToolInput};
use makima_client::CallNews;
use makima_client::view::{Item, Live, MadeCall, Milestone, Spent, ToolState, Used};
use makima_config::{ClockFormat, UiConfig};
use makima_domain::calls::ChildCalls;
use makima_domain::{Post, PostLevel};
use makima_lua::{WinView, as_json};
use makima_providers::{ImageSource, TokenUsage};
use ratatui::Frame;
use ratatui::layout::Rect;
use serde_json::Value;

use super::messages::MessagesPanel;
use super::tool_display::{
    append_annotation, assistant_prefix, chip_prefix, format_timestamp_now, label_prefix,
    thinking_prefix,
};
use super::{DisplayMessage, DisplayRole, IMAGE_PLACEHOLDER, ToolRole, ToolStatus, event_rows};
use crate::app::shell::SHELL_ID_PREFIX;
use crate::selection::Selection;
use crate::theme::ThemesProvider;

/// Calls that are still written have no id here.
const COMING_PREFIX: &str = "coming-";
/// Between a header and its annotation, as the client writes them in one line.
const ANNOTATION: &str = " · ";

/// The width and the height that a splash is wanted in, and for how many seconds it has been shown.
pub type SplashSize = (u16, u16, f32);

#[derive(Debug, PartialEq)]
pub enum Need {
    /// All that this call shows, from now on.
    Body(String),
    /// The items before the first one.
    Earlier,
}

#[derive(Debug, PartialEq)]
pub enum Clicked {
    /// Something that leads to this agent.
    Agent(String),
    /// What a plugin drew for this call.
    Body { call: String, line: Option<u32> },
}

/// A row that is in no conversation. Only this screen knows of it.
struct OwnRow {
    /// It is in front of the item with this number. Without one it is behind all of them, until there
    /// are some.
    before: Option<usize>,
    message: DisplayMessage,
}

/// A prompt or a stop that the conversation has in a moment.
struct EarlyRow {
    /// Once its agent rests after this presentation, the conversation has all that it will get of it.
    presentation: u64,
    message: DisplayMessage,
}

/// The panel has the items with the rows of the holder among them, then those that are `early`, and
/// then what is `written`.
pub struct Talk {
    pub panel: MessagesPanel,
    /// Where `items` begin in the conversation. Each has one message in the panel.
    first: usize,
    items: Vec<Item>,
    /// Items from this one on are new.
    known: usize,
    /// Whether what comes just happened, and was not there before this screen.
    is_live: bool,
    /// In the order of their places.
    own: Vec<OwnRow>,
    /// The oldest first.
    early: Vec<EarlyRow>,
    /// Of the answer that the model still writes, once it has a call in it. Only for a holder that
    /// shows calls as rows from [their names](Self::coming) on.
    written: Vec<DisplayMessage>,
    has_coming_rows: bool,
    /// Calls whose bodies the holder follows.
    looked: BTreeSet<String>,
    /// More was asked for, and is not here yet.
    wants_earlier: bool,
    /// How many rows were below the top of the view before earlier items came.
    below: Option<u32>,
    /// Of pictures that nobody asked for yet: the item, and which of its pictures.
    wanted: Vec<(u32, u32)>,
    pictures: BTreeMap<u32, BTreeMap<u32, ImageSource>>,
    /// Whether the thought is folded that was just written, if not as usual.
    thought: Option<bool>,
    /// The names of calls that the model still writes.
    pub coming: Vec<String>,
    pub retry: Option<String>,
    /// The size that the worker draws the splash of an empty conversation in.
    splash: Option<(u16, u16)>,
    clock: ClockFormat,
}

impl Talk {
    pub fn new(config: UiConfig, themes: Arc<dyn ThemesProvider>) -> Self {
        Self::of(
            config.clock_format,
            MessagesPanel::new(config, None, themes),
        )
    }

    pub fn of(clock: ClockFormat, panel: MessagesPanel) -> Self {
        Self {
            clock,
            panel,
            first: 0,
            items: Vec::new(),
            known: 0,
            is_live: false,
            own: Vec::new(),
            early: Vec::new(),
            written: Vec::new(),
            has_coming_rows: false,
            looked: BTreeSet::new(),
            wants_earlier: false,
            below: None,
            wanted: Vec::new(),
            pictures: BTreeMap::new(),
            thought: None,
            coming: Vec::new(),
            retry: None,
            splash: None,
        }
    }

    pub fn with_coming_rows(mut self) -> Self {
        self.has_coming_rows = true;
        self
    }

    /// Behind everything there is.
    pub fn push_own(&mut self, message: DisplayMessage) {
        if let Some(row) = self.early.last() {
            return self.push_early(message, row.presentation);
        }
        let end = self.end();
        self.own.push(OwnRow {
            before: (end > 0).then_some(end),
            message: message.clone(),
        });
        match self.written.is_empty() {
            true => self.panel.push(message),
            false => self.lay(self.items.len(), Vec::new()),
        }
    }

    /// As [`Self::push_own`], for a prompt or a stop of this presentation. Its item takes the place of this
    /// row. If none comes it stays where it is once its agent [rests](Self::rests).
    pub fn push_early(&mut self, message: DisplayMessage, presentation: u64) {
        self.early.push(EarlyRow {
            presentation,
            message,
        });
        self.lay(self.items.len(), Vec::new());
    }

    /// The conversation does not get them any more. They stay where they are.
    pub fn settle_early(&mut self) {
        self.settle(self.early.len(), None);
    }

    /// The agent does nothing after this presentation, and everything about it is here.
    pub fn rests(&mut self, presentation: u64) {
        let rows = self.early.iter();
        let count = rows.take_while(|row| row.presentation <= presentation);
        self.settle(count.count(), None);
    }

    /// So many of the oldest rows stay in front of the item with this number, or behind all there are.
    fn settle(&mut self, count: usize, before: Option<usize>) {
        let end = Some(self.end()).filter(|end| *end > 0);
        let before = before.or(end);
        let rows = self.early.drain(..count);
        self.own
            .extend(rows.map(|EarlyRow { message, .. }| OwnRow { before, message }));
    }

    /// What is written now stays as it is, as nobody goes on with it.
    pub fn settle_written(&mut self) {
        self.settle_early();
        let before = self.panel.message_count();
        self.panel.flush();
        let new = self.panel.messages().iter().skip(before).cloned();
        self.written.extend(new);
        self.coming.clear();
        let written = mem::take(&mut self.written);
        self.lay(self.items.len(), Vec::new());
        for mut row in written {
            if let DisplayRole::Tool(tool) = &mut row.role {
                tool.status = ToolStatus::Error;
            }
            self.push_own(row);
        }
    }

    /// Whether a stop is the last thing that happened.
    pub fn ends_with_stop(&self) -> bool {
        let last = self.items.last();
        self.early.is_empty() && matches!(last, Some(Item::Milestone(Milestone::Stopped)))
    }

    /// No prompt is on its way.
    pub fn forget_early_prompts(&mut self) {
        let known = self.early.len();
        self.early
            .retain(|row| row.message.role != DisplayRole::User);
        if self.early.len() < known {
            self.lay(self.items.len(), Vec::new());
        }
    }

    /// Older rows than the one that an item stands for now are in front of it for good.
    fn replace_early(&mut self, from: usize, items: &[Item]) {
        let known = mem::replace(&mut self.known, self.first + from + items.len());
        let all = (self.first + from..).zip(items);
        for (index, item) in all.skip_while(|(index, _)| *index < known) {
            let rows = self.early.iter().map(|row| &row.message);
            if let Some(place) = rows.clone().position(|row| stands_for(item, row)) {
                self.settle(place, Some(index));
                self.early.remove(0);
            }
        }
    }

    /// In front of the last prompt with this text, or behind everything if that is still to come.
    pub fn push_own_before(&mut self, prompt: &str, message: DisplayMessage) {
        let is_it = |item: &Item| matches!(item, Item::User { text, .. } if text == prompt);
        let place = self.items.iter().rposition(is_it);
        // The same plan may have been implemented before.
        let is_free = |place: &usize| {
            let before = Some(self.first + place);
            let has_plan = |row: &OwnRow| row.before == before && row.message.plan_path.is_some();
            !self.own.iter().any(has_plan)
        };
        let Some(place) = place.filter(is_free) else {
            return self.push_own(message);
        };
        let before = self.first + place;
        let row = OwnRow {
            before: Some(before),
            message,
        };
        let start = self.place_of(place);
        self.own.insert(self.own_before(before), row);
        let items = self.items.split_off(place);
        self.write_from(start, place, items);
    }

    pub fn clear_own(&mut self) {
        if !(self.own.is_empty() && self.early.is_empty()) {
            self.own.clear();
            self.early.clear();
            let items = mem::take(&mut self.items);
            self.write(0, items);
        }
    }

    /// One more than the number of the last item.
    fn end(&self) -> usize {
        self.first + self.items.len()
    }

    /// How many rows of the holder are in front of the item with this number, or behind the last one.
    fn own_before(&self, item: usize) -> usize {
        let own = self.own.iter();
        own.take_while(|row| row.before.is_some_and(|it| it <= item))
            .count()
    }

    /// The place of an item in the panel.
    fn place_of(&self, index: usize) -> usize {
        index + self.own_before(self.first + index)
    }

    /// Where the row of an item is, or has to go. The rows of the holder in front of it are there
    /// already, unless the item was not.
    fn start_of(&self, index: usize) -> usize {
        self.place_of(index).min(self.panel.message_count())
    }

    /// Puts the messages of items in place of everything from the one at `from` on.
    fn lay(&mut self, from: usize, messages: Vec<DisplayMessage>) {
        self.lay_from(self.start_of(from), from, messages);
    }

    /// The panel changes from its row `start` on.
    fn lay_from(&mut self, start: usize, from: usize, messages: Vec<DisplayMessage>) {
        let mut own = start - from;
        let end = from + messages.len();
        let mut all = Vec::new();
        for (index, message) in (from..).zip(messages) {
            let before = self.own_before(self.first + index);
            all.extend(self.own[own.min(before)..before].iter().map(own_message));
            own = own.max(before);
            all.push(message);
        }
        if end > 0 {
            for row in &mut self.own {
                row.before = row.before.or(Some(self.first + end));
            }
        }
        all.extend(self.own[own..].iter().map(own_message));
        let early = self.early.iter().map(|row| &row.message);
        all.extend(early.chain(&self.written).cloned());
        self.panel.rewrite(start, all);
    }

    pub fn calls(&self) -> Vec<String> {
        calls_in(&self.items)
    }

    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    /// The conversation of another agent comes.
    pub fn clear(&mut self) {
        self.first = 0;
        self.items.clear();
        self.known = 0;
        self.is_live = false;
        self.own.clear();
        self.early.clear();
        self.written.clear();
        self.panel.rewrite(0, Vec::new());
        self.looked.clear();
        self.wants_earlier = false;
        self.pictures.clear();
        self.panel.enable_auto_scroll();
    }

    /// Whether the items that come next just happened, or are what was there before.
    pub fn follows(&mut self, is_live: bool) {
        self.is_live = is_live;
    }

    /// `items` touch what is there on either side, or are within.
    pub fn show(&mut self, total: u32, at: u32, items: Vec<Item>) {
        let (total, at) = (total as usize, at as usize);
        if self.items.is_empty() {
            self.first = at;
        }
        if at < self.first {
            let panel = &self.panel;
            self.below = Some(panel.content_len().saturating_sub(panel.scroll_top()));
            self.wants_earlier = false;
            let known = (at + items.len()).saturating_sub(self.first);
            let known = self.items.split_off(known.min(self.items.len()));
            self.items.clear();
            self.first = at;
            self.write(0, items.into_iter().chain(known).collect());
            return self.cut(total);
        }
        let mut place = at - self.first;
        let mut items = items.into_iter();
        while let Some(known) = self.items.get_mut(place) {
            let Some(item) = items.next() else {
                return self.cut(total);
            };
            match (&item, &*known) {
                (new, old) if new == old => {}
                (new, old) if row_of(new).is_some() && row_of(new) == row_of(old) => {
                    self.panel.replace_call(message_of(&item));
                    *known = item;
                }
                (new, old) if is_renamed(new, old) => {
                    *known = item;
                    let label = label_of(&self.items[place]);
                    self.panel.set_label(self.place_of(place), label);
                }
                (
                    Item::User {
                        text,
                        pictures,
                        references,
                    },
                    Item::User {
                        text: old_text,
                        pictures: old_pictures,
                        ..
                    },
                ) if text == old_text && pictures == old_pictures => {
                    let references = references.clone();
                    *known = item;
                    self.panel.set_references(self.place_of(place), references);
                }
                _ => {
                    // What is behind them stays as it is.
                    let end = self.items.len().min(place + 1 + items.len());
                    let behind = self.items.split_off(end);
                    let known = self.items.split_off(place);
                    let items = [item].into_iter().chain(items);
                    let mut items: Vec<Item> = items.collect();
                    if behind.is_empty() {
                        // Another try took the place of the one before, and what it has is new.
                        let kind =
                            |(new, old): (&Item, &Item)| discriminant(new) == discriminant(old);
                        let same = items.iter().zip(&known).take_while(|it| kind(*it)).count();
                        if same < known.len() {
                            self.known = self.known.min(self.first + place + same);
                        }
                    }
                    items.extend(behind);
                    self.write(place, items);
                    return self.cut(total);
                }
            }
            place += 1;
        }
        self.write(self.items.len(), items.collect());
        self.cut(total);
    }

    /// A call that runs, of which only what changed is here.
    pub fn show_call(&mut self, news: CallNews) {
        let CallNews {
            at,
            mut item,
            made,
            dropped,
        } = news;
        let Some(place) = (at as usize).checked_sub(self.first) else {
            return;
        };
        let Some(Item::Tool { made: known, .. }) = self.items.get_mut(place) else {
            return;
        };
        let message = message_of(&item);
        let dropped = dropped as usize;
        self.panel
            .change_call(message, calls_of(&made, 0).0, dropped);
        let mut known = mem::take(known);
        for call in made {
            match known.iter_mut().rev().find(|it| it.call == call.call) {
                Some(known) => *known = call,
                None => known.push(call),
            }
        }
        known.drain(..dropped.min(known.len()));
        if let Item::Tool { made, .. } = &mut item {
            *made = known;
        }
        self.items[place] = item;
    }

    fn cut(&mut self, total: usize) {
        let kept = total.saturating_sub(self.first);
        if kept < self.items.len() {
            self.items.truncate(kept);
            // Without any it begins anew, and rows of the holder find their places again.
            if total == 0 {
                self.is_live = false;
            } else {
                self.known = total;
                self.own
                    .retain(|row| row.before.is_none_or(|it| it <= total));
            }
            self.lay(kept, Vec::new());
        }
    }

    fn write(&mut self, from: usize, items: Vec<Item>) {
        self.write_from(self.start_of(from), from, items);
    }

    /// A worker says that an agent rests a moment before the record of its stopped turn. The row that stood
    /// for the stop was [settled](Self::rests) by then, and the record is the same stop. Gives the place in the
    /// panel that it had, if there was one.
    fn drop_settled_stop(&mut self, from: usize, items: &[Item]) -> Option<usize> {
        let is_stop = |item: &Item| matches!(item, Item::Milestone(Milestone::Stopped));
        let at = items.iter().position(is_stop)?;
        let index = self.first + from + at;
        if index < self.known {
            return None;
        }
        let earlier = items[..at].iter().rev();
        let earlier = earlier.chain(self.items[..from].iter().rev());
        let is_of_turn = |item: &&Item| !is_stop(item) && !matches!(item, Item::User { .. });
        let since = index - earlier.take_while(is_of_turn).count();
        let (place, row) = self.own.iter().enumerate().rev().find_map(|(place, row)| {
            // Fewer items may have taken the place of those before it.
            let before = row
                .before
                .filter(|it| (since..=index).contains(it.min(&index)))?;
            let is_it = row.message.text == event_rows::CANCELLED_TEXT;
            is_it.then_some((place, before - self.first + place))
        })?;
        self.own.remove(place);
        let behind = self.panel.messages()[row + 1..].to_vec();
        self.panel.rewrite(row, behind);
        Some(row)
    }

    fn write_from(&mut self, start: usize, from: usize, items: Vec<Item>) {
        // It may also have been behind the first row that changes.
        let dropped = self.drop_settled_stop(from, &items);
        let start = start - usize::from(dropped.is_some_and(|row| row < start));
        let is_new = |item: &Item| row_of(item).is_some_and(|call| !self.panel.has_tool(call));
        let messages = items.iter().map(|item| {
            let mut message = message_of(item);
            // Of one that was there before, nobody here saw the beginning.
            if self.is_live && is_running(item) && is_new(item) {
                message.timestamp = Some(format_timestamp_now(self.clock));
            }
            message
        });
        let messages = messages.collect();
        let known = self.known;
        self.replace_early(from, &items);
        self.lay_from(start, from, messages);
        let all = (from..).zip(&items);
        let mut new = all.skip_while(|(index, _)| self.first + index < known);
        if let Some((index, _)) = new.find(|(_, item)| matches!(item, Item::Thinking { .. }))
            && let Some(is_folded) = self.panel.take_thought_fold().or(self.thought.take())
        {
            self.panel.fold_thought(self.place_of(index), is_folded);
        }
        for (index, item) in items.iter().enumerate() {
            let at = (self.first + from + index) as u32;
            if let Item::User { pictures, .. } | Item::Agent { pictures, .. } = item {
                let pictures = (0..*pictures).map(|picture| (at, picture));
                self.wanted.extend(pictures);
            }
        }
        self.items.extend(items);
    }

    pub fn take_wanted(&mut self) -> Vec<(u32, u32)> {
        mem::take(&mut self.wanted)
    }

    pub fn have_picture(&mut self, (item, picture): (u32, u32), source: ImageSource) {
        let pictures = self.pictures.entry(item).or_default();
        pictures.insert(picture, source);
        let pictures = pictures.values().cloned().collect();
        if let Some(index) = (item as usize).checked_sub(self.first) {
            self.panel.set_images(self.place_of(index), pictures);
        }
    }

    pub fn live(&mut self, live: &Live) {
        self.coming.clone_from(&live.coming);
        self.retry.clone_from(&live.retry);
        if live.is_anew && !mem::take(&mut self.written).is_empty() {
            self.lay(self.items.len(), Vec::new());
        }
        let panel = &mut self.panel;
        if live.is_anew {
            self.thought = panel.take_thought_fold();
            panel.streaming_text.clear();
            panel.streaming_thinking.clear();
        }
        let of_text = live
            .writer
            .as_deref()
            .map_or_else(assistant_prefix, chip_prefix);
        panel.streaming_text.set_prefix(of_text);
        let of_thinking = live
            .thinker
            .as_deref()
            .map_or_else(thinking_prefix, label_prefix);
        panel.streaming_thinking.set_prefix(of_thinking);
        if !live.text.is_empty() {
            panel.streaming_text.push(&live.text);
        }
        if !live.thinking.is_empty() {
            panel.streaming_thinking.push(&live.thinking);
        }
        if self.has_coming_rows {
            self.write_coming();
        }
    }

    /// Text is behind the thoughts and in front of the calls, and does not move any more then.
    fn write_coming(&mut self) {
        let is_coming = |row: &&DisplayMessage| row.role.tool_id().is_some();
        let known = self.written.iter().filter(is_coming).count();
        let before = self.panel.message_count();
        if self.coming.len() > known {
            self.panel.flush();
        } else if !self.panel.streaming_text.is_empty() {
            self.panel.flush_thinking();
        }
        for index in known..self.coming.len() {
            let role = ToolRole {
                id: format!("{COMING_PREFIX}{index}"),
                status: ToolStatus::InProgress,
                name: self.coming[index].as_str().into(),
            };
            let role = DisplayRole::Tool(Box::new(role));
            self.panel.push(DisplayMessage {
                timestamp: Some(format_timestamp_now(self.clock)),
                ..DisplayMessage::new(role, String::new())
            });
        }
        let new = self.panel.messages().iter().skip(before).cloned();
        self.written.extend(new);
    }

    /// All that a call shows, once it is known. What no plugin draws is folded here.
    pub fn body(&mut self, call: &str, header: Option<&str>, text: String, styled: Option<&str>) {
        match header.map(as_json::body) {
            // A tool that is gone, or that was called wrongly, only says its name.
            Some(Ok(header)) if self.panel.tool_name(call) == Some(&header.first_line_text()) => {}
            Some(Ok(header)) => self.panel.tool_header_snapshot(call, header, None, None),
            Some(Err(error)) => tracing::warn!(%error, "a header cannot be read"),
            None => {}
        }
        match styled.map(as_json::body) {
            Some(Ok(body)) => {
                self.panel.set_output(call, None);
                self.panel.tool_snapshot(call, body, None);
            }
            Some(Err(error)) => tracing::warn!(%error, "a body cannot be read"),
            None => {
                let text = Some(text).filter(|text| !text.is_empty());
                self.panel.set_output(call, text);
            }
        }
    }

    /// What the worker has to hear of the splash since the last time: it draws one for as long as that
    /// is on screen, and is told when it is not any more.
    pub fn follow_splash(&mut self) -> Option<Option<SplashSize>> {
        let wanted = self.panel.wanted_splash();
        let size = wanted.map(|(width, height, _)| (width, height));
        if size == self.splash {
            return None;
        }
        self.splash = size;
        Some(wanted)
    }

    /// The next worker knows nothing of it.
    pub fn forget_splash(&mut self) {
        self.splash = None;
    }

    /// What the last frame lacked.
    pub fn drawn(&mut self) -> Vec<Need> {
        let drawn = self.panel.drawn_calls();
        let drawn = drawn.filter(|call| !call.starts_with(COMING_PREFIX));
        let new = drawn.filter(|call| !self.looked.contains(*call) && !self.is_compaction(call));
        let new: Vec<String> = new.map(str::to_owned).collect();
        self.looked.extend(new.iter().cloned());
        let mut wanted: Vec<Need> = new.into_iter().map(Need::Body).collect();
        if self.first > 0 && self.panel.scroll_top() == 0 && !self.wants_earlier {
            self.wants_earlier = true;
            wanted.push(Need::Earlier);
        }
        wanted
    }

    /// The worker knows no call of this name.
    fn is_compaction(&self, call: &str) -> bool {
        let mut items = self.items.iter();
        items.any(|item| matches!(item, Item::Milestone(_)) && row_of(item) == Some(call))
    }

    pub fn draw(&mut self, frame: &mut Frame, area: Rect, is_selecting: bool, is_covered: bool) {
        self.panel.view(frame, area, is_selecting, !is_covered);
        // The user goes on looking at the same row.
        if let Some(below) = self.below.take() {
            let top = self.panel.content_len().saturating_sub(below);
            self.panel.set_scroll_top(top);
            self.panel.view(frame, area, is_selecting, !is_covered);
        }
    }

    pub fn click(&mut self, (column, row): (u16, u16), area: Rect) -> Option<Clicked> {
        if let Some(agent) = self.panel.result_navigation_at(row, area) {
            let is_text = self.panel.is_text_at(row, column, area);
            return is_text.then(|| Clicked::Agent(agent.to_string()));
        }
        if let Some((call, line)) = self.panel.call_at(row, area)
            && self.panel.has_snapshot(call)
        {
            let line = line.and_then(|line| u32::try_from(line).ok());
            let call = call.to_owned();
            return Some(Clicked::Body { call, line });
        }
        self.panel.handle_click(row, area);
        None
    }

    pub fn selected(&self, selection: &Selection, area: Rect) -> String {
        self.panel.extract_selection_text(selection, area)
    }

    pub fn win_view(&self) -> WinView {
        self.panel.win_view()
    }
}

/// All calls of these items, also those that others made.
pub fn calls_in(items: &[Item]) -> Vec<String> {
    let mut calls = Vec::new();
    for item in items {
        if let Item::Tool { call, made, .. } = item {
            calls.push(call.clone());
            calls.extend(made.iter().map(|made| made.call.clone()));
        }
    }
    calls
}

fn stands_for(item: &Item, early: &DisplayMessage) -> bool {
    match item {
        Item::User { .. } => early.role == DisplayRole::User && early.text == text_of(item),
        Item::Milestone(Milestone::Stopped) => early.text == event_rows::cancelled().text,
        _ => false,
    }
}

fn own_message(row: &OwnRow) -> DisplayMessage {
    row.message.clone()
}

fn status_of(state: ToolState) -> ToolStatus {
    match state {
        ToolState::Running => ToolStatus::InProgress,
        ToolState::Done => ToolStatus::Success,
        ToolState::Failed => ToolStatus::Error,
    }
}

fn text_of(item: &Item) -> String {
    match item {
        Item::User { text, pictures, .. } | Item::Agent { text, pictures, .. }
            if text.is_empty() && *pictures > 0 =>
        {
            IMAGE_PLACEHOLDER.to_owned()
        }
        Item::User { text, .. }
        | Item::Agent { text, .. }
        | Item::Thinking { text, .. }
        | Item::Note { text, .. }
        | Item::SystemNote { text } => text.clone(),
        Item::Tool {
            header,
            lines,
            annotation,
            ..
        } => {
            let header = without(header, annotation.as_deref());
            let lines = lines.iter().map(String::as_str);
            let text: Vec<&str> = [header].into_iter().chain(lines).collect();
            text.join("\n")
        }
        Item::Milestone(_) => String::new(),
    }
}

/// The name of the row in the panel that shows how the item goes.
fn row_of(item: &Item) -> Option<&str> {
    match item {
        Item::Tool { call, .. } | Item::Milestone(Milestone::Compaction { call, .. }) => Some(call),
        _ => None,
    }
}

fn milestone_row(milestone: &Milestone) -> DisplayMessage {
    match milestone {
        Milestone::Stopped => event_rows::cancelled(),
        Milestone::WentBack { turn } => event_rows::went_back(*turn as usize),
        Milestone::Compaction {
            call,
            state,
            strategy,
            before,
            after,
            summary,
            error,
        } => {
            let status = match (state, error) {
                (ToolState::Running, _) => None,
                (ToolState::Done, _) => Some(CompactionStatus::Completed),
                (ToolState::Failed, Some(_)) => Some(CompactionStatus::Failed),
                (ToolState::Failed, None) => Some(CompactionStatus::Cancelled),
            };
            event_rows::compaction(
                call.clone(),
                status,
                strategy.as_deref(),
                (*before, *after),
                error.as_deref(),
                summary.clone(),
            )
        }
        Milestone::Result {
            agent,
            from,
            text,
            output,
        } => {
            let output: Vec<Value> = serde_json::from_str(output.text()).unwrap_or_default();
            event_rows::format_child_result_notice(from, text, &output, agent.parse().ok())
        }
        Milestone::Post { text, level, agent } => event_rows::post_message(&Post {
            text: text.clone(),
            level: PostLevel::parse(level).unwrap_or_default(),
            agent: agent.clone(),
        }),
        Milestone::Plan { path, text } => DisplayMessage::plan(text.clone(), path.clone()),
    }
}

/// What stands in front of it instead of the usual, for whom a plugin named.
fn label_of(item: &Item) -> Option<Arc<str>> {
    match item {
        Item::Agent { writer, .. } => writer.as_deref().map(chip_prefix),
        Item::Thinking { writer, .. } => writer.as_deref().map(label_prefix),
        _ => None,
    }
}

/// Whether nothing is new but what whoever wrote it is called.
fn is_renamed(new: &Item, old: &Item) -> bool {
    match (new, old) {
        (
            Item::Agent { text, pictures, .. },
            Item::Agent {
                text: old_text,
                pictures: old_pictures,
                ..
            },
        ) => text == old_text && pictures == old_pictures,
        (Item::Thinking { text, .. }, Item::Thinking { text: old_text, .. }) => text == old_text,
        _ => false,
    }
}

fn message_of(item: &Item) -> DisplayMessage {
    match item {
        Item::Milestone(milestone) => return milestone_row(milestone),
        Item::SystemNote { text } => return event_rows::system_note(text.clone()),
        _ => {}
    }
    let role = match item {
        Item::User { .. } => DisplayRole::User,
        Item::Agent { .. } => DisplayRole::Assistant,
        Item::Thinking { .. } => DisplayRole::Thinking,
        Item::Note { is_error: true, .. } => DisplayRole::Error,
        Item::Note { .. } | Item::Milestone(_) => DisplayRole::Done,
        Item::SystemNote { .. } => DisplayRole::SystemNote,
        Item::Tool {
            call, name, state, ..
        } => DisplayRole::Tool(Box::new(ToolRole {
            id: call.clone(),
            status: status_of(*state),
            name: name.as_str().into(),
        })),
    };
    let mut message = DisplayMessage::new(role, text_of(item));
    match item {
        Item::Agent { .. } | Item::Thinking { .. } => message.label = label_of(item),
        Item::Tool {
            call,
            name,
            header,
            annotation,
            output_lines,
            made,
            made_before,
            shows_made,
            spent,
            ..
        } => {
            message.annotation = annotated(annotation.as_deref(), *output_lines);
            show_spent(&mut message, spent.as_ref());
            message.children = shows_made.then_some(ChildCalls::Result);
            message.calls = calls_of(made, 0).0;
            message.calls_before = *made_before as usize;
            if call.starts_with(SHELL_ID_PREFIX) {
                let input = ToolInput::Code {
                    language: name.as_str().into(),
                    code: header.clone(),
                };
                message.tool_input = Some(Arc::new(input));
            }
        }
        Item::User { references, .. } => message.references.clone_from(references),
        Item::Note { .. } | Item::SystemNote { .. } | Item::Milestone(_) => {}
    }
    message
}

fn is_running(item: &Item) -> bool {
    let running = ToolState::Running;
    matches!(item, Item::Tool { state, .. } | Item::Milestone(Milestone::Compaction { state, .. }) if *state == running)
}

/// The panel has a place of its own for the annotation.
fn without<'a>(header: &'a str, annotation: Option<&str>) -> &'a str {
    let short = annotation.and_then(|it| header.strip_suffix(it)?.strip_suffix(ANNOTATION));
    short.unwrap_or(header)
}

/// As a session of makima says how much a call said.
fn annotated(annotation: Option<&str>, lines: u32) -> Option<String> {
    let mut annotation = annotation.map(str::to_owned);
    if lines > 0 {
        append_annotation(&mut annotation, &format!("{lines} lines"));
    }
    annotation
}

fn tokens_of(used: Used) -> String {
    let tokens = TokenUsage {
        input: used.input,
        output: used.output,
        ..TokenUsage::default()
    };
    let cost = used.cost.map(|cost| cost as f64 / 1e6);
    match used.is_total {
        true => tokens.format_sum_cost(cost),
        false => tokens.format(cost),
    }
}

fn show_spent(message: &mut DisplayMessage, spent: Option<&Spent>) {
    let Some(Spent { used, noted, model }) = spent else {
        return;
    };
    message.turn_usage = used.map(tokens_of).or_else(|| noted.clone());
    if let Some(model) = model {
        append_annotation(&mut message.annotation, model);
    }
}

/// The calls of this depth at the front, and how many of `made` they and theirs are.
fn calls_of(made: &[MadeCall], depth: u32) -> (Vec<DisplayMessage>, usize) {
    let mut calls = Vec::new();
    let mut at = 0;
    while let Some(call) = made.get(at).filter(|call| call.depth == depth) {
        let role = ToolRole {
            id: call.call.clone(),
            status: status_of(call.state),
            name: call.name.as_str().into(),
        };
        let header = without(&call.header, call.annotation.as_deref()).to_owned();
        let mut message = DisplayMessage::new(DisplayRole::Tool(Box::new(role)), header);
        message.annotation = annotated(call.annotation.as_deref(), call.output_lines);
        show_spent(&mut message, call.spent.as_ref());
        message.children = call.shows_made.then_some(ChildCalls::Result);
        let (deeper, count) = calls_of(&made[at + 1..], depth + 1);
        message.calls = deeper;
        message.calls_before = call.made_before as usize;
        calls.push(message);
        at += 1 + count;
    }
    (calls, at)
}

#[cfg(test)]
mod tests {
    use ratatui::Terminal;
    use ratatui::backend::TestBackend;
    use ratatui::style::Style;
    use test_case::test_case;

    use super::*;
    use crate::theme::{self, InMemoryThemesProvider};

    fn user(text: &str) -> Item {
        Item::User {
            text: text.to_owned(),
            pictures: 0,
            references: Vec::new(),
        }
    }

    fn call(state: ToolState, line: &str) -> Item {
        Item::Tool {
            call: "call".to_owned(),
            name: "bash".to_owned(),
            header: "true".to_owned(),
            state,
            lines: vec![line.to_owned()],
            duration_ms: None,
            annotation: None,
            output_lines: 0,
            made: Vec::new(),
            made_before: 0,
            shows_made: false,
            spent: None,
        }
    }

    fn talk() -> Talk {
        let themes = Arc::new(InMemoryThemesProvider::bundled());
        let mut talk = Talk::new(UiConfig::default(), themes);
        talk.show(12, 10, vec![user("ten"), call(ToolState::Running, "one")]);
        talk
    }

    fn stop() -> DisplayMessage {
        event_rows::cancelled()
    }

    fn prompt(text: &str) -> DisplayMessage {
        DisplayMessage::new(DisplayRole::User, text.to_owned())
    }

    fn stopped() -> Item {
        Item::Milestone(Milestone::Stopped)
    }

    fn thinks(text: &str) -> Item {
        Item::Thinking {
            text: text.to_owned(),
            writer: None,
        }
    }

    #[test_case(2, 3 ; "that_still_works")]
    #[test_case(3, 2 ; "that_rests")]
    fn a_stop_stays_in_front_of_what_comes_from_an_agent(rests_at: u64, place: usize) {
        let mut talk = talk();
        talk.push_early(stop(), 3);
        talk.rests(rests_at);
        talk.show(13, 12, vec![user("next")]);
        assert_eq!(talk.panel.messages()[place].text, stop().text);
        assert_eq!(talk.panel.message_count(), 4);
    }

    /// The worker may say that the agent rests before the last records of its turn.
    #[test_case(&[1], &[] ; "alone")]
    #[test_case(&[2], &["half a tho"] ; "with_what_was_written")]
    #[test_case(&[1, 1], &["half a tho"] ; "one_after_the_other")]
    fn a_stop_that_is_told_after_its_agent_rests_is_there_once(parts: &[usize], before: &[&str]) {
        let mut talk = talk();
        talk.push_early(stop(), 3);
        talk.rests(3);
        let mut items: Vec<Item> = before.iter().map(|text| thinks(text)).collect();
        items.push(stopped());
        let mut known = 12;
        for part in parts {
            let part: Vec<Item> = items.drain(..part).collect();
            let end = known + part.len() as u32;
            talk.show(end, known, part);
            known = end;
        }
        let stop = stop().text;
        let expected: Vec<&str> = before.iter().copied().chain([&*stop]).collect();
        assert_eq!(texts(&talk)[2..], expected);
        talk.show(known + 2, known, vec![user("go"), stopped()]);
        assert_eq!(texts(&talk)[2 + expected.len()..], ["go", &*stop]);
    }

    /// The record may come together with the end of what stands in front of the stop.
    #[test]
    fn a_stop_that_is_told_with_a_change_before_it_is_there_once() {
        let mut talk = talk();
        talk.show(13, 12, vec![thinks("half")]);
        talk.push_early(stop(), 3);
        talk.rests(3);
        talk.show(14, 12, vec![thinks("half a tho"), stopped()]);
        assert_eq!(texts(&talk)[2..], ["half a tho", &*stop().text]);
    }

    fn answer(text: &str) -> Item {
        Item::Agent {
            text: text.to_owned(),
            writer: None,
            pictures: 0,
        }
    }

    /// A new answer that was stopped takes the place of the one before, and of all that there was of it.
    #[test_case(vec![answer("old")], vec![], 1 ; "of_an_answer")]
    #[test_case(vec![thinks("old"), answer("old")], vec![thinks("hm")], 1 ; "of_as_much_as_there_is_now")]
    #[test_case(vec![thinks("old"), answer("old"), thinks("older")], vec![], 1 ; "of_more")]
    #[test_case(vec![answer("old")], vec![], 0 ; "of_an_answer_before_the_agent_rests")]
    fn the_stop_of_another_try_is_there_once(old: Vec<Item>, new: Vec<Item>, rests: u64) {
        let mut talk = talk();
        let items = [vec![user("go")], old].concat();
        talk.show(12 + items.len() as u32, 12, items);
        talk.push_early(stop(), 1);
        talk.rests(rests);
        let items = [new.clone(), vec![stopped()]].concat();
        talk.show(13 + items.len() as u32, 13, items);
        talk.rests(1);
        let expected = new.iter().map(text_of).chain([stop().text]);
        let expected: Vec<String> = expected.collect();
        assert_eq!(texts(&talk)[3..], expected);
    }

    /// Nothing of it ran, so no record tells of the first one.
    #[test]
    fn the_stop_of_the_next_turn_leaves_the_one_before_it() {
        let mut talk = talk();
        talk.push_early(stop(), 3);
        talk.rests(3);
        talk.show(14, 12, vec![user("go"), stopped()]);
        let stop = stop().text;
        assert_eq!(texts(&talk)[2..], [&*stop, "go", &*stop]);
    }

    #[test]
    fn the_end_of_what_was_stopped_goes_in_front_of_the_stop() {
        let mut talk = talk();
        talk.push_early(stop(), 3);
        talk.show(14, 12, vec![thinks("half a tho"), stopped()]);
        assert_eq!(texts(&talk)[2..], ["half a tho", &*stop().text]);
        assert!(talk.ends_with_stop());
    }

    /// The first one never ran.
    #[test]
    fn a_prompt_that_is_sent_again_takes_the_place_of_the_second_one() {
        let mut talk = talk();
        talk.push_early(prompt("go"), 1);
        talk.push_early(stop(), 1);
        talk.rests(1);
        talk.push_early(prompt("go"), 2);
        talk.show(14, 12, vec![user("go"), thinks("well")]);
        let expected = ["go", &*stop().text, "go", "well"];
        assert_eq!(texts(&talk)[2..], expected);
    }

    fn writes(text: &str, thinking: &str, is_anew: bool) -> Live {
        Live {
            is_anew,
            text: text.to_owned(),
            thinking: thinking.to_owned(),
            ..Live::default()
        }
    }

    #[test]
    fn what_was_written_until_the_worker_went_is_a_row() {
        let mut talk = talk().with_coming_rows();
        talk.live(&writes("half an ans", "", false));
        talk.settle_written();
        talk.push_own(prompt("it is gone"));
        assert_eq!(texts(&talk)[2..], ["half an ans", "it is gone"]);
        assert!(talk.panel.streaming_text.is_empty());
    }

    fn is_folded(talk: &Talk, index: usize) -> bool {
        talk.panel.messages()[index].thinking_collapsed
    }

    #[test_case(true ; "its_row_comes_first")]
    #[test_case(false ; "what_was_written_goes_first")]
    fn a_thought_stays_open_once_it_is_done(row_first: bool) {
        let config = UiConfig {
            thinking_lines: 0,
            ..UiConfig::default()
        };
        let mut talk = Talk::new(config, Arc::new(InMemoryThemesProvider::bundled()));
        talk.show(1, 0, vec![user("go")]);
        talk.live(&writes("", "why", false));
        talk.panel.open_written_thought();
        let row = |talk: &mut Talk| talk.show(2, 1, vec![thinks("why")]);
        if row_first {
            row(&mut talk);
        }
        talk.live(&writes("", "", true));
        if !row_first {
            row(&mut talk);
        }
        assert!(!is_folded(&talk, 1));
        talk.live(&writes("", "and then", false));
        talk.show(3, 2, vec![thinks("and then")]);
        assert!(is_folded(&talk, 2));
    }

    /// The second prompt with it is not here yet.
    #[test]
    fn a_plan_that_is_implemented_twice_is_in_front_of_each_prompt() {
        let mut talk = talk();
        let plan = || DisplayMessage::plan("plan".to_owned(), "path".to_owned());
        talk.show(13, 12, vec![user("do it")]);
        talk.push_own_before("do it", plan());
        talk.push_own_before("do it", plan());
        talk.show(14, 13, vec![user("do it")]);
        assert_eq!(texts(&talk)[2..], ["plan", "do it", "plan", "do it"]);
    }

    /// As when a record did not fit. Nobody else knows these rows.
    #[test]
    fn rows_of_the_holder_are_where_they_were_when_everything_comes_again() {
        let mut talk = talk();
        let rows = || vec![user("a"), user("b"), user("c")];
        talk.clear();
        talk.show(1, 0, vec![user("a")]);
        talk.push_own(prompt("note"));
        talk.show(3, 0, rows());
        talk.show(0, 0, Vec::new());
        talk.show(3, 0, rows());
        assert_eq!(texts(&talk), ["a", "note", "b", "c"]);
    }

    #[test]
    fn a_row_in_front_changes_nothing_that_the_user_opened() {
        const NOTE: &str = "2 servers are not ready";
        let mut talk = talk();
        talk.show(14, 12, vec![user("go"), thinks("why")]);
        talk.panel.annotate_last_user_message(NOTE.to_owned());
        talk.panel.fold_thought(3, false);
        talk.show(15, 10, vec![user("other"), user("one more")]);
        let rows = vec![call(ToolState::Running, "one"), user("go"), thinks("why")];
        talk.show(15, 12, rows);
        let messages = talk.panel.messages();
        assert_eq!(messages[3].annotation.as_deref(), Some(NOTE));
        assert!(!is_folded(&talk, 4));
    }

    fn texts(talk: &Talk) -> Vec<&str> {
        let messages = talk.panel.messages.iter();
        messages.map(|message| message.text.as_str()).collect()
    }

    #[test_case(13, 12, vec![user("new")], &["ten", "true\none", "new"] ; "a new one")]
    #[test_case(12, 11, vec![call(ToolState::Done, "two")], &["ten", "true\ntwo"] ; "a call that ended")]
    #[test_case(12, 8, vec![user("eight"), user("nine")], &["eight", "nine", "ten", "true\none"] ; "earlier ones")]
    #[test_case(12, 9, vec![user("nine"), user("other")], &["nine", "other", "true\none"] ; "earlier ones and a change")]
    #[test_case(12, 10, vec![user("other")], &["other", "true\none"] ; "a change before others")]
    #[test_case(11, 11, Vec::new(), &["ten"] ; "a fork")]
    #[test_case(12, 10, vec![user("other"), user("end")], &["other", "end"] ; "a fork that went on")]
    fn items_take_their_place(total: u32, at: u32, items: Vec<Item>, expected: &[&str]) {
        let mut talk = talk();
        talk.show(total, at, items);
        assert_eq!(texts(&talk), expected);
        assert_eq!(talk.items.len(), expected.len());
    }

    /// Each item is drawn once, whatever changed since the last frame.
    #[test]
    fn a_command_of_the_user_is_drawn_once() {
        let themes = Arc::new(InMemoryThemesProvider::bundled());
        let mut talk = Talk::new(UiConfig::default(), themes);
        let mut terminal = Terminal::new(TestBackend::new(60, 30)).unwrap();
        let mut draw = |talk: &mut Talk| {
            let area = Rect::new(0, 0, 60, 30);
            terminal
                .draw(|frame| talk.draw(frame, area, false, false))
                .unwrap();
            talk.drawn();
            let cells = terminal.backend().buffer().content().iter();
            cells.map(|cell| cell.symbol()).collect::<String>()
        };
        talk.show(2, 0, vec![user("one"), user("two")]);
        draw(&mut talk);
        talk.show(4, 2, vec![user("! true"), call(ToolState::Running, "")]);
        draw(&mut talk);
        for state in [ToolState::Running, ToolState::Done] {
            talk.show(4, 3, vec![call(state, "printed")]);
            let shown = draw(&mut talk);
            assert_eq!(shown.matches("printed").count(), 1, "{shown}");
            assert!(shown.contains("! true"), "{shown}");
        }
    }

    /// A call that somebody sees begin says when it did.
    #[test_case(true ; "of_a_session_that_goes_on")]
    #[test_case(false ; "that_was_there_before")]
    fn the_first_row_says_when_it_began(is_live: bool) {
        let themes = Arc::new(InMemoryThemesProvider::bundled());
        let mut talk = Talk::new(UiConfig::default(), themes);
        let has_time = |talk: &Talk| talk.panel.messages()[0].timestamp.is_some();
        talk.follows(is_live);
        talk.show(1, 0, vec![call(ToolState::Running, "")]);
        assert_eq!(has_time(&talk), is_live);

        // It is no newer because it is written again.
        talk.follows(true);
        talk.push_own(prompt("own"));
        talk.clear_own();
        assert_eq!(has_time(&talk), is_live);
        talk.show(1, 0, vec![call(ToolState::Done, "printed")]);
        assert_eq!(has_time(&talk), is_live);

        // Another journal in its place was there before.
        talk.show(0, 0, Vec::new());
        talk.show(1, 0, vec![call(ToolState::Running, "")]);
        assert!(!has_time(&talk));
    }

    #[test]
    fn a_call_that_ended_keeps_what_it_shows() {
        let mut talk = talk();
        talk.body(
            "call",
            None,
            String::new(),
            Some(r#"{"version":1,"lines":[{"spans":[]}]}"#),
        );
        talk.show(12, 11, vec![call(ToolState::Done, "two")]);
        let message = &talk.panel.messages[1];
        assert!(message.render_snapshot.is_some());
        let DisplayRole::Tool(tool) = &message.role else {
            panic!("no call");
        };
        assert_eq!(tool.status, ToolStatus::Success);
    }

    fn compaction(state: ToolState, summary: &str) -> Item {
        Item::Milestone(Milestone::Compaction {
            call: "compaction-0".to_owned(),
            state,
            strategy: Some("summary".to_owned()),
            before: Some(1_500),
            after: (state == ToolState::Done).then_some(20),
            summary: summary.to_owned(),
            error: None,
        })
    }

    /// The rows as the user sees them, and what they lack.
    fn drawn(talk: &mut Talk) -> (String, Vec<Need>) {
        let area = Rect::new(0, 0, 80, 40);
        let mut terminal = Terminal::new(TestBackend::new(area.width, area.height)).unwrap();
        terminal
            .draw(|frame| talk.draw(frame, area, false, false))
            .unwrap();
        let cells = terminal.backend().buffer().content();
        let rows = cells.chunks(usize::from(area.width));
        let rows = rows.map(|row| row.iter().map(|cell| cell.symbol()).collect::<String>());
        (rows.collect::<Vec<_>>().join("\n"), talk.drawn())
    }

    #[test]
    fn a_compaction_is_one_row_that_no_worker_is_asked_about() {
        let mut talk = talk();
        talk.show(13, 12, vec![compaction(ToolState::Running, "")]);
        let (shown, wanted) = drawn(&mut talk);
        assert!(shown.contains("Compacting context (summary)"), "{shown}");
        assert_eq!(wanted, [Need::Body("call".to_owned()), Need::Earlier]);
        talk.show(13, 12, vec![compaction(ToolState::Done, "all of it")]);
        let (shown, _) = drawn(&mut talk);
        let header = "Context compacted (summary, 1.5k \u{2192} 20 tokens)";
        for text in [header, "all of it"] {
            assert!(shown.contains(text), "{text}: {shown}");
        }
        assert!(!shown.contains("Compacting"), "{shown}");
        talk.show(13, 12, vec![compaction(ToolState::Failed, "")]);
        assert!(drawn(&mut talk).0.contains("Compaction cancelled"));
    }

    #[test_case(Milestone::Stopped, &["Cancelled"] ; "a stop")]
    #[test_case(Milestone::WentBack { turn: 2 }, &["Rewound from turn 2"] ; "going back")]
    #[test_case(Milestone::Post { text: "a plugin".to_owned(), level: "warn".to_owned(), agent: None }, &["a plugin"] ; "a post")]
    #[test_case(Milestone::Plan { path: "/plans/one.md".to_owned(), text: "First the tests".to_owned() }, &["/plans/one.md", "First the tests"] ; "a plan")]
    fn what_happened_has_a_row(milestone: Milestone, expected: &[&str]) {
        let mut talk = talk();
        talk.show(13, 12, vec![Item::Milestone(milestone)]);
        let (shown, _) = drawn(&mut talk);
        for text in expected {
            assert!(shown.contains(text), "{text}: {shown}");
        }
    }

    #[test]
    fn a_click_on_a_result_opens_the_agent_that_found_it() {
        const AGENT: &str = "CiM7WjYTqWDzhkpJRaNin";
        let mut talk = talk();
        let result = Milestone::Result {
            agent: AGENT.to_owned(),
            from: "a scout".to_owned(),
            text: "nothing there".to_owned(),
            output: serde_json::from_str("[]").unwrap(),
        };
        talk.show(13, 12, vec![Item::Milestone(result)]);
        let (shown, _) = drawn(&mut talk);
        assert!(shown.contains("[Result from a scout]"), "{shown}");
        let row = shown.lines().position(|row| row.contains("[View child"));
        let area = Rect::new(0, 0, 80, 40);
        assert_eq!(
            talk.click((3, row.unwrap() as u16), area),
            Some(Clicked::Agent(AGENT.to_owned()))
        );
    }

    #[test]
    fn a_call_says_what_was_spent_on_it() {
        let mut talk = talk();
        let mut spawned = call(ToolState::Done, "");
        if let Item::Tool { spent, .. } = &mut spawned {
            *spent = Some(Spent {
                used: Some(Used {
                    input: 1_200,
                    output: 3,
                    cost: Some(4_500),
                    is_total: true,
                }),
                noted: None,
                model: Some("mock/slow".to_owned()),
            });
        }
        talk.show(12, 11, vec![spawned]);
        let (shown, _) = drawn(&mut talk);
        for text in ["(mock/slow)", "1.2k\u{2191} 3\u{2193} \u{3a3}$0.004"] {
            assert!(shown.contains(text), "{text}: {shown}");
        }
    }

    /// Nobody sends a body again that did not change.
    #[test_case(12, 8, vec![user("eight"), user("nine")], 3 ; "earlier_items_came")]
    #[test_case(12, 10, vec![user("other")], 1 ; "something_above_changed")]
    #[test_case(12, 10, vec![user("other"), call(ToolState::Done, "two")], 1 ; "it_changed_with_what_is_above")]
    fn a_call_keeps_what_it_shows_when(total: u32, at: u32, items: Vec<Item>, place: usize) {
        let mut talk = talk();
        talk.body(
            "call",
            None,
            String::new(),
            Some(r#"{"version":1,"lines":[{"spans":[]}]}"#),
        );
        talk.show(total, at, items);
        assert!(talk.panel.messages[place].render_snapshot.is_some());
    }

    /// The name of a writer comes later than what it wrote, for each of its rows by itself.
    #[test]
    fn a_name_writes_no_row_again() {
        const NAME: &str = "Mistress";
        const ROWS: u32 = 50;
        let says = |row: u32, writer: Option<&str>| Item::Agent {
            text: format!("row {row}"),
            writer: writer.map(str::to_owned),
            pictures: 0,
        };
        let themes = Arc::new(InMemoryThemesProvider::bundled());
        let mut talk = Talk::new(UiConfig::default(), themes);
        let mut terminal = Terminal::new(TestBackend::new(60, 10)).unwrap();
        let mut draw = |talk: &mut Talk| {
            let area = Rect::new(0, 0, 60, 10);
            let draw = |frame: &mut Frame| talk.draw(frame, area, false, false);
            terminal.draw(draw).unwrap();
            let cells = terminal.backend().buffer().content().iter();
            cells.map(|cell| cell.symbol()).collect::<String>()
        };
        talk.show(ROWS, 0, (0..ROWS).map(|row| says(row, None)).collect());
        assert!(!draw(&mut talk).contains(NAME));
        let put = talk.panel.put;
        for row in 0..ROWS {
            talk.show(ROWS, row, vec![says(row, Some(NAME))]);
        }
        assert_eq!(talk.panel.put, put);
        assert!(draw(&mut talk).contains(NAME));
        talk.panel.scroll_to_top();
        assert!(draw(&mut talk).contains(NAME));
    }

    #[test]
    fn a_system_note_is_one_dim_row_until_it_is_clicked() {
        const FIRST: &str = "[system] These values changed since your system prompt was written.";
        const VALUE: &str = "date: 2027-01-03";
        let area = Rect::new(0, 0, 80, 20);
        let mut terminal = Terminal::new(TestBackend::new(area.width, area.height)).unwrap();
        let mut draw = |talk: &mut Talk| {
            terminal
                .draw(|frame| talk.draw(frame, area, false, false))
                .unwrap();
            let buffer = terminal.backend().buffer();
            let rows = buffer.content().chunks(usize::from(area.width));
            let rows = rows.map(|row| {
                let text = row.iter().map(|cell| cell.symbol()).collect::<String>();
                (text, row[0].style())
            });
            rows.collect::<Vec<_>>()
        };
        let mut talk = talk();
        let note = Item::SystemNote {
            text: format!("{FIRST}\n\n{VALUE}"),
        };
        talk.show(13, 12, vec![note]);
        let row_of = |rows: &[(String, Style)], text: &str| {
            rows.iter().position(|(row, _)| row.contains(text))
        };
        let folded = draw(&mut talk);
        let at = row_of(&folded, FIRST).expect("the note is drawn");
        assert_eq!(row_of(&folded, VALUE), None, "{folded:?}");
        assert_eq!(folded[at].1.fg, theme::current().tool_dim.fg);
        assert_eq!(talk.click((0, at as u16), area), None);
        let opened = draw(&mut talk);
        assert!(row_of(&opened, VALUE).is_some(), "{opened:?}");
    }

    /// Such as a batch, whose calls the makima TUI draws as rows of their own.
    #[test]
    fn a_call_that_no_plugin_draws_unfolds_where_it_is_shown() {
        const LAST: &str = "the end";
        let area = Rect::new(0, 0, 60, 60);
        let mut terminal = Terminal::new(TestBackend::new(area.width, area.height)).unwrap();
        let mut draw = |talk: &mut Talk| {
            terminal
                .draw(|frame| talk.draw(frame, area, false, false))
                .unwrap();
            let cells = terminal.backend().buffer().content();
            let rows = cells.chunks(usize::from(area.width));
            let rows = rows.map(|row| row.iter().map(|cell| cell.symbol()).collect::<String>());
            rows.collect::<Vec<_>>()
        };
        let mut talk = talk();
        let text = format!("{}{LAST}", "line\n".repeat(30));
        talk.body("call", None, text, None);
        talk.show(12, 11, vec![call(ToolState::Done, "line")]);
        let has = |rows: &[String], text: &str| rows.iter().any(|row| row.contains(text));
        let folded = draw(&mut talk);
        assert!(has(&folded, "true") && !has(&folded, LAST), "{folded:?}");
        let row = folded.iter().rposition(|row| !row.trim().is_empty());
        assert_eq!(talk.click((0, row.unwrap() as u16), area), None);
        let opened = draw(&mut talk);
        assert!(has(&opened, LAST), "{opened:?}");
        // A plugin drew it after all.
        talk.body(
            "call",
            None,
            LAST.to_owned(),
            Some(r#"{"version":1,"lines":[{"spans":[]}]}"#),
        );
        assert!(!has(&draw(&mut talk), LAST));
    }

    fn made(id: &str, state: ToolState) -> MadeCall {
        MadeCall {
            call: id.to_owned(),
            depth: 0,
            name: "read".to_owned(),
            header: format!("{id}.rs"),
            state,
            annotation: None,
            output_lines: 0,
            made_before: 0,
            shows_made: false,
            spent: None,
        }
    }

    fn script(output: &str, calls: Vec<MadeCall>, before: u32) -> Item {
        let mut script = call(ToolState::Running, output);
        if let Item::Tool {
            made, made_before, ..
        } = &mut script
        {
            (*made, *made_before) = (calls, before);
        }
        script
    }

    /// It looks as if all of them had been told again.
    #[test_case(true ; "while_they_are_shown")]
    #[test_case(false ; "while_they_are_hidden")]
    fn what_is_new_of_the_calls_of_a_script_is_told_alone(is_open: bool) {
        let (runs, done) = (ToolState::Running, ToolState::Done);
        let mut talks = [talk(), talk()];
        for talk in &mut talks {
            talk.show(
                12,
                11,
                vec![script("one", vec![made("a", runs), made("b", runs)], 0)],
            );
            drawn(talk);
            if is_open {
                talk.panel
                    .open(super::super::messages::RowName::Steps("call".to_owned()));
            }
        }
        let [told, whole] = &mut talks;
        let steps = [
            (
                vec![made("a", done)],
                0,
                vec![made("a", done), made("b", runs)],
            ),
            (
                vec![made("c", runs)],
                1,
                vec![made("b", runs), made("c", runs)],
            ),
            (
                vec![made("b", done), made("d", done)],
                0,
                vec![made("b", done), made("c", runs), made("d", done)],
            ),
        ];
        let mut before = 0;
        for (news, dropped, all) in steps {
            before += dropped;
            told.show_call(CallNews {
                at: 11,
                item: script("two", Vec::new(), before),
                made: news,
                dropped,
            });
            whole.show(12, 11, vec![script("two", all, before)]);
            assert_eq!(told.items, whole.items);
            assert_eq!(drawn(told).0, drawn(whole).0);
        }
        let shown = drawn(told).0;
        assert_eq!(shown.contains("d.rs"), is_open, "{shown}");
        assert!(told.panel.has_tool("d") && !told.panel.has_tool("a"));
    }

    #[test]
    fn live_text_goes_on_until_it_is_void() {
        let live = |is_anew, text: &str| Live {
            is_anew,
            text: text.to_owned(),
            ..Live::default()
        };
        let mut talk = talk();
        for part in [live(true, "Hel"), live(false, "lo")] {
            talk.live(&part);
        }
        assert_eq!(talk.panel.streaming_text.take_all(), "Hello");
        talk.live(&live(false, "more"));
        talk.live(&live(true, ""));
        assert!(talk.panel.streaming_text.is_empty());
    }

    #[test]
    fn thoughts_have_the_name_of_whoever_thinks() {
        const WRITER: &str = "writes";
        const THINKER: &str = "thinks";
        let mut talk = talk();
        talk.live(&Live {
            writer: Some(WRITER.to_owned()),
            thinker: Some(THINKER.to_owned()),
            ..writes("text", "thoughts", true)
        });
        let panel = &talk.panel;
        assert_eq!(panel.streaming_text.prefix(), &chip_prefix(WRITER));
        assert_eq!(panel.streaming_thinking.prefix(), &label_prefix(THINKER));
    }

    /// Until its record comes, what was written before a call stands as a row of its own.
    #[test]
    fn what_was_written_before_a_call_keeps_the_name_of_its_writer() {
        const WRITER: &str = "writes";
        const THINKER: &str = "thinks";
        let mut talk = talk().with_coming_rows();
        let named = |live: Live| Live {
            writer: Some(WRITER.to_owned()),
            thinker: Some(THINKER.to_owned()),
            ..live
        };
        talk.live(&named(writes("", "why", false)));
        talk.live(&named(writes("so", "", false)));
        talk.live(&named(Live {
            coming: vec!["bash".to_owned()],
            ..Live::default()
        }));
        let labels: Vec<_> = talk.panel.messages()[2..4]
            .iter()
            .map(|row| row.label.clone())
            .collect();
        assert_eq!(
            labels,
            [Some(label_prefix(THINKER)), Some(chip_prefix(WRITER))]
        );
    }
}
