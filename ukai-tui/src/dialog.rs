//! What the core has open in a thread: a prompt to go back to, a plan, a login, MCP servers.
//! Something to choose from is a picker, and the rest a box. A plan is below the conversation, which
//! stays in sight.

use crossterm::event::{KeyCode, KeyEvent};
use ratatui::Frame;
use ratatui::layout::Rect;
use ratatui::text::Line;
use ratatui::widgets::{Paragraph, Wrap};
use ukai_core_host::view::{Dialog, DialogKind, DialogOption, PlanChoice};
use ukai_core_host::{DialogAction, SessionAction};

use makima_lua::{WindowKind, WindowSize};
use makima_providers::ModelId;
use makima_ui::app::REWIND_WARNING;
use makima_ui::click::HitTarget;
use makima_ui::components::ModalScroll;
use makima_ui::components::keybindings::key;
use makima_ui::components::list_picker::{ListPicker, PickerAction, PickerItem};
use makima_ui::components::list_view::SearchLine;
use makima_ui::components::modal::{CHROME_LINES, Modal};
use makima_ui::components::plan_form::{PlanFacts, PlanForm, PlanFormAction};
use makima_ui::components::streaming_content::StreamingContent;
use makima_ui::text_buffer::TextBuffer;
use makima_ui::theme;
use makima_ui::wrap::{total_rows, window};

const WAITING: &str = "Waiting... (Esc to cancel)";
const SECRET_MASK: &str = "*";
/// Before the agent has one.
const NO_MODEL: &str = "?";
struct Row(DialogOption);

impl PickerItem for Row {
    fn label(&self) -> &str {
        &self.0.label
    }

    fn detail(&self) -> Option<&str> {
        self.0.detail.as_deref()
    }

    fn section(&self) -> Option<&str> {
        self.0.section.as_deref()
    }
}

pub(super) struct Shown {
    dialog: Dialog,
    /// For everything to choose from but a plan.
    list: Option<ListPicker<Row>>,
    /// Only of a plan.
    plan: Option<PlanForm>,
    input: TextBuffer,
    text: StreamingContent,
    scroll: ModalScroll,
}

/// Whether each can be switched, and is on.
fn switches(dialog: &Dialog) -> Option<Vec<bool>> {
    dialog.options.iter().map(|option| option.is_on).collect()
}

/// What the form of makima has to know of a plan.
fn facts_of(dialog: &Dialog) -> Option<PlanFacts> {
    let offer = dialog.plan.as_ref()?;
    let staged = offer.staged.as_ref();
    let staged = staged.and_then(|staged| serde_json::from_str(staged.text()).ok());
    Some(PlanFacts {
        can_clear: offer.choices.contains(&PlanChoice::Clear),
        parallel: offer.is_parallel,
        implementation_selection: staged.unwrap_or_default(),
    })
}

fn list_of(dialog: &Dialog) -> Option<ListPicker<Row>> {
    let is_empty = dialog.options.is_empty() && dialog.kind != DialogKind::Rewind;
    if is_empty || dialog.kind == DialogKind::Plan || dialog.is_waiting {
        return None;
    }
    let mut list = ListPicker::new();
    // The question of makima says it all.
    let is_rewind = dialog.kind == DialogKind::Rewind;
    if !dialog.text.is_empty() && !is_rewind {
        let note = dialog.text.replace("\n\n", " · ").replace('\n', " ");
        list = list.with_footer_line(Line::styled(format!(" {note}"), theme::current().tool_dim));
    }
    let rows = dialog.options.iter().cloned().map(Row).collect();
    let title = match is_rewind {
        true => REWIND_WARNING.to_owned(),
        false => format!(" {} ", dialog.title),
    };
    match switches(dialog) {
        Some(on) => list.open_toggleable(rows, on, title),
        None => list.open(rows, title),
    }
    Some(list)
}

impl Shown {
    pub(super) fn new(dialog: Dialog) -> Self {
        let style = theme::current().assistant;
        let mut text = StreamingContent::new("", style, style, 0);
        text.push(&dialog.text);
        let typed = dialog.field.as_ref().map(|field| field.text.clone());
        let mut input = TextBuffer::new(typed.unwrap_or_default());
        input.move_to_end();
        Self {
            list: list_of(&dialog),
            plan: facts_of(&dialog).map(PlanForm::of),
            input,
            text,
            scroll: ModalScroll::new_top(),
            dialog,
        }
    }

    /// The same step may say more now. Another one begins anew.
    pub(super) fn update(&mut self, dialog: Dialog) {
        let is_plan = dialog.kind == DialogKind::Plan && self.dialog.kind == DialogKind::Plan;
        if dialog.id != self.dialog.id && !is_plan {
            *self = Self::new(dialog);
            return;
        }
        if dialog.text != self.dialog.text {
            match dialog.text.strip_prefix(&self.dialog.text) {
                Some(more) => self.text.push(more),
                None => {
                    self.text.clear();
                    self.text.push(&dialog.text);
                }
            }
        }
        let is_same =
            dialog.options == self.dialog.options && dialog.is_waiting == self.dialog.is_waiting;
        if !is_same {
            match (&mut self.list, switches(&dialog)) {
                (Some(list), Some(on)) => {
                    let rows = dialog.options.iter().cloned().map(Row).collect();
                    list.replace_toggleable(rows, on);
                }
                (Some(list), None) if !dialog.options.is_empty() && !dialog.is_waiting => {
                    list.replace_items(dialog.options.iter().cloned().map(Row).collect());
                }
                _ => self.list = list_of(&dialog),
            }
        }
        match (&mut self.plan, facts_of(&dialog)) {
            (Some(form), Some(facts)) => form.show(facts),
            (form, facts) => *form = facts.map(PlanForm::of),
        }
        self.dialog = dialog;
    }

    pub(super) fn is_plan(&self) -> bool {
        self.dialog.kind == DialogKind::Plan
    }

    pub(super) fn id(&self) -> u32 {
        self.dialog.id
    }

    /// It waits for something, or the user writes in it. Only Esc closes it then.
    pub(super) fn needs_escape(&self) -> bool {
        self.dialog.is_waiting || self.dialog.field.is_some()
    }

    /// To be opened in a browser.
    pub(super) fn url(&self) -> Option<&str> {
        self.dialog.url.as_deref()
    }

    fn act(&self, act: DialogAction) -> Option<SessionAction> {
        let id = self.dialog.id;
        Some(SessionAction::Dialog { id, act })
    }

    fn choose(&self, option: usize) -> Option<SessionAction> {
        let option = option as u32;
        self.act(DialogAction::Choose { option })
    }

    pub(super) fn handle_key(&mut self, pressed: KeyEvent) -> Option<SessionAction> {
        if self.is_plan() {
            return self.plan_key(pressed);
        }
        if let Some(list) = &mut self.list {
            let before = list.selected_index();
            return match list.handle_key(pressed) {
                PickerAction::Select(_) => self.choose(before?),
                PickerAction::Toggle(option, _) => self.choose(option),
                PickerAction::Close => self.act(DialogAction::Close),
                PickerAction::Consumed | PickerAction::Delete(_) => None,
            };
        }
        let is_closed = pressed.code == KeyCode::Esc || key::QUIT.matches(pressed);
        if is_closed {
            return self.act(DialogAction::Close);
        }
        if self.dialog.field.is_some() {
            if pressed.code == KeyCode::Enter {
                let text = self.input.value();
                return self.act(DialogAction::Write { text });
            }
            self.input.handle_key(pressed);
            return None;
        }
        // What is still waited for is not closed by accident.
        if !self.dialog.is_waiting && matches!(pressed.code, KeyCode::Enter | KeyCode::Char(' ')) {
            return self.act(DialogAction::Close);
        }
        self.scroll.handle_key(pressed);
        None
    }

    /// {choice} is one of the plan.
    fn choose_plan(&self, choice: PlanChoice) -> Option<SessionAction> {
        let mut choices = self.dialog.plan.as_ref()?.choices.iter();
        self.choose(choices.position(|it| *it == choice)?)
    }

    fn plan_key(&mut self, pressed: KeyEvent) -> Option<SessionAction> {
        let form = self.plan.as_mut()?;
        let was_parallel = form.parallel();
        match form.handle_key(pressed) {
            PlanFormAction::Consumed if form.parallel() != was_parallel => {
                self.choose_plan(PlanChoice::Parallel)
            }
            PlanFormAction::Consumed | PlanFormAction::Passthrough => None,
            PlanFormAction::Hide => self.act(DialogAction::Close),
            PlanFormAction::ClearAndImplement => self.choose_plan(PlanChoice::Clear),
            PlanFormAction::Implement => self.choose_plan(PlanChoice::Implement),
            PlanFormAction::OpenModelPicker => self.choose_plan(PlanChoice::Model),
            PlanFormAction::UseCurrentModel => self.choose_plan(PlanChoice::CurrentModel),
            PlanFormAction::OpenEditor => Some(SessionAction::EditPlan),
        }
    }

    pub(super) fn paste(&mut self, text: &str) {
        if let Some(list) = &mut self.list {
            list.handle_paste(text);
        } else if self.dialog.field.is_some() {
            self.input.insert_text(text.trim_end_matches('\n'));
        }
    }

    pub(super) fn wheel(&mut self, rows: i32) {
        match &mut self.list {
            Some(list) => list.scroll(rows),
            None => self.scroll.scroll(rows),
        }
    }

    /// The user clicked a row of the plan.
    pub(super) fn click(&mut self, row: usize) -> Option<SessionAction> {
        let is_there = self.plan.as_mut()?.select_row(row);
        let enter = KeyEvent::from(KeyCode::Enter);
        is_there.then(|| self.plan_key(enter)).flatten()
    }

    /// The model that the agent has.
    fn model(&self) -> ModelId {
        let offer = self.dialog.plan.as_ref();
        let model = offer.and_then(|offer| offer.model.parse().ok());
        model.unwrap_or_else(|| ModelId::new(NO_MODEL, NO_MODEL))
    }

    /// Of a plan, with its frame.
    pub(super) fn plan_height(&self, width: u16) -> u16 {
        let form = self.plan.as_ref();
        form.map_or(0, |form| form.height(width, &self.model()))
    }

    pub(super) fn draw_plan(&self, frame: &mut Frame, area: Rect) -> Vec<HitTarget> {
        let form = self.plan.as_ref();
        form.map_or_else(Vec::new, |form| form.view(frame, area, &self.model()))
    }

    /// Above everything else.
    pub(super) fn draw(&mut self, frame: &mut Frame, area: Rect, theme: u64) -> Rect {
        if let Some(list) = &mut self.list {
            return list.view(frame, area);
        }
        let t = theme::current();
        let title = format!(" {} ", self.dialog.title);
        let modal = Modal {
            title: &title,
            size: &mut WindowSize::new(WindowKind::Dialog),
        };
        let width = Modal::inner_width(area);
        let mut lines = Vec::new();
        lines.extend_from_slice(self.text.render_lines(width, theme));
        match &self.dialog.field {
            Some(field) => {
                let typed = self.input.value();
                let typed = match field.is_secret {
                    true => SECRET_MASK.repeat(typed.chars().count()),
                    false => typed,
                };
                lines.push(Line::styled(field.prompt.clone(), t.input_placeholder));
                lines.push(SearchLine::chevron().line(&typed, self.input.x()));
            }
            None if self.dialog.is_waiting => {
                lines.push(Line::styled(WAITING, t.input_placeholder));
            }
            None => {}
        }
        let total = total_rows(&lines, width);
        let room = area.height.saturating_sub(CHROME_LINES);
        let (popup, inner) = modal.render(frame, area, total.min(u32::from(room)));
        self.scroll.update_dimensions(total, inner.height);
        // Where the user writes is the last row.
        let top = match self.dialog.field {
            Some(_) => total.saturating_sub(u32::from(inner.height)),
            None => self.scroll.offset(),
        };
        let (lines, top) = window(&lines, inner.width, top, inner.height);
        let text = Paragraph::new(lines.to_vec()).wrap(Wrap { trim: false });
        frame.render_widget(text.scroll((top, 0)), inner);
        popup
    }
}
