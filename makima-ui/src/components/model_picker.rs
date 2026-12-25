use std::sync::Arc;

use arc_swap::ArcSwapOption;
use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use ratatui::Frame;
use ratatui::layout::{Position, Rect};
use ratatui::text::{Line, Span};

use makima_lua::normalize_key;
use makima_providers::{
    ModelCapabilities, ModelId, ModelOption, ModelSelection, ModelSelectionPatch,
    ModelSettingsPatch, ModelTier, ProviderRegistry,
};

use crate::click::{ClickTarget, HitTarget, PickerId};
use crate::components::Overlay;
use crate::components::keybindings::key;
use crate::components::list_picker::{ListPicker, PickerAction, PickerItem};
use crate::model_capabilities::ModelCapabilityCache;
use crate::repaint::{Cadence, Dirty, Watch};
use crate::text_buffer::{EditResult, TextBuffer};
use crate::theme;

const TITLE: &str = " Models ";
const RECENT_SECTION: &str = "Recent";
/// The picker lists every model below, so the section stays short.
const RECENT_ROWS: usize = 4;
const FREE_PREFIX: &str = "Free · ";
const USE_CURRENT: &str = "Use current";
const LOADING_OPTIONS: &str = "   Loading model options…";
const OPTION_HINT: &str = "   ↑/↓ or Space/←/→ cycle values, empty uses current";
const CONFIRM_HINTS: [(&str, KeyCode); 3] = [
    ("  Enter confirm", KeyCode::Enter),
    ("  Esc cancel", KeyCode::Esc),
    ("  Tab options", KeyCode::Tab),
];
/// Rows of key hints below the options.
const HINT_ROWS: usize = 2;

fn footer_line() -> Line<'static> {
    let t = theme::current();
    Line::from(vec![
        Span::styled("  !", t.keybind_key),
        Span::styled(" strong", t.tool_dim),
        Span::styled("  @", t.keybind_key),
        Span::styled(" medium", t.tool_dim),
        Span::styled("  #", t.keybind_key),
        Span::styled(" weak", t.tool_dim),
        Span::styled("  $", t.keybind_key),
        Span::styled(" compaction", t.tool_dim),
    ])
}

fn tier_for_shortcut(key: KeyEvent) -> Option<ModelTier> {
    let digit = match (key.code, key.modifiers.contains(KeyModifiers::SHIFT)) {
        // Kitty protocol: Shift+digit reported with base key + SHIFT modifier
        (KeyCode::Char(c @ '1'..='4'), true) => c,
        // Other terminals: Shift+digit reported as the resulting character, with or without SHIFT
        (KeyCode::Char('!' | '¡'), _) => '1',       // US, ES
        (KeyCode::Char('@' | '"' | '™'), _) => '2', // US, UK/DE
        (KeyCode::Char('#' | '§' | '£'), _) => '3', // US, DE, UK
        (KeyCode::Char('$' | '€' | '¤'), _) => '4', // US, EU, Nordic
        _ => return None,
    };
    match digit {
        '1' => Some(ModelTier::Strong),
        '2' => Some(ModelTier::Medium),
        '3' => Some(ModelTier::Weak),
        '4' => Some(ModelTier::Compaction),
        _ => None,
    }
}

pub enum ModelPickerAction {
    Consumed,
    /// The user picked the highlighted model. The selection names it only
    /// when it is not the current one, so committing it does not prepare the
    /// running model again.
    Select(ModelSelectionPatch),
    AssignTier(ModelId, ModelTier),
    UnassignTier(ModelId, ModelTier),
    Close,
}

struct ModelEntry {
    model: ModelId,
    provider_display: String,
    suffix: Option<String>,
    tier: String,
    override_tiers: Vec<ModelTier>,
}

impl PickerItem for ModelEntry {
    fn label(&self) -> &str {
        &self.model.id
    }

    fn suffix(&self) -> Option<&str> {
        self.suffix.as_deref()
    }

    fn detail(&self) -> Option<&str> {
        Some(&self.tier)
    }

    fn section(&self) -> Option<&str> {
        Some(self.provider_display.as_str())
    }

    fn is_highlighted(&self) -> bool {
        !self.override_tiers.is_empty()
    }
}

pub struct ModelPicker {
    picker: ListPicker<ModelEntry>,
    models: Arc<ArcSwapOption<Vec<ModelId>>>,
    available: Watch<Vec<ModelId>>,
    recents: Vec<ModelId>,
    providers: Arc<ProviderRegistry>,
    capabilities: Arc<ModelCapabilityCache>,
    draft: Option<Draft>,
    needs_rebuild: bool,
    /// User-moved entry to restore on refresh: `(was_recent, model)`.
    anchor: Option<(bool, ModelId)>,
}

/// What the open picker edits. Each option keeps its own editor; an empty
/// one means "use current". Editors of options the highlighted model lacks
/// are hidden and left out of the selection, but keep their text for when
/// the highlight moves back to a model that has them.
struct Draft {
    current: ModelSelection,
    current_capabilities: ModelCapabilities,
    initial: ModelId,
    editors: [TextBuffer; ModelOption::ALL.len()],
    focus: Option<ModelOption>,
    error: Option<(ModelOption, String)>,
}

impl Draft {
    fn editor(&self, option: ModelOption) -> &TextBuffer {
        &self.editors[option as usize]
    }

    fn editor_mut(&mut self, option: ModelOption) -> &mut TextBuffer {
        &mut self.editors[option as usize]
    }

    fn has_overrides(&self) -> bool {
        self.editors.iter().any(|editor| !editor.value().is_empty())
    }
}

impl ModelPicker {
    pub fn new(
        models: Arc<ArcSwapOption<Vec<ModelId>>>,
        providers: Arc<ProviderRegistry>,
        capabilities: Arc<ModelCapabilityCache>,
    ) -> Self {
        Self {
            picker: ListPicker::new()
                .with_picker(PickerId::Model)
                .with_footer_room((ModelOption::ALL.len() + HINT_ROWS) as u16),
            models,
            available: Watch::default(),
            recents: Vec::new(),
            providers,
            capabilities,
            draft: None,
            needs_rebuild: false,
            anchor: None,
        }
    }

    pub fn recents(&self) -> &[ModelId] {
        &self.recents
    }

    pub fn set_recents(&mut self, recents: Vec<ModelId>) {
        self.recents = recents;
        self.needs_rebuild = true;
    }

    /// Opens on `draft`'s model, or the current one, with `draft`'s option
    /// overrides already filled in.
    pub fn open(
        &mut self,
        current: ModelSelection,
        current_capabilities: ModelCapabilities,
        draft: &ModelSelectionPatch,
    ) {
        self.draft = Some(Draft {
            initial: draft.model_id().unwrap_or_else(|| current.model.clone()),
            current,
            current_capabilities,
            editors: ModelOption::ALL.map(|option| {
                let mut editor = TextBuffer::new(option.get(&draft.settings).unwrap_or_default());
                editor.move_to_end();
                editor
            }),
            focus: None,
            error: None,
        });
        self.anchor = None;
        self.needs_rebuild = false;
        self.available = Watch::seeded(self.models.load_full());
        let entries = self.load_entries();
        self.picker.open(entries, TITLE);
        self.preselect_initial_model();
    }

    /// Polls discovery outside rendering so an unchanged picker stays idle.
    pub fn refresh(&mut self) -> Dirty {
        if !self.picker.is_open() {
            return Dirty::NO;
        }
        let arrived = self.available.poll(self.models.load_full());
        if arrived == Dirty::NO && !self.needs_rebuild {
            return Dirty::NO;
        }
        self.needs_rebuild = false;
        let follow_selection = self.picker.selection_visible();
        let scroll_line = self.picker.scroll_line();
        let entries = self.load_entries();
        self.picker.replace_items(entries);
        if let Some((was_recent, model)) = &self.anchor {
            let (was_recent, model) = (*was_recent, model.clone());
            if !self
                .picker
                .select_item_by(|e| e.model == model && e.suffix().is_some() == was_recent)
            {
                self.picker.select_item_by(|e| e.model == model);
            }
        } else {
            self.preselect_initial_model();
        }
        if !follow_selection {
            self.picker.scroll_to_line(scroll_line);
        }
        Dirty::YES
    }

    fn load_entries(&self) -> Vec<ModelEntry> {
        let models = self.available.get();
        let mut entries = Vec::new();
        let recents = self
            .recents
            .iter()
            .filter(|model| models.is_none_or(|models| models.contains(model)))
            .filter_map(|model| model_entry(model, &self.providers));
        for mut entry in recents.take(RECENT_ROWS) {
            entry.suffix = Some(std::mem::take(&mut entry.provider_display));
            entry.provider_display = RECENT_SECTION.to_string();
            entries.push(entry);
        }
        let mut full: Vec<ModelEntry> = models
            .map(|models| {
                models
                    .iter()
                    .filter_map(|model| model_entry(model, &self.providers))
                    .collect()
            })
            .unwrap_or_default();
        let draft = self.draft.as_ref();
        let in_use = [
            draft.map(|draft| &draft.current.model),
            draft.map(|draft| &draft.initial),
            self.highlighted_model(),
        ];
        // A tier is taken away on the row of its model, listed or not.
        let assigned = self.providers.tiers().assigned_models();
        for model in in_use.into_iter().flatten().chain(&assigned) {
            if !(entries.iter().chain(&full)).any(|entry| entry.model == *model) {
                full.push(unlisted_model_entry(model, &self.providers));
            }
        }
        full.sort_by(|a, b| {
            a.provider_display
                .cmp(&b.provider_display)
                .then_with(|| a.model.id.cmp(&b.model.id))
        });
        entries.extend(full);
        entries
    }

    fn preselect_initial_model(&mut self) {
        let Some(initial) = self.draft.as_ref().map(|draft| draft.initial.clone()) else {
            return;
        };
        if !self
            .picker
            .select_item_by(|entry| entry.model == initial && entry.suffix().is_none())
        {
            self.picker.select_item_by(|entry| entry.model == initial);
        }
    }

    pub(crate) fn highlighted_model(&self) -> Option<&ModelId> {
        self.picker.selected_item().map(|entry| &entry.model)
    }

    /// Capabilities of the highlighted model; `None` while they resolve.
    fn highlighted_capabilities(&self) -> Option<ModelCapabilities> {
        let draft = self.draft.as_ref()?;
        let model = self.highlighted_model()?;
        if draft.current.model == *model {
            Some(draft.current_capabilities.clone())
        } else {
            self.capabilities.get(model)
        }
    }

    fn visible_options(&self) -> Vec<ModelOption> {
        self.highlighted_capabilities()
            .map(|capabilities| {
                ModelOption::ALL
                    .into_iter()
                    .filter(|option| capabilities.supports(*option))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// The focused option, if the highlighted model still has it.
    fn focus(&self) -> Option<ModelOption> {
        self.draft
            .as_ref()?
            .focus
            .filter(|option| self.visible_options().contains(option))
    }

    pub fn is_open(&self) -> bool {
        self.picker.is_open()
    }

    pub fn close(&mut self) {
        self.picker.close();
        self.draft = None;
    }

    pub fn select(&mut self, index: usize) -> bool {
        let selected = self.track_anchor(|p| p.picker.select(index));
        if selected && let Some(draft) = self.draft.as_mut() {
            draft.focus = None;
        }
        selected
    }

    pub fn click_input(&mut self, pos: Position) -> bool {
        let clicked = self.picker.click_input(pos);
        if clicked && let Some(draft) = self.draft.as_mut() {
            draft.focus = None;
        }
        clicked
    }

    pub fn scroll(&mut self, delta: i32) {
        self.picker.scroll(delta);
    }

    fn track_anchor<T>(&mut self, f: impl FnOnce(&mut Self) -> T) -> T {
        let entry = |picker: &Self| {
            picker
                .picker
                .selected_item()
                .map(|entry| (entry.suffix().is_some(), entry.model.clone()))
        };
        let before = entry(self);
        let result = f(self);
        let after = entry(self);
        if before != after && self.is_open() {
            self.anchor = after;
        }
        result
    }

    pub fn handle_paste(&mut self, text: &str) -> bool {
        if !self.is_open() {
            return false;
        }
        match self.focus() {
            Some(option) => {
                if option.accepts_free_input()
                    && let Some(draft) = self.draft.as_mut()
                {
                    let text: String = text
                        .chars()
                        .filter(|character| !character.is_control())
                        .collect();
                    draft.editor_mut(option).insert_text(&text);
                    draft.error = None;
                }
                true
            }
            None => self.track_anchor(|picker| picker.picker.handle_paste(text)),
        }
    }

    pub fn handle_key(&mut self, key: KeyEvent) -> ModelPickerAction {
        self.track_anchor(|picker| picker.handle_key_inner(key))
    }

    fn move_focus(&mut self, backward: bool) {
        let visible = self.visible_options();
        let position = self
            .focus()
            .and_then(|focus| visible.iter().position(|option| *option == focus));
        let next = match (position, backward) {
            (None, false) => visible.first().copied(),
            (None, true) => visible.last().copied(),
            (Some(position), false) => visible.get(position + 1).copied(),
            (Some(position), true) => position.checked_sub(1).map(|position| visible[position]),
        };
        if let Some(draft) = self.draft.as_mut() {
            draft.focus = next;
        }
    }

    /// Steps through "use current" (empty) followed by the model's presets.
    fn cycle_option(&mut self, option: ModelOption, backward: bool) {
        let presets = self
            .highlighted_capabilities()
            .map_or_else(Vec::new, |capabilities| capabilities.presets(option));
        let Some(draft) = self.draft.as_mut() else {
            return;
        };
        let value = draft.editor(option).value();
        let count = presets.len() + 1;
        let position = if value.is_empty() {
            Some(0)
        } else {
            presets
                .iter()
                .position(|preset| *preset == value)
                .map(|position| position + 1)
        };
        let next = match (position, backward) {
            (Some(position), false) => (position + 1) % count,
            (Some(position), true) => (position + count - 1) % count,
            (None, false) => 0,
            (None, true) => count - 1,
        };
        let value = next.checked_sub(1).map_or("", |index| presets[index]);
        let editor = draft.editor_mut(option);
        *editor = TextBuffer::new(value.to_owned());
        editor.move_to_end();
        draft.error = None;
    }

    fn confirm(&mut self) -> ModelPickerAction {
        let capabilities = self.highlighted_capabilities();
        let Some(model) = self.highlighted_model().cloned() else {
            return ModelPickerAction::Consumed;
        };
        let Some(draft) = self.draft.as_mut() else {
            return ModelPickerAction::Consumed;
        };
        let Some(capabilities) =
            capabilities.or_else(|| (!draft.has_overrides()).then_some(ModelCapabilities::NONE))
        else {
            return ModelPickerAction::Consumed;
        };
        let mut selection = if draft.current.model == model {
            ModelSelectionPatch::default()
        } else {
            ModelSelectionPatch::from(model)
        };
        for option in ModelOption::ALL
            .into_iter()
            .filter(|option| capabilities.supports(*option))
        {
            let value = draft.editor(option).value();
            if let Err(error) = option.set(
                &mut selection.settings,
                (!value.is_empty()).then_some(&*value),
            ) {
                draft.error = Some((option, error.to_string()));
                draft.focus = Some(option);
                return ModelPickerAction::Consumed;
            }
        }
        self.close();
        ModelPickerAction::Select(selection)
    }

    fn handle_key_inner(&mut self, event: KeyEvent) -> ModelPickerAction {
        if !self.is_open() {
            return ModelPickerAction::Close;
        }
        if event.code == KeyCode::Esc || key::QUIT.matches(event) {
            self.close();
            return ModelPickerAction::Close;
        }
        match event.code {
            KeyCode::Enter => return self.confirm(),
            KeyCode::Tab | KeyCode::BackTab => {
                self.move_focus(
                    event.code == KeyCode::BackTab || event.modifiers.contains(KeyModifiers::SHIFT),
                );
                return ModelPickerAction::Consumed;
            }
            _ => {}
        }
        if let Some(option) = self.focus() {
            self.handle_option_key(option, event);
            return ModelPickerAction::Consumed;
        }
        if let Some(tier) = tier_for_shortcut(event)
            && let Some(entry) = self.picker.selected_item()
        {
            let model = entry.model.clone();
            self.needs_rebuild = true;
            return if entry.override_tiers.contains(&tier) {
                ModelPickerAction::UnassignTier(model, tier)
            } else {
                ModelPickerAction::AssignTier(model, tier)
            };
        }
        match self.picker.handle_key(event) {
            PickerAction::Close => ModelPickerAction::Close,
            PickerAction::Consumed
            | PickerAction::Select(_)
            | PickerAction::Toggle(..)
            | PickerAction::Delete(..) => ModelPickerAction::Consumed,
        }
    }

    fn handle_option_key(&mut self, option: ModelOption, event: KeyEvent) {
        let cycles = if option.accepts_free_input() {
            matches!(event.code, KeyCode::Up | KeyCode::Down)
        } else {
            matches!(
                event.code,
                KeyCode::Char(' ') | KeyCode::Left | KeyCode::Right
            )
        };
        let (_, modifiers) = normalize_key(event.code, event.modifiers);
        if cycles && modifiers.is_empty() {
            self.cycle_option(option, matches!(event.code, KeyCode::Up | KeyCode::Left));
        } else if option.accepts_free_input()
            && let Some(draft) = self.draft.as_mut()
            && draft.editor_mut(option).handle_key(event) == EditResult::Changed
        {
            draft.error = None;
        }
    }

    fn option_line(
        &self,
        draft: &Draft,
        option: ModelOption,
        capabilities: &ModelCapabilities,
    ) -> Line<'static> {
        let t = theme::current();
        let value = draft.editor(option).value();
        let focused = self.focus() == Some(option);
        let mut spans = vec![
            Span::styled(if focused { " > " } else { "   " }, t.keybind_key),
            Span::styled(format!("{}: ", option.label()), t.keybind_key),
        ];
        if value.is_empty() {
            let current = option
                .get(&ModelSettingsPatch::from(draft.current.settings))
                .unwrap_or_default();
            spans.push(Span::styled(
                format!("{USE_CURRENT} ({current})"),
                t.tool_dim,
            ));
        } else if focused && option.accepts_free_input() {
            let mut characters = value.chars();
            let before: String = characters.by_ref().take(draft.editor(option).x()).collect();
            let at = characters.next().unwrap_or(' ');
            spans.push(Span::raw(before));
            spans.push(Span::styled(at.to_string(), t.cursor));
            spans.push(Span::raw(characters.collect::<String>()));
        } else {
            spans.push(Span::raw(value));
        }
        if let Some(note) = capabilities.note(option) {
            spans.push(Span::styled(format!(" ({note})"), t.tool_dim));
        }
        Line::from(spans)
    }

    fn footer_lines(&self) -> Vec<Line<'static>> {
        let Some(draft) = self.draft.as_ref() else {
            return Vec::new();
        };
        let t = theme::current();
        let capabilities = self.highlighted_capabilities();
        let mut lines: Vec<Line<'static>> = match &capabilities {
            Some(capabilities) => self
                .visible_options()
                .into_iter()
                .map(|option| self.option_line(draft, option, capabilities))
                .collect(),
            None => vec![Line::from(Span::styled(LOADING_OPTIONS, t.tool_dim))],
        };
        if let Some((option, error)) = &draft.error {
            lines.push(Line::from(Span::styled(
                format!(" {}: {error}", option.label()),
                t.error,
            )));
        }
        lines.push(match self.focus() {
            Some(_) => Line::from(Span::styled(OPTION_HINT, t.tool_dim)),
            None => footer_line(),
        });
        lines.push(Line::from(
            CONFIRM_HINTS
                .iter()
                .map(|(text, _)| Span::styled(*text, t.keybind_key))
                .collect::<Vec<_>>(),
        ));
        lines
    }

    pub fn view(&mut self, frame: &mut Frame, area: Rect) -> Rect {
        let footer = self.footer_lines();
        self.picker.view_with_footer_lines(frame, area, footer)
    }

    pub fn hits(&self) -> Vec<HitTarget> {
        let mut hits = self.picker.hits();
        if let Some(area) = self.picker.footer_area() {
            let lines = self.footer_lines();
            let mut add_hint = |x, row, width, code| {
                let rect = Rect::new(x, area.y.saturating_add(row), width, 1).intersection(area);
                if !rect.is_empty() {
                    hits.push(HitTarget {
                        rect,
                        target: ClickTarget::KeyHint(KeyEvent::new(code, KeyModifiers::NONE)),
                    });
                }
            };
            if self.focus().is_none() {
                let keys = [
                    KeyCode::Char('!'),
                    KeyCode::Char('@'),
                    KeyCode::Char('#'),
                    KeyCode::Char('$'),
                ];
                let line = footer_line();
                let mut x = area.x;
                for (spans, code) in line.spans.as_chunks::<2>().0.iter().zip(keys) {
                    let width = spans.iter().map(Span::width).sum::<usize>() as u16;
                    add_hint(x, (lines.len() - HINT_ROWS) as u16, width, code);
                    x = x.saturating_add(width);
                }
            }
            let mut x = area.x;
            for (text, code) in CONFIRM_HINTS {
                let width = Span::raw(text).width() as u16;
                add_hint(x, (lines.len() - 1) as u16, width, code);
                x = x.saturating_add(width);
            }
        }
        hits
    }

    pub fn scroll_line(&self) -> Option<u16> {
        self.is_open().then(|| self.picker.scroll_line())
    }

    pub fn content_len(&self) -> Option<u16> {
        self.is_open().then(|| self.picker.content_len()).flatten()
    }

    pub fn scroll_to_line(&mut self, line: u16) {
        self.picker.scroll_to_line(line);
    }
}

impl Overlay for ModelPicker {
    fn is_open(&self) -> bool {
        self.is_open()
    }

    fn close(&mut self) {
        self.close()
    }

    fn cadence(&self) -> Cadence {
        self.picker.cadence()
    }
}

fn unlisted_model_entry(model: &ModelId, providers: &ProviderRegistry) -> ModelEntry {
    let override_tiers = providers.tiers().override_tiers(model);
    let provider = providers.display_name(&model.provider);
    ModelEntry {
        model: model.clone(),
        provider_display: provider
            .unwrap_or_else(|| model.provider.clone())
            .to_string(),
        suffix: None,
        tier: format_tier_label("", &override_tiers, false),
        override_tiers,
    }
}

fn format_tier_label(tier: &str, override_tiers: &[ModelTier], free: bool) -> String {
    let tier = if override_tiers.is_empty() {
        tier.to_owned()
    } else {
        override_tiers
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("/")
    };
    if free {
        format!("{FREE_PREFIX}{tier}")
    } else {
        tier
    }
}

fn model_entry(model: &ModelId, providers: &ProviderRegistry) -> Option<ModelEntry> {
    let provider_display = providers.display_name(&model.provider)?.to_string();
    let override_tiers = providers.tiers().override_tiers(model);
    let (tier, free) = match providers.model(model) {
        Ok(m) => (m.tier.to_string(), m.free),
        Err(_) => (String::new(), false),
    };
    let tier = format_tier_label(&tier, &override_tiers, free);
    Some(ModelEntry {
        model: model.clone(),
        provider_display,
        suffix: None,
        tier,
        override_tiers,
    })
}

#[cfg(test)]
mod tests {
    use super::{
        CONFIRM_HINTS, LOADING_OPTIONS, ModelPicker, ModelPickerAction, RECENT_SECTION, model_entry,
    };
    use crate::click::ClickTarget;
    use crate::components::key;
    use crate::components::keybindings::key as kb;
    use crate::model_capabilities::ModelCapabilityCache;
    use crate::model_capabilities::test_support::{ALL_OPTIONS, THINKING_ONLY, high_only, seeded};
    use crate::model_id;
    use crate::repaint::Dirty;
    use arc_swap::ArcSwapOption;
    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
    use makima_providers::test_util::{named_registry, offline_ids, offline_registry};
    use makima_providers::{
        Effort, ModelCapabilities, ModelId, ModelInfo, ModelOption, ModelSelection,
        ModelSelectionPatch, ModelSettings, ModelSettingsPatch, ModelTier, ProviderRegistry,
        ThinkingConfig, ThinkingSupport,
    };
    use ratatui::{
        Terminal,
        backend::TestBackend,
        layout::{Position, Rect},
    };
    use std::sync::Arc;
    use test_case::test_case;

    const ANTHROPIC: &str = "anthropic";
    const ZAI: &str = "zai";
    const CURRENT: &str = "anthropic/claude-sonnet-4-20250514";
    const CURRENT_ID: &str = "claude-sonnet-4-20250514";
    const OTHER: &str = "anthropic/claude-opus-4-6-20260101";
    const THIRD: &str = "zai/glm-5";
    const UNRESOLVED: &str = "openai/gpt-5";
    const FALLBACK: &str = "llama-cpp/default";
    const FIRST_GENERATED: &str = "zai/model-00";
    const INVALID: &str = "not-a-value";
    const SAME_SIZED_LIST: &str = "a republished list of the same length is still a new list";

    #[test_case(false; "wheel")]
    #[test_case(true; "absolute")]
    fn refresh_preserves_manual_viewport(absolute: bool) {
        let models = Arc::new(ArcSwapOption::empty());
        let specs: Vec<ModelId> = (0..40)
            .map(|i| ModelId::new(ZAI, format!("model-{i:02}")))
            .collect();
        models.store(Some(Arc::new(specs.clone())));
        let mut picker = picker(Arc::clone(&models));
        open(&mut picker, FIRST_GENERATED);
        let mut terminal = Terminal::new(TestBackend::new(80, 24)).unwrap();
        terminal
            .draw(|frame| {
                picker.view(frame, frame.area());
            })
            .unwrap();
        if absolute {
            picker.scroll_to_line(20);
        } else {
            picker.scroll(-20);
        }
        terminal
            .draw(|frame| {
                picker.view(frame, frame.area());
            })
            .unwrap();
        let offset = picker.scroll_line();
        assert!(offset.unwrap() > 0);
        models.store(Some(Arc::new(specs)));
        assert_eq!(picker.refresh(), Dirty::YES);
        terminal
            .draw(|frame| {
                picker.view(frame, frame.area());
            })
            .unwrap();
        assert_eq!(picker.scroll_line(), offset);
        assert_eq!(
            picker.picker.selected_item().unwrap().model,
            model_id(FIRST_GENERATED)
        );
        picker.handle_key(key(KeyCode::Down));
        terminal
            .draw(|frame| {
                picker.view(frame, frame.area());
            })
            .unwrap();
        assert!(picker.scroll_line() < offset);
    }

    /// The highlight follows the filter, here from a model without options to
    /// one with all of them.
    #[test]
    fn typing_a_filter_does_not_move_the_window() {
        let models = (0..20)
            .map(|i| ModelId::new(ZAI, format!("model-{i:02}")))
            .chain([model_id(OTHER)])
            .collect::<Vec<_>>();
        let mut picker = picker(Arc::new(ArcSwapOption::from_pointee(Some(models))));
        picker.open(
            current(FIRST_GENERATED),
            ModelCapabilities::NONE,
            &ModelSelectionPatch::default(),
        );
        let mut terminal = Terminal::new(TestBackend::new(140, 50)).unwrap();
        let mut popup = |picker: &mut ModelPicker| {
            let mut popup = Rect::default();
            terminal
                .draw(|frame| popup = picker.view(frame, frame.area()))
                .unwrap();
            popup
        };
        let opened = popup(&mut picker);
        assert!((21..35).contains(&opened.height), "between the limits");
        for letter in "opus".chars() {
            picker.handle_key(key(KeyCode::Char(letter)));
            assert_eq!(popup(&mut picker), opened);
        }
        assert_eq!(picker.highlighted_model(), Some(&model_id(OTHER)));
        assert_eq!(picker.visible_options().len(), ModelOption::ALL.len());
    }

    #[test_case(80; "wide")]
    #[test_case(30; "clipped")]
    fn rendered_footer_emits_clipped_key_hints(width: u16) {
        let mut picker = picker(test_models());
        open(&mut picker, CURRENT);
        let mut terminal = Terminal::new(TestBackend::new(width, 24)).unwrap();
        terminal
            .draw(|frame| {
                picker.view(frame, frame.area());
            })
            .unwrap();
        let area = picker.picker.footer_area().unwrap();
        let hints: Vec<_> = picker
            .hits()
            .into_iter()
            .filter(|hit| matches!(hit.target, ClickTarget::KeyHint(_)))
            .collect();
        assert!(hints.len() >= 2);
        assert!(
            hints
                .iter()
                .all(|hit| hit.rect.intersection(area) == hit.rect)
        );
        assert_eq!(
            hints[0].target,
            ClickTarget::KeyHint(key(KeyCode::Char('!')))
        );
        let confirm = hints
            .iter()
            .find(|hit| hit.target == ClickTarget::KeyHint(key(KeyCode::Enter)))
            .unwrap();
        assert_eq!(confirm.rect.y, area.bottom() - 1);
        assert_eq!(hints[0].rect.y, confirm.rect.y - 1);
    }

    #[test_case(6, false; "clipped_tiers")]
    #[test_case(6, true; "clipped_focused")]
    #[test_case(24, true; "focused")]
    fn footer_hits_only_cover_visible_hints(height: u16, focused: bool) {
        let mut picker = picker(test_models());
        open(&mut picker, CURRENT);
        if focused {
            picker.handle_key(key(KeyCode::Tab));
        }
        render(&mut picker, 80, height);
        let area = picker.picker.footer_area().unwrap();
        let lines = picker.footer_lines();
        let hints: Vec<_> = picker
            .hits()
            .into_iter()
            .filter(|hit| matches!(hit.target, ClickTarget::KeyHint(_)))
            .collect();
        for hit in &hints {
            assert_eq!(hit.rect.intersection(area), hit.rect);
            let row = usize::from(hit.rect.y - area.y);
            assert!(row >= lines.len() - 2);
            if focused {
                assert_eq!(row, lines.len() - 1);
            }
        }
        if usize::from(area.height) < lines.len() - 1 {
            assert!(hints.is_empty());
        }
    }

    #[test_case(false; "row")]
    #[test_case(true; "search")]
    fn mouse_selection_returns_focus_to_model_list(search: bool) {
        let mut picker = picker(test_models());
        open(&mut picker, CURRENT);
        picker.handle_key(key(KeyCode::Tab));
        render(&mut picker, 80, 24);
        if search {
            let area = picker
                .hits()
                .into_iter()
                .find(|hit| matches!(hit.target, ClickTarget::PickerInput(_)))
                .unwrap()
                .rect;
            assert!(picker.click_input(Position::new(area.x, area.y)));
        } else {
            assert!(picker.select(picker.picker.selected_index().unwrap()));
        }
        assert_eq!(picker.focus(), None);
    }

    fn models(specs: &[&str]) -> Arc<ArcSwapOption<Vec<ModelId>>> {
        Arc::new(ArcSwapOption::from(Some(Arc::new(
            specs.iter().map(|spec| model_id(spec)).collect(),
        ))))
    }

    fn test_models() -> Arc<ArcSwapOption<Vec<ModelId>>> {
        models(&[CURRENT, OTHER, THIRD])
    }

    /// `OTHER` supports everything, `THIRD` only thinking, `UNRESOLVED` never resolves.
    fn cache() -> Arc<ModelCapabilityCache> {
        seeded(
            &[(OTHER, ALL_OPTIONS), (THIRD, THINKING_ONLY)],
            &[UNRESOLVED],
        )
    }

    fn test_providers() -> Arc<ProviderRegistry> {
        Arc::new(offline_ids(&[ANTHROPIC, ZAI, "openai", "llama-cpp"]))
    }

    fn picker(models: Arc<ArcSwapOption<Vec<ModelId>>>) -> ModelPicker {
        ModelPicker::new(models, test_providers(), cache())
    }

    fn current(spec: &str) -> ModelSelection {
        ModelSelection::new(
            model_id(spec),
            ModelSettings {
                thinking: ThinkingConfig::Off,
                fast: false,
            },
        )
    }

    fn open(picker: &mut ModelPicker, spec: &str) {
        picker.open(current(spec), ALL_OPTIONS, &ModelSelectionPatch::default());
    }

    fn editor(picker: &ModelPicker, option: ModelOption) -> String {
        picker.draft.as_ref().unwrap().editor(option).value()
    }

    fn confirm(picker: &mut ModelPicker) -> ModelSelectionPatch {
        match picker.handle_key(key(KeyCode::Enter)) {
            ModelPickerAction::Select(selection) => selection,
            _ => panic!("expected a structured selection"),
        }
    }

    fn render(picker: &mut ModelPicker, width: u16, height: u16) -> String {
        let mut terminal = Terminal::new(TestBackend::new(width, height)).unwrap();
        terminal
            .draw(|frame| {
                picker.view(frame, frame.area());
            })
            .unwrap();
        terminal
            .backend()
            .buffer()
            .content()
            .chunks(width as usize)
            .map(|row| row.iter().map(|cell| cell.symbol()).collect::<String>())
            .collect::<Vec<_>>()
            .join("\n")
    }

    fn highlight(picker: &mut ModelPicker, spec: &str) {
        let model = model_id(spec);
        picker.track_anchor(|picker| {
            picker
                .picker
                .select_item_by(|entry| entry.model == model && entry.suffix.is_none())
        });
        assert_eq!(picker.highlighted_model(), Some(&model));
    }

    #[test]
    fn a_same_sized_model_list_owes_a_frame() {
        let models = models(&[CURRENT]);
        let mut picker = picker(Arc::clone(&models));
        open(&mut picker, CURRENT);
        assert_eq!(picker.refresh(), Dirty::NO);
        models.store(Some(Arc::new(vec![model_id(THIRD)])));
        assert_eq!(picker.refresh(), Dirty::YES, "{SAME_SIZED_LIST}");
        assert!(
            picker
                .picker
                .items()
                .unwrap()
                .iter()
                .any(|entry| entry.model == model_id(THIRD))
        );
        assert_eq!(picker.highlighted_model(), Some(&model_id(CURRENT)));
    }

    #[test_case(key(KeyCode::Esc); "esc")]
    #[test_case(kb::QUIT.to_key_event(); "ctrl_c")]
    fn cancel_discards_draft(cancel: KeyEvent) {
        let mut picker = picker(test_models());
        open(&mut picker, CURRENT);
        picker.handle_key(key(KeyCode::Tab));
        picker.handle_paste("high");
        assert!(matches!(
            picker.handle_key(cancel),
            ModelPickerAction::Close
        ));
        assert!(!picker.is_open());
        open(&mut picker, CURRENT);
        assert_eq!(confirm(&mut picker), ModelSelectionPatch::default());
    }

    #[test_case("high", ThinkingConfig::Effort(Effort::High); "effort")]
    #[test_case("2048", ThinkingConfig::Budget(2048); "budget")]
    #[test_case("off", ThinkingConfig::Off; "explicit_off")]
    fn confirms_structured_selection(value: &str, expected: ThinkingConfig) {
        let mut picker = picker(test_models());
        open(&mut picker, CURRENT);
        picker.handle_key(key(KeyCode::Tab));
        picker.handle_paste(value);
        picker.handle_key(key(KeyCode::Tab));
        picker.handle_key(key(KeyCode::Left));
        assert_eq!(
            confirm(&mut picker),
            ModelSelectionPatch {
                settings: ModelSettingsPatch {
                    thinking: Some(expected),
                    fast: Some(false),
                },
                ..ModelSelectionPatch::default()
            }
        );
        assert!(!picker.is_open());
    }

    #[test]
    fn staged_current_identity_is_not_an_override() {
        let mut picker = picker(test_models());
        let fast = ModelSettingsPatch {
            fast: Some(true),
            ..ModelSettingsPatch::default()
        };
        let draft = ModelSelectionPatch {
            settings: fast,
            ..ModelSelectionPatch::from(model_id(CURRENT))
        };
        picker.open(current(CURRENT), ALL_OPTIONS, &draft);
        assert_eq!(
            confirm(&mut picker),
            ModelSelectionPatch {
                settings: fast,
                ..ModelSelectionPatch::default()
            }
        );
    }

    #[test_case(INVALID; "syntax")]
    #[test_case("0"; "zero_budget")]
    fn invalid_option_keeps_draft_open(value: &str) {
        let mut picker = picker(test_models());
        open(&mut picker, CURRENT);
        picker.handle_key(key(KeyCode::Tab));
        picker.handle_paste(value);
        assert!(matches!(
            picker.handle_key(key(KeyCode::Enter)),
            ModelPickerAction::Consumed
        ));
        assert!(picker.is_open());
        assert_eq!(editor(&picker, ModelOption::Thinking), value);
        assert!(render(&mut picker, 120, 24).contains("Thinking: "));
        picker.handle_key(key(KeyCode::Home));
        picker.handle_key(kb::KILL_LINE.to_key_event());
        picker.handle_paste("high");
        assert_eq!(
            confirm(&mut picker).settings.thinking,
            Some(ThinkingConfig::Effort(Effort::High))
        );
    }

    #[test]
    fn focus_routes_keys_and_paste() {
        let mut picker = picker(test_models());
        open(&mut picker, CURRENT);
        picker.handle_key(key(KeyCode::Tab));
        assert_eq!(picker.focus(), Some(ModelOption::Thinking));
        assert!(matches!(
            picker.handle_key(key(KeyCode::Char('!'))),
            ModelPickerAction::Consumed
        ));
        assert_eq!(editor(&picker, ModelOption::Thinking), "!");
        picker.handle_key(key(KeyCode::Backspace));
        picker.handle_paste("2048\n");
        assert_eq!(editor(&picker, ModelOption::Thinking), "2048");
        picker.handle_key(key(KeyCode::Down));
        assert_eq!(editor(&picker, ModelOption::Thinking), "");
        picker.handle_key(key(KeyCode::Up));
        assert_eq!(
            editor(&picker, ModelOption::Thinking),
            *ModelOption::Thinking.presets().last().unwrap()
        );
        picker.handle_key(key(KeyCode::Tab));
        picker.handle_paste("ignored");
        assert_eq!(editor(&picker, ModelOption::Fast), "");
        picker.handle_key(key(KeyCode::Right));
        assert_eq!(editor(&picker, ModelOption::Fast), "true");
        picker.handle_key(key(KeyCode::Char(' ')));
        assert_eq!(editor(&picker, ModelOption::Fast), "false");
        picker.handle_key(key(KeyCode::Right));
        assert_eq!(editor(&picker, ModelOption::Fast), "");
        picker.handle_key(key(KeyCode::Tab));
        assert_eq!(picker.focus(), None);
        picker.handle_key(key(KeyCode::BackTab));
        assert_eq!(picker.focus(), Some(ModelOption::Fast));
    }

    #[test]
    fn cycling_offers_only_the_levels_of_the_model() {
        let mut picker = picker(test_models());
        picker.open(
            current(CURRENT),
            high_only(),
            &ModelSelectionPatch::default(),
        );
        picker.handle_key(key(KeyCode::Tab));
        for expected in ["off", "high", ""] {
            picker.handle_key(key(KeyCode::Down));
            assert_eq!(editor(&picker, ModelOption::Thinking), expected);
        }
    }

    #[test]
    fn space_reported_with_shift_cycles_option() {
        let mut picker = picker(test_models());
        open(&mut picker, CURRENT);
        picker.handle_key(key(KeyCode::Tab));
        picker.handle_key(key(KeyCode::Tab));
        picker.handle_key(KeyEvent::new(KeyCode::Char(' '), KeyModifiers::SHIFT));
        assert_eq!(editor(&picker, ModelOption::Fast), "true");
    }

    #[test]
    fn hidden_options_keep_drafts_but_are_not_submitted() {
        let mut picker = picker(test_models());
        open(&mut picker, CURRENT);
        picker.handle_key(key(KeyCode::Tab));
        picker.handle_key(key(KeyCode::Tab));
        picker.handle_key(key(KeyCode::Right));
        highlight(&mut picker, THIRD);
        assert_eq!(picker.visible_options(), [ModelOption::Thinking]);
        assert_eq!(picker.focus(), None);
        assert!(!render(&mut picker, 120, 24).contains("Fast:"));
        highlight(&mut picker, OTHER);
        assert_eq!(editor(&picker, ModelOption::Fast), "true");
        highlight(&mut picker, THIRD);
        assert_eq!(
            confirm(&mut picker),
            ModelSelectionPatch::from(model_id(THIRD))
        );
    }

    #[test]
    fn unresolved_capabilities_hold_back_only_drafts() {
        let mut picker = picker(models(&[CURRENT, UNRESOLVED]));
        open(&mut picker, CURRENT);
        highlight(&mut picker, UNRESOLVED);
        assert!(render(&mut picker, 120, 24).contains(LOADING_OPTIONS.trim()));
        assert_eq!(confirm(&mut picker).model_id(), Some(model_id(UNRESOLVED)));

        let draft = ModelSelectionPatch {
            settings: ModelSettingsPatch {
                thinking: Some(ThinkingConfig::Off),
                ..ModelSettingsPatch::default()
            },
            ..ModelSelectionPatch::from(model_id(UNRESOLVED))
        };
        picker.open(current(CURRENT), ALL_OPTIONS, &draft);
        assert!(matches!(
            picker.handle_key(key(KeyCode::Enter)),
            ModelPickerAction::Consumed
        ));
        assert!(picker.is_open());
    }

    #[test]
    fn required_thinking_shows_its_note() {
        let mut picker = picker(test_models());
        let required = ModelCapabilities {
            thinking: ThinkingSupport::Required,
            ..THINKING_ONLY
        };
        picker.open(current(CURRENT), required, &ModelSelectionPatch::default());
        assert!(render(&mut picker, 120, 24).contains("off uses minimal effort"));
    }

    #[test]
    fn refresh_preserves_option_draft() {
        let models = test_models();
        let mut picker = picker(Arc::clone(&models));
        open(&mut picker, CURRENT);
        picker.handle_key(key(KeyCode::Tab));
        picker.handle_paste("high");
        models.store(Some(Arc::new(vec![model_id(CURRENT), model_id(THIRD)])));
        assert_eq!(picker.refresh(), Dirty::YES);
        assert_eq!(picker.focus(), Some(ModelOption::Thinking));
        assert_eq!(editor(&picker, ModelOption::Thinking), "high");
        assert_eq!(picker.highlighted_model(), Some(&model_id(CURRENT)));
        assert_eq!(picker.refresh(), Dirty::NO);
    }

    #[test]
    fn staged_undiscovered_identity_survives_refresh() {
        let models = test_models();
        let mut picker = picker(Arc::clone(&models));
        let draft = ModelSelectionPatch::from(model_id(UNRESOLVED));
        picker.open(current(CURRENT), ALL_OPTIONS, &draft);
        assert_eq!(picker.highlighted_model(), Some(&model_id(UNRESOLVED)));
        models.store(Some(Arc::new(vec![model_id(THIRD)])));
        let _ = picker.refresh();
        assert_eq!(picker.highlighted_model(), Some(&model_id(UNRESOLVED)));
        assert_eq!(confirm(&mut picker).model_id(), Some(model_id(UNRESOLVED)));
    }

    #[test]
    fn unmatched_search_does_not_confirm() {
        let mut picker = picker(test_models());
        open(&mut picker, CURRENT);
        picker.handle_paste("unmatched-search");
        assert!(matches!(
            picker.handle_key(key(KeyCode::Enter)),
            ModelPickerAction::Consumed
        ));
        assert!(picker.is_open());
    }

    #[test]
    fn refresh_updates_items_and_preserves_search() {
        let models = models(&[CURRENT]);
        let mut picker = picker(Arc::clone(&models));
        open(&mut picker, CURRENT);
        picker.handle_paste("opus");
        models.store(Some(Arc::new(vec![model_id(CURRENT), model_id(OTHER)])));
        let _ = picker.refresh();
        assert_eq!(confirm(&mut picker).model_id(), Some(model_id(OTHER)));
    }

    #[test_case(key(KeyCode::Char('!')), ModelTier::Strong; "legacy_strong")]
    #[test_case(key(KeyCode::Char('$')), ModelTier::Compaction; "legacy_compaction")]
    #[test_case(key(KeyCode::Char('€')), ModelTier::Compaction; "euro_compaction")]
    #[test_case(KeyEvent::new(KeyCode::Char('!'), KeyModifiers::SHIFT), ModelTier::Strong; "symbol_with_shift_strong")]
    #[test_case(KeyEvent::new(KeyCode::Char('$'), KeyModifiers::SHIFT), ModelTier::Compaction; "symbol_with_shift_compaction")]
    #[test_case(KeyEvent::new(KeyCode::Char('1'), KeyModifiers::SHIFT), ModelTier::Strong; "kitty_strong")]
    #[test_case(KeyEvent::new(KeyCode::Char('4'), KeyModifiers::SHIFT), ModelTier::Compaction; "kitty_compaction")]
    fn tier_shortcut_assigns_and_keeps_picker_open(event: KeyEvent, expected: ModelTier) {
        let mut picker = picker(test_models());
        open(&mut picker, CURRENT);
        assert!(
            matches!(picker.handle_key(event), ModelPickerAction::AssignTier(model, tier) if model == model_id(CURRENT) && tier == expected)
        );
        assert!(picker.is_open());
    }

    #[test]
    fn unlisted_model_with_a_tier_keeps_a_row_to_take_it_away() {
        let mut picker = picker(models(&[CURRENT]));
        let hidden = model_id(THIRD);
        let tiers = picker.providers.tiers().clone();
        tiers.assign(hidden.clone(), ModelTier::Weak);
        open(&mut picker, CURRENT);
        highlight(&mut picker, THIRD);
        let action = picker.handle_key(key(KeyCode::Char('#')));
        let ModelPickerAction::UnassignTier(model, tier) = action else {
            panic!("the row must offer to take the tier away");
        };
        assert_eq!((&model, tier), (&hidden, ModelTier::Weak));
        tiers.unassign(&model, tier);
        picker.close();
        open(&mut picker, CURRENT);
        assert!(!render(&mut picker, 80, 24).contains(&*hidden.id));
    }

    /// {OTHER} is current but not listed, and shares its provider with a
    /// listed model.
    #[test]
    fn unlisted_current_model_joins_its_providers_section() {
        const DISPLAY_NAME: &str = "Display Name";
        let info = || vec![ModelInfo::id_only(CURRENT_ID.into())];
        let registry = named_registry(ANTHROPIC, DISPLAY_NAME, info());
        let mut picker = ModelPicker::new(models(&[CURRENT]), Arc::new(registry), cache());
        open(&mut picker, OTHER);
        let screen = render(&mut picker, 80, 24);
        assert!(screen.contains(&*model_id(OTHER).id), "{screen}");
        assert_eq!(screen.matches(DISPLAY_NAME).count(), 1, "{screen}");
        assert!(!screen.contains(ANTHROPIC), "{screen}");
    }

    #[test]
    fn tier_shortcuts_type_into_focused_option() {
        let mut picker = picker(test_models());
        open(&mut picker, CURRENT);
        picker.handle_key(key(KeyCode::Tab));
        assert!(matches!(
            picker.handle_key(key(KeyCode::Char('$'))),
            ModelPickerAction::Consumed
        ));
        assert_eq!(editor(&picker, ModelOption::Thinking), "$");
    }

    #[test]
    fn fallback_model_tier_shortcut_can_unassign_after_refresh() {
        let models = models(&[CURRENT]);
        let providers = test_providers();
        let mut picker = ModelPicker::new(Arc::clone(&models), Arc::clone(&providers), cache());
        open(&mut picker, FALLBACK);
        assert!(matches!(
            picker.handle_key(key(KeyCode::Char('!'))),
            ModelPickerAction::AssignTier(model, ModelTier::Strong) if model == model_id(FALLBACK)
        ));
        providers
            .tiers()
            .assign(model_id(FALLBACK), ModelTier::Strong);
        assert_eq!(picker.refresh(), Dirty::YES);
        assert_eq!(picker.highlighted_model(), Some(&model_id(FALLBACK)));
        assert!(matches!(
            picker.handle_key(key(KeyCode::Char('!'))),
            ModelPickerAction::UnassignTier(model, ModelTier::Strong) if model == model_id(FALLBACK)
        ));
        assert!(picker.is_open());
    }

    #[test]
    fn refresh_preserves_selection_for_current_model() {
        let models = models(&[]);
        let mut picker = picker(Arc::clone(&models));
        open(&mut picker, OTHER);
        models.store(Some(Arc::new(vec![
            model_id(CURRENT),
            model_id(OTHER),
            model_id(THIRD),
        ])));
        let _ = picker.refresh();
        assert_eq!(picker.highlighted_model(), Some(&model_id(OTHER)));
        assert_eq!(confirm(&mut picker), ModelSelectionPatch::default());
    }

    #[test_case(false; "provider_anchor")]
    #[test_case(true; "recent_anchor")]
    fn refresh_preserves_recent_and_provider_anchors(recent: bool) {
        let models = test_models();
        let mut picker = picker(Arc::clone(&models));
        picker.set_recents(vec![model_id(THIRD), model_id(CURRENT)]);
        open(&mut picker, CURRENT);
        picker.track_anchor(|picker| {
            picker.picker.select_item_by(|entry| {
                entry.model == model_id(THIRD) && entry.suffix.is_some() == recent
            });
        });
        models.store(Some(Arc::new(vec![model_id(CURRENT), model_id(THIRD)])));
        let _ = picker.refresh();
        let entry = picker.picker.selected_item().unwrap();
        assert_eq!(entry.model, model_id(THIRD));
        assert_eq!(entry.suffix.is_some(), recent);
    }

    #[test]
    fn refresh_after_collapse_anchors_to_provider_entry() {
        let models = test_models();
        let mut picker = picker(Arc::clone(&models));
        picker.set_recents(vec![model_id(THIRD), model_id(CURRENT)]);
        open(&mut picker, CURRENT);
        models.store(None);
        let _ = picker.refresh();
        assert_eq!(
            picker.picker.selected_item().unwrap().provider_display,
            RECENT_SECTION
        );
        models.store(Some(Arc::new(vec![
            model_id(CURRENT),
            model_id(OTHER),
            model_id(THIRD),
        ])));
        let _ = picker.refresh();
        assert_eq!(
            picker.picker.selected_item().unwrap().provider_display,
            ANTHROPIC
        );
    }

    #[test]
    fn reopen_preselects_current_model_in_provider_section() {
        let mut picker = picker(test_models());
        picker.set_recents(vec![model_id(THIRD), model_id(CURRENT)]);
        open(&mut picker, CURRENT);
        picker.picker.select(0);
        assert_eq!(confirm(&mut picker).model_id(), Some(model_id(THIRD)));
        open(&mut picker, THIRD);
        assert_eq!(picker.picker.selected_item().unwrap().provider_display, ZAI);
    }

    #[test_case(None, "weak" ; "paid_model_shows_tier")]
    #[test_case(Some(true), "Free · weak" ; "free_model_prefixes_tier")]
    fn model_entry_preserves_provider_tier_and_price(free: Option<bool>, expected: &str) {
        let info = ModelInfo {
            tier: Some(ModelTier::Weak),
            free,
            ..ModelInfo::id_only(CURRENT_ID.into())
        };
        let providers = offline_registry(vec![(ANTHROPIC, vec![info])]);
        let entry = model_entry(&model_id(CURRENT), &providers).unwrap();
        assert_eq!(entry.model, ModelId::new(ANTHROPIC, CURRENT_ID));
        assert_eq!(entry.provider_display, ANTHROPIC);
        assert_eq!(entry.tier, expected);
        assert!(model_entry(&model_id(CURRENT), &ProviderRegistry::default()).is_none());
    }

    #[test_case(120, 24; "wide")]
    #[test_case(50, 16; "narrow")]
    fn renders_options_and_hints(width: u16, height: u16) {
        let mut picker = picker(test_models());
        open(&mut picker, CURRENT);
        picker.handle_key(key(KeyCode::Tab));
        picker.handle_paste("off");
        let text = render(&mut picker, width, height);
        assert!(text.contains("Thinking: off"));
        assert!(text.contains("Fast: Use current"));
        let hint_row: String = CONFIRM_HINTS.iter().map(|(text, _)| *text).collect();
        let first_hint = CONFIRM_HINTS[0].0;
        let line = text.lines().find(|line| line.contains(first_hint)).unwrap();
        let visible = line[line.find(first_hint).unwrap()..].trim_end_matches(['│', ' ']);
        assert!(
            hint_row.starts_with(visible),
            "{visible:?} is not the hint row"
        );
    }
}
