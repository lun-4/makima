use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Mutex};

use arc_swap::{ArcSwap, Guard};
use makima_lua::parse_hex_color;
use makima_storage::StateDir;
use makima_storage::ordered_saves::OrderedSaves;
use makima_storage::theme::persist_theme_name;
use ratatui::style::{Color, Modifier, Style};
use serde::Deserialize;
use syntect::highlighting::{
    Color as SynColor, FontStyle, ScopeSelectors, StyleModifier, ThemeItem, ThemeSettings,
};

const DEFAULT_THEME: &str = "makima";
const THEME_NOT_SAVED: &str = "failed to persist theme name";
/// How far `status_yolo` fades the error colour toward the background.
const YOLO_DIM_FACTOR: f32 = 0.15;
const RESERVED_KEYS: &[&str] = &["palette", "ui", "inherits"];

const HELIX_TO_TEXTMATE: &[(&str, &str)] = &[
    ("comment", "comment, comment punctuation.definition.comment"),
    (
        "comment.line",
        "comment.line, comment.line punctuation.definition.comment",
    ),
    (
        "comment.block",
        "comment.block, comment.block punctuation.definition.comment",
    ),
    (
        "comment.line.documentation",
        "comment.line.documentation, comment.line.documentation punctuation.definition.comment",
    ),
    (
        "comment.block.documentation",
        "comment.block.documentation, comment.block.documentation punctuation.definition.comment",
    ),
    ("string", "string, string punctuation.definition.string"),
    (
        "string.regexp",
        "string.regexp, string.regexp punctuation.definition.string",
    ),
    (
        "string.special",
        "string.special, string.quoted.single punctuation.definition.string, string.quoted.double.raw punctuation.definition.string",
    ),
    ("function", "entity.name.function, variable.function"),
    ("function.builtin", "support.function"),
    (
        "function.call",
        "entity.name.function, variable.function, support.function",
    ),
    (
        "function.macro",
        "entity.name.function.macro, support.macro",
    ),
    (
        "function.method",
        "entity.name.function, meta.function-call",
    ),
    ("constructor", "entity.name.function.constructor"),
    (
        "type",
        "entity.name.type, entity.name.class, entity.name.struct, entity.name.enum, entity.name.trait, entity.name.union, entity.name.impl, support.type, support.class, meta.generic",
    ),
    ("type.builtin", "support.type, storage.type.primitive"),
    ("type.enum.variant", "entity.name.type.enum"),
    ("tag", "entity.name.tag"),
    ("tag.attribute", "entity.other.attribute-name"),
    ("tag.delimiter", "punctuation.definition.tag"),
    ("variable", "variable.other"),
    ("variable.builtin", "variable.language"),
    ("variable.parameter", "variable.parameter"),
    (
        "variable.other.member",
        "variable.other.member, variable.other.property",
    ),
    (
        "constant",
        "constant, variable.other.constant, entity.name.constant",
    ),
    ("constant.builtin", "constant.language"),
    (
        "constant.builtin.boolean",
        "constant.language.boolean, constant.language",
    ),
    (
        "constant.character.escape",
        "constant.character.escape, constant.character.escaped",
    ),
    (
        "keyword.storage.type",
        "storage.type, keyword.declaration, keyword.declaration.function, keyword.declaration.class, keyword.declaration.struct, keyword.declaration.enum, keyword.declaration.trait, keyword.declaration.impl",
    ),
    ("keyword.storage.modifier", "storage.modifier"),
    (
        "keyword.function",
        "keyword.declaration.function, storage.type.function",
    ),
    (
        "keyword.control.import",
        "keyword.control.import, keyword.other",
    ),
    ("keyword.return", "keyword.control.return, keyword.control"),
    ("keyword.directive", "meta.preprocessor"),
    ("keyword.control.exception", "keyword.control.exception"),
    ("punctuation", "punctuation, punctuation.accessor.dot"),
    (
        "punctuation.special",
        "punctuation.section.embedded, punctuation.section.interpolation, punctuation.separator.namespace, punctuation.accessor",
    ),
    ("label", "entity.name.label, storage.modifier.lifetime"),
    (
        "attribute",
        "entity.other.attribute-name, meta.annotation, variable.annotation, meta.annotation punctuation.definition.annotation, meta.annotation punctuation.section.group",
    ),
    (
        "namespace",
        "entity.name.namespace, entity.name.module, meta.path",
    ),
    ("markup.raw", "markup.raw, markup.raw.block"),
    // Helix means the list marker, but TextMate's `markup.list` spans the whole
    // item, which would leave inline code as the only uncoloured text in it.
    // The trailing `.markdown` lets the numbered key outrank the plain one.
    (
        "markup.list",
        "markup.list.numbered.bullet, markup.list punctuation.definition.list_item",
    ),
    (
        "markup.list.numbered",
        "markup.list.numbered.bullet.markdown, markup.list.numbered punctuation.definition.list_item",
    ),
    (
        "markup.list.unnumbered",
        "markup.list.unnumbered punctuation.definition.list_item",
    ),
    ("markup.link.url", "markup.underline.link"),
    (
        "markup.link.text",
        "string.other.link.title, string.other.link.description, meta.link.inline.description, meta.link.reference.description",
    ),
    (
        "diff.plus",
        "markup.inserted, markup.inserted punctuation.definition.inserted",
    ),
    (
        "diff.minus",
        "markup.deleted, markup.deleted punctuation.definition.deleted",
    ),
    (
        "diff.delta",
        "markup.changed, markup.changed punctuation.definition.changed, meta.diff.range",
    ),
    ("operator", "keyword.operator"),
];
/// Inline code in Markdown source. It takes the colour of `inline_code`, and the font
/// style of what is around it. Code blocks keep `markup.raw`.
const INLINE_CODE_SCOPE: &str = "markup.raw.inline";
/// Code in Markdown source, whose rule also reaches inline code. Without modifiers of its
/// own it keeps the font style around it, as bold or italics hold inline code.
const RAW_SCOPE: &str = "markup.raw";

pub struct ThemeEntry {
    pub name: &'static str,
    pub toml: &'static str,
}

// Generated by build.rs from src/themes/
include!(concat!(env!("OUT_DIR"), "/bundled_themes.rs"));

static THEME: LazyLock<ArcSwap<Theme>> =
    LazyLock::new(|| ArcSwap::from_pointee(Theme::load_or_bundled()));

static CURSOR_FOCUSED: AtomicBool = AtomicBool::new(true);

pub(crate) fn set_cursor_focused(focused: bool) {
    CURSOR_FOCUSED.store(focused, Ordering::Relaxed);
}

pub(crate) fn cursor_style() -> Style {
    let t = current();
    if CURSOR_FOCUSED.load(Ordering::Relaxed) {
        t.cursor
    } else {
        t.cursor_unfocused
    }
}

#[cfg(test)]
pub(crate) fn cursor_focused() -> bool {
    CURSOR_FOCUSED.load(Ordering::Relaxed)
}

/// Theme catalog and identity: which themes exist, which one the user picked
/// and persisted, which one is active this run, and the invalidation
/// generation. Tests inject an in-memory provider, so the test binary never
/// touches the real config/state dirs. The installed palette itself stays in
/// the `THEME` global, read hot every frame.
pub trait ThemesProvider: Send + Sync {
    /// Bundled plus user theme names, sorted, deduped.
    fn names(&self) -> Vec<String>;
    /// User-theme-first: an override of a bundled name wins.
    fn load(&self, name: &str) -> Result<Theme, String>;
    /// The selection made this run (config override or preview), if any.
    fn current_name(&self) -> Option<String>;
    /// The persisted pick from the last run, if any.
    fn persisted_name(&self) -> Option<String>;
    /// Remember the active theme in memory, without writing to disk.
    fn select(&self, name: &str);
    /// Remember the active theme and store its name off the calling thread.
    fn persist(&self, name: &str);
    /// Install `name` as the active theme and advance [`Self::generation`].
    fn install(&self, name: &str) -> Result<(), String>;
    /// The one theme epoch: every cache of theme-derived output, here and in
    /// the highlight and markdown crates, keys on it.
    fn generation(&self) -> u64 {
        makima_highlight::theme_generation()
    }
    /// current → persisted → DEFAULT_THEME.
    fn current_theme_name(&self) -> String {
        self.current_name()
            .or_else(|| self.persisted_name())
            .unwrap_or_else(|| DEFAULT_THEME.to_owned())
    }
}

/// Stores the palette before the syntax refresh bumps the shared theme
/// generation, so a reader that sees the new generation sees the new palette.
fn install_theme(theme: Theme) {
    THEME.store(Arc::new(theme));
    crate::highlight::refresh_syntax_theme();
}

fn load_bundled(name: &str) -> Result<Theme, String> {
    BUNDLED_THEMES
        .iter()
        .find(|e| e.name == name)
        .map(|e| Theme::from_toml(e.toml))
        .unwrap_or_else(|| Err(format!("unknown theme: {name}")))
}

/// The production provider, built lazily from the real dirs on first use; the
/// test build never touches it, so no test reads or writes real state.
static DEFAULT_PROVIDER: LazyLock<Arc<DiskThemesProvider>> =
    LazyLock::new(|| Arc::new(DiskThemesProvider::default()));

pub fn default_provider() -> &'static Arc<DiskThemesProvider> {
    &DEFAULT_PROVIDER
}

/// The theme files are this client's, because they describe its terminal. So
/// is the store that keeps the picked name.
pub struct DiskThemesProvider {
    storage: Option<StateDir>,
    themes_root: PathBuf,
    current: Mutex<Option<String>>,
    /// The saved name, read from the store once (at startup, by the first
    /// theme) and kept current by `persist`, so the UI loop never reads it.
    persisted: Mutex<Option<Option<String>>>,
    /// Quick picks land in the order they were made.
    saves: OrderedSaves,
}

impl DiskThemesProvider {
    /// Real dirs; a failed `StateDir::resolve()` degrades to bundled-only, the
    /// same leniency as today's `if let Ok(dir)`.
    pub(crate) fn default() -> Self {
        Self {
            storage: StateDir::resolve().ok(),
            themes_root: makima_storage::paths::config_dir()
                .map(|d| d.join("themes"))
                .unwrap_or_default(),
            current: Mutex::new(None),
            persisted: Mutex::new(None),
            saves: OrderedSaves::default(),
        }
    }

    /// Reads the saved name on the blocking pool, so the first theme lookup
    /// on the UI thread finds it cached instead of calling the store.
    pub(crate) fn preload_persisted(self: &Arc<Self>) {
        let provider = Arc::clone(self);
        smol::block_on(smol::unblock(move || {
            provider.persisted_name();
        }));
    }

    /// Explicit dirs; tests build one on a tempdir and never call `default`.
    #[cfg(test)]
    pub(crate) fn new(storage: Option<StateDir>, themes_root: PathBuf) -> Self {
        Self {
            storage,
            themes_root,
            current: Mutex::new(None),
            persisted: Mutex::new(None),
            saves: OrderedSaves::default(),
        }
    }
}

impl ThemesProvider for DiskThemesProvider {
    fn names(&self) -> Vec<String> {
        let user_names = std::fs::read_dir(&self.themes_root)
            .ok()
            .into_iter()
            .flatten()
            .filter_map(|e| {
                let path = e.ok()?.path();
                if path.extension()? != "toml" {
                    return None;
                }
                Some(path.file_stem()?.to_str()?.to_owned())
            });
        merge_theme_names(user_names)
    }

    fn load(&self, name: &str) -> Result<Theme, String> {
        let user_path = self.themes_root.join(format!("{name}.toml"));
        if let Ok(toml) = std::fs::read_to_string(&user_path) {
            return Theme::from_toml(&toml).map_err(|e| format!("{}: {e}", user_path.display()));
        }
        load_bundled(name)
    }

    fn current_name(&self) -> Option<String> {
        self.current.lock().unwrap().clone()
    }

    fn persisted_name(&self) -> Option<String> {
        self.persisted
            .lock()
            .unwrap()
            .get_or_insert_with(|| {
                self.storage
                    .as_ref()
                    .and_then(makima_storage::theme::read_theme_name)
            })
            .clone()
    }

    fn select(&self, name: &str) {
        *self.current.lock().unwrap() = Some(name.to_owned());
    }

    fn persist(&self, name: &str) {
        self.select(name);
        *self.persisted.lock().unwrap() = Some(Some(name.to_owned()));
        let Some(storage) = self.storage.clone() else {
            return;
        };
        let name = name.to_owned();
        self.saves.queue(move || {
            if let Err(error) = persist_theme_name(&storage, &name) {
                tracing::warn!(%error, "{THEME_NOT_SAVED}");
            }
        });
    }

    fn install(&self, name: &str) -> Result<(), String> {
        install_theme(self.load(name)?);
        Ok(())
    }
}

/// No filesystem: the bundled catalog plus an explicit name→toml map. The
/// provider tests inject, so theme state never touches real user state.
#[cfg(any(test, feature = "test-support"))]
pub struct InMemoryThemesProvider {
    extra: Vec<(String, String)>,
    current: Mutex<Option<String>>,
    persisted: Mutex<Option<String>>,
}

#[cfg(any(test, feature = "test-support"))]
impl InMemoryThemesProvider {
    /// Bundled catalog only.
    pub fn bundled() -> Self {
        Self::new(Vec::new())
    }

    pub fn new(extra: Vec<(String, String)>) -> Self {
        Self {
            extra,
            current: Mutex::new(None),
            persisted: Mutex::new(None),
        }
    }
}

#[cfg(any(test, feature = "test-support"))]
impl ThemesProvider for InMemoryThemesProvider {
    fn names(&self) -> Vec<String> {
        merge_theme_names(self.extra.iter().map(|(name, _)| name.clone()))
    }

    fn load(&self, name: &str) -> Result<Theme, String> {
        if let Some((_, toml)) = self.extra.iter().find(|(n, _)| n == name) {
            return Theme::from_toml(toml).map_err(|e| format!("{name}.toml: {e}"));
        }
        load_bundled(name)
    }

    fn current_name(&self) -> Option<String> {
        self.current.lock().unwrap().clone()
    }

    fn persisted_name(&self) -> Option<String> {
        self.persisted.lock().unwrap().clone()
    }

    fn select(&self, name: &str) {
        *self.current.lock().unwrap() = Some(name.to_owned());
    }

    fn persist(&self, name: &str) {
        self.select(name);
        *self.persisted.lock().unwrap() = Some(name.to_owned());
    }

    fn install(&self, name: &str) -> Result<(), String> {
        install_theme(self.load(name)?);
        Ok(())
    }
}

fn merge_theme_names(user_names: impl IntoIterator<Item = String>) -> Vec<String> {
    let mut names: Vec<String> = BUNDLED_THEMES.iter().map(|e| e.name.to_owned()).collect();
    names.extend(user_names);
    names.sort_unstable();
    names.dedup();
    names
}

/// `install` with the error swallowed: a preview of an un-loadable theme must
/// not take the picker down.
pub(crate) fn apply_theme(provider: &dyn ThemesProvider, name: &str) {
    #[cfg(not(test))]
    let _ = provider.install(name);
    #[cfg(test)]
    provider.select(name);
}

pub fn current() -> Guard<Arc<Theme>> {
    THEME.load()
}

#[cfg(test)]
static THEME_TEST_LOCK: Mutex<()> = Mutex::new(());

/// Serializes the tests that mutate the global `THEME` via a provider
/// `install`. Poisoning-tolerant: a panic in one test must not wedge the rest
/// of the suite.
#[cfg(test)]
pub(crate) fn theme_test_guard() -> std::sync::MutexGuard<'static, ()> {
    THEME_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

pub fn style_by_name(name: &str) -> Style {
    current().style(name)
}

impl Theme {
    /// The theme that makima comes with.
    pub fn bundled_default() -> Result<Self, String> {
        load_bundled(DEFAULT_THEME)
    }

    pub fn style(&self, name: &str) -> Style {
        let t = self;
        match name {
            "dim" | "tool_dim" => t.tool_dim,
            "status_dim" => t.status_dim,
            "path" | "tool_path" => t.tool_path,
            "tool" => t.tool,
            "tool_prefix" => t.tool_prefix,
            "tool_success" => t.tool_success,
            "tool_error" => t.tool_error,
            "tool_annotation" => t.tool_annotation,
            "spinner" => t.spinner,
            "error" => t.error,
            "bold" => t.bold,
            "italic" => t.italic,
            "bold_italic" => t.bold_italic,
            "inline_code" => t.inline_code,
            "strikethrough" => t.strikethrough,
            "heading" => t.heading,
            "list_marker" => t.list_marker,
            "link" => t.link,
            "link_target" => t.tool_dim,
            "horizontal_rule" => t.horizontal_rule,
            "code_gutter" => t.code_bar(),
            "quote_bar" => t.quote_bar(),
            "table_border" => t.table_border,
            "keyword" | "index_keyword" => t.index_keyword,
            "section" | "index_section" => t.index_section,
            "line_nr" | "index_line_nr" => t.index_line_nr,
            "diff_old" => t.diff_old,
            "diff_new" => t.diff_new,
            "item" => t.item,
            "item_desc" => t.item_desc,
            "item_selected" | "selected" => t.item_selected,
            "item_match" | "match" => t.item_match,
            "item_match_selected" | "match_selected" => t.item_match_selected,
            "cursor" => t.cursor,
            "cursor_unfocused" => t.cursor_unfocused,
            "foreground" => Style::new().fg(t.foreground),
            "accent" => t.accent,
            "active" => t.active,
            "keybind_key" => t.keybind_key,
            "keybind_desc" => t.keybind_desc,
            "keybind_section" => t.keybind_section,
            "success" | "todo_completed" => t.todo_completed,
            "warning" | "todo_in_progress" => t.todo_in_progress,
            "todo_pending" | "pending" => t.todo_pending,
            "todo_cancelled" | "cancelled" => t.todo_cancelled,
            "status_notice" => t.status_notice,
            "status_retry_error" => t.status_retry_error,
            "status_retry_info" => t.status_retry_info,
            "status_yolo" => dim_style(t.error, YOLO_DIM_FACTOR),
            "mode_bash" => mode_label_style(t.mode_bash),
            "mode_build" => mode_label_style(t.mode_build),
            "mode_plan" => mode_label_style(t.mode_plan),
            "mode_custom" => mode_label_style(t.mode_custom),
            "completion.file" | "completion_file" => {
                t.completion_kinds.get("file").copied().unwrap_or(t.item)
            }
            "completion.skill" | "completion_skill" => {
                t.completion_kinds.get("skill").copied().unwrap_or(t.item)
            }
            "completion.subagent" | "completion_subagent" => t
                .completion_kinds
                .get("subagent")
                .copied()
                .unwrap_or(t.item),
            "completion.model" | "completion_model" => {
                t.completion_kinds.get("model").copied().unwrap_or(t.item)
            }
            _ if let Some((r, g, b)) = parse_hex_color(name) => {
                Style::new().fg(Color::Rgb(r, g, b))
            }
            _ => Style::default(),
        }
    }
}

#[derive(Debug, PartialEq)]
pub struct Theme {
    pub background: Color,
    pub foreground: Color,

    pub user: Style,
    pub user_bg: Style,
    pub assistant: Style,
    pub assistant_prefix: Style,
    pub thinking: Style,
    pub tool_bg: Style,
    pub tool: Style,
    pub tool_path: Style,
    pub tool_annotation: Style,
    pub tool_prefix: Style,
    pub tool_success: Style,
    pub tool_error: Style,
    pub tool_dim: Style,
    pub error: Style,
    pub status_dim: Style,
    pub bold: Style,
    pub italic: Style,
    pub bold_italic: Style,
    pub inline_code: Style,
    pub code_block: Style,
    pub code_gutter: Style,
    pub strikethrough: Style,
    pub heading: Style,
    pub list_marker: Style,
    pub link: Style,
    pub horizontal_rule: Style,
    pub plan_rule: Style,
    pub table_border: Style,
    pub diff_old: Style,
    pub diff_new: Style,
    pub diff_old_emphasis: Style,
    pub diff_new_emphasis: Style,
    pub diff_line_nr: Style,
    pub todo_completed: Style,
    pub todo_in_progress: Style,
    pub todo_pending: Style,
    pub todo_cancelled: Style,
    pub item_selected: Style,
    pub item: Style,
    pub item_desc: Style,
    pub item_match: Style,
    pub item_match_selected: Style,
    pub panel_border: Style,
    pub panel_title: Style,
    pub cursor: Style,
    pub cursor_unfocused: Style,
    pub input_border: Style,
    pub accent: Style,
    pub active: Style,
    pub keybind_key: Style,
    pub keybind_desc: Style,
    pub keybind_section: Style,
    pub mode_build: Color,
    pub mode_plan: Color,
    pub mode_bash: Color,
    pub mode_custom: Color,
    pub queue: Style,
    pub plan_path: Style,
    pub status_notice: Style,
    pub status_retry_error: Style,
    pub status_retry_info: Style,
    pub input_placeholder: Style,
    pub queue_delete: Style,
    pub timestamp: Style,
    pub spinner: Style,
    pub index_section: Style,
    pub index_line_nr: Style,
    pub index_keyword: Style,
    pub shell_prefix: Style,
    pub progress_bar: Style,
    /// Style for detected (known) `@`-reference tokens in the input; falls back
    /// to `accent`.
    pub at_ref: Style,
    /// Style for undetected (unknown) `@`-reference tokens in the input; falls
    /// back to `error`.
    pub at_ref_invalid: Style,
    /// Per-kind styles for `@`-completion candidates, keyed by the candidate's
    /// `kind` string (e.g. "file", "skill", "subagent", "model"). Missing kinds
    /// fall back to `item` at render time; the four built-ins are seeded from
    /// `[completion]` TOML keys or sensible ui fallbacks.
    pub completion_kinds: HashMap<String, Style>,

    pub syntax: syntect::highlighting::Theme,
}

#[derive(Deserialize)]
struct StyleDef {
    fg: Option<String>,
    bg: Option<String>,
    #[serde(default)]
    modifiers: Vec<String>,
}

fn helix_to_textmate_scope(key: &str) -> &str {
    for &(helix, tm) in HELIX_TO_TEXTMATE {
        if key == helix {
            return tm;
        }
    }
    key
}

fn parse_hex(s: &str) -> Option<Color> {
    let (r, g, b) = parse_hex_color(s)?;
    Some(Color::Rgb(r, g, b))
}

fn parse_syn_color(s: &str, palette: &HashMap<String, String>) -> Option<SynColor> {
    let resolved = if s.starts_with('#') {
        s
    } else {
        palette.get(s)?.as_str()
    };
    let (r, g, b) = parse_hex_color(resolved)?;
    Some(SynColor { r, g, b, a: 0xFF })
}

fn resolve_color(name: &str, palette: &HashMap<String, Color>) -> Option<Color> {
    if name.starts_with('#') {
        parse_hex(name)
    } else {
        palette.get(name).copied()
    }
}

fn resolve_modifier(name: &str) -> Modifier {
    match name {
        "bold" => Modifier::BOLD,
        "italic" => Modifier::ITALIC,
        "underlined" => Modifier::UNDERLINED,
        "crossed_out" => Modifier::CROSSED_OUT,
        "dim" => Modifier::DIM,
        "reversed" => Modifier::REVERSED,
        _ => Modifier::empty(),
    }
}

fn resolve_style(def: &StyleDef, palette: &HashMap<String, Color>) -> Style {
    let mut style = Style::new();
    if let Some(fg) = def.fg.as_ref().and_then(|n| resolve_color(n, palette)) {
        style = style.fg(fg);
    }
    if let Some(bg) = def.bg.as_ref().and_then(|n| resolve_color(n, palette)) {
        style = style.bg(bg);
    }
    for m in &def.modifiers {
        style = style.add_modifier(resolve_modifier(m));
    }
    style
}

fn scope_fg(
    full_table: &toml::Table,
    palette: &HashMap<String, Color>,
    raw_palette: &HashMap<String, String>,
    scope: &str,
) -> Option<Color> {
    let table = full_table.get(scope)?.as_table()?;
    let fg_val = table.get("fg")?.as_str()?;
    resolve_color(fg_val, palette).or_else(|| {
        let resolved = raw_palette.get(fg_val)?;
        parse_hex(resolved)
    })
}

fn resolve_font_style(modifiers: &[String]) -> FontStyle {
    let mut fs = FontStyle::empty();
    for m in modifiers {
        match m.as_str() {
            "bold" => fs |= FontStyle::BOLD,
            "italic" => fs |= FontStyle::ITALIC,
            "underlined" => fs |= FontStyle::UNDERLINE,
            _ => {}
        }
    }
    fs
}

fn style_def_to_syn(def: &StyleDef, raw_palette: &HashMap<String, String>) -> StyleModifier {
    let has_color = def.fg.is_some() || def.bg.is_some();
    StyleModifier {
        foreground: def
            .fg
            .as_ref()
            .and_then(|n| parse_syn_color(n, raw_palette)),
        background: def
            .bg
            .as_ref()
            .and_then(|n| parse_syn_color(n, raw_palette)),
        font_style: if def.modifiers.is_empty() {
            if has_color {
                Some(FontStyle::empty())
            } else {
                None
            }
        } else {
            Some(resolve_font_style(&def.modifiers))
        },
    }
}

fn inline_code_item(inline_code: Style) -> Option<ThemeItem> {
    let Some(Color::Rgb(r, g, b)) = inline_code.fg else {
        return None;
    };
    Some(ThemeItem {
        scope: INLINE_CODE_SCOPE.parse().ok()?,
        style: StyleModifier {
            foreground: Some(SynColor { r, g, b, a: 0xFF }),
            background: None,
            font_style: None,
        },
    })
}

fn build_syntax_theme(
    toml_table: &toml::Table,
    raw_palette: &HashMap<String, String>,
    inline_code: Style,
) -> syntect::highlighting::Theme {
    let fg = parse_syn_color("foreground", raw_palette);
    let bg = parse_syn_color("background", raw_palette);

    let settings = ThemeSettings {
        foreground: fg,
        background: bg,
        caret: fg,
        line_highlight: parse_syn_color("current_line", raw_palette)
            .or_else(|| parse_syn_color("selection", raw_palette)),
        selection: parse_syn_color("selection", raw_palette)
            .or_else(|| parse_syn_color("current_line", raw_palette)),
        ..Default::default()
    };

    let inline_code = inline_code_item(inline_code);
    let mut scopes = Vec::new();

    for (key, value) in toml_table {
        let replaced = inline_code.is_some() && key == INLINE_CODE_SCOPE;
        if replaced || RESERVED_KEYS.contains(&key.as_str()) || key.starts_with("ui.") {
            continue;
        }

        let Some(table) = value.as_table() else {
            continue;
        };

        let def: StyleDef = match toml::Value::Table(table.clone()).try_into() {
            Ok(d) => d,
            Err(_) => continue,
        };

        let tm_scope = helix_to_textmate_scope(key);

        let Ok(scope) = tm_scope.parse::<ScopeSelectors>() else {
            continue;
        };

        let mut style = style_def_to_syn(&def, raw_palette);
        if key == RAW_SCOPE {
            style.font_style = style.font_style.filter(|font| !font.is_empty());
        }
        scopes.push(ThemeItem { scope, style });
    }
    scopes.extend(inline_code);

    syntect::highlighting::Theme {
        name: None,
        author: None,
        settings,
        scopes,
    }
}

fn build_completion_kinds(
    full_table: &toml::Table,
    palette: &HashMap<String, Color>,
    style: &impl Fn(&str) -> Style,
) -> HashMap<String, Style> {
    let completion_tbl = full_table.get("completion").and_then(|v| v.as_table());
    let resolve = |kind: &str| -> Style {
        completion_tbl
            .and_then(|t| t.get(kind))
            .and_then(|def| StyleDef::deserialize(def.clone()).ok())
            .map(|def| resolve_style(&def, palette))
            // Every kind falls back to `accent` (the file highlight) so the
            // match highlight is visible on every theme; a `[completion]`
            // entry is how a theme differentiates kinds.
            .unwrap_or_else(|| style("accent"))
    };
    HashMap::from([
        ("file".to_string(), resolve("file")),
        ("skill".to_string(), resolve("skill")),
        ("subagent".to_string(), resolve("subagent")),
        ("model".to_string(), resolve("model")),
    ])
}

impl Theme {
    fn from_toml(toml_str: &str) -> Result<Self, String> {
        let full_table: toml::Table = toml::from_str(toml_str).map_err(|e| e.to_string())?;

        let raw_palette: HashMap<String, String> = full_table
            .get("palette")
            .and_then(|v| v.as_table())
            .map(|t| {
                t.iter()
                    .filter_map(|(k, v)| v.as_str().map(|s| (k.clone(), s.to_owned())))
                    .collect()
            })
            .unwrap_or_default();

        let palette: HashMap<String, Color> = raw_palette
            .iter()
            .filter_map(|(k, v)| parse_hex(v).map(|c| (k.clone(), c)))
            .collect();

        let ui: HashMap<String, StyleDef> = full_table
            .get("ui")
            .and_then(|v| v.as_table())
            .map(|t| {
                t.iter()
                    .filter_map(|(k, v)| {
                        let def: StyleDef = v.clone().try_into().ok()?;
                        Some((k.clone(), def))
                    })
                    .collect()
            })
            .unwrap_or_default();

        let style = |key: &str| -> Style {
            ui.get(key)
                .map(|d| resolve_style(d, &palette))
                .unwrap_or_default()
        };

        let derived_color = |ui_key: &str, scopes: &[&str]| -> Color {
            if let Some(c) = palette.get(ui_key) {
                return *c;
            }
            for scope in scopes {
                if let Some(c) = scope_fg(&full_table, &palette, &raw_palette, scope) {
                    return c;
                }
            }
            Color::Reset
        };

        let derived_style = |ui_key: &str, scopes: &[&str], mods: Modifier| -> Style {
            if let Some(d) = ui.get(ui_key) {
                return resolve_style(d, &palette);
            }
            for scope in scopes {
                if let Some(c) = scope_fg(&full_table, &palette, &raw_palette, scope) {
                    return Style::new().fg(c).add_modifier(mods);
                }
            }
            Style::default()
        };

        let inline_code = derived_style(
            "inline_code",
            &["function.call", "function"],
            Modifier::empty(),
        );
        let syntax = build_syntax_theme(&full_table, &raw_palette, inline_code);

        let color = |key: &str| -> Color { palette.get(key).copied().unwrap_or(Color::Reset) };

        let bold_style = derived_style(
            "bold",
            &["markup.bold", "variable.parameter"],
            Modifier::BOLD,
        );
        let italic_style = derived_style("italic", &["markup.italic"], Modifier::empty())
            .add_modifier(Modifier::ITALIC);
        let bold_italic_style = ui
            .get("bold_italic")
            .map(|def| resolve_style(def, &palette).add_modifier(Modifier::BOLD | Modifier::ITALIC))
            .unwrap_or_else(|| bold_style.add_modifier(Modifier::ITALIC));

        let cursor = match style("cursor") {
            s if s == Style::default() => Style::new().reversed(),
            s => s,
        };
        let cursor_unfocused = match style("cursor_unfocused") {
            s if s == Style::default() => cursor,
            s => s,
        };

        Ok(Self {
            background: color("background"),
            foreground: color("foreground"),

            user: style("user"),
            user_bg: style("user_bg"),
            assistant: style("assistant"),
            assistant_prefix: style("assistant_prefix"),
            thinking: brighten_toward(
                style("thinking"),
                color("comment"),
                color("foreground"),
                0.3,
            ),
            tool_bg: style("tool_bg"),
            tool: style("tool"),
            tool_path: style("tool_path"),
            tool_annotation: style("tool_annotation"),
            tool_prefix: style("tool_prefix"),
            tool_success: style("tool_success"),
            tool_error: style("tool_error"),
            tool_dim: style("tool_dim"),
            error: style("error"),
            status_dim: style("status_dim"),
            bold: bold_style,
            italic: italic_style,
            bold_italic: bold_italic_style,
            inline_code,
            code_block: style("code_block"),
            code_gutter: derived_style(
                "code_gutter",
                &["variable.parameter", "string"],
                Modifier::empty(),
            ),
            strikethrough: style("strikethrough"),
            heading: derived_style(
                "heading",
                &["keyword.storage.type", "keyword"],
                Modifier::BOLD,
            ),
            list_marker: derived_style(
                "list_marker",
                &["keyword.storage.type", "keyword"],
                Modifier::empty(),
            ),
            link: derived_style(
                "link",
                &["markup.link.text", "markup.link.url"],
                Modifier::empty(),
            ),
            horizontal_rule: style("horizontal_rule"),
            plan_rule: style("plan_rule"),
            table_border: style("table_border"),
            diff_old: style("diff_old"),
            diff_new: style("diff_new"),
            diff_old_emphasis: style("diff_old_emphasis"),
            diff_new_emphasis: style("diff_new_emphasis"),
            diff_line_nr: style("diff_line_nr"),
            todo_completed: style("todo_completed"),
            todo_in_progress: style("todo_in_progress"),
            todo_pending: style("todo_pending"),
            todo_cancelled: style("todo_cancelled"),
            item_selected: style("item_selected"),
            item: style("item"),
            item_desc: style("item_desc"),
            item_match: {
                let s = style("item_match");
                if s == Style::default() {
                    style("item")
                        .fg(style("accent").fg.unwrap_or_default())
                        .add_modifier(Modifier::BOLD)
                } else {
                    s
                }
            },
            item_match_selected: {
                let s = style("item_match_selected");
                if s == Style::default() {
                    style("item_selected")
                        .fg(style("accent").fg.unwrap_or_default())
                        .add_modifier(Modifier::BOLD)
                } else {
                    s
                }
            },
            panel_border: style("panel_border"),
            panel_title: style("panel_title"),
            cursor,
            cursor_unfocused,
            input_border: style("input_border"),
            accent: style("accent"),
            active: {
                let s = style("active");
                if s == Style::default() {
                    style("accent")
                } else {
                    s
                }
            },
            keybind_key: style("keybind_key"),
            keybind_desc: style("keybind_desc"),
            keybind_section: style("keybind_section"),
            mode_build: derived_color("mode_build", &["keyword.storage.type", "keyword"]),
            mode_plan: derived_color("mode_plan", &["keyword", "keyword.storage.type"]),
            mode_bash: derived_color("mode_bash", &["function.builtin", "function"]),
            mode_custom: derived_color("mode_custom", &["function", "function.builtin"]),
            queue: style("queue"),
            plan_path: style("plan_path"),
            status_notice: style("status_notice"),
            status_retry_error: style("status_retry_error"),
            status_retry_info: style("status_retry_info"),
            input_placeholder: style("input_placeholder"),
            queue_delete: style("queue_delete"),
            timestamp: style("timestamp"),
            spinner: style("spinner"),
            index_section: derived_style(
                "index_section",
                &["keyword.storage.type", "keyword"],
                Modifier::BOLD,
            ),
            index_line_nr: derived_style("index_line_nr", &["comment"], Modifier::empty()),
            index_keyword: derived_style("index_keyword", &["keyword"], Modifier::empty()),
            shell_prefix: derived_style("shell_prefix", &["string"], Modifier::BOLD),
            progress_bar: {
                let s = style("progress_bar");
                if s == Style::default() {
                    style("accent")
                } else {
                    s
                }
            },
            at_ref: {
                let s = style("at_ref");
                if s == Style::default() {
                    style("accent")
                } else {
                    s
                }
            },
            at_ref_invalid: {
                let s = style("at_ref_invalid");
                if s == Style::default() {
                    style("error")
                } else {
                    s
                }
            },
            completion_kinds: build_completion_kinds(&full_table, &palette, &style),
            syntax,
        })
    }

    fn load_or_bundled() -> Self {
        #[cfg(not(test))]
        if let Some(name) = default_provider().persisted_name()
            && let Ok(theme) = default_provider().load(&name)
        {
            return theme;
        }
        // First-run fallback (always taken in test builds): the default theme,
        // read from the in-memory catalog, so tests stay deterministic with
        // zero I/O and never read the real state dir.
        load_bundled(DEFAULT_THEME)
            .unwrap_or_else(|e| panic!("default theme must be a bundled theme: {e}"))
    }

    /// Bold tells the bar apart from a table border, which is dim too, when
    /// copying strips it.
    pub(crate) fn quote_bar(&self) -> Style {
        self.tool_dim.add_modifier(Modifier::BOLD)
    }

    /// The bar of code. Bold tells it apart from code drawn in the gutter's colour when
    /// copying strips it.
    pub fn code_bar(&self) -> Style {
        self.code_gutter.add_modifier(Modifier::BOLD)
    }
}

pub(crate) fn lerp_u8(a: u8, b: u8, t: f32) -> u8 {
    (a as f32 + (b as f32 - a as f32) * t.clamp(0.0, 1.0)) as u8
}

/// The `mode_*` styles only ever draw a mode label, which is bold in
/// {color}.
fn mode_label_style(color: Color) -> Style {
    Style::new().fg(color).add_modifier(Modifier::BOLD)
}

pub(crate) fn dim_style(style: Style, factor: f32) -> Style {
    match (style.fg, current().background) {
        (Some(Color::Rgb(fr, fg, fb)), Color::Rgb(br, bg, bb)) => style.fg(Color::Rgb(
            lerp_u8(fr, br, factor),
            lerp_u8(fg, bg, factor),
            lerp_u8(fb, bb, factor),
        )),
        _ => style,
    }
}

fn brighten_toward(style: Style, from: Color, to: Color, t: f32) -> Style {
    match (from, to) {
        (Color::Rgb(fr, fg, fb), Color::Rgb(tr, tg, tb)) => style.fg(Color::Rgb(
            lerp_u8(fr, tr, t),
            lerp_u8(fg, tg, t),
            lerp_u8(fb, tb, t),
        )),
        _ => style,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use makima_agent::test_util::{ForbidStoreCalls, GateStore, HANG_GUARD, poll_until};
    use makima_storage::store::install;
    use syntect::easy::HighlightLines;
    use test_case::test_case;

    const MAKIMA_BG: Color = Color::Rgb(0x12, 0x0c, 0x0c);

    fn dracula_toml() -> &'static str {
        BUNDLED_THEMES
            .iter()
            .find(|e| e.name == "dracula")
            .expect("dracula theme must exist")
            .toml
    }

    fn dracula() -> Theme {
        Theme::from_toml(dracula_toml()).unwrap()
    }

    #[test]
    fn italic_derives_markup_italic_colour_and_modifier() {
        let theme = Theme::from_toml(
            r##"
"markup.italic" = { fg = "yellow" }

[palette]
yellow = "#f1fa8c"
"##,
        )
        .unwrap();

        assert_eq!(theme.italic.fg, Some(Color::Rgb(0xf1, 0xfa, 0x8c)));
        assert_eq!(theme.italic.add_modifier, Modifier::ITALIC);
    }

    #[test]
    fn ui_italic_colour_overrides_derivation_and_preserves_modifier() {
        let theme = Theme::from_toml(
            r##"
"markup.italic" = { fg = "yellow" }

[palette]
yellow = "#f1fa8c"
pink = "#ff79c6"

[ui]
italic = { fg = "pink" }
"##,
        )
        .unwrap();

        assert_eq!(theme.italic.fg, Some(Color::Rgb(0xff, 0x79, 0xc6)));
        assert_eq!(theme.italic.add_modifier, Modifier::ITALIC);
    }

    #[test]
    fn bold_italic_preserves_bold_style_and_adds_italic() {
        let derived = Theme::from_toml(
            r##"
"markup.bold" = { fg = "orange", bg = "background", modifiers = ["bold", "underlined"] }

[palette]
orange = "#ffb86c"
background = "#282a36"
"##,
        )
        .unwrap();
        assert_eq!(
            derived.bold_italic,
            derived.bold.add_modifier(Modifier::ITALIC)
        );

        let overridden = Theme::from_toml(
            r##"
[palette]
orange = "#ffb86c"
background = "#282a36"

[ui]
bold = { fg = "orange", bg = "background" }
"##,
        )
        .unwrap();
        assert_eq!(
            overridden.bold_italic,
            overridden.bold.add_modifier(Modifier::ITALIC)
        );
        assert_eq!(overridden.bold.add_modifier, Modifier::empty());
        assert_eq!(overridden.bold_italic.add_modifier, Modifier::ITALIC);
    }

    #[test]
    fn ui_bold_italic_colour_overrides_fallback_and_preserves_both_modifiers() {
        let theme = Theme::from_toml(
            r##"
[palette]
orange = "#ffb86c"
pink = "#ff79c6"

[ui]
bold = { fg = "orange" }
bold_italic = { fg = "pink" }
"##,
        )
        .unwrap();

        assert_eq!(theme.bold_italic.fg, Some(Color::Rgb(0xff, 0x79, 0xc6)));
        assert_eq!(
            theme.bold_italic.add_modifier,
            Modifier::BOLD | Modifier::ITALIC
        );
    }

    #[test]
    fn missing_italic_colour_preserves_modifier_only_italic_and_bold_style_fallback() {
        let theme = Theme::from_toml(
            r##"
"markup.bold" = { fg = "orange", modifiers = ["bold"] }

[palette]
orange = "#ffb86c"
"##,
        )
        .unwrap();

        assert_eq!(theme.italic.fg, None);
        assert_eq!(theme.italic.add_modifier, Modifier::ITALIC);
        assert_eq!(theme.bold_italic, theme.bold.add_modifier(Modifier::ITALIC));
    }

    #[test]
    fn dracula_syntax_scopes() {
        let t = dracula();
        assert!(!t.syntax.scopes.is_empty());
        assert!(t.syntax.settings.foreground.is_some());
        assert!(t.syntax.settings.background.is_some());
    }

    const COMMENT_COLOR: SynColor = SynColor {
        r: 0x62,
        g: 0x72,
        b: 0xa4,
        a: 0xFF,
    };
    const STRING_COLOR: SynColor = SynColor {
        r: 0xf1,
        g: 0xfa,
        b: 0x8c,
        a: 0xFF,
    };
    const PINK_COLOR: SynColor = SynColor {
        r: 0xff,
        g: 0x79,
        b: 0xc6,
        a: 0xFF,
    };
    const CYAN_COLOR: SynColor = SynColor {
        r: 0x8b,
        g: 0xe9,
        b: 0xfd,
        a: 0xFF,
    };

    fn resolve_color_for_scope(
        theme: &syntect::highlighting::Theme,
        scope_str: &str,
    ) -> Option<SynColor> {
        use syntect::parsing::ScopeStack;

        let stack: ScopeStack = scope_str.parse().unwrap();
        let mut best_item: Option<&ThemeItem> = None;
        let mut best_score: f64 = 0.0;
        for item in &theme.scopes {
            if let Some(score) = item.scope.does_match(stack.as_slice())
                && score.0 > best_score
            {
                best_score = score.0;
                best_item = Some(item);
            }
        }
        best_item.and_then(|item| item.style.foreground)
    }

    #[test]
    fn scope_resolution_maps_helix_to_textmate() {
        let t = dracula();
        let cases: &[(&str, SynColor)] = &[
            (
                "source.rust comment.line.double-slash.rust punctuation.definition.comment.rust",
                COMMENT_COLOR,
            ),
            ("source.rust comment.line.double-slash.rust", COMMENT_COLOR),
            (
                "source.rust string.quoted.double.rust punctuation.definition.string.begin.rust",
                STRING_COLOR,
            ),
            ("source.rust meta.generic.rust", CYAN_COLOR),
            (
                "source.rust meta.path.rust punctuation.accessor.rust",
                PINK_COLOR,
            ),
        ];
        for (scope, expected) in cases {
            assert_eq!(
                resolve_color_for_scope(&t.syntax, scope),
                Some(*expected),
                "scope {scope} should resolve correctly"
            );
        }
    }

    #[test_case(&[("markup.list", "cyan")], "- text `code`\n", "-" ; "unnumbered")]
    #[test_case(&[("markup.list", "cyan")], "1. text `code`\n", "1." ; "numbered")]
    #[test_case(&[("markup.list", "foreground"), ("markup.list.unnumbered", "cyan")], "- text `code`\n", "-" ; "unnumbered_key_wins")]
    #[test_case(&[("markup.list", "foreground"), ("markup.list.numbered", "cyan")], "1. text `code`\n", "1." ; "numbered_key_wins")]
    fn markdown_list_scope_colours_only_the_marker(
        list_colours: &[(&str, &str)],
        line: &str,
        marker: &str,
    ) {
        let list_rules: String = list_colours
            .iter()
            .map(|(key, colour)| format!("\"{key}\" = {{ fg = \"{colour}\" }}\n"))
            .collect();
        let toml = format!(
            r##"
{list_rules}
"markup.raw" = {{ fg = "foreground" }}
"punctuation" = {{ fg = "foreground" }}
[palette]
foreground = "#f8f8f2"
cyan = "#8be9fd"
"##
        );
        let syntax_theme = Theme::from_toml(&toml).unwrap().syntax;
        let markdown = makima_highlight::syntax_for_token("markdown");
        let coloured: String = HighlightLines::new(markdown, &syntax_theme)
            .highlight_line(line, makima_highlight::syntax_set())
            .unwrap()
            .into_iter()
            .filter(|(style, _)| style.foreground == CYAN_COLOR)
            .map(|(_, text)| text)
            .collect();
        assert_eq!(coloured, marker);
    }

    const SCOPED_TOML: &str = r##"
"diff.plus" = { fg = "green" }
"diff.minus" = { fg = "red" }
"diff.delta" = { fg = "yellow" }
"markup.link.text" = { fg = "cyan" }
"markup.bold" = { fg = "red", modifiers = ["bold"] }
"markup.heading" = { fg = "red", modifiers = ["bold"] }
"markup.raw" = { fg = "foreground" }
"punctuation" = { fg = "foreground" }
[palette]
foreground = "#f8f8f2"
green = "#50fa7b"
red = "#ff5555"
yellow = "#f1fa8c"
cyan = "#8be9fd"
[ui]
inline_code = { fg = "yellow" }
"##;
    const GREEN: SynColor = SynColor {
        r: 0x50,
        g: 0xfa,
        b: 0x7b,
        a: 0xFF,
    };
    const RED: SynColor = SynColor {
        r: 0xff,
        g: 0x55,
        b: 0x55,
        a: 0xFF,
    };
    const YELLOW: SynColor = SynColor {
        r: 0xf1,
        g: 0xfa,
        b: 0x8c,
        a: 0xFF,
    };

    /// The text of `line` that `theme` draws in `colour`, and its font styles.
    fn drawn_in(
        theme: &Theme,
        language: &str,
        line: &str,
        colour: SynColor,
    ) -> (String, Vec<FontStyle>) {
        let syntax = makima_highlight::syntax_for_token(language);
        let segments = HighlightLines::new(syntax, &theme.syntax)
            .highlight_line(line, makima_highlight::syntax_set())
            .unwrap();
        let coloured = segments
            .into_iter()
            .filter(|(style, _)| style.foreground == colour);
        coloured
            .map(|(style, text)| (text, style.font_style))
            .unzip()
    }

    #[test_case("+added\n", "+added", GREEN; "plus")]
    #[test_case("-removed\n", "-removed", RED; "minus")]
    #[test_case("!changed\n", "!changed", YELLOW; "delta")]
    fn diff_lines_take_their_colours(line: &str, expected: &str, colour: SynColor) {
        let theme = Theme::from_toml(SCOPED_TOML).unwrap();
        let (text, _) = drawn_in(&theme, "diff", line, colour);
        assert_eq!(text.trim_end(), expected);
    }

    #[test]
    fn markdown_link_text_takes_its_colour() {
        const CYAN: SynColor = SynColor {
            r: 0x8b,
            g: 0xe9,
            b: 0xfd,
            a: 0xFF,
        };
        let theme = Theme::from_toml(SCOPED_TOML).unwrap();
        let (text, _) = drawn_in(&theme, "markdown", "see [the docs](https://a.b)\n", CYAN);
        assert!(text.contains("the docs"), "{text:?}");
    }

    #[test_case("a `b` c\n", FontStyle::empty(); "in_text")]
    #[test_case("**a `b` c**\n", FontStyle::BOLD; "in_bold")]
    #[test_case("# a `b` c\n", FontStyle::BOLD; "in_a_heading")]
    fn markdown_inline_code_takes_the_inline_code_colour(line: &str, font: FontStyle) {
        let theme = Theme::from_toml(SCOPED_TOML).unwrap();
        let (text, fonts) = drawn_in(&theme, "markdown", line, YELLOW);
        assert_eq!(text, "b");
        assert_eq!(fonts, [font]);
    }

    /// Code blocks in Markdown source keep the colour of `markup.raw`.
    #[test_case(&["```", "plain", "```"]; "untagged_fence")]
    #[test_case(&["```rs", "plain", "```"]; "tagged_fence")]
    #[test_case(&["", "    plain"]; "indented")]
    fn markdown_code_blocks_keep_their_colour(lines: &[&str]) {
        let theme = Theme::from_toml(SCOPED_TOML).unwrap();
        let syntax = makima_highlight::syntax_for_token("markdown");
        let mut highlighter = HighlightLines::new(syntax, &theme.syntax);
        for line in lines {
            let line = format!("{line}\n");
            let segments = highlighter
                .highlight_line(&line, makima_highlight::syntax_set())
                .unwrap();
            let inline: String = segments
                .into_iter()
                .filter(|(style, _)| style.foreground == YELLOW)
                .map(|(_, text)| text)
                .collect();
            assert_eq!(inline, "", "{line:?}");
        }
    }

    #[test]
    fn makima_draws_added_lines_in_sage() {
        const SAGE: SynColor = SynColor {
            r: 0x9d,
            g: 0xb8,
            b: 0x70,
            a: 0xFF,
        };
        let theme = Theme::bundled_default().unwrap();
        let (text, _) = drawn_in(&theme, "diff", "+added\n", SAGE);
        assert_eq!(text.trim_end(), "+added");
    }

    #[test]
    fn missing_ui_key_defaults_to_empty_style() {
        let toml = r#"
[palette]
[ui]
"#;
        let theme = Theme::from_toml(toml).unwrap();
        assert_eq!(theme.user_bg, Style::default());
    }

    #[test]
    fn explicit_user_bg_key_is_respected() {
        let toml = r##"
[palette]
background = "#120c0c"
foreground = "#e9dede"
[ui]
user_bg = { bg = "background" }
"##;
        let theme = Theme::from_toml(toml).unwrap();
        assert_eq!(theme.user_bg.bg, Some(Color::Rgb(0x12, 0x0c, 0x0c)));
    }

    /// Label chips carry the turn and the tool status in their color alone.
    #[test]
    fn bundled_chip_colors_are_distinct() {
        for entry in BUNDLED_THEMES {
            let theme = load_bundled(entry.name).unwrap();
            let chips = [
                ("user", theme.user),
                ("assistant_prefix", theme.assistant_prefix),
                ("tool_success", theme.tool_success),
                ("tool_error", theme.tool_error),
                ("spinner", theme.spinner),
            ];
            for (i, (key, style)) in chips.iter().enumerate() {
                assert!(style.fg.is_some(), "{}: {key} has no color", entry.name);
                for (other, other_style) in &chips[i + 1..] {
                    assert_ne!(
                        style.fg, other_style.fg,
                        "{}: {key} and {other} share a color",
                        entry.name
                    );
                }
            }
        }
    }

    #[test]
    fn cursor_styles_fall_back_at_load() {
        let t = Theme::from_toml("[ui]\n").unwrap();
        assert_eq!(t.cursor, Style::new().reversed());
        assert_eq!(t.cursor_unfocused, t.cursor);

        let t = Theme::from_toml(
            r##"
[ui]
cursor = { fg = "#ff0000" }
"##,
        )
        .unwrap();
        assert_eq!(t.cursor.fg, Some(Color::Rgb(0xff, 0, 0)));
        assert_eq!(t.cursor_unfocused, t.cursor);

        let t = Theme::from_toml(
            r##"
[ui]
cursor = { fg = "#ff0000" }
cursor_unfocused = { fg = "#00ff00" }
"##,
        )
        .unwrap();
        assert_eq!(t.cursor_unfocused.fg, Some(Color::Rgb(0, 0xff, 0)));
    }

    #[test]
    fn invalid_toml_returns_error() {
        assert!(Theme::from_toml("not valid {{{{").is_err());
    }

    #[test]
    fn all_bundled_themes_parse() {
        for entry in BUNDLED_THEMES {
            let result = Theme::from_toml(entry.toml);
            assert!(
                result.is_ok(),
                "theme '{}' failed to parse: {}",
                entry.name,
                result.unwrap_err()
            );
        }
    }

    #[test]
    fn load_unknown_theme_errors() {
        assert!(
            InMemoryThemesProvider::bundled()
                .load("nonexistent")
                .is_err()
        );
    }

    #[test]
    fn initial_theme_falls_back_to_default() {
        assert_eq!(Theme::load_or_bundled().background, MAKIMA_BG);
        assert_eq!(
            InMemoryThemesProvider::bundled().current_theme_name(),
            DEFAULT_THEME
        );
    }

    #[test]
    fn merge_theme_names_dedups_user_override_and_sorts_in_custom() {
        let names = merge_theme_names(["dracula".to_owned(), "aaa_custom".to_owned()]);
        assert_eq!(names.iter().filter(|n| *n == "dracula").count(), 1);
        assert_eq!(names.first().map(String::as_str), Some("aaa_custom"));
    }

    #[test]
    fn current_theme_name_prefers_in_memory_name() {
        let _guard = theme_test_guard();
        let p = InMemoryThemesProvider::bundled();
        p.select("zenburn");
        assert_eq!(p.current_theme_name(), "zenburn");
    }

    #[test]
    fn helix_theme_loads_without_ui_section() {
        let toml = r##"
"keyword" = { fg = "pink" }
"string" = { fg = "yellow" }
"comment" = { fg = "comment" }

[palette]
foreground = "#f8f8f2"
background = "#282a36"
pink = "#ff79c6"
yellow = "#f1fa8c"
comment = "#6272a4"
"##;
        let theme = Theme::from_toml(toml).unwrap();
        assert!(!theme.syntax.scopes.is_empty());
        assert_eq!(theme.background, Color::Rgb(0x28, 0x2a, 0x36));
    }

    #[test]
    fn completion_kinds_fall_back_to_accent_without_table() {
        let toml = r##"
[palette]
foreground = "#f8f8f2"
background = "#282a36"
accent = "#ff79c6"

[ui]
accent = { fg = "accent" }
"##;
        let theme = Theme::from_toml(toml).unwrap();
        let file = theme
            .completion_kinds
            .get("file")
            .expect("file kind seeded");
        // Every kind shares the file highlight so the match is visible on any
        // theme; per-kind colors are a `[completion]` opt-in.
        for kind in ["skill", "subagent", "model"] {
            assert_eq!(
                theme.completion_kinds.get(kind),
                Some(file),
                "{kind} must fall back to the accent highlight"
            );
        }
    }

    #[test]
    fn completion_table_overrides_kind_fallback() {
        let toml = r##"
[palette]
foreground = "#f8f8f2"
background = "#282a36"
accent = "#ff79c6"
cyan = "#8be9fd"

[ui]
accent = { fg = "accent" }

[completion]
skill = { fg = "cyan" }
"##;
        let theme = Theme::from_toml(toml).unwrap();
        let file = theme
            .completion_kinds
            .get("file")
            .expect("file kind seeded");
        assert_eq!(
            theme.completion_kinds.get("skill"),
            Some(&Style::new().fg(Color::Rgb(0x8b, 0xe9, 0xfd)))
        );
        assert_eq!(
            theme.completion_kinds.get("subagent"),
            Some(file),
            "unlisted kinds keep the accent fallback"
        );
    }

    #[test]
    fn at_ref_styles_fall_back_to_accent_and_error() {
        let toml = r##"
[palette]
foreground = "#f8f8f2"
background = "#282a36"
accent = "#ff79c6"
red = "#ff5555"

[ui]
accent = { fg = "accent" }
error = { fg = "red" }
"##;
        let theme = Theme::from_toml(toml).unwrap();
        assert_eq!(theme.at_ref, theme.accent);
        assert_eq!(theme.at_ref_invalid, theme.error);
    }

    #[test]
    fn at_ref_styles_take_ui_values() {
        let toml = r##"
[palette]
foreground = "#f8f8f2"
background = "#282a36"
accent = "#ff79c6"
cyan = "#8be9fd"
purple = "#bd93f9"

[ui]
accent = { fg = "accent" }
at_ref = { fg = "cyan" }
at_ref_invalid = { fg = "purple", modifiers = ["underlined"] }
"##;
        let theme = Theme::from_toml(toml).unwrap();
        assert_eq!(theme.at_ref, Style::new().fg(Color::Rgb(0x8b, 0xe9, 0xfd)));
        assert_eq!(
            theme.at_ref_invalid,
            Style::new()
                .fg(Color::Rgb(0xbd, 0x93, 0xf9))
                .add_modifier(Modifier::UNDERLINED)
        );
    }

    #[test]
    fn ui_override_takes_precedence_over_derivation() {
        let toml = r##"
"keyword.storage.type" = { fg = "cyan" }
"keyword" = { fg = "pink" }
"function.call" = { fg = "green" }

[palette]
foreground = "#f8f8f2"
background = "#282a36"
cyan = "#8be9fd"
pink = "#ff79c6"
green = "#50fa7b"
custom = "#aabbcc"

[ui]
heading = { fg = "custom", modifiers = ["bold"] }
"##;
        let theme = Theme::from_toml(toml).unwrap();
        assert_eq!(theme.heading.fg, Some(Color::Rgb(0xaa, 0xbb, 0xcc)));
        assert_eq!(theme.mode_build, Color::Rgb(0x8b, 0xe9, 0xfd));
    }

    #[test]
    fn derivation_without_ui_section() {
        let toml = r##"
"keyword.storage.type" = { fg = "#8be9fd" }
"keyword" = { fg = "#ff79c6" }
"constant" = { fg = "#bd93f9" }
"function.call" = { fg = "#50fa7b" }
"variable.parameter" = { fg = "#ffb86c" }
"markup.bold" = { fg = "#ffb86c" }

[palette]
foreground = "#f8f8f2"
background = "#282a36"
"##;
        let theme = Theme::from_toml(toml).unwrap();
        assert_eq!(theme.mode_build, Color::Rgb(0x8b, 0xe9, 0xfd));
        assert_eq!(theme.mode_plan, Color::Rgb(0xff, 0x79, 0xc6));
        assert_eq!(theme.heading.fg, Some(Color::Rgb(0x8b, 0xe9, 0xfd)));
        assert!(theme.heading.add_modifier.contains(Modifier::BOLD));
        assert_eq!(theme.inline_code.fg, Some(Color::Rgb(0x50, 0xfa, 0x7b)));
        assert_eq!(theme.code_gutter.fg, Some(Color::Rgb(0xff, 0xb8, 0x6c)));
    }

    #[test]
    fn palette_override_takes_precedence_for_color() {
        let toml = r##"
"keyword.storage.type" = { fg = "#8be9fd" }

[palette]
foreground = "#f8f8f2"
background = "#282a36"
mode_build = "#112233"
"##;
        let theme = Theme::from_toml(toml).unwrap();
        assert_eq!(theme.mode_build, Color::Rgb(0x11, 0x22, 0x33));
    }

    #[test]
    fn style_by_name_resolves() {
        let _guard = theme_test_guard();
        let p = InMemoryThemesProvider::bundled();
        p.install("dracula").unwrap();
        let t = current();
        assert_eq!(style_by_name("dim"), t.tool_dim);
        assert_eq!(style_by_name("tool_dim"), t.tool_dim);
        assert_eq!(style_by_name("path"), t.tool_path);
        assert_eq!(style_by_name("tool_path"), t.tool_path);
        assert_eq!(style_by_name("keyword"), t.index_keyword);
        assert_eq!(style_by_name("index_keyword"), t.index_keyword);
        assert_eq!(style_by_name("section"), t.index_section);
        assert_eq!(style_by_name("index_section"), t.index_section);
        assert_eq!(style_by_name("line_nr"), t.index_line_nr);
        assert_eq!(style_by_name("index_line_nr"), t.index_line_nr);
        assert_eq!(style_by_name("tool"), t.tool);
        assert_eq!(style_by_name("error"), t.error);
        assert_eq!(style_by_name("bold"), t.bold);
        assert_eq!(style_by_name("italic"), t.italic);
        assert_eq!(style_by_name("bold_italic"), t.bold_italic);
        assert_eq!(style_by_name("quote_bar"), t.quote_bar());
        assert_eq!(style_by_name("link"), t.link);
        assert_eq!(style_by_name("link_target"), t.tool_dim);
        assert_eq!(style_by_name("diff_old"), t.diff_old);
        assert_eq!(style_by_name("diff_new"), t.diff_new);
        assert_eq!(style_by_name("item_selected"), t.item_selected);
        assert_eq!(style_by_name("item"), t.item);
        assert_eq!(style_by_name("item_desc"), t.item_desc);
        assert_eq!(style_by_name("cursor"), t.cursor);
        assert_eq!(style_by_name("cursor_unfocused"), t.cursor_unfocused);
        assert_eq!(style_by_name("accent"), t.accent);
        assert_eq!(style_by_name("active"), t.active);
        assert_eq!(style_by_name("foreground"), Style::new().fg(t.foreground));
        assert_eq!(style_by_name("keybind_key"), t.keybind_key);
        assert_eq!(style_by_name("keybind_desc"), t.keybind_desc);
        assert_eq!(style_by_name("keybind_section"), t.keybind_section);
        assert_eq!(style_by_name("selected"), t.item_selected);
        assert_eq!(style_by_name("success"), t.todo_completed);
        assert_eq!(style_by_name("warning"), t.todo_in_progress);
        assert_eq!(style_by_name("match"), t.item_match);
        assert_eq!(style_by_name("match_selected"), t.item_match_selected);
        assert_eq!(style_by_name("status_notice"), t.status_notice);
        assert_eq!(style_by_name("status_retry_error"), t.status_retry_error);
        assert_eq!(style_by_name("status_retry_info"), t.status_retry_info);
        assert_eq!(
            style_by_name("status_yolo"),
            dim_style(t.error, YOLO_DIM_FACTOR)
        );
        assert_eq!(
            style_by_name("mode_bash"),
            Style::new().fg(t.mode_bash).add_modifier(Modifier::BOLD)
        );
        assert_eq!(
            style_by_name("mode_build"),
            Style::new().fg(t.mode_build).add_modifier(Modifier::BOLD)
        );
        assert_eq!(
            style_by_name("mode_plan"),
            Style::new().fg(t.mode_plan).add_modifier(Modifier::BOLD)
        );
        assert_eq!(
            style_by_name("mode_custom"),
            Style::new().fg(t.mode_custom).add_modifier(Modifier::BOLD)
        );
        assert_eq!(
            style_by_name("#12aBcF").fg,
            Some(Color::Rgb(0x12, 0xab, 0xcf))
        );
    }

    #[test_case("nonexistent_style")]
    #[test_case("")]
    #[test_case("typo_keyword")]
    fn style_by_name_unknown_returns_default(name: &str) {
        assert_eq!(style_by_name(name), Style::default());
    }

    const DRACULA_BG: Color = Color::Rgb(0x28, 0x2a, 0x36);
    const TOKYONIGHT_BG: Color = Color::Rgb(0x1a, 0x1b, 0x26);

    fn tokyonight() -> Theme {
        InMemoryThemesProvider::bundled()
            .load("tokyonight")
            .expect("tokyonight theme must exist")
    }

    #[test]
    fn install_advances_generation() {
        let _guard = theme_test_guard();
        let p = InMemoryThemesProvider::bundled();
        let before = p.generation();
        p.install("dracula").unwrap();
        assert!(p.generation() > before);
    }

    #[test]
    fn install_theme_before_generation_observed() {
        let _guard = theme_test_guard();
        let p = InMemoryThemesProvider::bundled();
        let theme = tokyonight();
        let expected_syntax_bg = theme.syntax.settings.background;
        let before = p.generation();

        p.install("tokyonight").unwrap();

        let observed = p.generation();
        assert!(observed > before);
        assert_eq!(current().background, TOKYONIGHT_BG);
        assert_eq!(
            makima_highlight::theme().settings.background,
            expected_syntax_bg,
            "syntax palette must reflect the new theme once generation advances",
        );
    }

    #[test]
    fn install_generation_is_monotonic_across_switches() {
        let _guard = theme_test_guard();
        let p = InMemoryThemesProvider::bundled();
        let g0 = p.generation();
        p.install("dracula").unwrap();
        let g1 = p.generation();
        assert!(g1 > g0);
        assert_eq!(current().background, DRACULA_BG);

        p.install("tokyonight").unwrap();
        let g2 = p.generation();
        assert!(g2 > g1);
        assert_eq!(current().background, TOKYONIGHT_BG);
        assert_eq!(
            makima_highlight::theme().settings.background,
            tokyonight().syntax.settings.background,
        );
    }

    const DISK_USER_THEME_TOML: &str = "\
[palette]
foreground = \"#ffffff\"
background = \"#000000\"
";

    fn disk_provider_fixture() -> (tempfile::TempDir, DiskThemesProvider) {
        let tmp = tempfile::TempDir::new().unwrap();
        let themes_root = tmp.path().join("themes");
        std::fs::create_dir_all(&themes_root).unwrap();
        let dir = makima_storage::StateDir::from_path(tmp.path().join("state"));
        std::fs::create_dir_all(dir.path()).unwrap();
        let provider = DiskThemesProvider::new(Some(dir), themes_root);
        (tmp, provider)
    }

    #[test]
    fn disk_provider_loads_user_theme_first() {
        let (_tmp, p) = disk_provider_fixture();
        let root = p.themes_root.clone();
        std::fs::write(root.join("dracula.toml"), DISK_USER_THEME_TOML).unwrap();
        std::fs::write(root.join("custom.toml"), DISK_USER_THEME_TOML).unwrap();
        // A user file shadowing a bundled name wins.
        let user_dracula = p.load("dracula").unwrap();
        assert_eq!(user_dracula.background, Color::Rgb(0, 0, 0));
        assert_eq!(p.load("custom").unwrap().background, Color::Rgb(0, 0, 0));
        // A bundled name with no override loads the bundled one.
        assert_eq!(
            p.load("tokyonight").unwrap().background,
            Theme::from_toml(
                BUNDLED_THEMES
                    .iter()
                    .find(|e| e.name == "tokyonight")
                    .expect("tokyonight must exist")
                    .toml
            )
            .unwrap()
            .background
        );
    }

    #[test]
    fn disk_provider_names_merge_sorted_deduped() {
        let (_tmp, p) = disk_provider_fixture();
        let root = p.themes_root.clone();
        std::fs::write(root.join("custom.toml"), DISK_USER_THEME_TOML).unwrap();
        std::fs::write(root.join("dracula.toml"), DISK_USER_THEME_TOML).unwrap();
        let names = p.names();
        // Bundled + user, sorted, deduped: the override does not double.
        assert_eq!(names.iter().filter(|n| *n == "dracula").count(), 1);
        assert_eq!(names.iter().filter(|n| *n == "custom").count(), 1);
        assert!(
            names.windows(2).all(|w| w[0] < w[1]),
            "names must be sorted"
        );
        let bundled = BUNDLED_THEMES.len();
        assert_eq!(names.len(), bundled + 1, "one new user theme, one override");
    }

    /// Quick picks reach the store in order, so the last one stays.
    #[test]
    fn rapid_theme_picks_are_saved_in_order() {
        const PICKS: [&str; 6] = [
            "gruvbox", "zenburn", "gruvbox", "zenburn", "gruvbox", "zenburn",
        ];
        let (_tmp, p) = disk_provider_fixture();
        let dir = p.storage.clone().unwrap();
        for name in PICKS {
            p.persist(name);
        }
        p.persist(DEFAULT_THEME);
        let stored = smol::block_on(poll_until(HANG_GUARD, || {
            makima_storage::theme::read_theme_name(&dir).filter(|name| name == DEFAULT_THEME)
        }));
        assert!(stored.is_some());
    }

    #[test]
    fn preloaded_persisted_name_needs_no_store_call() {
        const SAVED: &str = "gruvbox";
        let (_tmp, p) = disk_provider_fixture();
        let dir = p.storage.clone().unwrap();
        makima_storage::theme::persist_theme_name(&dir, SAVED).unwrap();
        install(
            &dir,
            Arc::new(GateStore::new(dir.store().unwrap(), |_| Ok(()))),
        );
        let p = Arc::new(p);
        let _ui = ForbidStoreCalls::on_this_thread();

        p.preload_persisted();

        assert_eq!(p.persisted_name().as_deref(), Some(SAVED));
    }

    #[test]
    fn disk_provider_persist_round_trip() {
        let (_tmp, p) = disk_provider_fixture();
        let dir = p.storage.clone().unwrap();
        install(
            &dir,
            Arc::new(GateStore::new(dir.store().unwrap(), |_| Ok(()))),
        );
        assert_eq!(p.persisted_name(), None);
        let ui = ForbidStoreCalls::on_this_thread();
        p.persist("gruvbox");
        assert_eq!(p.persisted_name().as_deref(), Some("gruvbox"));
        assert_eq!(p.current_name().as_deref(), Some("gruvbox"));
        assert_eq!(p.current_theme_name(), "gruvbox");
        drop(ui);
        let stored = smol::block_on(poll_until(HANG_GUARD, || {
            makima_storage::theme::read_theme_name(&dir).filter(|name| name == "gruvbox")
        }));
        assert!(stored.is_some());
    }

    #[test]
    fn disk_provider_load_unknown_errors() {
        let (_tmp, p) = disk_provider_fixture();
        assert!(p.load("nonexistent").is_err());
    }
}
