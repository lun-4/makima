//! What plugins show in a thread, drawn with the components that every session of makima has. The
//! names and shapes are those of the table in `makima-client/src/surfaces.rs`.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Instant;

use crossterm::event::KeyEvent;
use makima_agent::SharedBuf;
use makima_lua::{
    BarSnapshot, HintSnapshot, KeymapRhs, KeymapSnapshot, SplashLines, ToastSnapshot, WinCommand,
    WinEvent, WinView, as_json, canonical_key,
};
use ratatui::text::{Line, Span};
use serde::Deserialize;
use serde_json::{Value, json};
use ukai_core_host::SessionAction;
use ukai_core_host::view::{Field, Surface};

use makima_ui::components::list_picker::{ListPicker, PickerAction};
use makima_ui::components::lua_float::FloatManager;
use makima_ui::components::lua_picker::{PickerEntry, dialog};
use makima_ui::theme;

pub(super) const WINDOW: &str = "window";
pub(super) const PICKER: &str = "picker";
pub(super) const MENU: &str = "menu";
pub(super) const EDITOR: &str = "editor";
pub(super) const VIEW: &str = "view";
pub(super) const TOASTS: &str = "toasts";
pub(super) const BARS: &str = "bars";
const HINTS: &str = "hints";
pub(super) const KEYMAPS: &str = "keymaps";
const TITLE: &str = "title";
pub(super) const SPLASH: &str = "splash";
/// Of what there is only one.
pub(super) const ONLY: u64 = 0;
/// Between two frames a user does no more than that in a window.
const QUEUED_EVENTS: usize = 256;

pub(super) fn touch(name: &str, id: u64, event: &Value) -> SessionAction {
    SessionAction::Surface {
        name: name.to_owned(),
        id,
        event: serde_json::from_str(&event.to_string()).unwrap_or_default(),
    }
}

pub(super) fn close(name: &str, id: u64) -> SessionAction {
    touch(name, id, &json!({ "type": "close" }))
}

/// The user is done with the editor, and nothing of it is only here.
pub(super) fn discard(id: u64) -> SessionAction {
    touch(EDITOR, id, &json!({ "type": "discard" }))
}

struct Window {
    lines: Arc<SharedBuf>,
    commands: flume::Sender<WinCommand>,
    events: flume::Receiver<WinEvent>,
    /// As the core told it last, without its lines.
    config: Value,
    /// Of its cursor.
    moves: u64,
}

pub(super) struct PluginPicker {
    pub(super) id: u64,
    pub(super) list: ListPicker<PickerEntry>,
}

impl PluginPicker {
    pub(super) fn handle_key(&mut self, key: KeyEvent) -> Option<SessionAction> {
        self.handle_key_at(key, Instant::now())
    }

    fn handle_key_at(&mut self, key: KeyEvent, now: Instant) -> Option<SessionAction> {
        let before = self.list.selected_index();
        let event = match self.list.handle_key_at(key, now) {
            PickerAction::Select(_) => json!({ "type": "choice", "index": before? }),
            PickerAction::Delete(index) => json!({ "type": "delete", "index": index }),
            PickerAction::Close => return Some(close(PICKER, self.id)),
            PickerAction::Consumed | PickerAction::Toggle(..) => {
                let now = self
                    .list
                    .selected_index()
                    .filter(|now| before != Some(*now))?;
                json!({ "type": "change", "index": now })
            }
        };
        Some(touch(PICKER, self.id, &event))
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
pub(super) struct MenuState {
    pub(super) action: String,
    /// The bar item that it hangs from.
    pub(super) anchor: Option<u32>,
    /// Of a theme.
    pub(super) name: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub(super) struct EditorState {
    pub(super) file_name: String,
    pub(super) field: Field,
    pub(super) is_saving: bool,
    pub(super) is_refused: bool,
    pub(super) problem: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(super) enum Wish {
    Save,
    Restore { scroll_top: u32 },
    Follow,
}

/// What the thread has to do about something that came or went.
pub(super) enum News {
    Menu(Option<MenuState>),
    Editor(u64, EditorState),
    /// The core is done with this one.
    EditorOver(u64),
    Title(String),
    Splash(Option<SplashLines>),
}

pub(super) struct Surfaces {
    windows: BTreeMap<u64, Window>,
    /// The one that was opened last is on top.
    pub(super) pickers: Vec<PluginPicker>,
    /// The one that closed last. The key that deleted there may still be held.
    closed: Option<PluginPicker>,
    pub(super) bars: Arc<BarSnapshot>,
    pub(super) toasts: Arc<ToastSnapshot>,
    pub(super) keymaps: KeymapSnapshot,
    hints: HintSnapshot,
    wishes: BTreeMap<u64, Wish>,
}

impl Surfaces {
    pub(super) fn new() -> Self {
        Self {
            windows: BTreeMap::new(),
            pickers: Vec::new(),
            closed: None,
            bars: Arc::default(),
            toasts: Arc::default(),
            keymaps: KeymapSnapshot::default(),
            hints: HintSnapshot::default(),
            wishes: BTreeMap::new(),
        }
    }

    pub(super) fn show(&mut self, surface: &Surface, floats: &mut FloatManager) -> Option<News> {
        match self.take(surface, floats) {
            Ok(news) => news,
            Err(error) => {
                tracing::warn!(name = surface.name, %error, "a surface cannot be read");
                None
            }
        }
    }

    fn take(
        &mut self,
        Surface { name, id, state }: &Surface,
        floats: &mut FloatManager,
    ) -> serde_json::Result<Option<News>> {
        let state = state.as_ref().map(|state| state.text());
        match (name.as_str(), state) {
            (WINDOW, Some(state)) => self.window(*id, state, floats)?,
            (WINDOW, None) => {
                if let Some(window) = self.windows.remove(id) {
                    let _ = window.commands.send(WinCommand::Close);
                    let _ = floats.tick();
                }
            }
            (PICKER, Some(state)) => {
                if self.pickers.iter().all(|picker| picker.id != *id) {
                    let (items, config) = as_json::picker(state)?;
                    let mut list = dialog(items, &config);
                    if let Some(closed) = &self.closed {
                        list = list.after(&closed.list);
                    }
                    self.pickers.push(PluginPicker { id: *id, list });
                }
            }
            (PICKER, None) => {
                let place = self.pickers.iter().position(|picker| picker.id == *id);
                if let Some(place) = place {
                    self.closed = Some(self.pickers.remove(place));
                }
            }
            (MENU, state) => {
                let menu = state.map(serde_json::from_str).transpose()?;
                return Ok(Some(News::Menu(menu)));
            }
            (EDITOR, Some(state)) => {
                return Ok(Some(News::Editor(*id, serde_json::from_str(state)?)));
            }
            (EDITOR, None) => return Ok(Some(News::EditorOver(*id))),
            (VIEW, Some(state)) => {
                self.wishes.insert(*id, serde_json::from_str(state)?);
            }
            (VIEW, None) => {
                self.wishes.remove(id);
            }
            (TOASTS, state) => {
                let toasts = state.map(as_json::toasts).transpose()?;
                self.toasts = Arc::new(toasts.unwrap_or_default());
            }
            (BARS, state) => {
                let bars = state.map(as_json::bars).transpose()?;
                self.bars = Arc::new(bars.unwrap_or_default());
            }
            (HINTS, state) => {
                self.hints = state.map(as_json::hints).transpose()?.unwrap_or_default();
            }
            (KEYMAPS, state) => {
                let keymaps = state.map(as_json::keymaps).transpose()?;
                self.keymaps = keymaps.unwrap_or_default();
            }
            (SPLASH, state) => {
                let lines = state.map(as_json::splash).transpose()?;
                return Ok(Some(News::Splash(lines)));
            }
            (TITLE, Some(state)) => {
                return Ok(Some(News::Title(serde_json::from_str(state)?)));
            }
            _ => {}
        }
        Ok(None)
    }

    fn window(
        &mut self,
        id: u64,
        state: &str,
        floats: &mut FloatManager,
    ) -> serde_json::Result<()> {
        let as_json::Window {
            config,
            patch,
            has_focus,
            lines,
            cursors,
            moves,
        } = as_json::window(state)?;
        let mut told: Value = serde_json::from_str(state)?;
        let told = told["config"].take();
        if let Some(window) = self.windows.get_mut(&id) {
            window.lines.set_lines(lines);
            if window.config != told {
                let _ = window.commands.send(WinCommand::SetVisible(config.visible));
                let _ = window.commands.send(WinCommand::SetConfig(patch));
                window.config = told;
            }
        } else {
            let shown = Arc::new(SharedBuf::new());
            shown.set_lines(lines);
            let (tell, events) = flume::bounded(QUEUED_EVENTS);
            let (commands, told_to) = flume::unbounded();
            floats.open(Arc::clone(&shown), config, has_focus, tell, told_to);
            let window = Window {
                lines: shown,
                commands,
                events,
                config: told,
                moves: 0,
            };
            self.windows.insert(id, window);
        }
        if let Some(window) = self.windows.get_mut(&id)
            && window.moves != moves
        {
            window.moves = moves;
            for line in cursors.into_iter().flatten() {
                let _ = window.commands.send(WinCommand::SetCursor(line));
            }
        }
        let _ = floats.tick();
        Ok(())
    }

    /// What the user did in windows, and the sizes that they were drawn with.
    pub(super) fn window_events(&self) -> Vec<SessionAction> {
        let windows = self.windows.iter();
        let events = windows.flat_map(|(id, window)| {
            let events = window.events.try_iter();
            events.filter_map(|event| {
                // From here on the core knows what the plugin did not hear of.
                if matches!(event, WinEvent::Scroll { .. }) {
                    let _ = window.commands.send(WinCommand::ScrollHeard(None));
                }
                Some((*id, as_json::window_event(event)?))
            })
        });
        let acts = events.map(|(id, event)| SessionAction::Surface {
            name: WINDOW.to_owned(),
            id,
            event: serde_json::from_str(&event).unwrap_or_default(),
        });
        acts.collect()
    }

    pub(super) fn take_wishes(&mut self) -> BTreeMap<u64, Wish> {
        std::mem::take(&mut self.wishes)
    }

    /// The key of a plugin.
    pub(super) fn keymap(&self, key: KeyEvent) -> Option<SessionAction> {
        let pressed = canonical_key(key.code, key.modifiers);
        let mut entries = self.keymaps.entries.iter();
        let found = entries.find(|entry| {
            entry.rhs == KeymapRhs::Callback && canonical_key(entry.key, entry.modifiers) == pressed
        })?;
        Some(run_keymap(found.id))
    }

    pub(super) fn hint_line(&self) -> Option<Line<'static>> {
        let spans = self.hints.entries.iter().flat_map(|(_, spans)| spans);
        let spans =
            spans.map(|(text, style)| Span::styled(text.clone(), theme::style_by_name(style)));
        let line = Line::from_iter(spans);
        (line.width() > 0).then_some(line)
    }
}

pub(super) fn run_keymap(id: u64) -> SessionAction {
    touch(KEYMAPS, ONLY, &json!({ "type": "run", "id": id }))
}

/// The answer to a [`Wish`].
pub(super) fn seen(id: u64, view: WinView) -> SessionAction {
    let event = as_json::view(view).ok();
    SessionAction::Surface {
        name: VIEW.to_owned(),
        id,
        event: event
            .and_then(|event| serde_json::from_str(&event).ok())
            .unwrap_or_default(),
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use crossterm::event::{KeyCode, KeyModifiers};
    use makima_lua::KeymapEntry;
    use ratatui::Terminal;
    use ratatui::backend::TestBackend;
    use test_case::test_case;

    use super::*;

    const ID: u64 = 7;
    const CTRL_SHIFT: KeyModifiers = KeyModifiers::CONTROL.union(KeyModifiers::SHIFT);
    /// The first window that is drawn.
    const FLOAT: u32 = 0;

    fn surface(name: &str, state: Option<Value>) -> Surface {
        let state = state.map(|state| serde_json::from_str(&state.to_string()).unwrap());
        Surface {
            name: name.to_owned(),
            id: ID,
            state,
        }
    }

    fn window(title: &str) -> Value {
        json!({
            "config": {
                "width": { "abs": 40 }, "height": { "abs": 6 }, "anchor": "nw",
                "border": "rounded", "title": title, "title_pos": "left", "footer": [],
                "zindex": 50, "cursor_line": false, "reserved_bottom": 0, "reserved_top": 0,
                "split": "none", "order": 0, "visible": true, "needs_input": false, "stack": false,
            },
            "focus": true,
            "buffer": { "version": 1, "lines": [{ "spans": [{ "text": "a window" }] }] },
            "size": null,
            "cursor": null,
            "cursor_before": null,
            "moves": 0,
        })
    }

    #[test_case(KeyCode::Char('Y'), KeyModifiers::CONTROL ; "capital_with_ctrl")]
    #[test_case(KeyCode::Char('Y'), CTRL_SHIFT ; "capital_with_ctrl_and_shift")]
    #[test_case(KeyCode::Char('y'), CTRL_SHIFT ; "small_with_ctrl_and_shift")]
    fn a_plugin_key_with_ctrl_and_shift_is_found_however_it_arrives(
        code: KeyCode,
        modifiers: KeyModifiers,
    ) {
        let mut surfaces = Surfaces::new();
        surfaces.keymaps.entries.push(KeymapEntry {
            key: KeyCode::Char('y'),
            modifiers: CTRL_SHIFT,
            desc: String::new(),
            plugin: "mine".into(),
            id: ID,
            wakes_agent: false,
            rhs: KeymapRhs::Callback,
        });
        assert!(surfaces.keymap(KeyEvent::new(code, modifiers)).is_some());
    }

    #[test]
    fn a_window_takes_keys_until_it_is_gone() {
        let (mut surfaces, mut floats) = (Surfaces::new(), FloatManager::new());
        assert!(
            surfaces
                .show(&surface(WINDOW, Some(window("One"))), &mut floats)
                .is_none()
        );
        surfaces.show(&surface(WINDOW, Some(window("Other"))), &mut floats);
        assert_eq!(surfaces.windows.len(), 1);
        let key = KeyEvent::new(KeyCode::Char('k'), KeyModifiers::NONE);
        assert!(floats.handle_key(key));
        let expected = touch(
            WINDOW,
            ID,
            &json!({ "type": "key", "key": { "code": { "char": "k" } } }),
        );
        let event = |act: &SessionAction| match act {
            SessionAction::Surface { id, event, .. } => {
                let event: Value = serde_json::from_str(event.text()).unwrap();
                (*id, event["type"].clone(), event["key"]["code"].clone())
            }
            _ => panic!("another act"),
        };
        let acts = surfaces.window_events();
        assert_eq!(
            acts.iter().map(event).collect::<Vec<_>>(),
            [event(&expected)]
        );
        surfaces.show(&surface(WINDOW, None), &mut floats);
        assert!(!floats.is_open() && !floats.handle_key(key));
    }

    /// A plugin puts the cursor on both ends of what it wants in sight, and hears where the user
    /// goes from there.
    #[test]
    fn a_window_shows_the_rows_its_plugin_wants_until_the_user_scrolls() {
        const ROWS: usize = 20;
        let mut long = window("Long");
        let row = json!({ "spans": [{ "text": "row" }] });
        long["buffer"]["lines"] = json!(vec![row; ROWS]);
        let (mut surfaces, mut floats) = (Surfaces::new(), FloatManager::new());
        let mut terminal = Terminal::new(TestBackend::new(60, 20)).unwrap();
        let mut moves = 0;
        let mut show =
            |surfaces: &mut Surfaces, floats: &mut FloatManager, [before, now]: [usize; 2]| {
                long["cursor_before"] = json!(before);
                long["cursor"] = json!(now);
                moves += 1;
                long["moves"] = json!(moves);
                surfaces.show(&surface(WINDOW, Some(long.clone())), floats);
                terminal
                    .draw(|frame| {
                        floats.view(frame, frame.area());
                    })
                    .unwrap();
                floats.scroll_line(FLOAT)
            };
        // It is not known how high the window is before it was drawn.
        show(&mut surfaces, &mut floats, [0, 0]);
        assert_eq!(show(&mut surfaces, &mut floats, [16, 19]), Some(16));
        assert_eq!(show(&mut surfaces, &mut floats, [15, 18]), Some(15));
        surfaces.window_events();

        floats.scroll_window(FLOAT, 5);
        let acts = surfaces.window_events();
        let [SessionAction::Surface { event, .. }] = acts.as_slice() else {
            panic!("{acts:?}");
        };
        let event: Value = serde_json::from_str(event.text()).unwrap();
        assert_eq!(event, json!({ "type": "scroll", "top": 11 }));
        assert_eq!(show(&mut surfaces, &mut floats, [12, 15]), Some(12));
    }

    #[test]
    fn a_picker_tells_where_the_user_is_and_what_was_chosen() {
        let (mut surfaces, mut floats) = (Surfaces::new(), FloatManager::new());
        let items = json!([{ "label": "alpha" }, { "label": "beta" }]);
        let state = json!({ "picker": ID, "items": items });
        surfaces.show(&surface(PICKER, Some(state)), &mut floats);
        let picker = &mut surfaces.pickers[0];
        let mut press = |code| picker.handle_key(KeyEvent::new(code, KeyModifiers::NONE));
        let told = |event: Value| Some(touch(PICKER, ID, &event));
        assert_eq!(
            press(KeyCode::Down),
            told(json!({ "type": "change", "index": 1 }))
        );
        assert_eq!(
            press(KeyCode::Enter),
            told(json!({ "type": "choice", "index": 1 }))
        );
    }

    /// `/memory` opens a new picker on what is left after each delete.
    #[test]
    fn a_held_key_deletes_one_row() {
        const FIRST_REPEAT: Duration = Duration::from_millis(500);
        const REPEAT: Duration = Duration::from_millis(30);
        let (mut surfaces, mut floats) = (Surfaces::new(), FloatManager::new());
        let state = json!({ "picker": ID, "items": [{ "label": "alpha" }, { "label": "beta" }] });
        let key = KeyEvent::new(KeyCode::Char('d'), KeyModifiers::CONTROL);
        let mut now = Instant::now();
        let mut deleted = 0;
        for gap in [Duration::ZERO, FIRST_REPEAT, REPEAT, REPEAT, REPEAT] {
            now += gap;
            if surfaces.pickers.is_empty() {
                surfaces.show(&surface(PICKER, Some(state.clone())), &mut floats);
            }
            if surfaces.pickers[0].handle_key_at(key, now).is_some() {
                deleted += 1;
                surfaces.show(&surface(PICKER, None), &mut floats);
            }
        }
        assert_eq!(deleted, 1);
    }

    #[test]
    fn what_cannot_be_read_is_left_out() {
        let (mut surfaces, mut floats) = (Surfaces::new(), FloatManager::new());
        for name in [WINDOW, PICKER, MENU, EDITOR, VIEW, BARS, TOASTS] {
            let state = Some(json!({ "from": "the future" }));
            assert!(
                surfaces.show(&surface(name, state), &mut floats).is_none(),
                "{name}"
            );
        }
        assert!(
            surfaces
                .show(&surface("new", Some(json!(1))), &mut floats)
                .is_none()
        );
    }
}
