//! A thread on screen. The core follows it and decides everything in it; this draws its views, and
//! says what keys and clicks mean. What there is to do outside of here comes out as a [`Want`].

use std::mem;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crossterm::event::{
    Event, KeyCode, KeyEvent, KeyEventKind, MouseButton, MouseEvent, MouseEventKind,
};
use makima_agent::permissions::PermissionAnswer;
use makima_config::{ToolKey, UiConfig};
use makima_lua::{BuiltinAction, KeymapRhs, Split};
use makima_providers::ImageSource;
use makima_storage::now_millis;
use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Position, Rect};
use ratatui::style::Style;
use ratatui::text::{Line, Span};
use ratatui::widgets::{Paragraph, Wrap};
use serde_json::{Value, json};
use ukai_core_host::view::{
    Agent, Answers, Ask, Draft, Field, MOMENT, SessionLink, SessionPart, Setup, Status, Waiting,
};
use ukai_core_host::{ComposeAction, PermissionChoice, SessionAction};

use makima_ui::animation::{SPINNER_FRAME, animation_elapsed_ms, spinner_str};
use makima_ui::click::{ClickTarget, ScrollOwner, Surface};
use makima_ui::components::bar;
use makima_ui::components::front::{Front, Kind, OnTop, PAUSE_TO_ANSWER};
use makima_ui::components::hint_line;
use makima_ui::components::input::{InputAction, InputBox, Placeholder};
use makima_ui::components::keybindings::{KEYBINDS, KeyLabel, ResolvedLabel, key, key_display};
use makima_ui::components::list_picker::{ListPicker, PickerAction};
use makima_ui::components::lua_picker::delete_question;
use makima_ui::components::menu::MenuAction;
use makima_ui::components::model_picker::tier_for_shortcut;
use makima_ui::components::permission_prompt::{Asker, PermissionPrompt};
use makima_ui::components::picker::Picker;
use makima_ui::components::plan_form::plan_hint;
use makima_ui::components::pointer::{Beneath, Cover, Hit, OnScreen, Pointer};
use makima_ui::components::question_form::{QuestionAction, QuestionForm};
use makima_ui::components::queue_panel::{self, QueueEntry};
use makima_ui::components::session_layout::{Bottom, SessionLayout, Wanted};
use makima_ui::components::session_screen::{AskOnScreen, MenuKey, SessionScreen};
use makima_ui::components::talk::{Clicked, Need, SplashSize, Talk};
use makima_ui::components::theme_picker::ThemePicker;
use makima_ui::components::toasts::{self, PlacedToast};
use makima_ui::image::listed_images;
use makima_ui::repaint::Dirty;
use makima_ui::selection::{Selection, SelectionZone, inset_border};
use makima_ui::theme::{self, ThemesProvider};

use super::dialog::Shown;
use super::field::{Picked, TextField};
use super::parts::Choice;
use super::shell::{
    EDIT_INPUT, EXIT, FOCUS_QUEUE, HIDE_THINKING, PICK_THEME, RELOAD, SEARCH, SET_THEME,
    SHOW_THINKING, TRUST,
};
use super::surfaces::{
    self, BARS, EDITOR, EditorState, MENU, MenuState, News, ONLY, SPLASH, Surfaces, TOASTS, Wish,
    close, discard, run_keymap, touch,
};
use super::tasks::{Done, TaskList};

const WHEEL_ROWS: i32 = 3;
/// Actions of makima's own screen that a thread has no key for.
const NOT_IN_THREADS: &[BuiltinAction] = &[BuiltinAction::CopyPrompt, BuiltinAction::CutPrompt];
const PAGE_OVERLAP: i32 = 2;
const BACK_HINT: &str = "threads";
const NOT_CONNECTED: &str = "not connected for";
const GOES_ON: &str = "Goes on by itself.";
const OPENING: &str = "opening...";
const TRY_AGAIN: &[(&str, &str)] = &[("Enter", "try again"), ("Esc", "stop the turn")];
const DEFERRED: &str = " answer what the agent asks";
const FAILED_ROWS: u16 = 6;
/// Only this client can do these, and the worker would not know who asked.
const QUEUE_COMMAND: &str = "/queue";
const EXIT_COMMAND: &str = "/exit";
const THEME_COMMAND: &str = "/theme ";
const THEME_APPLIED: &str = "Theme applied";
const AGAIN_TO_REWIND: &str = "Press esc again to rewind...";
const TRUST_THERE: &str = "A thread cannot ask that. Run `makima trust add` in its folder on its machine, then stop the thread and write to it";
const SLASH: char = '/';
const SHELL: char = '!';
/// Between a message that came back and what the user wrote.
const BETWEEN: &str = "\n\n";
const MARK: char = '@';
const CLIPBOARD_IMAGE: &str = "clipboard.png";
const MODEL_PICKER: &str = "model_picker";
const MODE_MENU: &str = "mode_menu";
const THINKING_MENU: &str = "thinking_menu";
const PERMISSION_MENU: &str = "permission_menu";
const TASKS: &str = "tasks";
const HELP: &str = "help";

/// Something for whoever has the thread.
#[derive(Debug, PartialEq)]
pub(super) enum Want {
    Act(SessionAction),
    /// One of the pictures of an item.
    Picture(u32, u32),
    /// Read it for the message, in which it has this name.
    Read(u32, PathBuf),
    ReadClipboard(u32),
    /// Let the user write it in `$EDITOR`.
    Edit {
        what: Edited,
        name: String,
        text: String,
    },
    Copy(String),
    Say(String),
    /// Open it in the browser of the user.
    Browse(String),
    Title(String),
    /// The core saves what the user wrote in this editor.
    Saving(u64),
    /// It is done with the editor.
    EditorOver(u64),
    /// What was written in the editor is not saved. Shown until the user has read it.
    Keep {
        editor: u64,
        title: String,
        text: String,
    },
    Leave,
    /// Begin anew with it.
    Reopen,
    /// Tools are to be drawn in the colors of another theme.
    Appear,
}

/// What a session of makima has not, or not in the same way. The later ones are drawn below the earlier ones.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Over {
    Themes,
    Search,
    /// Any but a plan.
    Dialog,
    List,
    Tasks,
    Picker,
}

/// Tells what lies above a session from what lay there before.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Above {
    Themes,
    Search,
    Dialog(u32),
    List(&'static str),
    Tasks,
    Picker(u64),
}

#[derive(Clone, Debug, PartialEq)]
pub(super) enum Edited {
    /// What is written to the agent, as it was before.
    Message { revision: u32, before: String },
    /// A file, in this editor of the core.
    File { id: u64, revision: u32 },
}

enum Asking {
    Permission {
        prompt: PermissionPrompt,
        asker: Option<Asker>,
    },
    Question(QuestionForm),
    Other(String),
}

/// A list that the core has all data for.
struct List {
    of: &'static str,
    picker: ListPicker<Choice>,
    /// A plugin opened it, and the core waits until it is closed.
    is_plugins: bool,
}

pub(super) struct Open {
    pub(super) id: String,
    link: SessionLink,
    pub(super) title: String,
    agents: Vec<Agent>,
    shown: Option<String>,
    talk: Talk,
    asks: Vec<Ask>,
    asking: Option<Asking>,
    answers: Answers,
    /// The user writes first.
    is_deferred: bool,
    /// What is asked is below something, as the core was told last.
    was_covered: bool,
    is_below: bool,
    /// When Esc was pressed last, or something closed that it could be for.
    escaped: Option<Instant>,
    status: Status,
    waiting: Waiting,
    draft: Draft,
    setup: Setup,
    field: TextField,
    /// The message that waits and takes the keys. It may have gone in meanwhile.
    queue_focus: Option<String>,
    surfaces: Surfaces,
    screen: SessionScreen,
    /// What the last frame had above the session.
    drawn_above: Option<Above>,
    /// The same when the button of the mouse went down, if it was still there.
    pressed_above: Option<Above>,
    is_plugins_menu: bool,
    list: Option<List>,
    tasks: Option<TaskList>,
    dialog: Option<Shown>,
    /// The address that the browser has already.
    browsed: Option<String>,
    themes: Arc<dyn ThemesProvider>,
    theme_picker: ThemePicker,
    /// The theme before one was looked at in the choices.
    theme_before: Option<String>,
    /// The theme that tools are drawn in, by its generation.
    drawn_theme: u64,
    last_esc: Option<Instant>,
    flash: Duration,
    /// The file that the user had in `$EDITOR` last.
    edited: Option<u64>,
    last_picture: u32,
    wants: Vec<Want>,
}

fn id_of(ask: &Ask) -> &str {
    match ask {
        Ask::Permission { id, .. } | Ask::Question { id, .. } | Ask::Other { id, .. } => id,
    }
}

fn asking(ask: &Ask) -> Asking {
    match ask {
        Ask::Permission {
            from, tool, scopes, ..
        } => {
            let tool =
                ToolKey::parse(tool).unwrap_or_else(|_| ToolKey::Native(tool.as_str().into()));
            Asking::Permission {
                prompt: PermissionPrompt::of_ask(tool, scopes.clone()),
                asker: from.clone().map(|name| Asker {
                    name,
                    named_by_model: true,
                }),
            }
        }
        Ask::Question {
            from, questions, ..
        } => {
            let questions = questions.iter().map(|question| {
                let options = question.options.iter();
                let options = options.map(
                    |option| json!({ "label": option.label, "description": option.description }),
                );
                json!({
                    "question": question.text,
                    "multiSelect": question.takes_many,
                    "options": options.collect::<Vec<_>>(),
                })
            });
            match QuestionForm::new(&questions.collect(), from.as_deref()) {
                Ok(form) => Asking::Question(form),
                Err(error) => Asking::Other(error),
            }
        }
        Ask::Other { text, .. } => Asking::Other(text.clone()),
    }
}

fn permitted(answer: PermissionAnswer) -> PermissionChoice {
    match answer {
        PermissionAnswer::AllowOnce => PermissionChoice::AllowOnce,
        PermissionAnswer::AllowSession => PermissionChoice::AllowSession,
        PermissionAnswer::AllowAlwaysLocal | PermissionAnswer::AllowAlwaysProject => {
            PermissionChoice::AllowProject
        }
        PermissionAnswer::AllowAlwaysGlobal => PermissionChoice::AllowAlways,
        PermissionAnswer::DenyWithGuidance(guidance) => {
            PermissionChoice::DenyWithGuidance { guidance }
        }
        PermissionAnswer::Deny => PermissionChoice::Deny,
        PermissionAnswer::DenyAlwaysProject | PermissionAnswer::DenyAlwaysLocal => {
            PermissionChoice::DenyProject
        }
        PermissionAnswer::DenyAlwaysGlobal => PermissionChoice::DenyAlways,
    }
}

impl Open {
    pub(super) fn new(id: String, config: UiConfig, themes: Arc<dyn ThemesProvider>) -> Self {
        Self {
            id,
            link: SessionLink::Opening,
            title: String::new(),
            agents: Vec::new(),
            shown: None,
            flash: config.flash_duration(),
            talk: Talk::new(config, Arc::clone(&themes)),
            asks: Vec::new(),
            asking: None,
            answers: Answers::default(),
            is_deferred: false,
            was_covered: false,
            is_below: false,
            escaped: None,
            status: Status::default(),
            waiting: Waiting::default(),
            draft: Draft::default(),
            setup: Setup::default(),
            field: TextField::new(),
            queue_focus: None,
            surfaces: Surfaces::new(),
            screen: SessionScreen {
                marks_found: true,
                ..SessionScreen::default()
            },
            drawn_above: None,
            pressed_above: None,
            is_plugins_menu: false,
            list: None,
            tasks: None,
            dialog: None,
            browsed: None,
            theme_picker: ThemePicker::new(Arc::clone(&themes)),
            drawn_theme: themes.generation(),
            themes,
            theme_before: None,
            last_esc: None,
            edited: None,
            last_picture: 0,
            wants: Vec::new(),
        }
    }

    pub(super) fn take_wants(&mut self) -> Vec<Want> {
        mem::take(&mut self.wants)
    }

    pub(super) fn is_read_only(&self) -> bool {
        self.link == SessionLink::ReadOnly
    }

    pub(super) fn is_ready(&self) -> bool {
        self.link == SessionLink::Ready
    }

    /// How soon something on screen moves by itself.
    pub(super) fn pace(&self) -> Option<Duration> {
        let is_moving = self.status.is_working
            || self.talk.panel.cadence().moves()
            || self.screen.floats.is_open();
        let pointer = self.screen.pointer.pace();
        pointer.or_else(|| is_moving.then_some(SPINNER_FRAME))
    }

    fn act(&mut self, act: SessionAction) {
        self.wants.push(Want::Act(act));
    }

    fn compose(&mut self, act: ComposeAction) {
        self.act(SessionAction::Compose(act));
    }

    fn configure(&mut self, change: &Value) {
        let change = serde_json::from_str(&change.to_string()).unwrap_or_default();
        self.act(SessionAction::Configure(change));
    }

    // What the core shows

    pub(super) fn take(&mut self, part: SessionPart) {
        self.show(part);
        self.follow_cover();
    }

    fn show(&mut self, part: SessionPart) {
        match part {
            SessionPart::Link(link) => {
                self.link = link;
                self.talk.forget_splash();
            }
            SessionPart::Title(title) => self.title = title,
            SessionPart::Agents { agents, shown } => {
                if self.shown.is_some() && self.shown != shown {
                    self.talk.clear();
                }
                self.agents = agents;
                self.shown = shown;
            }
            SessionPart::Items { total, at, items } => {
                self.talk.show(total, at, items);
                let wanted = self.talk.take_wanted().into_iter();
                let wanted = wanted.map(|(item, picture)| Want::Picture(item, picture));
                self.wants.extend(wanted);
            }
            SessionPart::Live(live) => self.talk.live(&live),
            SessionPart::Body {
                call,
                text,
                styled,
                header,
            } => {
                let [styled, header] = [&styled, &header].map(|it| it.as_ref().map(|it| it.text()));
                self.talk.body(&call, header, text, styled);
            }
            SessionPart::Asks(asks) => {
                let is_same = asks.first() == self.asks.first();
                if !is_same {
                    self.asking = asks.first().map(asking);
                    self.is_deferred = false;
                }
                self.asks = asks;
            }
            SessionPart::Answers(answers) => self.answers = answers,
            SessionPart::Status(status) => self.status = status,
            SessionPart::Waiting(waiting) => self.waiting = waiting,
            SessionPart::Draft(draft) => {
                self.field.show(&draft.field, &draft.choices);
                self.draft = draft;
            }
            SessionPart::Setup(setup) => {
                self.setup = setup;
                self.refresh_list();
            }
            SessionPart::Tasks(tasks) => {
                if let Some(list) = &mut self.tasks {
                    list.show(tasks);
                }
            }
            SessionPart::Dialog(dialog) => {
                match (&mut self.dialog, dialog) {
                    (Some(shown), Some(dialog)) => shown.update(dialog),
                    (shown, dialog) => *shown = dialog.map(Shown::new),
                }
                let url = self.dialog.as_ref().and_then(Shown::url).map(str::to_owned);
                if url != self.browsed {
                    self.browsed.clone_from(&url);
                    self.wants.extend(url.map(Want::Browse));
                }
            }
            SessionPart::Surface(surface) => {
                match self.surfaces.show(&surface, &mut self.screen.floats) {
                    Some(News::Menu(menu)) => self.plugins_menu(menu),
                    Some(News::Editor(id, state)) => self.edit(id, state),
                    Some(News::EditorOver(id)) => self.wants.push(Want::EditorOver(id)),
                    Some(News::Title(title)) => self.wants.push(Want::Title(title)),
                    Some(News::Splash(lines)) => self.talk.panel.set_splash_frame(lines),
                    None => {}
                }
            }
        }
    }

    pub(super) fn have_picture(&mut self, place: (u32, u32), source: ImageSource) {
        self.talk.have_picture(place, source);
    }

    fn plugins_menu(&mut self, menu: Option<MenuState>) {
        match menu {
            Some(MenuState {
                action,
                anchor,
                name,
            }) => {
                if self.own_menu(&action, name) {
                    return self.act(close(MENU, ONLY));
                }
                self.open_menu(&action, anchor, true);
            }
            None => {
                if mem::take(&mut self.is_plugins_menu) {
                    self.screen.menu.close();
                }
                self.list.take_if(|list| list.is_plugins);
                if self.tasks.take_if(|list| list.is_plugins).is_some() {
                    self.act(SessionAction::Tasks { are_shown: false });
                }
            }
        }
    }

    /// What only this client has. Whether it is one of those.
    fn own_menu(&mut self, action: &str, name: Option<String>) -> bool {
        match action {
            SEARCH => self.open_search(),
            EDIT_INPUT => self.edit_message(),
            SHOW_THINKING => self.talk.panel.show_all_thinking(),
            HIDE_THINKING => self.talk.panel.collapse_all_thinking(),
            PICK_THEME => self.theme_picker.open(),
            SET_THEME => self.set_theme(&name.unwrap_or_default()),
            FOCUS_QUEUE => self.focus_queue(),
            EXIT => self.wants.push(Want::Leave),
            RELOAD => self.wants.push(Want::Reopen),
            // The daemon started its worker, and asked nobody.
            TRUST => self.wants.push(Want::Say(TRUST_THERE.to_owned())),
            _ => return false,
        }
        true
    }

    fn set_theme(&mut self, name: &str) {
        self.theme_before = None;
        let said = match self.themes.install(name) {
            Ok(()) => {
                self.themes.persist(name);
                format!("{THEME_APPLIED}: {name}")
            }
            Err(error) => error,
        };
        self.wants.push(Want::Say(said));
    }

    /// Shows the theme that is highlighted in the choices of its command.
    fn preview_theme(&mut self) {
        let is_theme = self.field.text().starts_with(THEME_COMMAND);
        let chosen = self.field.chosen().filter(|_| is_theme);
        let shown = match (chosen, &self.theme_before) {
            (Some(choice), before) => {
                let name = choice.label.clone();
                if before.is_none() {
                    self.theme_before = Some(self.themes.current_theme_name());
                }
                name
            }
            (None, Some(_)) => self.theme_before.take().unwrap_or_default(),
            (None, None) => return,
        };
        if let Err(error) = self.themes.install(&shown) {
            tracing::warn!(%error, "a theme was not shown");
        }
    }

    /// Before the thread goes.
    pub(super) fn end(&mut self) {
        if let Some(before) = self.theme_before.take() {
            let _ = self.themes.install(&before);
        }
        self.theme_picker.handle_key(KeyEvent::from(KeyCode::Esc));
    }

    fn open_search(&mut self) {
        self.screen.open_search(&self.talk.panel);
    }

    fn edit_message(&mut self) {
        let (name, text) = ("message.md".to_owned(), self.field.text());
        let what = Edited::Message {
            revision: self.field.revision,
            before: text.clone(),
        };
        self.wants.push(Want::Edit { what, name, text });
    }

    fn focus_queue(&mut self) {
        self.focus_queued(0);
    }

    fn focus_queued(&mut self, row: usize) {
        let queued = self.waiting.queued.get(row);
        self.queue_focus = queued.map(|queued| queued.id.clone());
    }

    /// Absent for one that went in.
    fn focused_row(&self) -> Option<usize> {
        let id = self.queue_focus.as_ref()?;
        self.waiting.queued.iter().position(|it| it.id == *id)
    }

    fn open_menu(&mut self, action: &str, anchor: Option<u32>, is_plugins: bool) {
        if action == PERMISSION_MENU {
            let anchor = anchor.and_then(|handle| self.screen.pointer.bar_item_rect(handle));
            let yolo = self.setup.allows_everything;
            self.screen.menu.open_permission(anchor, yolo);
            self.is_plugins_menu = is_plugins;
            return;
        }
        if action == TASKS {
            self.tasks = Some(TaskList::new(self.shown.clone(), is_plugins));
            return self.act(SessionAction::Tasks { are_shown: true });
        }
        let known = [
            (MODEL_PICKER, " Model "),
            (MODE_MENU, " Mode "),
            (THINKING_MENU, " Thinking "),
            (HELP, " Keys "),
        ];
        let Some((of, title)) = known.into_iter().find(|(name, _)| *name == action) else {
            return;
        };
        let (items, now) = self.items(of);
        let mut picker = ListPicker::new();
        picker.open(items, title);
        if let Some(now) = now {
            picker.select(now);
        }
        self.list = Some(List {
            of,
            picker,
            is_plugins,
        });
    }

    /// The models come after the list is open.
    fn refresh_list(&mut self) {
        let Some(of) = self.list.as_ref().map(|list| list.of) else {
            return;
        };
        let (items, _) = self.items(of);
        if let Some(list) = &mut self.list
            && list.picker.items() != Some(items.as_slice())
        {
            list.picker.replace_items(items);
        }
    }

    /// With the place of the one that is chosen now.
    fn items(&self, of: &str) -> (Vec<Choice>, Option<usize>) {
        let read = |raw: &str| serde_json::from_str::<Value>(raw).unwrap_or_default();
        let config = self.setup.config.as_ref();
        let config = config.map_or(Value::Null, |config| read(config.text()));
        let text = |value: &Value| value.as_str().unwrap_or_default().to_owned();
        let choice = |label: String, detail: Option<String>, value: String| Choice {
            label,
            detail,
            value: Some(value),
        };
        let (items, now): (Vec<Choice>, String) = match of {
            MODEL_PICKER => {
                let models = read(self.setup.models.text());
                let tiers = self.tiers();
                let models = models.as_array().cloned().unwrap_or_default();
                let models = models.iter().map(|entry| {
                    let (provider, id) = (
                        text(&entry["model"]["provider"]),
                        text(&entry["model"]["id"]),
                    );
                    let value = format!("{provider}/{id}");
                    let assigned = tiers.iter().filter(|(model, _)| *model == value);
                    let assigned: Vec<&str> = assigned.map(|(_, tier)| tier.as_str()).collect();
                    let tier = match assigned.is_empty() {
                        true => text(&entry["tier"]),
                        false => format!("{} (chosen)", assigned.join("/")),
                    };
                    let name = text(&entry["provider_name"]);
                    let about = [name, tier].into_iter().filter(|part| !part.is_empty());
                    let about = about.collect::<Vec<_>>().join(" · ");
                    choice(id.clone(), Some(about), value)
                });
                let now = &config["model"]["id"];
                let now = format!("{}/{}", text(&now["provider"]), text(&now["id"]));
                (models.collect(), now)
            }
            MODE_MENU => {
                let modes = self.modes().into_iter();
                let modes = modes.map(|(id, label)| choice(label, None, id));
                (modes.collect(), text(&config["mode"]["id"]))
            }
            THINKING_MENU => {
                let options = self.setup.thinking.iter();
                let now = options.clone().find(|option| option.is_chosen);
                let now = now.map(|option| option.setting.text().to_owned());
                let options = options.map(|option| {
                    let setting = option.setting.text().to_owned();
                    choice(option.label.clone(), None, setting)
                });
                (options.collect(), now.unwrap_or_default())
            }
            _ => {
                let entries = self.surfaces.keymaps.entries.iter();
                let entries = entries.filter(|entry| entry.rhs == KeymapRhs::Callback);
                let entries = entries.map(|entry| {
                    let name = key_display(&KeyEvent::new(entry.key, entry.modifiers));
                    let label = if entry.desc.is_empty() {
                        entry.plugin.to_string()
                    } else {
                        entry.desc.clone()
                    };
                    choice(label, Some(name), entry.id.to_string())
                });
                let own = KEYBINDS.iter().filter(|own| {
                    own.platform.is_visible()
                        && !matches!(own.label, KeyLabel::Action(action) if NOT_IN_THREADS.contains(&action))
                });
                let own = own.filter_map(|own| {
                    let keys = match own.label.resolve()? {
                        ResolvedLabel::Single(key) => key.into_owned(),
                        ResolvedLabel::Alt(one, other) => format!("{one} / {other}"),
                        ResolvedLabel::Multi(keys) => keys.join(" / "),
                    };
                    Some(Choice {
                        label: own.description.to_owned(),
                        detail: Some(keys),
                        value: None,
                    })
                });
                (entries.chain(own).collect(), String::new())
            }
        };
        let now = items
            .iter()
            .position(|item| item.value.as_ref() == Some(&now));
        (items, now)
    }

    /// What the user chose for each tier: the model, as in `provider/model`, and the tier.
    fn tiers(&self) -> Vec<(String, String)> {
        let tiers: Value = serde_json::from_str(self.setup.tiers.text()).unwrap_or_default();
        let tiers = tiers.as_array().into_iter().flatten();
        let tiers = tiers.filter_map(|assigned| {
            let model = &assigned["model"];
            let (provider, id) = (model["provider"].as_str()?, model["id"].as_str()?);
            Some((
                format!("{provider}/{id}"),
                assigned["tier"].as_str()?.to_owned(),
            ))
        });
        tiers.collect()
    }

    /// Assigns the model at the cursor to the tier of the key, or takes that back.
    fn tier_key(&mut self, key: KeyEvent) -> bool {
        let list = self.list.as_ref().filter(|list| list.of == MODEL_PICKER);
        let model = list.and_then(|list| list.picker.selected_item()?.value.clone());
        let (Some(model), Some(tier)) = (model, tier_for_shortcut(key)) else {
            return false;
        };
        let tier = tier.to_string();
        let is_assigned = !self.tiers().contains(&(model.clone(), tier.clone()));
        self.act(SessionAction::Tier {
            model,
            tier,
            is_assigned,
        });
        true
    }

    fn modes(&self) -> Vec<(String, String)> {
        let modes: Value = serde_json::from_str(self.setup.modes.text()).unwrap_or_default();
        let modes = modes.as_array().into_iter().flatten();
        let text = |value: &Value| Some(value.as_str()?.to_owned());
        modes
            .filter_map(|mode| Some((text(&mode["id"])?, text(&mode["label"])?)))
            .collect()
    }

    fn chosen(&mut self, of: &str, value: String) {
        match of {
            MODEL_PICKER => {
                if let Some((provider, id)) = value.split_once(SLASH) {
                    let selection = json!({ "provider": provider, "id": id });
                    self.configure(
                        &json!({ "type": "model", "selection": selection, "save": "nothing" }),
                    );
                }
            }
            MODE_MENU => self.configure(&json!({ "type": "mode", "id": value })),
            THINKING_MENU => {
                let selection = json!({ "thinking": serde_json::from_str::<Value>(&value).ok() });
                self.configure(
                    &json!({ "type": "model", "selection": selection, "save": "nothing" }),
                );
            }
            _ => {
                if let Ok(id) = value.parse() {
                    self.act(run_keymap(id));
                }
            }
        }
    }

    // `$EDITOR`

    /// The user writes each file once. What the worker does not take after that is shown to them.
    fn edit(&mut self, id: u64, state: EditorState) {
        let EditorState {
            file_name,
            field,
            is_saving,
            is_refused,
            problem,
        } = state;
        let Field { revision, text, .. } = field;
        if self.edited != Some(id) {
            self.edited = Some(id);
            return self.wants.push(Want::Edit {
                what: Edited::File { id, revision },
                name: file_name,
                text,
            });
        }
        if is_saving {
            self.wants.push(Want::Saving(id));
        }
        // What waits for a link is saved by itself, and the core may not have the text yet.
        if let Some(problem) = problem.filter(|_| is_refused) {
            let title = format!(" {file_name}: {problem} ");
            self.wants.push(Want::Keep {
                editor: id,
                title,
                text,
            });
            self.act(discard(id));
        }
    }

    pub(super) fn was_edited(&mut self, what: Edited, text: Result<String, String>) {
        match (what, text) {
            (Edited::Message { .. }, Ok(text)) => self.rewrite(text.trim_end()),
            (Edited::Message { .. }, Err(_)) => {}
            (Edited::File { id, .. }, Err(_)) => self.act(discard(id)),
            (Edited::File { id, revision }, Ok(text)) => {
                let written =
                    json!({ "type": "write", "revision": revision, "text": text, "caret": 0 });
                self.act(touch(EDITOR, id, &written));
                self.act(touch(EDITOR, id, &json!({ "type": "save" })));
            }
        }
    }

    /// The core may have written into the field while the user had it in `$EDITOR`, as when a
    /// message came back, and then it did not take what was made of `before`.
    pub(super) fn keep_message(&mut self, revision: u32, before: &str, text: &str) {
        let (now, text) = (self.field.text(), text.trim_end());
        if self.field.revision == revision {
            return;
        }
        let came = now.strip_suffix(before).unwrap_or(&now).trim_end();
        let parts = [came, text].into_iter().filter(|part| !part.is_empty());
        self.rewrite(&parts.collect::<Vec<_>>().join(BETWEEN));
    }

    // Keys

    pub(super) fn handle(&mut self, event: Event) {
        match event {
            Event::Key(key) if key.kind == KeyEventKind::Press => self.handle_key(key),
            Event::Paste(text) => self.paste(&text),
            Event::Mouse(mouse) => self.handle_mouse(mouse),
            Event::FocusLost => drop(self.screen.pointer.forget()),
            _ => {}
        }
        self.follow_cover();
    }

    /// After everything that may have put something above what is asked, or taken it away. The core does not
    /// know of all that, and says when what comes up anew takes answers.
    fn follow_cover(&mut self) {
        let is_covered = self.is_ask_covered();
        if mem::replace(&mut self.was_covered, is_covered) == is_covered {
            return;
        }
        self.act(SessionAction::Cover { is_covered });
        if !is_covered && (self.asking.is_some() || self.has_plan()) {
            self.screen.pause_enter();
            self.comes_back();
        }
    }

    /// Whether a box that is no part of the thread lies above it.
    pub(super) fn set_below(&mut self, is_below: bool) {
        self.is_below = is_below;
        self.follow_cover();
    }

    /// From now on an Esc stops the agent only after a moment.
    pub(super) fn pause_escape(&mut self) {
        self.escaped = Some(Instant::now());
    }

    #[cfg(test)]
    pub(super) fn set_escaped(&mut self, at: Option<Instant>) {
        self.escaped = at;
    }

    #[cfg(test)]
    pub(super) fn early_enter(&self) -> Option<Instant> {
        self.screen.early_enter
    }

    #[cfg(test)]
    pub(super) fn set_early_enter(&mut self, at: Option<Instant>) {
        self.screen.early_enter = at;
    }

    fn on_top(&self) -> OnTop<Over> {
        let asking = self.asking.as_ref().filter(|_| !self.is_deferred);
        let floats = &self.screen.floats;
        OnTop {
            menu: self.screen.menu.is_open(),
            above: self.over(),
            ask: asking.map(|asking| match asking {
                Asking::Permission { .. } => Kind::Permission,
                Asking::Question(_) | Asking::Other(_) => Kind::Question,
            }),
            popup: floats.popup_focused(),
            window: floats.is_focused(),
            plan: self.has_plan(),
            takes_answers: self.answers == Answers::Taken,
        }
    }

    fn front(&self) -> Front<Over> {
        self.on_top().front()
    }

    /// What is above everything else but a menu, windows of plugins too.
    fn over(&self) -> Option<Over> {
        let is_open = [
            (self.theme_picker.is_open(), Over::Themes),
            (self.screen.search.is_open(), Over::Search),
            (self.dialog.is_some() && !self.has_plan(), Over::Dialog),
            (self.list.is_some(), Over::List),
            (self.tasks.is_some(), Over::Tasks),
            (!self.surfaces.pickers.is_empty(), Over::Picker),
        ];
        let mut is_open = is_open.into_iter();
        is_open.find_map(|(is_open, over)| is_open.then_some(over))
    }

    /// The uppermost of what a click beside it may close.
    fn above(&self) -> Option<Above> {
        if self.screen.menu.is_open() {
            return None;
        }
        match self.over()? {
            Over::Themes => Some(Above::Themes),
            Over::Search => Some(Above::Search),
            Over::Dialog => self.dialog.as_ref().map(|it| Above::Dialog(it.id())),
            Over::List => self.list.as_ref().map(|it| Above::List(it.of)),
            Over::Tasks => Some(Above::Tasks),
            Over::Picker => self.surfaces.pickers.last().map(|it| Above::Picker(it.id)),
        }
    }

    /// As Esc, for what lay there when the button went down. A login that waits, or a field, is not closed
    /// by accident: this may be the click that brings the terminal back to the front.
    fn close_above(&mut self) {
        let pressed = self.pressed_above.take();
        if pressed.is_none() || pressed != self.above() {
            return;
        }
        let is_kept = matches!(pressed, Some(Above::Dialog(_)))
            && self.dialog.as_ref().is_some_and(Shown::needs_escape);
        if !is_kept {
            self.handle_key(KeyEvent::from(KeyCode::Esc));
        }
    }

    fn has_plan(&self) -> bool {
        self.dialog.as_ref().is_some_and(Shown::is_plan)
    }

    /// Whether the keys belong to something above the ask or the plan.
    fn is_ask_covered(&self) -> bool {
        let is_asked = self.asking.is_some() || self.has_plan();
        is_asked && (self.is_below || self.on_top().is_covered())
    }

    /// The user writes first, or answers after all.
    fn toggle_deferred(&mut self) {
        if self.asking.is_some() {
            self.is_deferred = !self.is_deferred;
            self.act(match self.is_deferred {
                true => SessionAction::PutOff,
                false => SessionAction::TakeUp,
            });
            self.comes_back();
        }
    }

    /// Until the core says when it takes answers.
    fn comes_back(&mut self) {
        if !self.is_deferred {
            self.answers = Answers::Early;
        }
    }

    fn is_enter_early(&mut self, key: KeyEvent) -> bool {
        let is_asked = self.asks_now().is_some() || self.has_plan();
        let takes_answers = self.answers == Answers::Taken;
        is_asked && !self.is_ask_covered() && self.screen.is_enter_early(key, takes_answers)
    }

    /// The ask that is on screen, in place of the field.
    fn asks_now(&mut self) -> Option<&mut Asking> {
        let is_hidden = self.is_deferred || self.answers == Answers::Writing;
        self.asking.as_mut().filter(|_| !is_hidden)
    }

    /// The same, once it takes keys and clicks. Until then they go where they would have gone.
    fn answers_now(&mut self) -> Option<&mut Asking> {
        let is_taken = self.answers == Answers::Taken;
        self.asks_now().filter(|_| is_taken)
    }

    /// Whether nothing on screen takes letters.
    pub(super) fn is_plain(&self) -> bool {
        self.dialog.is_none() && self.asking.is_none() && !self.is_covered()
    }

    fn is_covered(&self) -> bool {
        let on_top = self.on_top();
        on_top.menu || on_top.above.is_some() || on_top.window
    }

    fn handle_key(&mut self, key: KeyEvent) {
        self.screen.pointer.let_go();
        if self.screen.pointer.is_middle_scrolling() {
            let _ = self.screen.pointer.cancel_middle();
            if key.code == KeyCode::Esc {
                return;
            }
        }
        let is_again = key.code == KeyCode::Esc && {
            let before = self.escaped.replace(Instant::now());
            before.is_some_and(|at| at.elapsed() < MOMENT)
        };
        if key::LEAVE_THREAD.matches(key) {
            return self.wants.push(Want::Leave);
        }
        if key::DEFER_INPUT.matches(key) && self.asking.is_some() {
            return self.toggle_deferred();
        }
        if self.is_enter_early(key) {
            return;
        }
        let front = self.front();
        if self.screen.is_enter_of_a_box(key, &front) {
            return;
        }
        match front {
            Front::Permission | Front::Question => return self.answer_key(key),
            Front::Menu => return self.menu_key(key),
            Front::Above(Over::Themes) => {
                self.theme_picker.handle_key(key);
                return;
            }
            Front::Above(Over::Search) => return self.screen.search_key(key, &mut self.talk.panel),
            Front::Above(Over::List) => return self.list_key(key),
            Front::Above(Over::Tasks) => return self.tasks_key(key),
            Front::Above(Over::Picker) => {
                let Some(picker) = self.surfaces.pickers.last_mut() else {
                    return;
                };
                let act = picker.handle_key(key);
                let question = delete_question(&picker.list);
                self.wants.extend(act.map(Want::Act));
                return self.wants.extend(question.map(Want::Say));
            }
            Front::Above(Over::Dialog) | Front::Window | Front::Plan | Front::Field => {}
        }
        if key::SEARCH.matches(key) {
            return self.open_search();
        }
        if matches!(front, Front::Above(Over::Dialog) | Front::Plan) {
            let act = self.dialog.as_mut().and_then(|it| it.handle_key(key));
            return self.wants.extend(act.map(Want::Act));
        }
        if self.screen.floats.handle_key(key) {
            return self.tell_windows();
        }
        if self.is_read_only() {
            if !self.scroll_key(key) && matches!(key.code, KeyCode::Esc | KeyCode::Char('q'))
                || key::QUIT.matches(key)
            {
                self.wants.push(Want::Leave);
            }
            return;
        }
        // The bundled list of todos has the same key.
        if key::PLAN_TOGGLE.matches(key) && self.status.has_plan {
            return self.act(SessionAction::Plan);
        }
        if let Some(act) = self.surfaces.keymap(key) {
            return self.act(act);
        }
        if let Some(id) = self.queue_focus.clone() {
            return self.queue_key(key, id);
        }
        // The one before it had something else to close, or this one is held.
        if !(is_again && self.status.is_working) {
            self.own_key(key);
        }
    }

    fn tell_windows(&mut self) {
        let acts = self.surfaces.window_events();
        self.wants.extend(acts.into_iter().map(Want::Act));
    }

    fn answer_key(&mut self, key: KeyEvent) {
        let Some(ask) = self.asks.first().map(|ask| id_of(ask).to_owned()) else {
            return;
        };
        let act = match self.answers_now() {
            Some(Asking::Permission { prompt, .. }) => prompt.handle_key(key).map(|answer| {
                let choice = permitted(answer);
                SessionAction::Permit { ask, choice }
            }),
            Some(Asking::Question(form)) => answered(ask, form.handle_key(key)),
            Some(Asking::Other(_)) => match key.code {
                KeyCode::Enter => Some(SessionAction::Done { ask }),
                KeyCode::Esc => Some(SessionAction::StopAsker { ask }),
                _ => None,
            },
            None => None,
        };
        self.wants.extend(act.map(Want::Act));
    }

    fn menu_key(&mut self, key: KeyEvent) {
        let pressed = self.screen.menu_key(key);
        if matches!(pressed, MenuKey::Taken) {
            return;
        }
        let is_for_below = matches!(pressed, MenuKey::Passes);
        if let MenuKey::Chosen(action) = pressed {
            self.do_menu(Some(action));
        }
        self.close_menu();
        self.follow_cover();
        if is_for_below {
            self.handle_key(key);
        }
    }

    fn do_menu(&mut self, action: Option<MenuAction>) {
        if let Some(MenuAction::Permission(enabled)) = action {
            self.configure(&json!({ "type": "yolo", "enabled": enabled }));
        }
    }

    fn close_menu(&mut self) {
        self.screen.menu.close();
        if mem::take(&mut self.is_plugins_menu) {
            self.act(close(MENU, ONLY));
        }
    }

    fn list_key(&mut self, key: KeyEvent) {
        if self.tier_key(key) {
            return;
        }
        let Some(mut list) = self.list.take() else {
            return;
        };
        match list.picker.handle_key(key) {
            PickerAction::Select(Choice {
                value: Some(value), ..
            }) => self.chosen(list.of, value),
            PickerAction::Select(_) => {}
            PickerAction::Close => {}
            _ if key::QUIT.matches(key) => {}
            _ => {
                self.list = Some(list);
                return;
            }
        }
        if list.is_plugins {
            self.act(close(MENU, ONLY));
        }
    }

    fn tasks_key(&mut self, key: KeyEvent) {
        let Some(list) = &mut self.tasks else {
            return;
        };
        let Done {
            acts,
            said,
            is_closed,
        } = list.handle_key(key);
        self.wants.extend(acts.into_iter().map(Want::Act));
        self.wants.extend(said.map(Want::Say));
        if let Some(list) = self.tasks.take_if(|_| is_closed) {
            self.act(SessionAction::Tasks { are_shown: false });
            if list.is_plugins {
                self.act(close(MENU, ONLY));
            }
        }
    }

    fn queue_key(&mut self, key: KeyEvent, id: String) {
        let row = self.focused_row();
        let last = self.waiting.queued.len().saturating_sub(1);
        let step = |next: fn(usize) -> usize| row.map_or(0, next).min(last);
        match key.code {
            KeyCode::Up => self.focus_queued(step(|row| row.saturating_sub(1))),
            KeyCode::Down => self.focus_queued(step(|row| row + 1)),
            // The core says so if it went in already.
            KeyCode::Enter => {
                match row {
                    Some(row) if row < last => self.focus_queued(row + 1),
                    Some(row) if row > 0 => self.focus_queued(row - 1),
                    _ => self.queue_focus = None,
                }
                self.act(SessionAction::DeleteQueued { id });
            }
            KeyCode::Char('e') => {
                self.queue_focus = None;
                self.act(SessionAction::EditQueued { id });
            }
            _ => {
                self.queue_focus = None;
                if self.waiting.queued.is_empty() {
                    self.own_key(key);
                }
            }
        }
    }

    pub(super) fn scroll(&mut self, rows: i32) {
        self.talk.panel.scroll(rows);
    }

    /// Whether the key was for looking around.
    fn scroll_key(&mut self, key: KeyEvent) -> bool {
        let half = self.talk.panel.half_page();
        let page = (2 * half - PAGE_OVERLAP).max(1);
        match key.code {
            KeyCode::PageUp => self.scroll(page),
            KeyCode::PageDown => self.scroll(-page),
            KeyCode::Up if self.is_read_only() => self.scroll(1),
            KeyCode::Down if self.is_read_only() => self.scroll(-1),
            _ if key::SCROLL_HALF_UP.matches(key) => self.scroll(half),
            _ if key::SCROLL_HALF_DOWN.matches(key) => self.scroll(-half),
            _ if key::SCROLL_TOP.matches(key) => self.talk.panel.scroll_to_top(),
            _ if key::SCROLL_BOTTOM.matches(key) => self.talk.panel.enable_auto_scroll(),
            _ => return false,
        }
        true
    }

    fn own_key(&mut self, key: KeyEvent) {
        if self.draft.is_held {
            if key.code == KeyCode::Esc {
                self.compose(ComposeAction::Unhold);
            }
            return;
        }
        if !(key.code == KeyCode::Enter && self.is_whole_command())
            && let Some(picked) = self.field.pick(key)
        {
            self.compose(match picked {
                Picked::Take(choice) => ComposeAction::Take { choice },
                Picked::Moved(choice) => ComposeAction::Highlight { choice },
                Picked::Hidden => return self.preview_theme(),
            });
            return self.preview_theme();
        }
        let is_working = self.status.is_working;
        if key::QUIT.matches(key) {
            // As in a session: a copied selection lets go, and the next press clears the message.
            return if let Some(text) = self.field.input.take_selected_text() {
                self.wants.push(Want::Copy(text));
            } else if !self.field.text().trim().is_empty() || !self.draft.pictures.is_empty() {
                self.clear_message();
            } else if is_working && self.link == SessionLink::Ready {
                self.act(SessionAction::Stop);
            } else {
                self.wants.push(Want::Leave);
            };
        }
        if key::PLAN_TOGGLE.matches(key) {
            return self.act(SessionAction::Plan);
        }
        if key::OPEN_EDITOR.matches(key) {
            return self.act(SessionAction::EditPlan);
        }
        if key::BACKGROUND.matches(key) {
            return self.act(SessionAction::Background);
        }
        if key::POP_QUEUE.matches(key) {
            let newest = self.waiting.queued.last().map(|entry| entry.id.clone());
            let act = newest.map(|id| SessionAction::DeleteQueued { id });
            return self.wants.extend(act.map(Want::Act));
        }
        let menus = [
            (key::MODEL_PICKER, MODEL_PICKER),
            (key::TASKS, TASKS),
            (key::HELP, HELP),
        ];
        // In some terminals Enter and Backspace come with the letters of these.
        let is_letter = matches!(key.code, KeyCode::Char(_));
        if let Some((_, menu)) = menus
            .iter()
            .find(|(bind, _)| is_letter && bind.matches(key))
        {
            return self.open_menu(menu, None, false);
        }
        if key::SHOW_ALL_THINKING.matches(key) {
            return self.talk.panel.show_all_thinking();
        }
        if key::COLLAPSE_ALL_THINKING.matches(key) {
            return self.talk.panel.collapse_all_thinking();
        }
        if key::EDIT_INPUT.matches(key) {
            return self.edit_message();
        }
        if key::FILE_PICKER.matches(key) {
            self.field.input.handle_paste_with_spaces(&MARK.to_string());
            return self.typed();
        }
        // The field has these for a text of its own.
        if self.field.text().is_empty() && self.scroll_key(key)
            || matches!(key.code, KeyCode::PageUp | KeyCode::PageDown) && self.scroll_key(key)
        {
            return;
        }
        match key.code {
            KeyCode::BackTab if !self.is_shell_command() => self.next_mode(),
            KeyCode::Esc if is_working => self.act(SessionAction::Escape),
            KeyCode::Esc => self.go_back(),
            KeyCode::Up | KeyCode::Down if key.modifiers.is_empty() => {
                let is_older = key.code == KeyCode::Up;
                if self.field.input.move_row(!is_older) {
                    self.typed();
                } else {
                    self.compose(ComposeAction::Recall { is_older });
                }
            }
            KeyCode::Backspace if self.field.text().is_empty() => {
                let last = self.draft.pictures.last().map(|picture| picture.id);
                let act = last.map(|id| SessionAction::Compose(ComposeAction::Detach { id }));
                self.wants.extend(act.map(Want::Act));
            }
            KeyCode::Char('v') if makima_ui::components::is_ctrl(&key) => self.paste_clipboard(),
            _ => match self.field.input.handle_key(key) {
                InputAction::Submit(_) => self.send(),
                _ => self.typed(),
            },
        }
    }

    /// The second time soon after the first one.
    fn go_back(&mut self) {
        let last = self.last_esc.take();
        if last.is_some_and(|at| at.elapsed() < self.flash) {
            return self.act(SessionAction::Rewind);
        }
        self.last_esc = Some(Instant::now());
        self.wants.push(Want::Say(AGAIN_TO_REWIND.to_owned()));
    }

    /// Enter sends such a command, whatever its arguments could be.
    fn is_whole_command(&self) -> bool {
        let text = self.field.text();
        let is_chosen = self
            .field
            .chosen()
            .is_some_and(|it| it.label == text.trim());
        text.starts_with(SLASH) && (is_chosen || text.contains(char::is_whitespace))
    }

    fn typed(&mut self) {
        if let Some(written) = self.field.typed() {
            self.compose(ComposeAction::Write(written));
        }
        self.preview_theme();
    }

    fn rewrite(&mut self, text: &str) {
        self.field.input.edit_input(text, text.len());
        self.typed();
    }

    fn clear_message(&mut self) {
        self.rewrite("");
        let pictures: Vec<u32> = self.draft.pictures.iter().map(|it| it.id).collect();
        for id in pictures {
            self.compose(ComposeAction::Detach { id });
        }
    }

    fn is_shell_command(&self) -> bool {
        self.field.text().starts_with(SHELL)
    }

    fn send(&mut self) {
        self.typed();
        match self.field.text().trim() {
            QUEUE_COMMAND => {
                self.rewrite("");
                self.focus_queue();
            }
            EXIT_COMMAND => {
                self.rewrite("");
                self.wants.push(Want::Leave);
            }
            _ => {
                let is_empty =
                    self.field.text().trim().is_empty() && self.draft.pictures.is_empty();
                self.talk.panel.enable_auto_scroll();
                self.compose(ComposeAction::Send);
                // Without a message, what was put off waits on.
                if !is_empty && mem::take(&mut self.is_deferred) {
                    self.comes_back();
                }
            }
        }
    }

    fn next_mode(&mut self) {
        let modes = self.modes();
        let (_, now) = self.items(MODE_MENU);
        let next = now.map_or(0, |now| now + 1).checked_rem(modes.len());
        if let Some((id, _)) = next.and_then(|next| modes.into_iter().nth(next)) {
            self.chosen(MODE_MENU, id);
        }
    }

    // Pictures and text from elsewhere

    fn paste(&mut self, text: &str) {
        self.screen.box_enter = None;
        match self.front() {
            Front::Menu => {}
            Front::Above(Over::Themes) => {
                self.theme_picker.handle_paste(text);
            }
            Front::Above(Over::Search) => {
                self.screen.paste_into_search(text, &mut self.talk.panel);
            }
            Front::Above(Over::Dialog) | Front::Plan => {
                if let Some(dialog) = &mut self.dialog {
                    dialog.paste(text);
                }
            }
            Front::Above(Over::List) => {
                if let Some(list) = &mut self.list {
                    list.picker.handle_paste(text);
                }
            }
            Front::Above(Over::Tasks) => {
                let act = self.tasks.as_mut().and_then(|list| list.paste(text));
                self.wants.extend(act.map(Want::Act));
            }
            Front::Above(Over::Picker) => {
                if let Some(picker) = self.surfaces.pickers.last_mut() {
                    picker.list.handle_paste(text);
                }
            }
            Front::Permission | Front::Question => match &mut self.asking {
                Some(Asking::Permission { prompt, .. }) => {
                    prompt.handle_paste(text);
                }
                Some(Asking::Question(form)) => {
                    form.handle_paste(text);
                }
                Some(Asking::Other(_)) | None => {}
            },
            Front::Window => {
                self.screen.floats.handle_paste(text);
                self.tell_windows();
            }
            Front::Field => self.paste_into_message(text),
        }
    }

    fn paste_into_message(&mut self, text: &str) {
        if self.is_read_only() || self.draft.is_held {
            return;
        }
        if text.is_empty() {
            return self.paste_clipboard();
        }
        let are_there = |all: &Vec<(PathBuf, _)>| all.iter().all(|(path, _)| path.is_file());
        let Some(pictures) = listed_images(text).filter(are_there) else {
            self.field.input.handle_paste(text);
            self.typed();
            return;
        };
        for (path, media_type) in pictures {
            let bytes = path.metadata().map_or(0, |about| about.len());
            let name = path.file_name().unwrap_or_default().to_string_lossy();
            let id = self.attach(name.into_owned(), media_type.mime(), bytes);
            self.wants.push(Want::Read(id, path));
        }
    }

    fn paste_clipboard(&mut self) {
        let id = self.attach(CLIPBOARD_IMAGE.to_owned(), "image/png", 0);
        self.wants.push(Want::ReadClipboard(id));
    }

    fn attach(&mut self, name: String, media_type: &str, bytes: u64) -> u32 {
        // The draft may have some from before the thread was opened again.
        let known = self.draft.pictures.iter().map(|picture| picture.id);
        let id = known.fold(self.last_picture, u32::max) + 1;
        self.last_picture = id;
        self.compose(ComposeAction::Attach {
            id,
            name,
            media_type: media_type.to_owned(),
            bytes,
        });
        id
    }

    // The mouse

    fn question(&self) -> Option<&QuestionForm> {
        match &self.asking {
            Some(Asking::Question(form)) => Some(form),
            _ => None,
        }
    }

    fn scroll_above(&mut self, rows: i32) {
        match self.over() {
            Some(Over::Search) => self.screen.search.scroll(rows),
            Some(Over::Dialog) => {
                if let Some(dialog) = &mut self.dialog {
                    dialog.wheel(rows);
                }
            }
            Some(Over::List) => {
                if let Some(list) = &mut self.list {
                    list.picker.scroll(rows);
                }
            }
            Some(Over::Tasks) => {
                if let Some(list) = &mut self.tasks {
                    list.scroll(rows);
                }
            }
            Some(Over::Picker) => {
                if let Some(picker) = self.surfaces.pickers.last_mut() {
                    picker.list.scroll(rows);
                }
            }
            Some(Over::Themes) | None => {}
        }
    }

    /// The pointer is not in `self` meanwhile.
    fn point<T>(&mut self, act: impl FnOnce(&mut Pointer, &mut Self) -> T) -> T {
        let mut pointer = mem::take(&mut self.screen.pointer);
        let done = act(&mut pointer, self);
        self.screen.pointer = pointer;
        done
    }

    fn handle_mouse(&mut self, mouse: MouseEvent) {
        let mouse = self.screen.pointer.turned(mouse, self);
        let at = Position::new(mouse.column, mouse.row);
        if mouse.kind == MouseEventKind::Down(MouseButton::Left) {
            self.pressed_above = self
                .drawn_above
                .filter(|above| self.above() == Some(*above));
        }
        let (_, hit) = self.point(|pointer, open| pointer.handle(mouse, open));
        let rows = match mouse.kind {
            MouseEventKind::ScrollUp => WHEEL_ROWS,
            MouseEventKind::ScrollDown => -WHEEL_ROWS,
            _ => 0,
        };
        if rows != 0 {
            self.point(|pointer, open| pointer.wheel(at, rows, open));
        }
        match hit {
            None => {}
            Some(Hit::On(target, at)) => self.click(target, at),
            Some(Hit::Beside(Surface::Float(window))) => {
                self.screen.floats.dismiss(window);
                self.tell_windows();
            }
            Some(Hit::Beside(_)) => self.close_above(),
            Some(Hit::Conversation(at)) => {
                let area = self.screen.pointer.conversation_area();
                let act = self.talk.click((at.x, at.y), area);
                self.wants.extend(act.map(|act| Want::Act(clicked(act))));
            }
        }
    }

    fn click(&mut self, target: ClickTarget, at: Position) {
        let ask = self.asks.first().map(|ask| id_of(ask).to_owned());
        match target {
            ClickTarget::BarItem(handle) => {
                self.act(touch(
                    BARS,
                    ONLY,
                    &json!({ "type": "click", "handle": handle }),
                ));
            }
            ClickTarget::BarSpan { handle, .. } => {
                if let Some(span) = self.screen.pointer.bar_span_id(target) {
                    let event = json!({ "type": "click", "handle": handle, "span": span });
                    self.act(touch(BARS, ONLY, &event));
                }
            }
            ClickTarget::ToastClose(id) => {
                self.act(touch(
                    TOASTS,
                    ONLY,
                    &json!({ "type": "dismissed", "id": id }),
                ));
            }
            ClickTarget::QueueRow(row) => self.focus_queued(row),
            ClickTarget::PlanRow(row) => {
                let takes = self.front() == Front::Plan;
                let dialog = self.dialog.as_mut().filter(|_| takes);
                let act = dialog.and_then(|dialog| dialog.click(usize::from(row)));
                self.wants.extend(act.map(Want::Act));
            }
            ClickTarget::KeyHint(key) if self.front() == Front::Plan => self.handle_key(key),
            ClickTarget::DeferInput => self.toggle_deferred(),
            ClickTarget::MenuRow(row) => {
                let action = self.screen.menu.click_row(usize::from(row));
                self.do_menu(action);
                self.close_menu();
            }
            ClickTarget::PermissionHint { row, cell } => {
                if let (Some(Asking::Permission { prompt, .. }), Some(ask)) =
                    (self.answers_now(), ask)
                    && let Some(answer) = prompt.click_hint(row, cell)
                {
                    let choice = permitted(answer);
                    self.act(SessionAction::Permit { ask, choice });
                }
            }
            ClickTarget::Question => {
                if let (Some(Asking::Question(form)), Some(ask)) = (self.answers_now(), ask) {
                    let act = answered(ask, form.click(at));
                    self.wants.extend(act.map(Want::Act));
                }
            }
            ClickTarget::WindowContent(id) | ClickTarget::WindowChrome(id) => {
                self.screen.floats.click_at(id, at);
                self.tell_windows();
            }
            ClickTarget::WindowFooter { id, index } => {
                self.screen.floats.click_footer(id, index);
                self.tell_windows();
            }
            _ => {}
        }
    }

    // Drawing

    /// Moves what moves by itself, before a frame.
    pub(super) fn tick(&mut self) {
        let _ = self.talk.panel.tick();
        let now = Instant::now();
        let _ =
            self.point(|pointer, open| pointer.tick_middle(now, open) | pointer.tick_edge(open));
    }

    /// What the core and the plugins have to hear of the last frame.
    pub(super) fn drawn(&mut self) {
        let theme = self.themes.generation();
        let is_tried = self.theme_picker.is_open() || self.theme_before.is_some();
        if !is_tried && theme != self.drawn_theme {
            self.drawn_theme = theme;
            self.wants.push(Want::Appear);
        }
        for need in self.talk.drawn() {
            self.act(match need {
                Need::Body(call) => SessionAction::Look {
                    call,
                    is_seen: true,
                },
                Need::Earlier => SessionAction::Earlier,
            });
        }
        if self.link == SessionLink::Ready
            && let Some(size) = self.talk.follow_splash()
        {
            self.act(splash(size));
        }
        self.tell_windows();
        for (id, wish) in self.surfaces.take_wishes() {
            match wish {
                Wish::Save => {}
                Wish::Restore { scroll_top } => self.talk.panel.set_scroll_top(scroll_top),
                Wish::Follow => self.talk.panel.enable_auto_scroll(),
            }
            self.act(surfaces::seen(id, self.talk.win_view()));
        }
    }

    fn banner(&self, place: &str) -> Line<'static> {
        let t = theme::current();
        let mut spans = vec![Span::styled(format!(" {place} "), t.accent)];
        match &self.link {
            SessionLink::Lost { since, reason } => {
                let seconds = now_millis().saturating_sub(since.0) / 1_000;
                spans.extend([
                    Span::styled(format!(" {NOT_CONNECTED} {seconds}s: {reason}. "), t.error),
                    Span::styled(GOES_ON, t.tool_dim),
                ]);
            }
            SessionLink::Opening => spans.push(Span::styled(format!("  {OPENING}"), t.tool_dim)),
            SessionLink::Ready | SessionLink::ReadOnly => spans.extend([
                Span::styled(format!("  {}", key::LEAVE_THREAD.label), t.keybind_key),
                Span::styled(format!(" {BACK_HINT}"), t.tool_dim),
            ]),
        }
        let agent = self.agents.iter().skip(1);
        let mut agent = agent.filter(|agent| Some(&agent.id) == self.shown.as_ref());
        if let Some(agent) = agent.next() {
            spans.push(Span::styled(format!("  {}", agent.name), t.item_desc));
        }
        Line::from(spans)
    }

    /// What there is to say between the conversation and the field.
    fn notes(&self) -> Vec<Line<'static>> {
        let t = theme::current();
        let mut notes = Vec::new();
        for name in &self.talk.coming {
            let mark = spinner_str(animation_elapsed_ms());
            notes.push(Line::styled(format!("{mark} {name}"), t.tool_dim));
        }
        if let Some(retry) = &self.talk.retry {
            notes.push(Line::styled(retry.clone(), t.todo_in_progress));
        }
        if let Some(failure) = &self.status.failure {
            let lines = failure.lines();
            notes.extend(lines.map(|line| Line::styled(format!("✖ {line}"), t.error)));
        }
        let pictures = self.draft.pictures.len();
        if pictures > 0 {
            let reading = self.draft.pictures.iter().filter(|it| !it.is_read).count();
            let plural = if pictures == 1 { "" } else { "s" };
            let mut text = format!("{pictures} image{plural}");
            if reading > 0 {
                text.push_str(", still being read");
            }
            if self.draft.is_held {
                text.push_str(". The message goes out after that. Esc to go on writing.");
            }
            notes.push(Line::styled(text, t.item_desc));
        }
        let sending = self.waiting.sending.iter();
        notes.extend(sending.map(|text| {
            let text = text.replace('\n', " ");
            Line::styled(format!("on its way: {text}"), t.tool_dim)
        }));
        if self.is_deferred {
            notes.push(Line::from(vec![
                Span::styled(key::DEFER_INPUT.label, t.keybind_key),
                Span::styled(DEFERRED, t.tool_dim),
            ]));
        } else if self.answers == Answers::Writing && (self.asking.is_some() || self.has_plan()) {
            notes.push(Line::styled(PAUSE_TO_ANSWER, t.todo_in_progress));
        }
        notes
    }

    /// `why` is what there is to know and do about a folder that is gone.
    pub(super) fn draw(
        &mut self,
        frame: &mut Frame,
        area: Rect,
        place: &str,
        why: Option<Paragraph<'static>>,
    ) {
        self.screen.begin_frame();
        let [banner, session] =
            Layout::vertical([Constraint::Length(1), Constraint::Min(1)]).areas(area);
        frame.render_widget(self.banner(place), banner);
        let is_hidden = self.asks_now().is_some() || self.answers == Answers::Writing;
        let plan = self.dialog.take_if(|dialog| dialog.is_plan() && !is_hidden);
        let notes = Paragraph::new(self.notes()).wrap(Wrap { trim: false });
        let layout = self.layout(session, &notes, plan.as_ref(), why.as_ref());
        self.draw_main(frame, &layout, plan, why);
        frame.render_widget(notes, layout.notes);
        let is_question = self.is_question_shown();
        let is_window = self.front() == Front::Window;
        self.screen
            .draw_splits(frame, &layout, is_question, is_window);
        self.draw_bars(frame, [layout.bar_top, layout.bar_bottom]);
        let above = self.draw_above(frame, area);
        let (toasts, id) = (Arc::clone(&self.surfaces.toasts), self.id.clone());
        let shown = toasts::visible(&toasts, &id);
        let stack = toasts::layout(shown, layout.content);
        self.set_zones(&layout, above, &stack);
        let buffer = frame.buffer_mut();
        let (_, copied) = self.point(|pointer, open| pointer.draw(buffer, open));
        self.wants.extend(copied.map(Want::Copy));
        self.screen.pointer.draw_toasts(frame, &stack);
        let _ = self.point(|pointer, open| pointer.check_drag(open) | pointer.refresh_hover());
    }

    fn set_zones(&mut self, layout: &SessionLayout, above: Rect, toasts: &[PlacedToast]) {
        let is_question = self.is_question_shown();
        let below = layout.splits.rect(Split::Below);
        let asked = match self.asks_now() {
            None => None,
            Some(Asking::Question(_)) => below.map(inset_border),
            Some(_) => Some(layout.bottom),
        };
        let choice_rows = self.field.choices().len() as u16;
        let field = Rect {
            y: layout.input.y + choice_rows,
            height: layout.input.height.saturating_sub(choice_rows),
            ..layout.input
        };
        self.screen.pointer.set_zones(&OnScreen {
            layout,
            field: if layout.is_taken {
                Rect::default()
            } else {
                field
            },
            is_form: asked.is_none() && layout.is_taken,
            hides_below: is_question,
            above,
            menu: self.screen.menu.area(),
            asked,
            toasts,
        });
    }

    fn is_question_shown(&mut self) -> bool {
        matches!(self.asks_now(), Some(Asking::Question(_)))
    }

    fn layout(
        &mut self,
        area: Rect,
        notes: &Paragraph<'static>,
        plan: Option<&Shown>,
        why: Option<&Paragraph<'static>>,
    ) -> SessionLayout {
        let bars = bar::rows(&self.surfaces.bars.items, area.height);
        let is_asked = self.asks_now().is_some();
        let asking = self.asking.as_ref().filter(|_| is_asked);
        let lines = |paragraph: &Paragraph<'static>, width| {
            u16::try_from(paragraph.line_count(width)).unwrap_or(u16::MAX)
        };
        let asked_rows = |width| match asking {
            Some(Asking::Permission { prompt, asker }) => prompt.height(width, asker.as_ref()),
            Some(Asking::Question(form)) => form.height(width, area.height),
            Some(Asking::Other(text)) => {
                let text = Paragraph::new(text.clone()).wrap(Wrap { trim: false });
                lines(&text, width) + 1
            }
            None => 0,
        };
        let plan_rows = |width| plan.map_or(0, |plan| plan.plan_height(width));
        let why_rows = |width| why.map_or(0, |why| lines(why, width));
        let choice_rows = u16::try_from(self.field.choices().len()).unwrap_or(u16::MAX);
        let input_rows = |width| choice_rows.saturating_add(self.field.input.height(width));
        let bottom = match asking {
            Some(Asking::Question(_)) => Bottom::Question(&asked_rows),
            Some(_) => Bottom::Permission(&asked_rows),
            None if plan.is_some() => Bottom::Form(&plan_rows),
            None if why.is_some() => Bottom::Form(&why_rows),
            None => Bottom::Field {
                queued: self.waiting.queued.len(),
                rows: &input_rows,
            },
        };
        let wanted = Wanted {
            bars,
            hint_rows: 0,
            note_rows: &|width| lines(notes, width).min(FAILED_ROWS),
            bottom,
            hides_below: false,
        };
        SessionLayout::of(area, &wanted, &self.screen.floats)
    }

    fn draw_main(
        &mut self,
        frame: &mut Frame,
        layout: &SessionLayout,
        plan: Option<Shown>,
        why: Option<Paragraph<'static>>,
    ) {
        let is_covered = self.is_covered();
        let area = layout.messages;
        let _ = self.point(|pointer, open| pointer.check_messages(area, open));
        let is_held = self.screen.pointer.holds_conversation();
        self.talk.draw(frame, layout.messages, is_held, is_covered);
        // What was there before came together with the link.
        self.talk.follows(self.is_ready());
        self.screen
            .push_scrollbar(self.talk.panel.scrollbar_hit(), ScrollOwner::Messages);
        if self.is_question_shown() {
            let below = layout.splits.rect(Split::Below);
            return self.draw_ask(frame, below.unwrap_or_default());
        }
        if self.asks_now().is_some() {
            return self.draw_ask(frame, layout.bottom);
        }
        if let Some(plan) = plan {
            let hits = plan.draw_plan(frame, layout.bottom);
            self.screen
                .pointer
                .hits
                .surface(Surface::Plan, layout.bottom, false);
            self.screen.absorb(hits, false);
            self.draw_soon(frame, layout.bottom);
            self.dialog = Some(plan);
            return;
        }
        if let Some(why) = why {
            return frame.render_widget(why, layout.bottom);
        }
        if layout.is_taken {
            return;
        }
        self.draw_queue(frame, layout.queue);
        let is_window = self.front() == Front::Window;
        self.screen.draw_panels(frame, layout, is_window);
        let choice_rows = self.field.choices().len() as u16;
        let [choices, input] =
            Layout::vertical([Constraint::Length(choice_rows), Constraint::Min(1)])
                .areas(layout.input);
        self.field.draw_choices(frame, choices);
        let placeholder = match (self.status.is_working, self.talk.is_empty()) {
            (true, _) => Placeholder::Queue,
            (_, true) => Placeholder::Suggestion,
            _ => Placeholder::Blank,
        };
        let plan = self.status.has_plan.then(plan_hint);
        let hint = plan.or_else(|| self.surfaces.hint_line());
        let border = match self.is_shell_command() {
            true => Style::new().fg(theme::current().mode_bash),
            false => theme::current().input_border,
        };
        let is_in_queue = self.queue_focus.is_some() && !self.waiting.queued.is_empty();
        let has_focus = !is_covered && !is_in_queue;
        self.field
            .input
            .view(frame, input, placeholder, border, has_focus, hint, "", None);
        self.screen
            .push_scrollbar(self.field.input.scrollbar_hit(), ScrollOwner::Input);
    }

    fn draw_ask(&mut self, frame: &mut Frame, area: Rect) {
        let ask = match &mut self.asking {
            Some(Asking::Permission { prompt, asker }) => {
                AskOnScreen::Permission(prompt, asker.as_ref())
            }
            Some(Asking::Question(form)) => AskOnScreen::Question(form),
            Some(Asking::Other(text)) => {
                let t = theme::current();
                let mut lines: Vec<Line> = text
                    .lines()
                    .map(|line| Line::styled(line.to_owned(), t.todo_in_progress))
                    .collect();
                lines.push(hint_line(TRY_AGAIN));
                frame.render_widget(Paragraph::new(lines).wrap(Wrap { trim: false }), area);
                return self.draw_soon(frame, area);
            }
            None => return,
        };
        self.screen.draw_ask(frame, area, ask);
        self.draw_soon(frame, area);
    }

    fn draw_soon(&self, frame: &mut Frame, area: Rect) {
        if self.answers == Answers::Early {
            SessionScreen::draw_soon(frame, area);
        }
    }

    fn draw_queue(&mut self, frame: &mut Frame, area: Rect) {
        let color = theme::current().foreground;
        let entries = self.waiting.queued.iter().map(|entry| {
            let text = match entry.pictures {
                0 => entry.text.clone(),
                pictures => format!("[images: {pictures}] {}", entry.text),
            };
            QueueEntry {
                text,
                color,
                waits: entry.goes_in.clone().map(Into::into),
            }
        });
        let entries: Vec<QueueEntry> = entries.collect();
        let hits = queue_panel::view(frame, area, &entries, self.focused_row());
        self.screen.absorb(hits, false);
    }

    fn draw_bars(&mut self, frame: &mut Frame, areas: [Rect; 2]) {
        let snapshot = Arc::clone(&self.surfaces.bars);
        let viewer = bar::Viewer {
            session: &self.id,
            agent: self.shown.as_ref().and_then(|agent| agent.parse().ok()),
            suppress_provider: snapshot.provider_stale,
        };
        let buffer = frame.buffer_mut();
        self.screen
            .pointer
            .draw_bars(buffer, areas, &snapshot, &viewer);
    }

    /// Gives where the uppermost of it is.
    fn draw_above(&mut self, frame: &mut Frame, area: Rect) -> Rect {
        let is_window = self.front() == Front::Window;
        let window = self.screen.draw_windows(frame, area, is_window);
        let mut above = Vec::new();
        if let Some(picker) = self.surfaces.pickers.last_mut() {
            above.push(picker.list.view(frame, area));
        }
        if let Some(list) = &mut self.list {
            above.push(list.picker.view(frame, area));
        }
        if let Some(list) = &mut self.tasks {
            above.push(list.draw(frame, area));
        }
        let theme = self.themes.generation();
        if let Some(dialog) = self.dialog.as_mut().filter(|dialog| !dialog.is_plan()) {
            above.push(dialog.draw(frame, area, theme));
        }
        if self.screen.search.is_open() {
            above.push(self.screen.search.view(frame, area));
        }
        if self.theme_picker.is_open() {
            above.push(self.theme_picker.view(frame, area));
        }
        self.drawn_above = self.above();
        for area in &above {
            self.screen
                .pointer
                .hits
                .surface(Surface::Above, *area, true);
        }
        self.screen.draw_menu(frame, area);
        above.last().copied().or(window).unwrap_or_default()
    }
}

impl Beneath for Open {
    fn conversation(&self) -> String {
        self.shown.clone().unwrap_or_default()
    }

    fn cover(&self) -> Cover {
        let is_asked = matches!(self.asking, Some(Asking::Question(_)))
            && !self.is_deferred
            && self.answers != Answers::Writing;
        let is_above = !self.screen.menu.is_open() && self.over().is_some();
        Cover {
            is_modal: is_above || is_asked,
            is_any: self.is_covered() || is_asked,
            is_by_field: self.has_plan() || !self.field.choices().is_empty(),
        }
    }

    fn length(&self, owner: ScrollOwner) -> Option<u32> {
        match owner {
            ScrollOwner::Messages => Some(self.talk.panel.content_len()),
            ScrollOwner::Input => Some(self.field.input.content_len()),
            ScrollOwner::Float(window) => self.screen.floats.content_len(window),
            ScrollOwner::Question => self.question().map(QuestionForm::content_len),
            ScrollOwner::Picker(_) | ScrollOwner::Help => None,
        }
    }

    fn line(&self, owner: ScrollOwner) -> u32 {
        match owner {
            ScrollOwner::Messages => self.talk.panel.scroll_top(),
            ScrollOwner::Input => self.field.input.scroll_y(),
            ScrollOwner::Float(window) => self.screen.floats.scroll_line(window).unwrap_or(0),
            ScrollOwner::Question => self.question().map_or(0, QuestionForm::scroll_line),
            ScrollOwner::Picker(_) | ScrollOwner::Help => 0,
        }
    }

    fn scroll_to(&mut self, owner: ScrollOwner, line: u32) {
        match owner {
            ScrollOwner::Messages => self.talk.panel.scroll_to_line(line),
            ScrollOwner::Input => self.field.input.scroll_to_line(line),
            ScrollOwner::Float(window) => self.screen.floats.scroll_to_line(window, line),
            ScrollOwner::Question => {
                if let Some(Asking::Question(form)) = &mut self.asking {
                    form.scroll_to_line(line);
                }
            }
            ScrollOwner::Picker(_) | ScrollOwner::Help => {}
        }
    }

    fn offset(&self, zone: SelectionZone) -> u32 {
        match zone {
            SelectionZone::Messages => self.talk.panel.scroll_top(),
            SelectionZone::Input => self.field.input.scroll_y(),
            SelectionZone::Overlay => 0,
        }
    }

    fn scroll(&mut self, zone: SelectionZone, rows: i32) {
        match zone {
            SelectionZone::Messages => self.talk.panel.scroll(rows),
            SelectionZone::Input => self.field.input.scroll(rows),
            SelectionZone::Overlay => {}
        }
    }

    fn field(&self) -> &InputBox {
        &self.field.input
    }

    fn selected(&self, sel: &Selection, area: Rect) -> String {
        self.talk.selected(sel, area)
    }

    fn wheel(&mut self, surface: Surface, rows: i32) {
        match (surface, &mut self.asking) {
            (Surface::Float(window), _) => self.screen.floats.scroll_window(window, rows),
            (Surface::Question, Some(Asking::Question(form))) => form.scroll(rows),
            (Surface::Permission, Some(Asking::Permission { prompt, .. })) => prompt.scroll(rows),
            (Surface::Above, _) => self.scroll_above(rows),
            _ => {}
        }
    }

    fn is_wide(&self, window: u32) -> bool {
        self.screen.floats.is_wide(window)
    }

    fn wheel_sideways(&mut self, window: u32, cells: i16) -> Dirty {
        self.screen.floats.scroll_window_sideways(window, cells)
    }

    fn press_field(&mut self, area: Rect, at: Position) {
        let is_focused = self.front() == Front::Field;
        let input = &mut self.field.input;
        input.handle_click(area, at.y, at.x, is_focused);
        if is_focused {
            self.typed();
        }
    }

    fn is_menu_open(&self) -> bool {
        self.screen.menu.is_open()
    }

    fn close_menu(&mut self) {
        self.close_menu();
    }
}

fn answered(ask: String, action: QuestionAction) -> Option<SessionAction> {
    let (answers, feedback) = match action {
        QuestionAction::Answered(answer) => {
            let answers = serde_json::from_value(answer["answers"].clone()).unwrap_or_default();
            (
                Some(answers),
                answer["feedback"].as_str().map(str::to_owned),
            )
        }
        QuestionAction::Dismissed => (None, None),
        QuestionAction::Consumed | QuestionAction::Ignored => return None,
    };
    Some(SessionAction::Answer {
        ask,
        answers,
        feedback,
    })
}

fn clicked(clicked: Clicked) -> SessionAction {
    match clicked {
        Clicked::Agent(agent) => SessionAction::Agent { agent: Some(agent) },
        Clicked::Body { call, line } => SessionAction::Click { call, line },
    }
}

/// Has the worker draw the splash in this size, or stop.
fn splash(size: Option<SplashSize>) -> SessionAction {
    let event = match size {
        Some((width, height, elapsed_secs)) => json!({
            "type": "show",
            "width": width,
            "height": height,
            "elapsed_secs": elapsed_secs,
        }),
        None => json!({ "type": "hide" }),
    };
    touch(SPLASH, ONLY, &event)
}
