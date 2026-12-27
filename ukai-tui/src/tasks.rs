//! The list of all agents of a thread and of its calls in the background, as a session of makima has
//! it: whoever moves in it sees the conversation of each one behind it.

use std::time::SystemTime;

use crossterm::event::KeyEvent;
use makima_domain::id::MakimaId;
use ratatui::Frame;
use ratatui::layout::Rect;
use ukai_core_host::SessionAction;
use ukai_core_host::view::Task;

use makima_ui::components::keybindings::key;
use makima_ui::components::list_picker::{ListPicker, PickerAction};
use makima_ui::components::task_list::{self, FAILED, TaskEntry, background_status};

const MAIN: &str = "Main";

pub(super) struct TaskList {
    picker: ListPicker<TaskEntry<Task>>,
    /// The agent that was on screen before.
    before: Option<String>,
    /// The one behind the list.
    shown: Option<String>,
    /// A plugin opened it, and the core waits until it is closed.
    pub(super) is_plugins: bool,
}

/// What a key did.
#[derive(Default)]
pub(super) struct Done {
    pub(super) acts: Vec<SessionAction>,
    pub(super) said: Option<String>,
    pub(super) is_closed: bool,
}

fn entry(task: Task) -> TaskEntry<Task> {
    let began = task.began.as_deref().and_then(|id| id.parse().ok());
    let is_main = task.is_over.is_none();
    TaskEntry {
        name: match is_main {
            true => MAIN.to_owned(),
            false => task.name.clone(),
        },
        finished: task.is_over,
        depth: task.depth as usize,
        snippet: match is_main {
            true => String::new(),
            false => task_list::truncate_snippet(&task.last),
        },
        context: match task.has_failed {
            true => FAILED.to_owned(),
            false if is_main => String::new(),
            false => task_list::context(task.context_size),
        },
        started_at: began
            .and_then(|id: MakimaId| id.created_at())
            .filter(|_: &SystemTime| !is_main),
        of: task,
    }
}

impl TaskList {
    /// `shown` is the agent on screen. The core tells what there is after this.
    pub(super) fn new(shown: Option<String>, is_plugins: bool) -> Self {
        let mut picker = ListPicker::new();
        picker.open(Vec::new(), task_list::TITLE);
        Self {
            picker,
            before: shown.clone(),
            shown,
            is_plugins,
        }
    }

    pub(super) fn show(&mut self, tasks: Vec<Task>) {
        let at = self.picker.selected_item();
        let at = at.map(|it| (it.of.agent.clone(), it.of.call.clone()));
        let at = at.or_else(|| Some((self.shown.clone()?, None)));
        let entries = tasks.into_iter().map(entry).collect();
        self.picker.replace_items(entries);
        if let Some((agent, call)) = at {
            self.picker
                .select_item_by(|entry| entry.of.agent == agent && entry.of.call == call);
        }
    }

    /// Has the conversation of the one at the cursor behind the list.
    fn follow(&mut self) -> Option<SessionAction> {
        let agent = self.picker.selected_item().map(|it| it.of.agent.clone());
        self.turn_to(agent.or_else(|| self.before.clone()))
    }

    fn turn_to(&mut self, agent: Option<String>) -> Option<SessionAction> {
        if agent == self.shown {
            return None;
        }
        self.shown.clone_from(&agent);
        Some(SessionAction::Agent { agent })
    }

    pub(super) fn handle_key(&mut self, pressed: KeyEvent) -> Done {
        let mut done = Done::default();
        let action = match key::TASKS.matches(pressed) {
            true => PickerAction::Close,
            false => self.picker.handle_key(pressed),
        };
        let act = match action {
            PickerAction::Select(TaskEntry { of: task, .. }) => {
                done.is_closed = true;
                let has_failed = task.is_over.filter(|is_over| *is_over);
                let has_failed = has_failed.map(|_| task.has_failed);
                let status = |call: &String| background_status(call, has_failed);
                done.said = task.call.as_ref().map(status);
                self.turn_to(Some(task.agent))
            }
            PickerAction::Close => {
                done.is_closed = true;
                self.turn_to(self.before.clone())
            }
            _ => self.follow(),
        };
        done.acts.extend(act);
        done
    }

    pub(super) fn paste(&mut self, text: &str) -> Option<SessionAction> {
        self.picker.handle_paste(text);
        self.follow()
    }

    pub(super) fn scroll(&mut self, rows: i32) {
        self.picker.scroll(rows);
    }

    pub(super) fn draw(&mut self, frame: &mut Frame, area: Rect) -> Rect {
        self.picker.view(frame, area)
    }
}
