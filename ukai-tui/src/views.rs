//! The four lists: threads, projects, machines and plugins.

use std::time::{SystemTime, UNIX_EPOCH};

use ratatui::style::Style;
use ratatui::text::Line;
use ukai_core_host::view::{Copying, Project, ProjectCopy, Thread, ThreadState};
use ukai_protocol::{EntryInfo, EntryState, PluginsInfo, jobs_running};

use makima_ui::animation::{animation_elapsed_ms, spinner_str};
use makima_ui::theme;

use super::parts::{Cell, date, percent, row};
use super::world::World;
use makima_ui::format_size;

const SECOND_MS: u64 = 1_000;
const MINUTE: u64 = 60;
const HOUR: u64 = 60 * MINUTE;
const DAY: u64 = 24 * HOUR;
/// From here on names get more room.
const WIDE: u16 = 120;
const UNTITLED: &str = "(nothing said yet)";
const MISSING: &str = "its folder is gone";
/// As wide as its column.
const THREAD_MISSING: &str = "folder is gone";
const SHORT_ID: usize = 16;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(super) enum Tab {
    #[default]
    Threads,
    Projects,
    Machines,
    Plugins,
}

impl Tab {
    pub(super) const ALL: [Self; 4] =
        [Self::Threads, Self::Projects, Self::Machines, Self::Plugins];

    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Threads => "Threads",
            Self::Projects => "Projects",
            Self::Machines => "Machines",
            Self::Plugins => "Plugins",
        }
    }

    pub(super) fn index(self) -> usize {
        Self::ALL
            .iter()
            .position(|tab| *tab == self)
            .unwrap_or_default()
    }

    pub(super) fn step(self, by: usize) -> Self {
        Self::ALL[(self.index() + by) % Self::ALL.len()]
    }

    pub(super) fn hints(self) -> &'static [(&'static str, &'static str)] {
        match self {
            Self::Threads => &[
                ("Enter", "open"),
                ("n", "new"),
                ("m", "message"),
                ("s", "stop"),
                ("d", "delete"),
            ],
            Self::Projects => &[
                ("a", "add folder"),
                ("c", "copy"),
                ("p", "make primary"),
                ("l", "relocate"),
                ("x", "remove"),
            ],
            Self::Machines => &[("a", "add"), ("e", "enroll"), ("r", "revoke")],
            Self::Plugins => &[
                ("Enter", "details"),
                ("r", "reload"),
                ("f", "release"),
                ("c", "command"),
            ],
        }
    }

    /// What to show without a single row.
    pub(super) fn empty(self) -> &'static str {
        match self {
            Self::Threads => "No threads yet. Press n to start one.",
            Self::Projects => "No projects yet. Press a to add a folder.",
            Self::Machines => "Only this machine so far. Press a to add another one or a phone.",
            Self::Plugins => "The daemon runs no plugins.",
        }
    }
}

/// A row of the projects.
#[derive(Clone, Copy, Debug)]
pub(super) enum Spot<'a> {
    Project(&'a Project),
    Primary(&'a Project),
    Copy(&'a Project, &'a ProjectCopy),
    /// On its way to a machine that has none yet.
    Coming(&'a Project, &'a str),
}

impl<'a> Spot<'a> {
    pub(super) fn project(self) -> &'a Project {
        match self {
            Self::Project(project)
            | Self::Primary(project)
            | Self::Copy(project, _)
            | Self::Coming(project, _) => project,
        }
    }

    fn key(self) -> String {
        let machine = match self {
            Self::Project(_) => "",
            Self::Primary(_) => "primary",
            Self::Copy(_, copy) => &copy.machine,
            Self::Coming(_, machine) => machine,
        };
        format!("{} {machine}", self.project().id)
    }
}

pub(super) fn spots(world: &World) -> Vec<Spot<'_>> {
    world.projects.iter().flat_map(spots_of).collect()
}

fn spots_of(project: &Project) -> Vec<Spot<'_>> {
    let copies = project.copies.iter().map(|copy| Spot::Copy(project, copy));
    let has_copy = |machine: &str| project.copies.iter().any(|copy| copy.machine == *machine);
    let coming = project.copying.iter().map(|copy| copy.machine.as_str());
    let coming = coming.filter(|machine| !has_copy(machine));
    [Spot::Project(project), Spot::Primary(project)]
        .into_iter()
        .chain(copies)
        .chain(coming.map(|machine| Spot::Coming(project, machine)))
        .collect()
}

/// Names every row, so that the selection stays on its row in another list.
pub(super) fn keys(world: &World, plugins: &PluginsInfo, tab: Tab) -> Vec<String> {
    match tab {
        Tab::Threads => ids(world.threads.iter().map(|thread| &thread.id)),
        Tab::Projects => spots(world).into_iter().map(Spot::key).collect(),
        Tab::Machines => ids(world.machines.iter().map(|machine| &machine.id)),
        Tab::Plugins => ids(plugins.entries.iter().map(|entry| &entry.path)),
    }
}

fn ids<'a>(ids: impl Iterator<Item = &'a String>) -> Vec<String> {
    ids.cloned().collect()
}

pub(super) fn rows(
    world: &World,
    plugins: &PluginsInfo,
    tab: Tab,
    width: u16,
) -> Vec<Line<'static>> {
    match tab {
        Tab::Threads => {
            let now = SystemTime::now().duration_since(UNIX_EPOCH);
            let now = now.map_or(0, |now| now.as_secs());
            let threads = world.threads.iter();
            threads
                .map(|thread| thread_row(world, thread, now, width))
                .collect()
        }
        Tab::Projects => spots(world)
            .into_iter()
            .map(|spot| spot_row(world, spot, width))
            .collect(),
        Tab::Machines => machine_rows(world, width),
        Tab::Plugins => {
            let entries = plugins.entries.iter();
            entries.map(|entry| plugin_row(entry, width)).collect()
        }
    }
}

pub(super) fn is_moving(world: &World) -> bool {
    world.threads.iter().any(|thread| {
        let works = matches!(
            thread.state,
            ThreadState::Working | ThreadState::Copying { .. }
        );
        thread.is_online && works
    })
}

/// How a thread is: a mark, words and their style.
pub(super) fn state_of(thread: &Thread) -> (&'static str, String, Style) {
    let t = theme::current();
    match &thread.state {
        _ if !thread.is_online => ("○", "offline".to_owned(), t.tool_dim),
        _ if thread.is_read_only => ("✖", THREAD_MISSING.to_owned(), t.error),
        ThreadState::Copying { bytes, total } => {
            let text = format!("copying {}%", percent(*bytes, *total));
            (spinner_str(animation_elapsed_ms()), text, t.active)
        }
        ThreadState::Resting => (" ", "resting".to_owned(), t.tool_dim),
        ThreadState::Idle => match jobs_running(thread.jobs) {
            Some(jobs) => ("●", jobs, t.active),
            None => ("●", "idle".to_owned(), t.tool_dim),
        },
        ThreadState::Working => (
            spinner_str(animation_elapsed_ms()),
            "working".to_owned(),
            t.active,
        ),
        ThreadState::WaitsForPermission => ("!", "asks permission".to_owned(), t.todo_in_progress),
        ThreadState::WaitsForAnswer => ("!", "asks a question".to_owned(), t.todo_in_progress),
        ThreadState::Failed { reason } => ("✖", format!("failed: {reason}"), t.error),
    }
}

fn age(seconds: u64) -> String {
    match seconds {
        ..MINUTE => "now".to_owned(),
        MINUTE..HOUR => format!("{}m", seconds / MINUTE),
        HOUR..DAY => format!("{}h", seconds / HOUR),
        _ => format!("{}d", seconds / DAY),
    }
}

fn thread_row(world: &World, thread: &Thread, now: u64, width: u16) -> Line<'static> {
    let t = theme::current();
    let (mark, state, style) = state_of(thread);
    let (text, dim) = match thread.is_online {
        true => (t.item, t.item_desc),
        false => (t.tool_dim, t.tool_dim),
    };
    let title = match thread.title.trim() {
        "" => UNTITLED,
        title => title,
    };
    let project = thread.project.as_deref();
    let project = project.map_or("", |id| {
        world.project(id).map_or(id, |project| &project.name)
    });
    let machine = world.machine(&thread.machine);
    let (names, states) = if width < WIDE { (12, 15) } else { (24, 30) };
    row(
        vec![
            Cell::fixed(mark, style, 1),
            Cell::rest(title, text),
            Cell::fixed(project, dim, names),
            Cell::fixed(machine, dim, names),
            Cell::fixed(state, style, states),
            Cell::fixed(
                age(now.saturating_sub(thread.updated_at.0 / SECOND_MS)),
                dim,
                4,
            ),
        ],
        width,
    )
}

fn spot_row(world: &World, spot: Spot<'_>, width: u16) -> Line<'static> {
    let t = theme::current();
    let project = spot.project();
    let gone = |machine: &str| project.missing.iter().any(|missing| missing == machine);
    let news = |machine: &str| {
        let copy = project.copying.iter().find(|copy| copy.machine == machine);
        copy.map(|copy| (progress(copy), t.active))
    };
    let place = |kind: &str, machine: &str, path: String, extra: String| {
        let (state, style) = match news(machine) {
            Some(news) => news,
            None if gone(machine) => (MISSING.to_owned(), t.error),
            None => (extra, t.tool_dim),
        };
        let states = if width < WIDE { 26 } else { 44 };
        row(
            vec![
                Cell::fixed(format!("  {kind}"), t.item_desc, 9),
                Cell::fixed(world.machine(machine), t.item, 12),
                Cell::rest(path, t.item_desc),
                Cell::fixed(state, style, states),
            ],
            width,
        )
    };
    match spot {
        Spot::Project(project) => row(
            vec![
                Cell::rest(project.name.clone(), t.bold),
                Cell::fixed(project.id.clone(), t.tool_dim, 16),
            ],
            width,
        ),
        Spot::Primary(project) => place(
            "primary",
            &project.machine,
            project.path.clone(),
            String::new(),
        ),
        Spot::Copy(_, copy) => {
            let copied = if width < WIDE {
                format!("copied {}", date(copy.copied_at.0))
            } else {
                copied_from(world, copy)
            };
            place("copy", &copy.machine, copy.path.clone(), copied)
        }
        Spot::Coming(_, machine) => place("copy", machine, String::new(), String::new()),
    }
}

fn progress(Copying { bytes, total, .. }: &Copying) -> String {
    let percent = percent(*bytes, *total);
    format!("copying {percent}% of {}", format_size(*total))
}

fn copied_from(world: &World, copy: &ProjectCopy) -> String {
    let source = world.machine(&copy.from);
    format!("copied {} from {source}", date(copy.copied_at.0))
}

/// All of a folder of a project, of which its row may have room for a part only.
pub(super) fn about_folder(world: &World, selected: usize) -> Option<String> {
    let (machine, path, copied) = match *spots(world).get(selected)? {
        Spot::Primary(project) => (&project.machine, &project.path, String::new()),
        Spot::Copy(_, copy) => {
            let copied = format!(" · {}", copied_from(world, copy));
            (&copy.machine, &copy.path, copied)
        }
        Spot::Project(_) | Spot::Coming(..) => return None,
    };
    Some(format!("{}:{path}{copied}", world.machine(machine)))
}

fn machine_rows(world: &World, width: u16) -> Vec<Line<'static>> {
    let t = theme::current();
    world
        .machines
        .iter()
        .map(|node| {
            let (state, style) = match (node.answers, node.is_online) {
                (true, _) => ("this machine", t.item_desc),
                (_, true) if node.is_client => ("phone, online", t.todo_completed),
                (_, false) if node.is_client => ("phone, away", t.tool_dim),
                (_, false) if node.problem.is_some() => ("other version", t.tool_dim),
                (_, true) => ("online", t.todo_completed),
                (_, false) => ("offline", t.tool_dim),
            };
            let id = if width < WIDE {
                node.id.get(..SHORT_ID).unwrap_or(&node.id)
            } else {
                &node.id
            };
            let id_width = if width < WIDE { SHORT_ID as u16 } else { 64 };
            let name = match &node.problem {
                Some(problem) => format!("{} · {problem}", node.name),
                None => node.name.clone(),
            };
            row(
                vec![
                    Cell::rest(name, t.item),
                    Cell::fixed(state, style, 14),
                    Cell::fixed(id, t.tool_dim, id_width),
                ],
                width,
            )
        })
        .collect()
}

fn plugin_row(entry: &EntryInfo, width: u16) -> Line<'static> {
    let t = theme::current();
    let (state, style) = match entry.state {
        EntryState::Disabled => ("disabled", t.tool_dim),
        EntryState::Refused => ("refused", t.error),
        EntryState::Inactive => ("waiting", t.tool_dim),
        EntryState::Loading => ("starting", t.active),
        EntryState::Active => ("active", t.todo_completed),
        EntryState::Unloading => ("stopping", t.active),
        EntryState::Failed => ("failed", t.error),
        EntryState::Quarantined => ("quarantined", t.error),
    };
    let about = match &entry.diagnostic {
        Some(diagnostic) => (diagnostic.replace('\n', " "), t.error),
        None => (entry.package.clone(), t.tool_dim),
    };
    let names = if width < WIDE { 18 } else { 32 };
    row(
        vec![
            Cell::fixed(entry.path.clone(), t.item, names),
            Cell::fixed(state, style, 11),
            Cell::rest(about.0, about.1),
        ],
        width,
    )
}
