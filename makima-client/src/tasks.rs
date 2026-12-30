//! What every agent does, and what runs in the background, for a list of them.
//!
//! In: the journal, and which agents work. Out: [`SessionPart::Tasks`], as long as the screen has that
//! list. Agents that work come first, the newest before the others, each before those that it
//! started. While the list is there nothing in it changes its place, so that the user chooses what
//! they see.

use crate::{
    calls::Calls,
    journal::{Journal, Running},
    live::Lives,
    setup::Setups,
    view::{SessionPart, Task},
};

/// A call that went on in the background since the session is open.
struct Background {
    call: String,
    agent: String,
    began: String,
    /// Once it is over.
    has_failed: Option<bool>,
}

#[derive(Default)]
pub(crate) struct Tasks {
    is_shown: bool,
    background: Vec<Background>,
    /// What the screen has.
    told: Vec<Task>,
}

/// What a session knows of its agents.
#[derive(Clone, Copy)]
pub(crate) struct Known<'a> {
    pub(crate) journal: &'a Journal,
    pub(crate) calls: &'a Calls,
    pub(crate) lives: &'a Lives,
    pub(crate) setups: &'a Setups,
}

impl Task {
    fn is_same(&self, other: &Self) -> bool {
        (&self.agent, &self.call) == (&other.agent, &other.call)
    }
}

impl Tasks {
    pub(crate) fn wanted(&mut self, is_shown: bool) {
        self.is_shown = is_shown;
        self.told.clear();
    }

    /// Also while nobody looks: how one ends is not in the journal for long.
    fn follow(&mut self, journal: &Journal) {
        for Running { id, call, agent } in journal.running_jobs() {
            match self.background.iter_mut().find(|it| it.call == call) {
                Some(known) => known.has_failed = None,
                None => self.background.push(Background {
                    call: call.to_owned(),
                    agent: agent.to_owned(),
                    began: id.to_owned(),
                    has_failed: None,
                }),
            }
        }
        let over = self.background.iter_mut();
        for over in over.filter(|it| it.has_failed.is_none() && !journal.is_job(&it.call)) {
            let outcome = journal.outcome(&over.call);
            over.has_failed = Some(outcome.is_some_and(|outcome| outcome.is_error));
        }
    }

    pub(crate) fn show(&mut self, known: Known<'_>, parts: &mut Vec<SessionPart>) {
        self.follow(known.journal);
        if !self.is_shown {
            return;
        }
        let now = placed(&self.told, self.all(known));
        if now != self.told {
            self.told.clone_from(&now);
            parts.push(SessionPart::Tasks(now));
        }
    }

    fn all(&self, known: Known<'_>) -> Vec<Task> {
        let Known {
            journal,
            calls,
            lives,
            setups,
        } = known;
        let agents = journal.agents().into_iter().map(|agent| {
            let is_main = journal.root() == Some(&agent.id);
            Task {
                call: None,
                name: match agent.name.is_empty() && !is_main {
                    true => agent.id.clone(),
                    false => agent.name,
                },
                depth: 0,
                is_over: (!is_main).then(|| !lives.is_working(&agent.id)),
                has_failed: false,
                last: calls.last_said(journal, &agent.id).unwrap_or_default(),
                context_size: setups.size(journal, &agent.id),
                began: journal.last_turn(&agent.id).map(str::to_owned),
                agent: agent.id,
            }
        });
        let mut all: Vec<Task> = agents.collect();
        let first = all.len().min(1);
        all[first..].sort_by(|one, other| {
            let by_age = || other.began.cmp(&one.began);
            one.is_over.cmp(&other.is_over).then_with(by_age)
        });
        all.extend(self.background.iter().map(|it| Task {
            agent: it.agent.clone(),
            call: Some(it.call.clone()),
            name: calls.title(journal, &it.agent, &it.call),
            depth: 0,
            is_over: Some(it.has_failed.is_some()),
            has_failed: it.has_failed == Some(true),
            last: String::new(),
            context_size: 0,
            began: Some(it.began.clone()),
        }));
        let parent = |task: &Task| match task.call {
            Some(_) => Some(task.agent.clone()),
            None => journal.parent(&task.agent).map(str::to_owned),
        };
        let parents = all.iter().map(parent).collect::<Vec<_>>();
        below_their_parents(all.into_iter().zip(parents).collect())
    }
}

/// Each behind the one that it goes back to, and those without one as they are.
fn below_their_parents(mut left: Vec<(Task, Option<String>)>) -> Vec<Task> {
    let mut ordered: Vec<Task> = Vec::with_capacity(left.len());
    // Whose children come next, the innermost last.
    let mut above: Vec<String> = Vec::new();
    while !left.is_empty() {
        let next = match above.last() {
            Some(agent) => {
                let child = |(_, parent): &(Task, Option<String>)| parent.as_ref() == Some(agent);
                let Some(next) = left.iter().position(child) else {
                    above.pop();
                    continue;
                };
                next
            }
            None => {
                let is_known = |parent: &String| {
                    let mut left = left.iter();
                    left.any(|(task, _)| task.call.is_none() && task.agent == *parent)
                };
                let is_first =
                    |(_, parent): &(Task, Option<String>)| !parent.as_ref().is_some_and(is_known);
                left.iter().position(is_first).unwrap_or_default()
            }
        };
        let (mut task, _) = left.remove(next);
        task.depth = u32::try_from(above.len()).unwrap_or(u32::MAX);
        if task.call.is_none() {
            above.push(task.agent.clone());
        }
        ordered.push(task);
    }
    ordered
}

/// `now` in the order that the screen has. What is new goes behind the one before it.
fn placed(told: &[Task], now: Vec<Task>) -> Vec<Task> {
    let (known, new): (Vec<_>, Vec<_>) = now
        .iter()
        .enumerate()
        .partition(|(_, task)| told.iter().any(|it| it.is_same(task)));
    let mut placed: Vec<&Task> = Vec::with_capacity(now.len());
    for told in told {
        let still = known.iter().find(|(_, task)| task.is_same(told));
        placed.extend(still.map(|(_, task)| *task));
    }
    for (at, task) in new {
        let before = now[..at].last();
        let place = before.and_then(|before| placed.iter().position(|it| it.is_same(before)));
        placed.insert(place.map_or(placed.len(), |place| place + 1), task);
    }
    placed.into_iter().cloned().collect()
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};
    use test_case::test_case;

    use super::*;
    use crate::out::Out;

    const MAIN: &str = "main";
    const PREVIEW: &str = "found nothing";

    struct Seen {
        journal: Journal,
        lives: Lives,
        tasks: Tasks,
        shown: Vec<Task>,
    }

    impl Seen {
        fn new() -> Self {
            let mut seen = Self {
                journal: Journal::default(),
                lives: Lives::default(),
                tasks: Tasks::default(),
                shown: Vec::new(),
            };
            seen.record(&json!({ "t": "agent", "d": { "id": MAIN } }));
            seen.says(MAIN);
            seen.tasks.wanted(true);
            seen
        }

        fn record(&mut self, record: &Value) {
            self.journal.read(&mut Out::default(), &record.to_string());
        }

        fn says(&mut self, agent: &str) {
            let content = json!([{ "type": "text", "text": PREVIEW }]);
            self.record(&json!({ "t": "msg", "id": agent, "agent": agent,
                "d": { "role": "assistant", "content": content } }));
        }

        fn change(&mut self, agent: &str, change: &Value) {
            self.record(&json!({ "t": "state", "d": { "agent": agent, "change": change } }));
        }

        /// `turn` says when it began.
        fn starts(&mut self, agent: &str, parent: &str, turn: &str) {
            self.record(&json!({ "t": "agent", "d": { "id": agent, "parent": parent } }));
            self.says(agent);
            self.change(agent, &json!({ "kind": "admitted", "turn": turn }));
            self.lives.stands(agent, false);
        }

        fn show(&mut self) -> bool {
            let mut parts = Vec::new();
            let known = Known {
                journal: &self.journal,
                calls: &Calls::new(true, true),
                lives: &self.lives,
                setups: &Setups::new(true),
            };
            self.tasks.show(known, &mut parts);
            match parts.pop() {
                Some(SessionPart::Tasks(tasks)) => self.shown = tasks,
                Some(other) => panic!("{other:?}"),
                None => return false,
            }
            true
        }

        /// One word for each, with a dot for each step below the main one.
        fn rows(&mut self) -> Vec<String> {
            self.show();
            let rows = self.shown.iter().map(|task| {
                let end = match (task.is_over, task.has_failed) {
                    (_, true) => " failed",
                    (Some(true), _) => " over",
                    _ => "",
                };
                format!("{}{}{end}", ".".repeat(task.depth as usize), task.name)
            });
            rows.collect()
        }
    }

    #[test]
    fn who_works_is_first_and_then_the_newest_each_behind_whom_it_goes_back_to() {
        let mut seen = Seen::new();
        seen.starts("old", MAIN, "1");
        seen.starts("deeper", "old", "2");
        seen.starts("over", MAIN, "3");
        seen.starts("new", MAIN, "4");
        seen.lives.stands("over", true);
        assert_eq!(seen.rows(), ["", ".new", ".old", "..deeper", ".over over"]);
        assert_eq!(seen.shown[1].last, PREVIEW);
        assert!(!seen.show(), "nothing changed");
    }

    /// The row below the cursor must not be another one all of a sudden.
    #[test]
    fn nothing_changes_its_place_while_it_is_looked_at() {
        let mut seen = Seen::new();
        seen.starts("a", MAIN, "1");
        seen.starts("b", MAIN, "2");
        assert_eq!(seen.rows(), ["", ".b", ".a"]);
        seen.lives.stands("b", true);
        seen.starts("c", MAIN, "3");
        assert_eq!(seen.rows(), ["", ".c", ".b over", ".a"]);
        seen.tasks.wanted(false);
        assert!(!seen.show());
        seen.tasks.wanted(true);
        assert_eq!(seen.rows(), ["", ".c", ".a", ".b over"]);
    }

    #[test_case("finished", ".make over" ; "it_worked")]
    #[test_case("lost", ".make failed" ; "it_failed")]
    fn a_call_in_the_background_stays_in_the_list(status: &str, expected: &str) {
        let mut seen = Seen::new();
        let call = json!({ "type": "tool_use", "id": "c1", "name": "bash", "input": { "command": "make" } });
        seen.record(&json!({ "t": "msg", "id": "m", "agent": MAIN,
            "d": { "role": "assistant", "content": [call] } }));
        let moved =
            json!({ "kind": "background_call", "id": "job", "call": { "tool_use_id": "c1" } });
        seen.change(MAIN, &moved);
        seen.tasks.wanted(false);
        assert!(!seen.show());
        let result = json!({ "kind": "background_call", "id": "job",
            "result": { "status": status, "text": "" } });
        seen.change(MAIN, &result);
        seen.tasks.wanted(true);
        assert_eq!(seen.rows(), ["", expected]);
        assert_eq!(seen.shown[1].call.as_deref(), Some("c1"));
    }

    #[test]
    fn an_agent_whose_parent_nobody_knows_is_shown_too() {
        let mut seen = Seen::new();
        seen.starts("lost", "nobody", "1");
        assert_eq!(seen.rows(), ["", "lost"]);
    }
}
