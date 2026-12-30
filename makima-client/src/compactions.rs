//! How the compactions of each agent go, for a screen with
//! [milestones](crate::Screen::has_milestones), which has a row for each.
//!
//! ```text
//! began ---> runs -- its record, or told that it is over --> done
//!              +---- told so, stopped, or the agent rests after a lost link --> failed
//! ```
//!
//! The record and the event of the end come in any order, and somebody who was away gets only the
//! record. So each says what the other one did not.

use std::collections::BTreeMap;

use crate::view::{Milestone, ToolState};

const COMPLETED: &str = "completed";
const PREFIX: &str = "compaction-";

struct Compaction {
    state: ToolState,
    strategy: Option<String>,
    before: Option<u32>,
    after: Option<u32>,
    summary: String,
    error: Option<String>,
}

/// The last one of an agent.
struct Newest {
    call: String,
    is_recorded: bool,
    /// An event said how it ended.
    is_told: bool,
    /// The link was gone while it ran.
    is_doubtful: bool,
}

/// How one ended, as the event has it.
pub(crate) struct Told<'a> {
    pub(crate) status: &'a str,
    pub(crate) after: Option<u32>,
    pub(crate) summary: Option<&'a str>,
    pub(crate) error: Option<&'a str>,
}

/// A row that is not as it was.
#[derive(Debug, Eq, PartialEq)]
pub(crate) enum Row {
    New(String),
    Known(String),
}

#[derive(Default)]
pub(crate) struct Compactions {
    all: BTreeMap<String, Compaction>,
    newest: BTreeMap<String, Newest>,
}

impl Compactions {
    fn add(&mut self, agent: &str, compaction: Compaction) -> (String, &mut Newest) {
        let call = format!("{PREFIX}{}", self.all.len());
        self.all.insert(call.clone(), compaction);
        let newest = Newest {
            call: call.clone(),
            is_recorded: false,
            is_told: false,
            is_doubtful: false,
        };
        let place = self.newest.entry(agent.to_owned());
        (call, place.insert_entry(newest).into_mut())
    }

    /// Gives the row for it.
    pub(crate) fn began(&mut self, agent: &str, strategy: &str, before: u32) -> String {
        let compaction = Compaction {
            state: ToolState::Running,
            strategy: Some(strategy.to_owned()),
            before: Some(before),
            ..Compaction::ended(ToolState::Running)
        };
        self.add(agent, compaction).0
    }

    /// It is in the journal, so it worked.
    pub(crate) fn recorded(&mut self, agent: &str, summary: String) -> Row {
        let newest = self.newest.get_mut(agent).filter(|it| !it.is_recorded);
        if let Some(newest) = newest
            && let Some(known) = self.all.get_mut(&newest.call)
        {
            newest.is_recorded = true;
            known.state = ToolState::Done;
            known.error = None;
            if known.summary.is_empty() {
                known.summary = summary;
            }
            return Row::Known(newest.call.clone());
        }
        let compaction = Compaction {
            summary,
            ..Compaction::ended(ToolState::Done)
        };
        let (call, newest) = self.add(agent, compaction);
        newest.is_recorded = true;
        Row::New(call)
    }

    pub(crate) fn told(&mut self, agent: &str, told: &Told<'_>) -> Option<Row> {
        let has_worked = told.status == COMPLETED;
        let newest = self.newest.get_mut(agent);
        let newest = newest.filter(|it| !it.is_told && (has_worked || !it.is_recorded));
        let row = match newest {
            Some(newest) => {
                newest.is_told = true;
                Row::Known(newest.call.clone())
            }
            // The record adds it.
            None if has_worked => return None,
            None => {
                let failed = Compaction::ended(ToolState::Failed);
                let (call, newest) = self.add(agent, failed);
                newest.is_told = true;
                Row::New(call)
            }
        };
        let (Row::New(call) | Row::Known(call)) = &row;
        let known = self.all.get_mut(call)?;
        known.state = match has_worked {
            true => ToolState::Done,
            false => ToolState::Failed,
        };
        known.after = told.after;
        known.error = told.error.map(str::to_owned);
        if let Some(summary) = told.summary {
            summary.clone_into(&mut known.summary);
        }
        Some(row)
    }

    /// The user stopped the agent. If the worker says something else of it, that counts.
    pub(crate) fn stopped(&mut self, agent: &str) -> Option<String> {
        let call = &self.newest.get(agent)?.call;
        let known = self.all.get_mut(call)?;
        let does_run = known.state == ToolState::Running;
        does_run.then(|| {
            known.state = ToolState::Failed;
            call.clone()
        })
    }

    /// The link is gone, and maybe nobody says how those end that run.
    pub(crate) fn lost(&mut self) {
        for newest in self.newest.values_mut() {
            newest.is_doubtful = true;
        }
    }

    /// The agent does nothing now.
    pub(crate) fn rests(&mut self, agent: &str) -> Option<String> {
        self.newest.get(agent).filter(|it| it.is_doubtful)?;
        self.stopped(agent)
    }

    /// Of a row that was given before.
    pub(crate) fn milestone(&self, call: &str) -> Milestone {
        let known = &self.all[call];
        Milestone::Compaction {
            call: call.to_owned(),
            state: known.state,
            strategy: known.strategy.clone(),
            before: known.before,
            after: known.after,
            summary: known.summary.clone(),
            error: known.error.clone(),
        }
    }
}

impl Compaction {
    fn ended(state: ToolState) -> Self {
        Self {
            state,
            strategy: None,
            before: None,
            after: None,
            summary: String::new(),
            error: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::*;

    const AGENT: &str = "agent";
    const STRATEGY: &str = "summary";
    const SUMMARY: &str = "all of it";
    const REASON: &str = "on holiday";

    #[derive(Clone, Copy)]
    enum Step {
        Began,
        Recorded,
        Worked,
        Failed,
        Stopped,
        Lost,
        Rests,
    }

    use Step::{Began, Failed, Lost, Recorded, Rests, Stopped, Worked};

    /// The rows after `steps`, each with its state and the reason that it failed for.
    fn rows(steps: &[Step]) -> (Compactions, Vec<(ToolState, Option<String>)>) {
        let mut compactions = Compactions::default();
        for step in steps {
            match step {
                Began => drop(compactions.began(AGENT, STRATEGY, 9)),
                Recorded => drop(compactions.recorded(AGENT, SUMMARY.to_owned())),
                Worked => drop(compactions.told(
                    AGENT,
                    &Told {
                        status: COMPLETED,
                        after: Some(3),
                        summary: Some(SUMMARY),
                        error: None,
                    },
                )),
                Failed => drop(compactions.told(
                    AGENT,
                    &Told {
                        status: "failed",
                        after: None,
                        summary: None,
                        error: Some(REASON),
                    },
                )),
                Stopped => drop(compactions.stopped(AGENT)),
                Lost => compactions.lost(),
                Rests => drop(compactions.rests(AGENT)),
            }
        }
        let rows = compactions.all.values();
        let rows = rows.map(|it| (it.state, it.error.clone())).collect();
        (compactions, rows)
    }

    #[test_case(&[Began], &[ToolState::Running] ; "it_runs")]
    #[test_case(&[Began, Rests], &[ToolState::Running] ; "the_agent_rests_before_the_end_is_told")]
    #[test_case(&[Began, Recorded, Worked], &[ToolState::Done] ; "a_record_and_then_the_event")]
    #[test_case(&[Began, Worked, Recorded], &[ToolState::Done] ; "an_event_and_then_the_record")]
    #[test_case(&[Recorded, Recorded], &[ToolState::Done, ToolState::Done] ; "two_in_a_replay")]
    #[test_case(&[Began, Lost, Recorded, Rests], &[ToolState::Done] ; "it_worked_without_a_link")]
    #[test_case(&[Began, Lost, Rests], &[ToolState::Failed] ; "it_failed_without_a_link")]
    #[test_case(&[Began, Lost, Worked], &[ToolState::Done] ; "it_went_on_after_a_lost_link")]
    #[test_case(&[Began, Stopped, Recorded, Worked], &[ToolState::Done] ; "a_stop_that_came_too_late")]
    #[test_case(&[Recorded, Began, Stopped], &[ToolState::Done, ToolState::Failed] ; "the_second_one_is_stopped")]
    #[test_case(&[Worked], &[] ; "the_record_adds_it")]
    fn each_has_one_row(steps: &[Step], expected: &[ToolState]) {
        let (_, rows) = rows(steps);
        let expected: Vec<_> = expected.iter().map(|state| (*state, None)).collect();
        assert_eq!(rows, expected);
    }

    #[test_case(&[Began, Failed], 0 ; "the_one_that_ran")]
    #[test_case(&[Began, Stopped, Failed], 0 ; "after_a_stop")]
    #[test_case(&[Failed], 0 ; "one_that_never_began")]
    #[test_case(&[Recorded, Failed], 1 ; "not_the_one_before")]
    #[test_case(&[Began, Worked, Recorded, Failed], 1 ; "not_one_that_worked")]
    fn a_failure_says_why(steps: &[Step], row: usize) {
        let (_, rows) = rows(steps);
        assert_eq!(rows.len(), row + 1);
        assert_eq!(rows[row], (ToolState::Failed, Some(REASON.to_owned())));
    }

    #[test]
    fn a_row_has_what_both_say() {
        let (compactions, _) = rows(&[Began, Recorded, Worked]);
        let expected = Milestone::Compaction {
            call: format!("{PREFIX}0"),
            state: ToolState::Done,
            strategy: Some(STRATEGY.to_owned()),
            before: Some(9),
            after: Some(3),
            summary: SUMMARY.to_owned(),
            error: None,
        };
        assert_eq!(compactions.milestone(&format!("{PREFIX}0")), expected);
    }
}
