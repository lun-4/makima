//! Adds up what sessions spent into the rows of a report.

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};
use std::ops::AddAssign;

use jiff::civil::Date;
use makima_domain::id::MakimaId;
use makima_domain::{ModelId, TokenTotals, add_cost};
use makima_providers::CostEstimate;
use makima_storage::spending::{SessionSpending, Spend, SpendCost, Spending};

use super::args::Order;
use super::query::{Period, Query};

/// Money, kept apart by where the amount comes from.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Cost {
    pub recorded: Option<f64>,
    pub estimated: Option<f64>,
    /// Some usage has no price at all.
    pub is_incomplete: bool,
}

impl Cost {
    /// `None` when no part of it is known.
    pub fn total(&self) -> Option<f64> {
        let mut total = self.recorded;
        add_cost(&mut total, self.estimated);
        total
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Usage {
    pub tokens: TokenTotals,
    pub cost: Cost,
}

impl AddAssign for Usage {
    fn add_assign(&mut self, rhs: Self) {
        self.tokens += rhs.tokens;
        add_cost(&mut self.cost.recorded, rhs.cost.recorded);
        add_cost(&mut self.cost.estimated, rhs.cost.estimated);
        self.cost.is_incomplete |= rhs.cost.is_incomplete;
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Tally {
    pub usage: Usage,
    pub by_model: BTreeMap<ModelId, Usage>,
}

impl Tally {
    fn add(&mut self, model: &ModelId, usage: Usage) {
        self.usage += usage;
        match self.by_model.get_mut(model) {
            Some(total) => *total += usage,
            None => drop(self.by_model.insert(model.clone(), usage)),
        }
    }
}

/// By cost, where an unknown one counts as the lowest, and then by tokens,
/// which also decide in a report without costs.
fn compare(a: &Usage, b: &Usage, show_cost: bool) -> Ordering {
    let tokens = a.tokens.total().cmp(&b.tokens.total());
    if !show_cost {
        return tokens;
    }
    let known = |usage: &Usage| usage.cost.total().unwrap_or(f64::NEG_INFINITY);
    known(a).total_cmp(&known(b)).then(tokens)
}

#[derive(Debug, Clone, PartialEq)]
pub enum Label {
    /// The first day of a period.
    Start(Date),
    Session {
        id: MakimaId,
        title: String,
        cwd: String,
        first_ms: u64,
        last_ms: u64,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub struct Row {
    pub label: Label,
    pub tally: Tally,
}

/// The rows of one project directory, or of all of them.
#[derive(Debug, Clone, PartialEq)]
pub struct Section {
    pub project: Option<String>,
    pub rows: Vec<Row>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Report {
    pub period: Period,
    pub show_cost: bool,
    pub sections: Vec<Section>,
    pub total: Tally,
}

impl Report {
    /// {estimate} gives the rates of a model whose usage has no recorded cost.
    pub fn new(
        spending: &Spending,
        query: &Query,
        estimate: impl Fn(&ModelId) -> Option<CostEstimate>,
    ) -> Self {
        let mut estimates = HashMap::new();
        let mut periods: BTreeMap<(Option<&str>, Date), Tally> = BTreeMap::new();
        let mut sessions = Vec::new();
        let mut total = Tally::default();
        for session in &spending.sessions {
            if !query.includes_session(session) {
                continue;
            }
            for spend in &session.spends {
                if !matches!(spend.cost, SpendCost::Recorded(_))
                    && !estimates.contains_key(&spend.model)
                {
                    estimates.insert(spend.model.clone(), estimate(&spend.model));
                }
            }
            let mut tally = Tally::default();
            let mut active: Option<(u64, u64)> = None;
            for (spend, cost) in session.spends.iter().zip(costs(session, &estimates)) {
                let date = query.date(spend.at_ms);
                if !query.includes(&spend.model, date) {
                    continue;
                }
                let usage = Usage {
                    tokens: spend.tokens,
                    cost,
                };
                total.add(&spend.model, usage);
                if query.period == Period::Session {
                    tally.add(&spend.model, usage);
                    let (first, last) = active.unwrap_or((spend.at_ms, spend.at_ms));
                    active = Some((first.min(spend.at_ms), last.max(spend.at_ms)));
                } else {
                    let project = query.by_project.then_some(session.cwd.as_str());
                    let start = query.period.start(date);
                    let row = periods.entry((project, start)).or_default();
                    row.add(&spend.model, usage);
                }
            }
            if let Some((first_ms, last_ms)) = active {
                sessions.push(Row {
                    label: Label::Session {
                        id: session.id,
                        title: session.title.clone(),
                        cwd: session.cwd.clone(),
                        first_ms,
                        last_ms,
                    },
                    tally,
                });
            }
        }
        let sections = if query.period == Period::Session {
            sort_sessions(&mut sessions, query);
            vec![Section {
                project: None,
                rows: sessions,
            }]
        } else {
            sections(periods, query.order)
        };
        Self {
            period: query.period,
            show_cost: query.show_cost,
            sections: sections
                .into_iter()
                .filter(|section| !section.rows.is_empty())
                .collect(),
            total,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.sections.is_empty()
    }

    /// The models of {tally}, the most expensive or most used first.
    pub fn breakdown<'a>(&self, tally: &'a Tally) -> Vec<(&'a ModelId, &'a Usage)> {
        let mut models: Vec<_> = tally.by_model.iter().collect();
        models.sort_by(|(_, a), (_, b)| compare(b, a, self.show_cost));
        models
    }

    /// The models of the report for whose usage {picks} holds.
    pub fn models_where(&self, picks: impl Fn(&Cost) -> bool) -> Vec<&ModelId> {
        let models = self.total.by_model.iter();
        models
            .filter(|(_, usage)| picks(&usage.cost))
            .map(|(model, _)| model)
            .collect()
    }
}

fn sections(periods: BTreeMap<(Option<&str>, Date), Tally>, order: Order) -> Vec<Section> {
    let mut sections: Vec<Section> = Vec::new();
    for ((project, start), tally) in periods {
        let row = Row {
            label: Label::Start(start),
            tally,
        };
        match sections.last_mut() {
            Some(section) if section.project.as_deref() == project => section.rows.push(row),
            _ => sections.push(Section {
                project: project.map(str::to_owned),
                rows: vec![row],
            }),
        }
    }
    if order == Order::Desc {
        for section in &mut sections {
            section.rows.reverse();
        }
    }
    sections
}

/// Equal sessions keep the order of their ids, whatever the order is.
fn sort_sessions(sessions: &mut [Row], query: &Query) {
    let id = |row: &Row| match &row.label {
        Label::Session { id, .. } => Some(*id),
        Label::Start(_) => None,
    };
    sessions.sort_by(|a, b| {
        let by_usage = compare(&a.tally.usage, &b.tally.usage, query.show_cost);
        let by_usage = match query.order {
            Order::Asc => by_usage,
            Order::Desc => by_usage.reverse(),
        };
        by_usage.then_with(|| id(a).cmp(&id(b)))
    });
}

/// The cost of each spend of {session}. A settled price is split by what the
/// spends it covers would cost now, or by their tokens where no rates are
/// known.
fn costs(
    session: &SessionSpending,
    estimates: &HashMap<ModelId, Option<CostEstimate>>,
) -> Vec<Cost> {
    let estimated = |spend: &Spend| {
        let estimate = estimates.get(&spend.model)?.as_ref()?;
        Some(estimate.of(spend.tokens))
    };
    let weights = |spend: &Spend| {
        let tokens = spend.tokens.total() as f64;
        (estimated(spend).unwrap_or_default(), tokens)
    };
    let mut wholes = vec![(0.0, 0.0); session.settlements.len()];
    for spend in &session.spends {
        if let SpendCost::Settled(index) = spend.cost {
            let (cost, tokens) = weights(spend);
            wholes[index].0 += cost;
            wholes[index].1 += tokens;
        }
    }
    let cost = |spend: &Spend| match spend.cost {
        SpendCost::Recorded(cost) => Cost {
            recorded: Some(cost),
            ..Cost::default()
        },
        SpendCost::Settled(index) => {
            let share = match (weights(spend), wholes[index]) {
                ((cost, _), (whole, _)) if whole > 0.0 => cost / whole,
                ((_, tokens), (_, whole)) => tokens / whole,
            };
            Cost {
                recorded: Some(session.settlements[index] * share),
                ..Cost::default()
            }
        }
        SpendCost::Unrecorded => {
            let estimated = estimated(spend);
            Cost {
                estimated,
                is_incomplete: estimated.is_none(),
                ..Cost::default()
            }
        }
    };
    session.spends.iter().map(cost).collect()
}
