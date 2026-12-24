//! A report as JSON, in the shape and with the names of `ccusage`'s reports
//! on a single source, so that scripts for those can read it.

use std::collections::BTreeSet;

use jiff::Timestamp;
use makima_domain::{ModelId, TokenTotals};
use serde::Serialize;
use serde_json::{Map, Value, json};

use super::query::Period;
use super::report::{Cost, Label, Report, Row, Tally, Usage};

const MONTH: &str = "%Y-%m";

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Tokens {
    input_tokens: u64,
    output_tokens: u64,
    cache_creation_tokens: u64,
    cache_read_tokens: u64,
}

impl From<TokenTotals> for Tokens {
    fn from(tokens: TokenTotals) -> Self {
        Self {
            input_tokens: tokens.input,
            output_tokens: tokens.output,
            cache_creation_tokens: tokens.cache_creation,
            cache_read_tokens: tokens.cache_read,
        }
    }
}

/// What the amount next to it is made of; both are left out when false.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Pricing {
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    estimated_pricing: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    missing_pricing: bool,
}

impl From<Cost> for Pricing {
    fn from(cost: Cost) -> Self {
        Self {
            estimated_pricing: cost.estimated.is_some(),
            missing_pricing: cost.is_incomplete,
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Breakdown<'a> {
    model_name: &'a str,
    provider: &'a str,
    #[serde(flatten)]
    tokens: Tokens,
    #[serde(flatten)]
    cost: Option<ModelCost>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ModelCost {
    cost: Option<f64>,
    /// The recorded part of `cost`.
    #[serde(skip_serializing_if = "Option::is_none")]
    stored_cost: Option<f64>,
    #[serde(flatten)]
    pricing: Pricing,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Total {
    #[serde(flatten)]
    tokens: Tokens,
    total_tokens: u64,
    #[serde(flatten)]
    cost: Option<TotalCost>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct TotalCost {
    total_cost: Option<f64>,
    #[serde(flatten)]
    pricing: Pricing,
}

impl Total {
    fn new(usage: &Usage, show_cost: bool) -> Self {
        let nothing = (usage.tokens == TokenTotals::default()).then_some(0.0);
        Self {
            tokens: usage.tokens.into(),
            total_tokens: usage.tokens.total(),
            cost: show_cost.then(|| TotalCost {
                total_cost: usage.cost.total().or(nothing),
                pricing: usage.cost.into(),
            }),
        }
    }
}

/// {single} prints the one session it was asked for, without a list around it.
pub fn render(report: &Report, by_project: bool, single: bool, show_cost: bool) -> Value {
    let row = |project: Option<&str>, row: &Row| {
        let mut fields = label(report.period, &row.label);
        if let Some(project) = project {
            fields.insert("project".to_owned(), project.into());
        }
        extend(&mut fields, &Total::new(&row.tally.usage, show_cost));
        extend(&mut fields, &models(&row.tally, show_cost));
        Value::Object(fields)
    };
    let sections = report.sections.iter();
    if by_project {
        let projects: Map<String, Value> = sections
            .filter_map(|section| {
                let project = section.project.as_deref()?;
                let rows = section.rows.iter().map(|r| row(Some(project), r)).collect();
                Some((project.to_owned(), rows))
            })
            .collect();
        return json!({ "projects": projects, "totals": totals(report, show_cost) });
    }
    let mut rows = sections.flat_map(|section| section.rows.iter().map(|r| row(None, r)));
    if single && let Some(session) = rows.next() {
        return session;
    }
    let name = match report.period {
        Period::Day => "daily",
        Period::Week(_) => "weekly",
        Period::Month => "monthly",
        Period::Session => "sessions",
    };
    json!({ name: rows.collect::<Vec<_>>(), "totals": totals(report, show_cost) })
}

fn extend(fields: &mut Map<String, Value>, more: &impl Serialize) {
    if let Ok(Value::Object(more)) = serde_json::to_value(more) {
        fields.extend(more);
    }
}

fn label(period: Period, label: &Label) -> Map<String, Value> {
    let fields = match label {
        Label::Start(start) => match period {
            Period::Week(_) => json!({ "week": start.to_string() }),
            Period::Month => json!({ "month": start.strftime(MONTH).to_string() }),
            Period::Day | Period::Session => json!({ "date": start.to_string() }),
        },
        Label::Session {
            id,
            title,
            cwd,
            first_ms,
            last_ms,
        } => json!({
            "sessionId": id,
            "title": title,
            "projectPath": cwd,
            "firstActivity": timestamp(*first_ms),
            "lastActivity": timestamp(*last_ms),
        }),
    };
    match fields {
        Value::Object(fields) => fields,
        _ => Map::new(),
    }
}

fn timestamp(at_ms: u64) -> Option<String> {
    let at = Timestamp::from_millisecond(i64::try_from(at_ms).ok()?).ok()?;
    Some(format!("{at:.3}"))
}

fn models(tally: &Tally, show_cost: bool) -> Value {
    let used: BTreeSet<&str> = tally.by_model.keys().map(|model| &*model.id).collect();
    let breakdowns = tally
        .breakdown()
        .into_iter()
        .map(|(model, usage)| Breakdown {
            model_name: &model.id,
            provider: &model.provider,
            tokens: usage.tokens.into(),
            cost: show_cost.then(|| ModelCost {
                cost: usage.cost.total(),
                stored_cost: usage.cost.recorded,
                pricing: usage.cost.into(),
            }),
        });
    json!({ "modelsUsed": used, "modelBreakdowns": breakdowns.collect::<Vec<_>>() })
}

fn totals(report: &Report, show_cost: bool) -> Value {
    let mut fields = Map::new();
    extend(&mut fields, &Total::new(&report.total.usage, show_cost));
    if show_cost {
        let names = |models: Vec<&ModelId>| -> BTreeSet<String> {
            models
                .into_iter()
                .map(|model| model.id.to_string())
                .collect()
        };
        let lists = [
            (
                "estimatedModels",
                names(report.models_where(|cost| cost.estimated.is_some())),
            ),
            (
                "unpricedModels",
                names(report.models_where(|cost| cost.is_incomplete)),
            ),
        ];
        for (name, models) in lists {
            if !models.is_empty() {
                fields.insert(name.to_owned(), json!(models));
            }
        }
    }
    Value::Object(fields)
}
