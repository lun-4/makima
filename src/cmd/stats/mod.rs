//! `makima stats`: what the stored sessions used and cost, in the form of
//! `ccusage`'s reports. It reads the store and changes nothing.

mod args;
mod json;
mod query;
mod report;
mod table;

use std::env;
use std::io::{self, IsTerminal};

use color_eyre::Result;
use color_eyre::eyre::Context;
use crossterm::terminal;
use jiff::Timestamp;
use jiff::tz::TimeZone;
use makima_domain::ModelId;
use makima_providers::CostEstimate;
use makima_storage::{StateDir, paths};

pub use self::args::StatsArgs;
use self::query::Query;
use self::report::Report;
use self::table::TableOptions;
use super::startup_cwd;
use super::subcmd::{price_host, print_lines};
use crate::cli::Cli;
use crate::storage_setup::{read_spending, write_warnings};

const NO_COLOR_ENV: &str = "NO_COLOR";
const NO_USAGE: &str = "No usage yet.";
const NO_MATCH: &str = "No usage matches these options.";
const UNKNOWN_ZONE_WARNING: &str = "cannot tell the local time zone, so days are in UTC";
const PRICES_WARNING: &str = "cannot load prices, so no cost is estimated";
const ESTIMATED_NOTE: &str = "~ estimates what was not recorded, at the API prices of today, for";
const UNPRICED_NOTE: &str = "no price is known, so no cost is counted, for";

pub fn run(cli: &Cli, args: StatsArgs) -> Result<()> {
    let selection = cli.storage_selection()?;
    let options = args.options.clone();
    let cwd = startup_cwd()?;
    let mut warnings = Vec::new();
    let zone = options.timezone.clone().unwrap_or_else(|| {
        TimeZone::try_system().unwrap_or_else(|error| {
            warnings.push(format!("{UNKNOWN_ZONE_WARNING}: {error}"));
            TimeZone::UTC
        })
    });
    let query = Query::new(args, zone, Timestamp::now(), &cwd)?;

    let state_dir = StateDir::locate().context("find the state directory")?;
    let (spending, store_warnings) = read_spending(&selection, &state_dir)?;
    warnings.extend(store_warnings);
    write_warnings(&warnings, &mut io::stderr())?;
    let has_usage = spending
        .sessions
        .iter()
        .any(|session| !session.spends.is_empty());
    if has_usage {
        query.check_names(&spending)?;
    }

    let prices = query
        .needs_estimates(&spending)
        .then(|| price_host(&cwd, cli.no_plugins, cli.no_jit))
        .transpose()
        .or_else(|error| {
            let reason = format!("{error:#}");
            let reason = reason.lines().next().unwrap_or_default();
            write_warnings(&[format!("{PRICES_WARNING}: {reason}")], &mut io::stderr())?;
            io::Result::Ok(None)
        })?;
    let estimate = |model: &ModelId| -> Option<CostEstimate> {
        let (_host, providers) = prices.as_ref()?;
        providers.cost_estimate(model)
    };
    let report = Report::new(&spending, &query, estimate);

    let mut stdout = io::stdout();
    if options.json {
        let single = query.session.is_some();
        let value = json::render(&report, query.by_project, single);
        print_lines(&mut stdout, [serde_json::to_string_pretty(&value)?])?;
        return Ok(());
    }
    if report.is_empty() {
        let answer = if has_usage { NO_MATCH } else { NO_USAGE };
        print_lines(&mut stdout, [answer])?;
        return Ok(());
    }
    let is_terminal = stdout.is_terminal();
    let table = TableOptions {
        width: is_terminal
            .then(|| terminal::size().ok())
            .flatten()
            .map(|(columns, _)| columns.into()),
        compact: options.compact,
        breakdown: options.breakdown,
        home: paths::home(),
    };
    let styled = is_terminal && env::var_os(NO_COLOR_ENV).is_none_or(|value| value.is_empty());
    let lines = table::render(&report, &query, &table);
    let lines = lines.iter().map(|line| table::to_terminal(line, styled));
    if print_lines(&mut stdout, lines)? && report.show_cost {
        print_cost_notes(&report);
    }
    Ok(())
}

fn print_cost_notes(report: &Report) {
    let notes = [
        (
            ESTIMATED_NOTE,
            report.models_where(|cost| cost.estimated.is_some()),
        ),
        (
            UNPRICED_NOTE,
            report.models_where(|cost| cost.is_incomplete),
        ),
    ];
    for (note, models) in notes {
        if !models.is_empty() {
            let models: Vec<String> = models.into_iter().map(ModelId::to_string).collect();
            eprintln!("{note}: {}", models.join(", "));
        }
    }
}

#[cfg(test)]
mod tests;
