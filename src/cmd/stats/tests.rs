use std::path::Path;

use clap::Parser;
use clap::error::ErrorKind;
use jiff::Timestamp;
use jiff::civil::Date;
use jiff::tz::TimeZone;
use makima_domain::id::MakimaId;
use makima_domain::{ModelId, TokenTotals};
use makima_providers::test_util::offline_registry;
use makima_providers::{ModelInfo, ModelPricing, ProviderRegistry};
use makima_storage::sessions::{encode_records, journal_records};
use makima_storage::spending::{SessionSpending, Spend, SpendCost, Spending};
use makima_storage::store::sqlite::read_spending;
use makima_storage::store::{CwdKey, NewSession, SqliteStore, Store};
use makima_storage::test_util::id_at;
use serde_json::{Value, json};
use test_case::test_case;

use super::args::{BAD_DATE_ERR, BAD_ZONE_ERR};
use super::query::{
    INSTANCES_SESSION_ERR, LAST_SESSION_ERR, LAST_WITH_DATES_ERR, Query, REVERSED_DATES_ERR,
    UNKNOWN_PROJECT_ERR, UNKNOWN_PROVIDER_ERR, UNKNOWN_SESSION_ERR,
};
use super::report::{Label, Report};
use super::table::{self, TableOptions};
use super::{StatsArgs, json as stats_json};
use crate::cli::{Cli, Command};

const ACME: &str = "acme";
const ZENITH: &str = "zenith";
const LARGE: &str = "large";
/// No cost was recorded for it, and {SMALL_RATE} is its price today.
const SMALL: &str = "small";
/// Neither has a price.
const FREE: &str = "free";
const SMALL_RATE: f64 = 2.0;
const HOME: &str = "/home/me";
const SITE: &str = "/home/me/site";
const API: &str = "/home/me/work/api";
const BERLIN: &str = "Europe/Berlin";
/// A Thursday.
const NOW: &str = "2026-12-24T12:00:00Z";
const ESCAPE: char = '\u{1b}';

fn stats_args(args: &[&str]) -> Result<StatsArgs, clap::Error> {
    let command = Cli::try_parse_from(["makima", "stats"].iter().chain(args))?.command;
    match command {
        Some(Command::Stats(args)) => Ok(args),
        _ => panic!("{args:?} is not a stats command"),
    }
}

fn try_query(args: &[&str]) -> color_eyre::Result<Query> {
    let args = stats_args(args).unwrap_or_else(|error| panic!("{error}"));
    let zone = args.options.timezone.clone().unwrap_or(TimeZone::UTC);
    Query::new(args, zone, NOW.parse().unwrap(), Path::new(HOME))
}

fn ms(at: &str) -> u64 {
    let at: Timestamp = at.parse().unwrap();
    at.as_millisecond().try_into().unwrap()
}

fn registry() -> ProviderRegistry {
    let small = ModelInfo {
        pricing: Some(ModelPricing {
            input: SMALL_RATE,
            ..ModelPricing::ZERO
        }),
        ..ModelInfo::id_only(SMALL.to_owned())
    };
    offline_registry(vec![(ACME, vec![small])])
}

fn report(spending: &Spending, args: &[&str]) -> (Report, Query) {
    let query = try_query(args).unwrap();
    query.check_names(spending).unwrap();
    let registry = registry();
    let report = Report::new(spending, &query, |model| registry.cost_estimate(model));
    (report, query)
}

fn drawn(spending: &Spending, args: &[&str], width: Option<usize>) -> Vec<String> {
    let options = stats_args(args).unwrap().options;
    let (report, query) = report(spending, args);
    let options = TableOptions {
        width,
        compact: options.compact,
        summary: options.summary,
        home: Some(HOME.into()),
    };
    let lines = table::render(&report, &query, &options);
    lines
        .iter()
        .map(|line| table::to_terminal(line, false))
        .collect()
}

fn as_json(spending: &Spending, args: &[&str]) -> Value {
    let (report, query) = report(spending, args);
    stats_json::render(&report, query.by_project, query.session.is_some())
}

fn spend(at: &str, model: (&str, &str), input: u64, cost: SpendCost) -> Spend {
    Spend {
        at_ms: ms(at),
        model: ModelId::new(model.0, model.1),
        tokens: TokenTotals {
            input,
            ..TokenTotals::default()
        },
        cost,
    }
}

fn session(cwd: &str, title: &str, spends: Vec<Spend>) -> SessionSpending {
    SessionSpending {
        id: id_at(ms("2026-12-01T00:00:00Z")),
        title: title.to_owned(),
        cwd: cwd.to_owned(),
        spends,
        settlements: Vec::new(),
    }
}

fn spending(sessions: Vec<SessionSpending>) -> Spending {
    Spending {
        sessions,
        unavailable: 0,
    }
}

/// Two sessions in December: one recorded and cheap, one estimated and
/// expensive.
fn december() -> Spending {
    spending(vec![
        session(
            SITE,
            "Cheap",
            vec![
                spend(
                    "2026-12-02T08:00:00Z",
                    (ACME, LARGE),
                    10,
                    SpendCost::Recorded(1.0),
                ),
                spend(
                    "2026-12-20T08:00:00Z",
                    (ACME, LARGE),
                    20,
                    SpendCost::Recorded(2.0),
                ),
            ],
        ),
        session(
            API,
            "Expensive",
            vec![
                spend(
                    "2026-12-21T08:00:00Z",
                    (ACME, SMALL),
                    2_000_000,
                    SpendCost::Unrecorded,
                ),
                spend(
                    "2026-12-24T08:00:00Z",
                    (ZENITH, LARGE),
                    40,
                    SpendCost::Recorded(1.5),
                ),
            ],
        ),
    ])
}

fn starts(report: &Report) -> Vec<String> {
    let rows = report.sections.iter().flat_map(|section| &section.rows);
    rows.map(|row| match &row.label {
        Label::Start(date) => date.to_string(),
        Label::Session { title, .. } => title.clone(),
    })
    .collect()
}

fn inputs(report: &Report) -> Vec<u64> {
    let rows = report.sections.iter().flat_map(|section| &section.rows);
    rows.map(|row| row.tally.usage.tokens.input).collect()
}

/// A journal as makima writes it, whose spends were added up by hand. In
/// Berlin the three responses end at 23:30 on Saturday, at 00:30 on Sunday,
/// the day summer time ends, and at 00:30 on Monday.
#[test]
fn a_generated_session_gives_the_numbers_worked_out_by_hand() {
    let (evening, night, monday) = (
        "2026-10-24T21:30:00Z",
        "2026-10-24T22:30:00Z",
        "2026-10-25T23:30:00Z",
    );
    let id = id_at(ms(evening));
    let msg =
        |at| json!({"t": "msg", "id": id_at(ms(at)), "agent": id, "d": {"role": "assistant"}});
    let large = |input, output, cache_read, cost| json!({"provider": ACME, "id": LARGE, "input": input, "output": output, "cache_creation": 1000, "cache_read": cache_read, "cost": cost});
    let usage =
        |by_model: &[Value]| json!({"t": "usage", "token_usage": {}, "usage_by_model": by_model});
    let records = [
        json!({"t": "header", "v": 4, "id": id, "model": {"provider": ACME, "id": LARGE}, "cwd": SITE, "created_at": ms(evening) / 1000}),
        json!({"t": "meta", "title": "New session", "token_usage": {}, "updated_at": ms(evening) / 1000}),
        json!({"t": "title", "title": "Night shift"}),
        msg(evening),
        usage(&[large(100, 10, 2000, 0.5)]),
        msg(evening),
        usage(&[large(300, 30, 5000, 0.8)]),
        msg(night),
        usage(&[
            large(300, 30, 5000, 0.8),
            json!({"provider": ACME, "id": SMALL, "input": 1_000_000}),
        ]),
        msg(monday),
    ];
    let dir = tempfile::tempdir().unwrap();
    let store = SqliteStore::open(dir.path()).unwrap();
    let lease = store.claim(&id.to_string(), 1, None).unwrap().unwrap();
    let head = NewSession {
        id: id.to_string(),
        cwd: CwdKey::new(SITE),
        parent_id: None,
        model: "{}".to_owned(),
        log_version: 4,
        created_at: ms(evening) / 1000,
    };
    let records = journal_records(&encode_records(&records).unwrap()).unwrap();
    store.publish_session(&lease, head, 0, records).unwrap();
    let spending = read_spending(dir.path()).unwrap();

    assert_eq!(
        drawn(&spending, &["--timezone", BERLIN], None),
        [
            "╭────────────┬───────┬───────────┬────────┬──────────────┬────────────┬──────────────┬──────────────────╮",
            "│ Date       │ Model │     Input │ Output │ Cache Create │ Cache Read │ Total Tokens │       Cost (USD) │",
            "│            │       │           │        │              │            │              │ ~ API equivalent │",
            "├────────────┼───────┼───────────┼────────┼──────────────┼────────────┼──────────────┼──────────────────┤",
            "│ 2026-10-24 │ large │       100 │     10 │        1,000 │      2,000 │        3,110 │            $0.50 │",
            "├────────────┼───────┼───────────┼────────┼──────────────┼────────────┼──────────────┼──────────────────┤",
            "│ 2026-10-25 │ large │       200 │     20 │            0 │      3,000 │        3,220 │            $0.30 │",
            "├────────────┼───────┼───────────┼────────┼──────────────┼────────────┼──────────────┼──────────────────┤",
            "│ 2026-10-26 │ small │ 1,000,000 │      0 │            0 │          0 │    1,000,000 │           ~$2.00 │",
            "├────────────┼───────┼───────────┼────────┼──────────────┼────────────┼──────────────┼──────────────────┤",
            "│ Total      │       │ 1,000,300 │     30 │        1,000 │      5,000 │    1,006,330 │           ~$2.80 │",
            "╰────────────┴───────┴───────────┴────────┴──────────────┴────────────┴──────────────┴──────────────────╯",
        ]
    );
    assert_eq!(
        drawn(&spending, &["monthly", "--compact", "-z", BERLIN], None),
        [
            "╭─────────┬───────┬───────────┬────────┬──────────────────╮",
            "│ Month   │ Model │     Input │ Output │       Cost (USD) │",
            "│         │       │           │        │ ~ API equivalent │",
            "├─────────┼───────┼───────────┼────────┼──────────────────┤",
            "│ 2026-10 │ small │ 1,000,000 │      0 │           ~$2.00 │",
            "│         │ large │       300 │     30 │            $0.80 │",
            "│         │ Total │ 1,000,300 │     30 │           ~$2.80 │",
            "├─────────┼───────┼───────────┼────────┼──────────────────┤",
            "│ Total   │       │ 1,000,300 │     30 │           ~$2.80 │",
            "╰─────────┴───────┴───────────┴────────┴──────────────────╯",
        ]
    );
    let weekly = as_json(&spending, &["weekly", "-j", "-z", BERLIN]);
    assert_eq!(
        weekly["weekly"][0],
        json!({
            "week": "2026-10-19",
            "inputTokens": 300,
            "outputTokens": 30,
            "cacheCreationTokens": 1000,
            "cacheReadTokens": 5000,
            "totalTokens": 6330,
            "totalCost": 0.8,
            "modelsUsed": [LARGE],
            "modelBreakdowns": [{
                "modelName": LARGE,
                "provider": ACME,
                "inputTokens": 300,
                "outputTokens": 30,
                "cacheCreationTokens": 1000,
                "cacheReadTokens": 5000,
                "cost": 0.8,
                "storedCost": 0.8,
            }],
        })
    );
    assert_eq!(weekly["weekly"][1]["week"], "2026-10-26");
    let sessions = as_json(&spending, &["session", "--json"]);
    let row = &sessions["sessions"][0];
    assert_eq!(row["sessionId"], id.to_string());
    assert_eq!(row["title"], "Night shift");
    assert_eq!(row["projectPath"], SITE);
    assert_eq!(row["firstActivity"], "2026-10-24T21:30:00.000Z");
    assert_eq!(row["lastActivity"], "2026-10-25T23:30:00.000Z");
}

#[test_case("UTC", "2026-01-01" ; "utc")]
#[test_case("America/New_York", "2026-01-01" ; "west")]
#[test_case("Asia/Tokyo", "2026-01-02" ; "east")]
fn a_day_begins_at_midnight_of_the_zone(zone: &str, expected: &str) {
    let spends = vec![spend(
        "2026-01-01T23:00:00Z",
        (ACME, LARGE),
        1,
        SpendCost::Recorded(1.0),
    )];
    let spending = spending(vec![session(SITE, "", spends)]);
    assert_eq!(starts(&report(&spending, &["-z", zone]).0), [expected]);
}

/// Summer time begins on Sunday 2026-03-29 and ends on Sunday 2026-10-25, so
/// midnight in Berlin moves by an hour of UTC.
#[test_case("2026-03-28T22:59:00Z", "2026-03-28" ; "before_the_short_day")]
#[test_case("2026-03-28T23:00:00Z", "2026-03-29" ; "short_day_begins")]
#[test_case("2026-03-29T21:59:00Z", "2026-03-29" ; "short_day_ends")]
#[test_case("2026-03-29T22:00:00Z", "2026-03-30" ; "after_the_short_day")]
#[test_case("2026-10-24T22:00:00Z", "2026-10-25" ; "long_day_begins")]
#[test_case("2026-10-25T22:59:00Z", "2026-10-25" ; "long_day_ends")]
#[test_case("2026-10-25T23:00:00Z", "2026-10-26" ; "after_the_long_day")]
fn days_follow_the_change_to_and_from_summer_time(at: &str, expected: &str) {
    let query = try_query(&["-z", BERLIN]).unwrap();
    assert_eq!(query.date(ms(at)).to_string(), expected);
}

/// 2026-12-24 is a Thursday.
#[test_case(&["daily"], "2026-12-24" ; "day")]
#[test_case(&["weekly"], "2026-12-21" ; "week_from_monday")]
#[test_case(&["weekly", "--start-of-week", "sunday"], "2026-12-20" ; "week_from_sunday")]
#[test_case(&["weekly", "--start-of-week", "thursday"], "2026-12-24" ; "week_from_today")]
#[test_case(&["weekly", "--start-of-week", "friday"], "2026-12-18" ; "week_from_tomorrow")]
#[test_case(&["monthly"], "2026-12-01" ; "month")]
fn a_period_is_named_by_its_first_day(args: &[&str], expected: &str) {
    let date: Date = "2026-12-24".parse().unwrap();
    assert_eq!(
        try_query(args).unwrap().period.start(date).to_string(),
        expected
    );
}

#[test_case(&["--last", "1"], "2026-12-24", "2026-12-24" ; "today")]
#[test_case(&["--last", "7"], "2026-12-18", "2026-12-24" ; "seven_days")]
#[test_case(&["weekly", "--last", "1"], "2026-12-21", "2026-12-27" ; "this_week")]
#[test_case(&["weekly", "--last", "2", "--start-of-week", "sunday"], "2026-12-13", "2026-12-26" ; "two_weeks_from_sunday")]
#[test_case(&["monthly", "--last", "3"], "2026-10-01", "2026-12-31" ; "three_months")]
#[test_case(&["--since", "2026-12-02", "--until", "20261203"], "2026-12-02", "2026-12-03" ; "both_spellings")]
fn a_window_includes_its_first_and_last_day(args: &[&str], first: &str, last: &str) {
    let query = try_query(args).unwrap();
    let model = ModelId::new(ACME, LARGE);
    let (first, last): (Date, Date) = (first.parse().unwrap(), last.parse().unwrap());
    let included = |date| query.includes(&model, date);
    assert!(included(first) && included(last));
    assert!(!included(first.yesterday().unwrap()) && !included(last.tomorrow().unwrap()));
}

#[test_case(&["--last", &u32::MAX.to_string()] ; "days")]
#[test_case(&["monthly", "--last", &u32::MAX.to_string()] ; "months")]
fn a_window_longer_than_the_calendar_includes_everything(args: &[&str]) {
    let query = try_query(args).unwrap();
    assert!(query.includes(&ModelId::new(ACME, LARGE), "1970-01-01".parse().unwrap()));
}

#[test_case(&["--since", "2026-02-30"], BAD_DATE_ERR ; "no_such_day")]
#[test_case(&["--until", "2026-2-3"], BAD_DATE_ERR ; "short_date")]
#[test_case(&["--since", "yesterday"], BAD_DATE_ERR ; "no_date")]
#[test_case(&["--timezone", "Not/AZone"], BAD_ZONE_ERR ; "unknown_zone")]
#[test_case(&["--last", "0"], "0 is not in 1.." ; "no_periods")]
#[test_case(&["--order", "up"], "possible values: asc, desc" ; "unknown_order")]
#[test_case(&["weekly", "--start-of-week", "noday"], "monday, tuesday" ; "unknown_weekday")]
#[test_case(&["session", "--id", "not an id"], "invalid base58" ; "malformed_id")]
fn a_wrong_value_is_refused(args: &[&str], expected: &str) {
    let error = stats_args(args).unwrap_err().to_string();
    assert!(error.contains(expected), "{error}");
}

#[test_case(&["--start-of-week", "sunday"] ; "week_start_of_days")]
#[test_case(&["daily", "--id", "x"] ; "id_of_days")]
#[test_case(&["blocks"] ; "unsupported_report")]
#[test_case(&["--offline"] ; "unsupported_option")]
fn an_option_of_another_report_is_refused(args: &[&str]) {
    let kind = stats_args(args).unwrap_err().kind();
    assert!(
        matches!(
            kind,
            ErrorKind::UnknownArgument | ErrorKind::InvalidSubcommand
        ),
        "{kind}"
    );
}

#[test_case(&["--last", "2", "--since", "2026-12-01"], LAST_WITH_DATES_ERR ; "last_and_since")]
#[test_case(&["--last", "2", "weekly", "--until", "2026-12-01"], LAST_WITH_DATES_ERR ; "last_and_until_around_the_report")]
#[test_case(&["session", "--last", "2"], LAST_SESSION_ERR ; "last_sessions")]
#[test_case(&["session", "--instances"], INSTANCES_SESSION_ERR ; "sessions_by_project")]
#[test_case(&["--since", "2026-12-02", "--until", "2026-12-01"], REVERSED_DATES_ERR ; "reversed_dates")]
fn options_that_contradict_are_refused(args: &[&str], expected: &str) {
    let error = try_query(args).unwrap_err().to_string();
    assert!(error.contains(expected), "{error}");
}

#[test]
fn options_work_on_both_sides_of_the_report() {
    let before = as_json(&december(), &["--since", "2026-12-20", "monthly"]);
    let after = as_json(&december(), &["monthly", "--since", "2026-12-20"]);
    assert_eq!(before, after);
    assert_eq!(before["monthly"][0]["month"], "2026-12");
    assert_eq!(before["totals"]["inputTokens"], 2_000_060);
}

/// `-p` in front of the command still is the prompt of a chat.
#[test_case(&["makima", "stats", "-p", "site"], None ; "after_the_command")]
#[test_case(&["makima", "stats", "weekly", "-p", "site"], None ; "after_the_report")]
#[test_case(&["makima", "-p", "hi", "stats", "-p", "site"], Some("hi") ; "next_to_a_prompt")]
fn short_p_is_the_project(args: &[&str], prompt: Option<&str>) {
    let cli = Cli::try_parse_from(args).unwrap();
    assert_eq!(cli.prompt.as_deref(), prompt);
    let Some(Command::Stats(stats)) = cli.command else {
        panic!("{args:?} is not a stats command");
    };
    assert_eq!(stats.options.project.as_deref(), Some("site"));
}

#[test_case(&["--provider", ACME], &[10, 20, 2_000_000] ; "provider")]
#[test_case(&["--project", "site"], &[10, 20] ; "part_of_a_directory")]
#[test_case(&["--project", API], &[2_000_000, 40] ; "whole_directory")]
#[test_case(&["--project", "~/work"], &[2_000_000, 40] ; "below_a_directory")]
#[test_case(&["--project", "."], &[10, 20, 2_000_000, 40] ; "below_here")]
#[test_case(&["--project", "./site"], &[10, 20] ; "relative_directory")]
#[test_case(&["--project", "site", "--since", "20261203"], &[20] ; "with_dates")]
#[test_case(&["--order", "desc"], &[40, 2_000_000, 20, 10] ; "newest_first")]
fn filters_pick_the_rows(args: &[&str], expected: &[u64]) {
    // SAFETY: nextest runs every test in its own process, so no other thread
    // reads the environment meanwhile.
    unsafe { std::env::set_var("HOME", HOME) };
    assert_eq!(inputs(&report(&december(), args).0), expected);
}

#[test_case(&["--provider", "acne"], UNKNOWN_PROVIDER_ERR ; "provider")]
#[test_case(&["--project", "sight"], UNKNOWN_PROJECT_ERR ; "project")]
#[test_case(&["session", "--id", "CNK1hV6GWoysH3KQMm5wu"], UNKNOWN_SESSION_ERR ; "session")]
fn a_name_without_any_usage_is_an_error(args: &[&str], expected: &str) {
    let error = try_query(args)
        .unwrap()
        .check_names(&december())
        .unwrap_err();
    assert!(error.to_string().starts_with(expected), "{error}");
}

#[test_case(&["session"], &["Expensive", "Cheap"] ; "most_expensive_first")]
#[test_case(&["session", "--order", "asc"], &["Cheap", "Expensive"] ; "cheapest_first")]
#[test_case(&["session", "--until", "2026-12-20"], &["Cheap"] ; "nothing_spent_in_the_window")]
fn sessions_are_sorted_by_cost(args: &[&str], expected: &[&str]) {
    assert_eq!(starts(&report(&december(), args).0), expected);
}

/// A list sorted by what it does not show would explain nothing.
#[test_case(&[], &["Big", "Dear"] ; "most_tokens_first")]
#[test_case(&["--order", "asc"], &["Dear", "Big"] ; "fewest_tokens_first")]
fn without_costs_sessions_and_models_are_sorted_by_tokens(order: &[&str], expected: &[&str]) {
    let at = "2026-12-02T08:00:00Z";
    let dear = spend(at, (ACME, LARGE), 10, SpendCost::Recorded(9.0));
    let big = spend(at, (ACME, SMALL), 1000, SpendCost::Recorded(1.0));
    let sessions = spending(vec![
        session(SITE, "Dear", vec![dear.clone()]),
        session(SITE, "Big", vec![big, dear]),
    ]);
    let args = [&["session", "--no-cost"], order].concat();
    assert_eq!(starts(&report(&sessions, &args).0), expected);
    let totals = as_json(&sessions, &["--no-cost"]);
    let models = totals["daily"][0]["modelBreakdowns"].as_array().unwrap();
    let models: Vec<_> = models.iter().map(|model| &model["modelName"]).collect();
    assert_eq!(models, [SMALL, LARGE]);
}

/// Local models have no price, and there can be many of them.
#[test]
fn models_without_a_price_come_last_by_their_tokens() {
    let used = |model, input, cost| spend(NOW, (ACME, model), input, cost);
    let spends = vec![
        used("a-little", 5, SpendCost::Unrecorded),
        used("b-lots", 5000, SpendCost::Unrecorded),
        used(LARGE, 1, SpendCost::Recorded(1.0)),
    ];
    let json = as_json(&spending(vec![session(SITE, "", spends)]), &["--json"]);
    let models = json["daily"][0]["modelBreakdowns"].as_array().unwrap();
    let models: Vec<_> = models.iter().map(|model| &model["modelName"]).collect();
    assert_eq!(models, [LARGE, "b-lots", "a-little"]);
}

#[test]
fn one_session_is_printed_without_a_list_around_it() {
    let spending = december();
    let id = spending.sessions[1].id.to_string();
    let json = as_json(&spending, &["session", "--id", &id, "--json"]);
    assert_eq!(json["sessionId"], id);
    assert_eq!(json["totalCost"], 5.5);
    assert_eq!(json["estimatedPricing"], true);
}

/// `~` marks a sum with an estimate in it, and `-` no known price at all.
#[test]
fn costs_say_what_they_are_made_of() {
    let at = "2026-12-01T08:00:00Z";
    let spends = vec![
        spend(at, (ACME, SMALL), 500_000, SpendCost::Unrecorded),
        spend(at, (ACME, SMALL), 1, SpendCost::Recorded(0.25)),
        spend(
            "2026-12-02T08:00:00Z",
            (ZENITH, FREE),
            7,
            SpendCost::Unrecorded,
        ),
        spend(
            "2026-12-03T08:00:00Z",
            (ACME, LARGE),
            9,
            SpendCost::Recorded(1234.5),
        ),
    ];
    let spending = spending(vec![session(SITE, "", spends)]);
    let lines = drawn(&spending, &[], None);
    let cost = |line: &String| line.rsplit('│').nth(1).unwrap().trim().to_owned();
    let costs: Vec<_> = lines
        .iter()
        .filter(|line| line.starts_with('│'))
        .map(cost)
        .collect();
    assert_eq!(
        costs,
        [
            "Cost (USD)",
            "~ API equivalent",
            "~$1.25",
            "-",
            "$1,234.50",
            "~$1,235.75",
        ]
    );

    let json = as_json(&spending, &["--json"]);
    let mixed = &json["daily"][0];
    assert_eq!(
        (&mixed["totalCost"], &mixed["estimatedPricing"]),
        (&json!(1.25), &json!(true))
    );
    assert_eq!(mixed["modelBreakdowns"][0]["storedCost"], 0.25);
    let unpriced = &json["daily"][1];
    assert_eq!(
        (&unpriced["totalCost"], &unpriced["missingPricing"]),
        (&Value::Null, &json!(true))
    );
    assert_eq!(unpriced["modelBreakdowns"][0]["cost"], Value::Null);
    let recorded = json["daily"][2].as_object().unwrap();
    assert!(!recorded.contains_key("estimatedPricing") && !recorded.contains_key("missingPricing"));
    assert_eq!(json["totals"]["estimatedModels"], json!([SMALL]));
    assert_eq!(json["totals"]["unpricedModels"], json!([FREE]));
}

/// The price of a settlement stays what was recorded. Its share per day
/// follows what the tokens would cost now, or their number without a price.
#[test_case(SMALL ; "priced")]
#[test_case(FREE ; "unpriced")]
fn a_settled_price_is_shared_between_the_days(model: &str) {
    let settled = SpendCost::Settled(0);
    let spends = vec![
        spend("2026-12-01T08:00:00Z", (ACME, model), 100, settled),
        spend("2026-12-02T08:00:00Z", (ACME, model), 300, settled),
    ];
    let spending = spending(vec![SessionSpending {
        settlements: vec![8.0],
        ..session(SITE, "", spends)
    }]);
    let json = as_json(&spending, &["--json"]);
    let costs = [0, 1].map(|day| json["daily"][day]["totalCost"].as_f64().unwrap());
    for (cost, expected) in costs.into_iter().zip([2.0, 6.0]) {
        assert!((cost - expected).abs() < 1e-9, "{cost}");
    }
    assert!(json["totals"].get("estimatedModels").is_none());
}

#[test]
fn projects_have_their_own_rows() {
    let json = as_json(&december(), &["monthly", "--instances", "--json"]);
    let site = &json["projects"][SITE][0];
    assert_eq!(
        (&site["month"], &site["project"]),
        (&json!("2026-12"), &json!(SITE))
    );
    assert_eq!(site["totalCost"], 3.0);
    assert_eq!(json["projects"][API][0]["totalCost"], 5.5);
    assert_eq!(json["totals"]["totalCost"], 8.5);

    let lines = drawn(&december(), &["monthly", "--instances"], None);
    let project = lines
        .iter()
        .position(|line| line.contains("~/work/api"))
        .unwrap();
    assert!(lines[project + 2].contains("2026-12"));
}

#[test]
fn no_cost_leaves_every_amount_out() {
    let lines = drawn(&december(), &["--no-cost"], None).concat();
    assert!(!lines.contains('$') && !lines.contains("Cost"));
    let json = as_json(&december(), &["--json", "--no-cost"]).to_string();
    assert!(!json.to_lowercase().contains("cost"), "{json}");
}

/// Nobody looked for a price, so none can be called missing or estimated.
#[test]
fn no_cost_says_nothing_about_prices() {
    let flags = [
        "missingPricing",
        "estimatedPricing",
        "unpricedModels",
        "estimatedModels",
    ];
    let unrecorded = |model| spend(NOW, (ACME, model), 5, SpendCost::Unrecorded);
    let spends = vec![unrecorded(SMALL), unrecorded(FREE)];
    let spending = spending(vec![session(SITE, "Unrecorded", spends)]);
    let names = |args| {
        let json = as_json(&spending, args).to_string();
        flags.map(|flag| json.contains(&format!("\"{flag}\"")))
    };
    assert_eq!(names(&["--json"]), [true; 4]);
    assert_eq!(names(&["--json", "--no-cost"]), [false; 4]);
}

#[test]
fn an_empty_report_still_has_its_shape() {
    let json = as_json(&december(), &["--json", "--until", "2020-01-01"]);
    assert_eq!(json["daily"], json!([]));
    assert_eq!(json["totals"]["totalTokens"], 0);
    assert_eq!(json["totals"]["totalCost"], 0.0);
}

/// The same id from two providers is two models, and only then the provider
/// is worth its width.
#[test]
fn a_model_names_its_provider_only_where_it_must() {
    for (args, before) in [(&["monthly"][..], "│ "), (&["monthly", "--summary"], "- ")] {
        let lines = drawn(&december(), args, None).concat();
        for name in ["acme/large", "zenith/large", "small"] {
            assert!(lines.contains(&format!("{before}{name}")), "{lines}");
        }
    }
}

#[test]
fn a_summary_has_one_row_for_all_models() {
    let lines = drawn(&december(), &["monthly", "--summary", "--compact"], None);
    let inputs: Vec<_> = lines
        .iter()
        .filter(|line| line.contains("2,000,070"))
        .collect();
    assert_eq!(inputs.len(), 2, "one month and the total: {inputs:?}");
    assert!(!lines.concat().contains("2,000,000"));
}

/// The lines of a label stand next to the models, so that long labels leave no
/// gap between the rows.
#[test_case("Expensive", &["Expensive", "~/work/api", "id"] ; "one_line_per_model_and_total")]
#[test_case("Cheap", &["Cheap", "~/site", "id"] ; "all_lines_next_to_the_only_model")]
fn a_label_runs_down_along_the_models(title: &str, expected: &[&str]) {
    let spending = december();
    let mut sessions = spending.sessions.iter();
    let id = sessions.find(|session| session.title == title).unwrap().id;
    let lines = drawn(&spending, &["session"], None);
    let first = lines.iter().position(|line| line.contains(title)).unwrap();
    let label = |line: &String| {
        line.split('│')
            .nth(1)
            .unwrap()
            .trim()
            .replace(&id.to_string(), "id")
    };
    let labels: Vec<_> = lines[first..]
        .iter()
        .take_while(|line| line.starts_with('│'))
        .map(label)
        .collect();
    assert_eq!(labels, expected);
}

/// Only then something in the table has a `~`.
#[test_case("site", false ; "recorded")]
#[test_case(API, true ; "estimated")]
fn the_header_explains_the_mark_when_it_is_used(project: &str, expected: bool) {
    let lines = drawn(&december(), &["--project", project], None).concat();
    assert_eq!(lines.contains("~ API equivalent"), expected);
    assert_eq!(lines.contains("~$"), expected);
}

/// {december} with big numbers, long names and wide characters.
fn crowded() -> Spending {
    let mut spending = december();
    spending.sessions[0].title = "日本語の README を書き直して、テストも追加する 👩‍👩‍👧".to_owned();
    spending.sessions[0].cwd = "/home/me/プロジェクト/とても長いディレクトリ名".to_owned();
    for spend in &mut spending.sessions[1].spends {
        spend.model.id = "a-model-with-quite-a-long-name-20260101".into();
        spend.tokens = TokenTotals {
            input: 12_345_678,
            output: 1_234_567,
            cache_creation: 23_456_789,
            cache_read: 1_234_567_890,
        };
    }
    spending
}

#[test_case(60)]
#[test_case(80)]
#[test_case(100)]
#[test_case(160)]
fn a_table_fits_its_terminal(width: usize) {
    for report in [
        &["daily"][..],
        &["session"],
        &["weekly", "--summary"],
        &["monthly", "--instances"],
    ] {
        let lines = drawn(&crowded(), report, Some(width));
        let columns = |line: &String| terminal_columns(line);
        let first = columns(&lines[0]);
        assert!(first <= width, "{report:?}: {first} > {width}");
        assert!(
            lines.iter().all(|line| columns(line) == first),
            "{report:?}:\n{}",
            lines.join("\n")
        );
        assert!(
            lines[0].starts_with('╭'),
            "{report:?} has no box at {width}"
        );
        let is_wide = lines[1].contains("Total");
        assert!(width >= 100 || !is_wide, "{report:?} is wide at {width}");
        if width == 160 {
            assert!(is_wide, "{report:?} is compact at {width}");
        }
    }
}

fn terminal_columns(line: &str) -> usize {
    use makima_markdown::render::{Line, LineKind, Span, StyleToken};
    let spans = vec![Span::new(line, StyleToken::Text)];
    Line {
        kind: LineKind::TableRow,
        spans,
    }
    .width()
}

/// Numbers get short before they get broken, and without room for a box the
/// rows stay readable.
#[test_case(60, "12.3m" ; "short_numbers")]
#[test_case(20, " | " ; "no_box")]
fn a_narrow_terminal_gets_less_detail(width: usize, expected: &str) {
    let lines = drawn(&crowded(), &["daily"], Some(width)).join("\n");
    assert!(lines.contains(expected), "{lines}");
    assert_eq!(lines.contains('╭'), width == 60);
}

#[test]
fn compact_leaves_the_cache_out_at_any_width() {
    let lines = drawn(&december(), &["--compact"], None);
    assert!(!lines[1].contains("Cache") && !lines[1].contains("Total"));
    assert!(lines.concat().contains("2,000,000"));
}

#[test]
fn a_title_cannot_control_the_terminal() {
    let mut spending = december();
    spending.sessions[0].title = format!("{ESCAPE}[2Jgone\u{7}");
    let lines = drawn(&spending, &["session"], None).concat();
    assert!(lines.contains("[2Jgone") && !lines.contains(char::is_control));
}

#[test]
fn only_a_styled_line_has_escape_codes() {
    let (report, query) = report(&december(), &[]);
    let options = TableOptions {
        width: None,
        compact: false,
        summary: false,
        home: None,
    };
    let lines = table::render(&report, &query, &options);
    crossterm::style::force_color_output(true);
    let text = |styled| -> String {
        lines
            .iter()
            .map(|line| table::to_terminal(line, styled))
            .collect()
    };
    assert!(text(true).contains(ESCAPE));
    assert!(!text(false).contains(ESCAPE));
}

/// A model keeps its color, and an estimate does not look like a recorded cost.
#[test]
fn colors_tell_models_and_kinds_of_cost_apart() {
    let (report, query) = report(&december(), &[]);
    let options = TableOptions {
        width: None,
        compact: false,
        summary: false,
        home: None,
    };
    let lines = table::render(&report, &query, &options);
    let styles = |text: &str| {
        let spans = lines.iter().flat_map(|line| &line.spans);
        let mut styles: Vec<_> = spans
            .filter(|span| span.text == text)
            .map(|span| span.style.clone())
            .collect();
        styles.dedup();
        styles
    };
    let models = ["acme/large", "zenith/large", "small"].map(styles);
    let costs = ["$2.00", "~$4.00"].map(styles);
    for style in models.iter().chain(&costs) {
        assert_eq!(style.len(), 1, "{style:?}");
    }
    assert!(models[0] != models[1] && models[1] != models[2] && models[0] != models[2]);
    assert_ne!(costs[0], costs[1]);
}

#[test]
fn a_parsed_id_is_the_session_asked_for() {
    let id: MakimaId = id_at(ms(NOW));
    let query = try_query(&["session", "--id", &id.to_string()]).unwrap();
    assert_eq!(query.session, Some(id));
}
