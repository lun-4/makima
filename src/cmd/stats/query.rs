//! Which usage a report counts, and which row of it a moment falls in.

use std::path::{Path, PathBuf};

use color_eyre::Result;
use color_eyre::eyre::bail;
use jiff::civil::{Date, Weekday};
use jiff::tz::TimeZone;
use jiff::{Span, Timestamp, ToSpan};
use makima_domain::ModelId;
use makima_domain::id::MakimaId;
use makima_storage::paths::{canonicalize_clean, expand_tilde};
use makima_storage::spending::{SessionSpending, SpendCost, Spending};

use super::args::{Order, StatsArgs, StatsReport};

pub const LAST_WITH_DATES_ERR: &str = "--last cannot be combined with --since or --until";
pub const LAST_SESSION_ERR: &str =
    "--last counts days, weeks or months, which a session report does not have; use --since";
pub const INSTANCES_SESSION_ERR: &str =
    "--instances does not apply to a session report, where every session shows its directory";
pub const REVERSED_DATES_ERR: &str = "--since is after --until";
pub const UNKNOWN_PROVIDER_ERR: &str = "no usage was recorded for provider";
pub const UNKNOWN_PROJECT_ERR: &str = "no session was used in a directory that matches";
pub const UNKNOWN_SESSION_ERR: &str = "no usage was recorded for session";

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Period {
    Day,
    Week(Weekday),
    Month,
    Session,
}

impl Period {
    /// The first day of the period {date} is in.
    pub fn start(self, date: Date) -> Date {
        match self {
            Self::Day | Self::Session => date,
            Self::Week(start) => date.saturating_sub(i32::from(date.weekday().since(start)).days()),
            Self::Month => date.first_of_month(),
        }
    }

    /// The first day {count} periods after the one that starts at {start}, or
    /// the first day of all where the calendar ends before.
    fn step(self, start: Date, count: i64) -> Date {
        let span = match self {
            Self::Day | Self::Session => Span::new().try_days(count),
            Self::Week(_) => Span::new().try_weeks(count),
            Self::Month => Span::new().try_months(count),
        };
        span.map_or(Date::MIN, |span| start.saturating_add(span))
    }
}

/// A directory, or a part of one.
#[derive(Debug, Clone)]
struct ProjectFilter {
    text: String,
    /// What a path relative to here or to the home directory names.
    relative: Option<PathBuf>,
}

impl ProjectFilter {
    fn new(text: String, cwd: &Path) -> Self {
        let first = Path::new(&text).components().next();
        let is_relative = first.is_some_and(|part| {
            [".", "..", "~"]
                .iter()
                .any(|start| part.as_os_str() == *start)
        });
        let relative =
            is_relative.then(|| canonicalize_clean(&cwd.join(expand_tilde(Path::new(&text)))));
        Self { text, relative }
    }

    fn matches(&self, dir: &str) -> bool {
        match &self.relative {
            Some(root) => {
                Path::new(dir).starts_with(root)
                    || canonicalize_clean(Path::new(dir)).starts_with(root)
            }
            None => dir.contains(&self.text),
        }
    }
}

#[derive(Debug, Clone)]
pub struct Query {
    pub period: Period,
    pub zone: TimeZone,
    pub order: Order,
    pub by_project: bool,
    pub show_cost: bool,
    since: Option<Date>,
    until: Option<Date>,
    provider: Option<String>,
    project: Option<ProjectFilter>,
    pub session: Option<MakimaId>,
}

impl Query {
    pub fn new(args: StatsArgs, zone: TimeZone, now: Timestamp, cwd: &Path) -> Result<Self> {
        let options = args.options;
        let (period, session) = match args.report {
            None | Some(StatsReport::Daily) => (Period::Day, None),
            Some(StatsReport::Weekly { start_of_week }) => {
                (Period::Week(start_of_week.into()), None)
            }
            Some(StatsReport::Monthly) => (Period::Month, None),
            Some(StatsReport::Session { id }) => (Period::Session, id),
        };
        if period == Period::Session && options.instances {
            bail!(INSTANCES_SESSION_ERR);
        }
        let (since, until) = match options.last {
            None => (options.since, options.until),
            Some(_) if options.since.is_some() || options.until.is_some() => {
                bail!(LAST_WITH_DATES_ERR)
            }
            Some(_) if period == Period::Session => bail!(LAST_SESSION_ERR),
            Some(count) => {
                let current = period.start(zone.to_datetime(now).date());
                let first = period.step(current, 1 - i64::from(count));
                let next = period.step(current, 1);
                (Some(first), Some(next.saturating_sub(1.day())))
            }
        };
        if let (Some(since), Some(until)) = (since, until)
            && since > until
        {
            bail!("{REVERSED_DATES_ERR}: {since}, {until}");
        }
        let default_order = match period {
            Period::Session => Order::Desc,
            _ => Order::Asc,
        };
        Ok(Self {
            period,
            zone,
            order: options.order.unwrap_or(default_order),
            by_project: options.instances,
            show_cost: !options.no_cost,
            since,
            until,
            provider: options.provider,
            project: options.project.map(|text| ProjectFilter::new(text, cwd)),
            session,
        })
    }

    pub fn date(&self, at_ms: u64) -> Date {
        let at = i64::try_from(at_ms)
            .ok()
            .and_then(|ms| Timestamp::from_millisecond(ms).ok())
            .unwrap_or(Timestamp::MAX);
        self.zone.to_datetime(at).date()
    }

    pub fn includes_session(&self, session: &SessionSpending) -> bool {
        self.session.is_none_or(|id| id == session.id)
            && self
                .project
                .as_ref()
                .is_none_or(|project| project.matches(&session.cwd))
    }

    pub fn includes(&self, model: &ModelId, date: Date) -> bool {
        self.includes_provider(&model.provider)
            && self.since.is_none_or(|since| since <= date)
            && self.until.is_none_or(|until| date <= until)
    }

    fn includes_provider(&self, provider: &str) -> bool {
        self.provider
            .as_deref()
            .is_none_or(|wanted| wanted == provider)
    }

    /// Whether the report shows costs and counts usage that has none of its own.
    pub fn needs_estimates(&self, spending: &Spending) -> bool {
        let mut spends = spending
            .sessions
            .iter()
            .filter(|session| self.includes_session(session))
            .flat_map(|session| &session.spends);
        self.show_cost
            && spends.any(|spend| {
                self.includes_provider(&spend.model.provider)
                    && !matches!(spend.cost, SpendCost::Recorded(_))
            })
    }

    /// Fails on a name that no usage has at all, which is a mistake rather
    /// than an empty report.
    pub fn check_names(&self, spending: &Spending) -> Result<()> {
        let used = || {
            let sessions = spending.sessions.iter();
            sessions.filter(|session| !session.spends.is_empty())
        };
        if let Some(id) = &self.session
            && !used().any(|session| session.id == *id)
        {
            bail!("{UNKNOWN_SESSION_ERR} {id}");
        }
        if let Some(project) = &self.project
            && !used().any(|session| project.matches(&session.cwd))
        {
            bail!("{UNKNOWN_PROJECT_ERR} '{}'", project.text);
        }
        if let Some(provider) = &self.provider {
            let mut known: Vec<&str> = used()
                .flat_map(|session| &session.spends)
                .map(|spend| &*spend.model.provider)
                .collect();
            known.sort_unstable();
            known.dedup();
            if !known.contains(&provider.as_str()) {
                bail!(
                    "{UNKNOWN_PROVIDER_ERR} '{provider}'; there is some for: {}",
                    known.join(", ")
                );
            }
        }
        Ok(())
    }
}
