use clap::{Args, Subcommand, ValueEnum};
use jiff::civil::{Date, Weekday};
use jiff::tz::TimeZone;
use makima_domain::id::MakimaId;

const DASHED_DATE: &str = "%Y-%m-%d";
const PLAIN_DATE: &str = "%Y%m%d";
const DATE_LENGTHS: [(usize, &str); 2] = [(10, DASHED_DATE), (8, PLAIN_DATE)];
const LOCAL_ZONE: &str = "local";
pub const BAD_DATE_ERR: &str = "expected a real date as YYYY-MM-DD or YYYYMMDD";
pub const BAD_ZONE_ERR: &str =
    "not a time zone this system knows; use an IANA name like Europe/Berlin, UTC or local";

#[derive(Debug, Clone, Args)]
pub struct StatsArgs {
    #[command(subcommand)]
    pub report: Option<StatsReport>,
    #[command(flatten)]
    pub options: StatsOptions,
}

#[derive(Debug, Clone, Subcommand)]
pub enum StatsReport {
    /// Usage per day (the default)
    Daily,
    /// Usage per week
    Weekly {
        /// The day a week starts on
        #[arg(long, value_enum, default_value_t = WeekStart::Monday, value_name = "DAY")]
        start_of_week: WeekStart,
    },
    /// Usage per month
    Monthly,
    /// Usage per session, the most expensive first, or by tokens with --no-cost
    Session {
        /// Only the session with this ID
        #[arg(long)]
        id: Option<MakimaId>,
    },
}

#[derive(Debug, Clone, Default, Args)]
pub struct StatsOptions {
    /// Print JSON
    #[arg(short, long, global = true)]
    pub json: bool,
    /// Only one row per day, week, month or session, instead of one per model
    #[arg(long, global = true)]
    pub summary: bool,
    /// Leave out usage before this day (YYYY-MM-DD or YYYYMMDD)
    #[arg(long, global = true, value_name = "DATE", value_parser = parse_date)]
    pub since: Option<Date>,
    /// Leave out usage after this day (YYYY-MM-DD or YYYYMMDD)
    #[arg(long, global = true, value_name = "DATE", value_parser = parse_date)]
    pub until: Option<Date>,
    /// Only the last N days, weeks or months, with the current one
    #[arg(long, global = true, value_name = "N", value_parser = clap::value_parser!(u32).range(1..))]
    pub last: Option<u32>,
    /// Oldest or cheapest first (asc), or newest or most expensive first (desc).
    /// With --no-cost sessions go by their tokens
    #[arg(long, global = true, value_enum)]
    pub order: Option<Order>,
    /// The time zone days begin in: an IANA name, UTC or local (the default)
    #[arg(short = 'z', long, global = true, value_name = "ZONE", value_parser = parse_time_zone)]
    pub timezone: Option<TimeZone>,
    /// Use the narrow table whatever the width of the terminal
    #[arg(long, global = true)]
    pub compact: bool,
    /// Leave out costs, without loading any price
    #[arg(long, global = true)]
    pub no_cost: bool,
    /// Only sessions of this directory, or whose directory contains this text
    #[arg(short, long, global = true, value_name = "DIR")]
    pub project: Option<String>,
    /// Group by project directory
    #[arg(long, global = true)]
    pub instances: bool,
    /// Only usage of this provider
    #[arg(long, global = true, value_name = "ID")]
    pub provider: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum Order {
    Asc,
    Desc,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum WeekStart {
    Monday,
    Tuesday,
    Wednesday,
    Thursday,
    Friday,
    Saturday,
    Sunday,
}

impl From<WeekStart> for Weekday {
    fn from(start: WeekStart) -> Self {
        match start {
            WeekStart::Monday => Self::Monday,
            WeekStart::Tuesday => Self::Tuesday,
            WeekStart::Wednesday => Self::Wednesday,
            WeekStart::Thursday => Self::Thursday,
            WeekStart::Friday => Self::Friday,
            WeekStart::Saturday => Self::Saturday,
            WeekStart::Sunday => Self::Sunday,
        }
    }
}

fn parse_date(text: &str) -> Result<Date, String> {
    DATE_LENGTHS
        .iter()
        .find(|(length, _)| *length == text.len())
        .and_then(|(_, format)| Date::strptime(format, text).ok())
        .ok_or_else(|| BAD_DATE_ERR.to_owned())
}

fn parse_time_zone(text: &str) -> Result<TimeZone, String> {
    if text.eq_ignore_ascii_case(LOCAL_ZONE) {
        return TimeZone::try_system().map_err(|error| error.to_string());
    }
    TimeZone::get(text).map_err(|_| BAD_ZONE_ERR.to_owned())
}
