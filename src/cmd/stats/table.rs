//! A report as a table on the terminal, without taking the terminal over.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use crossterm::style::Stylize;
use jiff::civil::Date;
use makima_domain::ModelId;
use makima_markdown::Emphasis;
use makima_markdown::render::{Line, LineKind, Span, StyleToken};
use makima_markdown::table::{Align, Column, TableCell, TableRow, render_table};
use makima_providers::format_tokens;

use super::query::{Period, Query};
use super::report::{Cost, Label, Report, Row, Tally, Usage};

/// Below this many columns the narrow table is used, as in `ccusage`.
const WIDE_FROM: usize = 100;
/// Keeps a session id in one piece.
const SESSION_MIN_WIDTH: usize = 22;
const TEXT_MIN_WIDTH: usize = 10;
const WIDE_MODELS_MIN_WIDTH: usize = 16;
/// A blank where a cell must not wrap. It is printed as a plain one.
const FIXED_BLANK: &str = "\u{a0}";
const MONTH: &str = "%Y-%m";
const TOTAL: &str = "Total";
const BULLET: &str = "-\u{a0}";
const BRANCH: &str = "└─\u{a0}";
const NO_COST: &str = "-";
const UNBOXED_SEPARATOR: &str = " | ";
const DIGITS_PER_GROUP: usize = 3;

pub struct TableOptions {
    /// The columns of the terminal, `None` without one.
    pub width: Option<usize>,
    pub compact: bool,
    pub breakdown: bool,
    pub show_cost: bool,
    pub home: Option<PathBuf>,
}

#[derive(Clone, Copy, PartialEq)]
enum Layout {
    /// Every column.
    Wide,
    /// Without cache and total tokens.
    Compact,
    /// The compact columns with `1.2m` for 1,234,567, and the last activity
    /// of a session below its name.
    Short,
    /// The same, with long model names broken over several lines.
    Shortest,
}

impl Layout {
    fn is_short(self) -> bool {
        matches!(self, Self::Short | Self::Shortest)
    }
}

/// The lines of the table. Without room for a box, one line per row.
pub fn render(report: &Report, query: &Query, options: &TableOptions) -> Vec<Line> {
    let wide = !options.compact && options.width.is_none_or(|width| width >= WIDE_FROM);
    let layouts = [
        wide.then_some(Layout::Wide),
        Some(Layout::Compact),
        Some(Layout::Short),
        Some(Layout::Shortest),
    ];
    let names = ModelNames::new(report);
    let table = |layout| Table {
        report,
        query,
        options,
        names: &names,
        layout,
    };
    layouts
        .into_iter()
        .flatten()
        .find_map(|layout| {
            let (columns, rows) = table(layout).build();
            render_table(&columns, &rows, options.width)
        })
        .unwrap_or_else(|| unboxed(table(Layout::Shortest).build().1))
}

fn unboxed(rows: Vec<TableRow>) -> Vec<Line> {
    let line = |row: TableRow| {
        let mut spans = Vec::new();
        for line in row.cells.into_iter().flatten() {
            if !spans.is_empty() {
                spans.push(Span::new(UNBOXED_SEPARATOR, StyleToken::TableBorder));
            }
            spans.extend(line);
        }
        Line {
            kind: LineKind::TableRow,
            spans,
        }
    };
    rows.into_iter().map(line).collect()
}

/// What each model is called in the table: its id, with the provider in front
/// where the report has the id from more than one.
struct ModelNames<'a>(BTreeMap<&'a ModelId, String>);

impl<'a> ModelNames<'a> {
    fn new(report: &'a Report) -> Self {
        let models = report.total.by_model.keys();
        let mut providers: BTreeMap<&str, usize> = BTreeMap::new();
        for model in models.clone() {
            *providers.entry(&model.id).or_default() += 1;
        }
        let name = |model: &ModelId| match providers[&*model.id] {
            1 => model.id.to_string(),
            _ => model.to_string(),
        };
        Self(models.map(|model| (model, name(model))).collect())
    }

    fn get(&self, model: &ModelId) -> &str {
        &self.0[model]
    }
}

struct Table<'a> {
    report: &'a Report,
    query: &'a Query,
    options: &'a TableOptions,
    names: &'a ModelNames<'a>,
    layout: Layout,
}

impl Table<'_> {
    fn build(&self) -> (Vec<Column>, Vec<TableRow>) {
        let mut rows = vec![self.header()];
        for section in &self.report.sections {
            if let Some(project) = &section.project {
                rows.push(self.project_row(project));
            }
            for row in &section.rows {
                let last = self.last_activity(row);
                rows.push(self.row(
                    self.label(&row.label),
                    self.models(&row.tally),
                    row.tally.usage,
                    last,
                ));
                rows.extend(self.breakdown(&row.tally));
            }
        }
        let mut total = self.row(
            vec![vec![text(TOTAL)]],
            Vec::new(),
            self.report.total.usage,
            None,
        );
        for span in total.cells.iter_mut().flatten().flatten() {
            span.emphasis = Emphasis::BOLD;
        }
        rows.push(total);
        rows.extend(self.breakdown(&self.report.total));
        (self.columns(&rows), rows)
    }

    fn is_session(&self) -> bool {
        self.report.period == Period::Session
    }

    fn has_last_activity(&self) -> bool {
        self.is_session() && !self.layout.is_short()
    }

    fn header(&self) -> TableRow {
        let first = match self.report.period {
            Period::Day => "Date",
            Period::Week(_) => "Week",
            Period::Month => "Month",
            Period::Session => "Session",
        };
        let mut names = vec![first, "Models", "Input", "Output"];
        if self.layout == Layout::Wide {
            names.extend(["Cache Create", "Cache Read", "Total Tokens"]);
        }
        if self.options.show_cost {
            names.push("Cost (USD)");
        }
        if self.has_last_activity() {
            names.push("Last Activity");
        }
        let cell = |name| {
            vec![vec![Span::with_emphasis(
                name,
                StyleToken::Heading,
                Emphasis::BOLD,
            )]]
        };
        TableRow {
            cells: names.into_iter().map(cell).collect(),
            header: true,
        }
    }

    /// Numbers and dates are never broken, only what is above them.
    fn columns(&self, rows: &[TableRow]) -> Vec<Column> {
        let width = |line: &Vec<Span>| {
            let line = Line {
                kind: LineKind::TableRow,
                spans: line.clone(),
            };
            line.width()
        };
        let widest = |c: usize| {
            let header = rows[0].cells[c].iter().flatten();
            let words = header.flat_map(|span| span.text.split(' ')).map(str::len);
            let cells = rows[1..].iter().filter_map(|row| row.cells.get(c));
            let cells = cells.flatten().map(width);
            words.chain(cells).max().unwrap_or(0)
        };
        let number = 2..rows[0].cells.len() - usize::from(self.has_last_activity());
        (0..rows[0].cells.len())
            .map(|c| Column {
                align: if number.contains(&c) {
                    Align::Right
                } else {
                    Align::Left
                },
                min_width: match c {
                    0 if self.is_session() && self.layout == Layout::Wide => SESSION_MIN_WIDTH,
                    0 if self.is_session() => TEXT_MIN_WIDTH,
                    1 if self.layout == Layout::Wide => WIDE_MODELS_MIN_WIDTH,
                    1 if self.layout == Layout::Shortest => TEXT_MIN_WIDTH,
                    _ => widest(c),
                },
            })
            .collect()
    }

    fn row(
        &self,
        label: TableCell,
        models: TableCell,
        usage: Usage,
        last_activity: Option<Date>,
    ) -> TableRow {
        let tokens = usage.tokens;
        let mut counts = vec![tokens.input, tokens.output];
        if self.layout == Layout::Wide {
            counts.extend([tokens.cache_creation, tokens.cache_read, tokens.total()]);
        }
        let count = |count| match self.layout {
            Layout::Wide | Layout::Compact => grouped(count),
            Layout::Short | Layout::Shortest => format_tokens(count),
        };
        let numbers = counts.into_iter().map(count);
        let cost = self.options.show_cost.then(|| money(&usage.cost));
        let last = last_activity.map(|date| date.to_string());
        let rest = numbers.chain(cost).chain(last);
        TableRow {
            cells: [label, models]
                .into_iter()
                .chain(rest.map(|value| vec![vec![text(&value)]]))
                .collect(),
            header: false,
        }
    }

    /// The directory takes the wide column, above the rows of its usage.
    fn project_row(&self, project: &str) -> TableRow {
        let mut name = text(&self.short_dir(project));
        name.emphasis = Emphasis::BOLD;
        TableRow {
            cells: vec![Vec::new(), vec![vec![name]]],
            header: false,
        }
    }

    fn breakdown(&self, tally: &Tally) -> Vec<TableRow> {
        if !self.options.breakdown {
            return Vec::new();
        }
        let row = |(model, usage): (&ModelId, &Usage)| {
            let name = vec![text(&format!("{BRANCH}{}", self.names.get(model)))];
            self.row(Vec::new(), vec![name], *usage, None)
        };
        tally.breakdown().into_iter().map(row).collect()
    }

    fn models(&self, tally: &Tally) -> TableCell {
        let names: BTreeSet<&str> = tally
            .by_model
            .keys()
            .map(|model| self.names.get(model))
            .collect();
        let line = |name| vec![text(&format!("{BULLET}{name}"))];
        names.into_iter().map(line).collect()
    }

    fn label(&self, label: &Label) -> TableCell {
        match label {
            Label::Start(start) if self.report.period == Period::Month => {
                vec![vec![text(&start.strftime(MONTH).to_string())]]
            }
            Label::Start(start) => vec![vec![text(&start.to_string())]],
            Label::Session {
                id,
                title,
                cwd,
                last_ms,
                ..
            } => {
                let mut lines = vec![vec![text(title)], vec![dim(&self.short_dir(cwd))]];
                match self.layout {
                    Layout::Wide => lines.push(vec![dim(&id.to_string())]),
                    Layout::Compact => {}
                    Layout::Short | Layout::Shortest => {
                        lines.push(vec![text(&self.query.date(*last_ms).to_string())]);
                    }
                }
                lines
            }
        }
    }

    fn last_activity(&self, row: &Row) -> Option<Date> {
        match row.label {
            Label::Session { last_ms, .. } if self.has_last_activity() => {
                Some(self.query.date(last_ms))
            }
            _ => None,
        }
    }

    fn short_dir(&self, dir: &str) -> String {
        let below_home = self
            .options
            .home
            .as_ref()
            .and_then(|home| Path::new(dir).strip_prefix(home).ok());
        match below_home {
            Some(rest) => Path::new("~").join(rest).display().to_string(),
            None => dir.to_owned(),
        }
    }
}

/// Titles and paths may hold control characters, which a terminal would obey.
fn text(value: &str) -> Span {
    let printable: String = value.chars().filter(|c| !c.is_control()).collect();
    Span::new(printable, StyleToken::Text)
}

fn dim(value: &str) -> Span {
    Span {
        style: StyleToken::TableBorder,
        ..text(value)
    }
}

fn grouped(count: u64) -> String {
    let digits = count.to_string();
    let mut out = String::with_capacity(digits.len() + digits.len() / DIGITS_PER_GROUP);
    for (i, digit) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(DIGITS_PER_GROUP) {
            out.push(',');
        }
        out.push(digit);
    }
    out
}

fn money(cost: &Cost) -> String {
    const CENTS: f64 = 100.0;
    let Some(total) = cost.total() else {
        return NO_COST.to_owned();
    };
    let mark = if cost.estimated.is_some() { "~" } else { "" };
    let cents = (total * CENTS).round() as u64;
    format!("{mark}${}.{:02}", grouped(cents / 100), cents % 100)
}

/// {line} as text for the terminal, with colours when {styled}.
pub fn to_terminal(line: &Line, styled: bool) -> String {
    let span = |span: &Span| {
        if !styled || span.text.trim().is_empty() {
            return span.text.clone();
        }
        let text = span.text.as_str();
        let text = match span.style {
            StyleToken::Heading => text.cyan(),
            StyleToken::TableBorder => text.dark_grey(),
            _ => text.stylize(),
        };
        let text = if span.emphasis.bold {
            text.bold()
        } else {
            text
        };
        text.to_string()
    };
    let text: String = line.spans.iter().map(span).collect();
    text.replace(FIXED_BLANK, " ")
}
