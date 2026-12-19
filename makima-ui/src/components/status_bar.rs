use std::borrow::Cow;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use super::{RetryInfo, Status};
use makima_agent::AgentId;
use makima_lua::StatusContentSnapshot;
#[cfg(test)]
use makima_lua::StatusEntry;

use crate::animation::spinner_frame;
use crate::click::{ClickTarget, HitTarget};
use crate::components::truncate;
use crate::theme;

use makima_providers::format_tokens;
use makima_storage::store::StoreStatus;
use notify::{Event, RecommendedWatcher, RecursiveMode, Watcher};
use ratatui::Frame;
use ratatui::layout::{Alignment, Constraint, Layout, Rect};
use ratatui::style::{Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::Paragraph;
use tracing::info;
use unicode_width::UnicodeWidthStr;

use crate::repaint::{Cadence, Dirty};

const TRUNCATE_PREFIX: &str = "..";
const IDLE_SPINNER: &str = "  ";
const PLUGIN_SEPARATOR: &str = " ";
const FAST_LABEL: &str = " [fast]";
const WORKFLOW_LABEL: &str = " [workflow]";
const RESTRICTED_LABEL: &str = " [restricted]";
const NORMAL_LABEL: &str = " [normal]";
const YOLO_LABEL: &str = " [yolo]";
const YOLO_DIM_FACTOR: f32 = 0.15;
const SUBAGENT_LABEL_PREFIX: &str = "\u{21b3} ";
const THINKING_PENDING_MARKER: &str = "?";
pub(crate) const STORAGE_DISCONNECTED_LABEL: &str = "storage disconnected";
const SECS_PER_MINUTE: u64 = 60;
const SECS_PER_HOUR: u64 = 3600;

/// Distinct footer badge for a focused subagent chat, contrasted with the
/// plain `[name]` used for the main chat.
pub(crate) fn subagent_label(name: &str) -> String {
    format!(" [{SUBAGENT_LABEL_PREFIX}{name}]")
}

pub struct UsageStats {
    /// The whole session's bill, drawn next to the focused chat's own once
    /// subagents make the two differ.
    pub global_cost: Option<f64>,
    pub context_size: u32,
    pub cost: Option<f64>,
    pub context_window: u32,
    pub show_global: bool,
}

pub struct StatusBarContext<'a> {
    pub status: &'a Status,
    pub mode_label: Cow<'static, str>,
    pub mode_style: Style,
    /// The model the visible turn is running on, or the session's model when
    /// idle.
    pub model_id: &'a str,
    /// Set when a model change has been adopted but the run has not reached
    /// its next request yet. Showing the new name would claim a switch that
    /// has not happened; showing only the old one would look like the change
    /// was ignored.
    pub model_switch_queued: bool,
    pub stats: UsageStats,
    pub auto_scroll: bool,
    pub retry_info: Option<&'a RetryInfo>,
    pub thinking_label: Option<Cow<'static, str>>,
    pub fast: bool,
    pub workflow: bool,
    pub yolo: bool,
    pub restricted: bool,
    pub restoring: bool,
    pub status_content: Option<&'a StatusContentSnapshot>,
    pub displayed_agent: Option<AgentId>,
    pub suppress_status_content: bool,
    pub hover: Option<ClickTarget>,
    /// `None` until discovery says whether the model thinks. The chosen level
    /// is kept meanwhile but not sent, so its chip carries a pending marker.
    pub thinking_supported: Option<bool>,
    pub storage: StoreStatus,
    pub storage_refusal: Option<&'a str>,
}

pub struct StatusBar {
    flash: Option<(String, Instant)>,
    writer_warning: Option<String>,
    started_at: Instant,
    cwd: PathBuf,
    cwd_branch: String,
    pub flash_duration: Duration,
    branch_watcher: Option<BranchWatcher>,
}

struct BranchWatcher {
    /// Nothing reads this field. It is here so it dies with the bar, and
    /// dropping it stops notify's event thread and closes the inotify fd.
    _watcher: RecommendedWatcher,
    rx: flume::Receiver<()>,
}

impl StatusBar {
    pub fn new(flash_duration: Duration, cwd: PathBuf) -> Self {
        Self {
            flash: None,
            writer_warning: None,
            started_at: Instant::now(),
            cwd_branch: cwd_branch_label(&cwd),
            branch_watcher: watch_branch(&cwd),
            cwd,
            flash_duration,
        }
    }

    /// The single place a flash is set. Some failures surface nowhere else,
    /// and a flash is gone within seconds, so mirror it to the log: tracing a
    /// reported error afterwards should not depend on catching the status bar
    /// before it clears.
    pub fn flash(&mut self, msg: String) {
        info!(flash = %msg, "status flash");
        self.flash = Some((msg, Instant::now()));
    }

    #[cfg(test)]
    pub fn flash_text(&self) -> Option<&str> {
        self.flash.as_ref().map(|(s, _)| s.as_str())
    }

    pub fn set_cwd(&mut self, cwd: PathBuf) {
        if self.cwd == cwd {
            return;
        }
        self.cwd_branch = cwd_branch_label(&cwd);
        drop(self.branch_watcher.take());
        self.branch_watcher = watch_branch(&cwd);
        self.cwd = cwd;
    }

    pub(crate) fn cwd_branch(&self) -> &str {
        &self.cwd_branch
    }

    pub fn poll_branch_update(&mut self) -> Dirty {
        let Some(watcher) = &self.branch_watcher else {
            return Dirty::NO;
        };
        if watcher.rx.try_iter().next().is_none() {
            return Dirty::NO;
        }
        let branch = cwd_branch_label(&self.cwd);
        let changed = branch != self.cwd_branch;
        self.cwd_branch = branch;
        Dirty::from(changed)
    }

    pub(crate) fn set_writer_warning(&mut self, warning: Option<String>) -> Dirty {
        if self.writer_warning == warning {
            return Dirty::NO;
        }
        self.writer_warning = warning;
        Dirty::YES
    }

    pub fn clear_flash(&mut self) {
        self.flash = None;
    }

    pub fn clear_expired_hint(&mut self) -> Dirty {
        if self
            .flash
            .as_ref()
            .is_none_or(|(_, t)| t.elapsed() < self.flash_duration)
        {
            return Dirty::NO;
        }
        self.flash = None;
        Dirty::YES
    }

    /// The bar spins for a whole turn, again while a restore is in flight, and
    /// it counts a retry down and a storage outage up by the second. It sits
    /// next to [`Self::view`] so a new moving span cannot forget to claim its
    /// frames.
    pub fn cadence(
        status: &Status,
        restoring: bool,
        retrying: bool,
        storage: StoreStatus,
    ) -> Cadence {
        Cadence::when(
            *status == Status::Streaming
                || restoring
                || retrying
                || matches!(storage, StoreStatus::Disconnected { .. }),
            Cadence::SPINNER,
        )
    }

    pub fn view(&self, frame: &mut Frame, area: Rect, ctx: &StatusBarContext) -> Vec<HitTarget> {
        let hovered = |target: ClickTarget| ctx.hover == Some(target);
        let permission_label = if ctx.yolo { YOLO_LABEL } else { NORMAL_LABEL };
        let permission_width = (permission_label.width() as u16).min(area.width);
        let permission_area = Rect::new(
            area.right().saturating_sub(permission_width),
            area.y,
            permission_width,
            area.height,
        );
        let area = Rect::new(
            area.x,
            area.y,
            area.width.saturating_sub(permission_width),
            area.height,
        );
        let permission_style = if ctx.yolo {
            theme::dim_style(theme::current().error, YOLO_DIM_FACTOR)
        } else {
            theme::current().status_dim
        };
        let permission_style = if hovered(ClickTarget::PermissionChip) {
            permission_style.add_modifier(Modifier::UNDERLINED)
        } else {
            permission_style
        };
        frame.render_widget(
            Paragraph::new(Span::styled(permission_label, permission_style)),
            permission_area,
        );
        let mut left_spans = Vec::new();

        let mode_idx = left_spans.len();
        let mode_style = if hovered(ClickTarget::ModeChip) {
            ctx.mode_style.add_modifier(Modifier::UNDERLINED)
        } else {
            ctx.mode_style
        };
        left_spans.push(Span::styled(format!(" {}", ctx.mode_label), mode_style));

        // A turn and a restore share one slot, blank when idle, so nothing
        // after it moves when either starts or stops.
        let spinner_style = if *ctx.status == Status::Streaming {
            Some(theme::current().spinner)
        } else {
            ctx.restoring.then(|| theme::current().status_notice)
        };
        left_spans.push(match spinner_style {
            Some(style) => {
                let ch = spinner_frame(self.started_at.elapsed().as_millis());
                Span::styled(format!(" {ch}"), style)
            }
            None => Span::raw(IDLE_SPINNER),
        });

        let mut autoscroll_idx = None;
        if !ctx.auto_scroll {
            autoscroll_idx = Some(left_spans.len());
            let style = if hovered(ClickTarget::AutoScrollChip) {
                theme::current()
                    .status_dim
                    .add_modifier(Modifier::UNDERLINED)
            } else {
                theme::current().status_dim
            };
            left_spans.push(Span::styled(" auto-scroll paused", style));
        }

        if let Some(retry) = ctx.retry_info {
            let secs = retry
                .deadline
                .saturating_duration_since(Instant::now())
                .as_secs();
            left_spans.push(Span::styled(
                format!(" {}", retry.message),
                theme::current().status_retry_error,
            ));
            left_spans.push(Span::styled(
                format!(" · retrying in {secs}s (#{})", retry.attempt),
                theme::current().status_retry_info,
            ));
        }

        // Notices take what the chips leave, so they come last, below.
        let storage_notice = match ctx.storage {
            StoreStatus::Disconnected { since_ms } => {
                let label = disconnected_label(since_ms, now_ms());
                Some(match ctx.storage_refusal {
                    Some(refusal) => format!(" {label}: {refusal}"),
                    None => format!(" {label}"),
                })
            }
            StoreStatus::Connected => None,
        };

        let mut right_spans = Vec::new();
        let mut model_idx = None;
        let mut thinking_idx = None;
        let mut status_base = None;
        let mut status_clicks: Vec<(usize, u32)> = Vec::new();

        match ctx.status {
            Status::Error { message: e, .. } => {
                left_spans.push(Span::styled(format!(" {e}"), theme::current().error));
            }
            _ => {
                let pct = if ctx.stats.context_window > 0 {
                    (ctx.stats.context_size as f64 / ctx.stats.context_window as f64 * 100.0) as u32
                } else {
                    0
                };

                let mut rest_spans = Vec::new();

                if let Some(ref label) = ctx.thinking_label {
                    thinking_idx = Some(rest_spans.len());
                    let pending = if ctx.thinking_supported.is_none() {
                        THINKING_PENDING_MARKER
                    } else {
                        ""
                    };
                    rest_spans.push(Span::styled(
                        format!(" [{label}{pending}]"),
                        if hovered(ClickTarget::ThinkingChip) {
                            theme::current()
                                .status_dim
                                .add_modifier(Modifier::UNDERLINED)
                        } else {
                            theme::current().status_dim
                        },
                    ));
                } else if ctx.thinking_supported == Some(true) {
                    thinking_idx = Some(rest_spans.len());
                    rest_spans.push(Span::styled(
                        " [thinking: off]",
                        if hovered(ClickTarget::ThinkingChip) {
                            theme::current()
                                .status_dim
                                .add_modifier(Modifier::UNDERLINED)
                        } else {
                            theme::current().status_dim
                        },
                    ));
                }

                if ctx.fast {
                    rest_spans.push(Span::styled(FAST_LABEL, theme::current().status_dim));
                }
                if ctx.workflow {
                    rest_spans.push(Span::styled(WORKFLOW_LABEL, theme::current().status_dim));
                }
                if ctx.restricted {
                    rest_spans.push(Span::styled(RESTRICTED_LABEL, theme::current().status_dim));
                }

                let mut figures = format!(
                    " {}/{} ({}%) ",
                    format_tokens(ctx.stats.context_size),
                    format_tokens(ctx.stats.context_window),
                    pct,
                );
                if let Some(cost) = ctx.stats.cost {
                    figures += &format!("${cost:.3} ");
                }
                if let Some(global) = ctx.stats.global_cost.filter(|_| ctx.stats.show_global) {
                    figures += &format!(" \u{03a3}${global:.3} ");
                }

                let left_width: usize = left_spans.iter().map(Span::width).sum();
                let rest_width: usize = rest_spans.iter().map(Span::width).sum();
                // The figures give way before the settings to their right.
                let figures =
                    truncate::head(&figures, (area.width as usize).saturating_sub(rest_width));
                let available =
                    (area.width as usize).saturating_sub(left_width + figures.width() + rest_width);
                let model_text = if ctx.model_switch_queued {
                    Cow::Owned(format!("{} {MODEL_SWITCH_QUEUED}", ctx.model_id))
                } else {
                    Cow::Borrowed(ctx.model_id)
                };
                let model_min_width = 8.min(model_text.width());
                let (mut plugin_spans, clicks) = if !ctx.suppress_status_content {
                    ctx.status_content
                        .map(|snapshot| {
                            status_content_spans(
                                snapshot,
                                ctx.displayed_agent,
                                available
                                    .saturating_sub(model_min_width + PLUGIN_SEPARATOR.width()),
                            )
                        })
                        .unwrap_or_default()
                } else {
                    (Vec::new(), Vec::new())
                };
                status_clicks = clicks;
                if !plugin_spans.is_empty() {
                    plugin_spans.push(Span::raw(PLUGIN_SEPARATOR));
                }
                let plugin_width: usize = plugin_spans.iter().map(Span::width).sum();
                // `truncate_tail` keeps the tail, so a narrow bar collapses to
                // the incoming model, which is the half worth keeping.
                let model =
                    truncate_tail(&model_text, available.saturating_sub(plugin_width)).into_owned();

                right_spans.push(Span::styled(
                    figures.to_owned(),
                    Style::new().fg(theme::current().foreground),
                ));
                status_base = Some(right_spans.len());
                right_spans.extend(plugin_spans);
                model_idx = Some(right_spans.len());
                right_spans.push(Span::styled(
                    model,
                    if hovered(ClickTarget::ModelChip) {
                        theme::current()
                            .status_dim
                            .add_modifier(Modifier::UNDERLINED)
                    } else {
                        theme::current().status_dim
                    },
                ));
                let rest_base = right_spans.len();
                if let Some(idx) = thinking_idx {
                    thinking_idx = Some(rest_base + idx);
                }
                right_spans.append(&mut rest_spans);
            }
        }

        let flash_notice = self
            .writer_warning
            .as_deref()
            .or_else(|| self.flash.as_ref().map(|(msg, _)| msg.as_str()))
            .map(|msg| format!(" {msg}"));
        let taken: usize = left_spans.iter().chain(&right_spans).map(Span::width).sum();
        let mut room = usize::from(area.width).saturating_sub(taken);
        for (notice, style) in [
            (storage_notice, theme::current().error),
            (flash_notice, theme::current().status_notice),
        ] {
            let Some(notice) = notice.filter(|_| room > 0) else {
                continue;
            };
            let notice = truncate::ellipsize_end(&notice, room, TRUNCATE_PREFIX).into_owned();
            room = room.saturating_sub(notice.width());
            left_spans.push(Span::styled(notice, style));
        }

        let [left_area, right_area] = Layout::horizontal([
            Constraint::Min(0),
            Constraint::Length(right_spans.iter().map(|s| s.width() as u16).sum()),
        ])
        .areas(area);

        let mut hits = Vec::new();
        if !permission_area.is_empty() {
            hits.push(HitTarget {
                rect: permission_area,
                target: ClickTarget::PermissionChip,
            });
        }
        if let Some(rect) = span_rect(left_area, &left_spans, mode_idx) {
            hits.push(HitTarget {
                rect,
                target: ClickTarget::ModeChip,
            });
        }
        if let Some(idx) = autoscroll_idx
            && let Some(rect) = span_rect(left_area, &left_spans, idx)
        {
            hits.push(HitTarget {
                rect,
                target: ClickTarget::AutoScrollChip,
            });
        }
        let model_rect = model_idx.and_then(|idx| span_rect(right_area, &right_spans, idx));
        let status_rects: Vec<(Rect, u32)> = status_base
            .map(|base| {
                status_clicks
                    .iter()
                    .filter_map(|(idx, id)| {
                        span_rect(right_area, &right_spans, base + idx).map(|rect| (rect, *id))
                    })
                    .collect()
            })
            .unwrap_or_default();
        let thinking_rect = thinking_idx.and_then(|idx| span_rect(right_area, &right_spans, idx));
        frame.render_widget(Paragraph::new(Line::from(left_spans)), left_area);
        frame.render_widget(
            Paragraph::new(Line::from(right_spans)).alignment(Alignment::Right),
            right_area,
        );
        if let Some(rect) = model_rect {
            hits.push(HitTarget {
                rect,
                target: ClickTarget::ModelChip,
            });
        }
        if let Some(rect) = thinking_rect {
            hits.push(HitTarget {
                rect,
                target: ClickTarget::ThinkingChip,
            });
        }
        for (rect, id) in status_rects {
            hits.push(HitTarget {
                rect,
                target: ClickTarget::StatusEntry(id),
            });
        }
        hits
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_millis() as u64)
}

fn disconnected_label(since_ms: u64, now_ms: u64) -> String {
    let secs = now_ms.saturating_sub(since_ms) / 1000;
    let elapsed = if secs < SECS_PER_MINUTE {
        format!("{secs}s")
    } else if secs < SECS_PER_HOUR {
        format!("{}m{}s", secs / SECS_PER_MINUTE, secs % SECS_PER_MINUTE)
    } else {
        format!(
            "{}h{}m",
            secs / SECS_PER_HOUR,
            secs % SECS_PER_HOUR / SECS_PER_MINUTE
        )
    };
    format!("{STORAGE_DISCONNECTED_LABEL} {elapsed}")
}

fn span_rect(area: Rect, spans: &[Span], index: usize) -> Option<Rect> {
    let span = spans.get(index)?;
    let x = area.x + spans[..index].iter().map(Span::width).sum::<usize>() as u16;
    let right = x.saturating_add(span.width() as u16).min(area.right());
    (right > x && x < area.right()).then(|| Rect::new(x, area.y, right - x, 1))
}

fn status_content_spans(
    snapshot: &StatusContentSnapshot,
    displayed: Option<AgentId>,
    max_width: usize,
) -> (Vec<Span<'static>>, Vec<(usize, u32)>) {
    let mut remaining = max_width;
    let mut spans = Vec::new();
    let mut clicks = Vec::new();
    let mut has_content = false;
    for entries in snapshot.for_agent(displayed) {
        let mut owner_has_content = false;
        for entry in entries {
            if entry.text.is_empty() {
                continue;
            }
            let separator = usize::from(has_content && !owner_has_content);
            if remaining <= separator {
                return (spans, clicks);
            }
            remaining -= separator;
            let clipped = truncate::head(&entry.text, remaining);
            let width = clipped.width();
            if width == 0 {
                continue;
            }
            if separator != 0 {
                spans.push(Span::raw(" "));
            }
            remaining -= width;
            if let Some(id) = entry.click {
                clicks.push((spans.len(), id));
            }
            spans.push(Span::styled(
                clipped.to_owned(),
                theme::style_by_name(&entry.style),
            ));
            has_content = true;
            owner_has_content = true;
        }
    }
    (spans, clicks)
}

/// Marks a model change adopted but not yet reached by the run, which picks
/// one up at its next request rather than mid-flight.
const MODEL_SWITCH_QUEUED: &str = "[switch queued]";

pub(crate) fn truncate_tail(s: &str, max_width: usize) -> Cow<'_, str> {
    truncate::ellipsize_start(s, max_width, TRUNCATE_PREFIX)
}

fn collapse_home(path: &str) -> String {
    let Some(home) = makima_storage::paths::home() else {
        return path.to_string();
    };
    collapse_home_with(path, &home.to_string_lossy())
}

fn collapse_home_with(path: &str, home: &str) -> String {
    path.strip_prefix(home)
        .map(|rest| format!("~{rest}"))
        .unwrap_or_else(|| path.to_string())
}

fn cwd_branch_label(cwd: &Path) -> String {
    let cwd = cwd.to_string_lossy();
    let label = collapse_home(&cwd);
    match detect_branch(&cwd) {
        Some(branch) => format!("{label}:{branch}"),
        None => label,
    }
}

fn detect_branch(cwd: &str) -> Option<String> {
    let head = std::fs::read_to_string(find_git_dir(Path::new(cwd))?.join("HEAD")).ok()?;
    let head = head.trim();
    head.strip_prefix("ref: refs/heads/")
        .map(str::to_string)
        .or_else(|| Some(head.get(..7)?.to_string()))
}

fn find_git_dir(cwd: &Path) -> Option<std::path::PathBuf> {
    let mut dir = cwd;
    loop {
        let git = dir.join(".git");
        if git.is_dir() {
            return Some(git);
        }
        if git.is_file() {
            // Linked worktrees store a pointer here instead of a Git directory.
            let contents = std::fs::read_to_string(git).ok()?;
            let path = contents.trim().strip_prefix("gitdir: ")?;
            let path = Path::new(path);
            return Some(if path.is_absolute() {
                path.to_path_buf()
            } else {
                dir.join(path)
            });
        }
        dir = dir.parent()?;
    }
}

fn watch_branch(cwd: &Path) -> Option<BranchWatcher> {
    let git_dir = find_git_dir(cwd)?;
    let (tx, rx) = flume::bounded(1);
    let mut watcher = notify::recommended_watcher(move |res: Result<Event, _>| {
        if res.is_ok_and(|e| e.paths.iter().any(|p| p.ends_with("HEAD"))) {
            let _ = tx.try_send(());
        }
    })
    .ok()?;
    watcher.watch(&git_dir, RecursiveMode::NonRecursive).ok()?;
    Some(BranchWatcher {
        _watcher: watcher,
        rx,
    })
}

#[cfg(test)]
mod tests {
    use std::env;
    use std::fs;
    use std::sync::Arc;

    use super::*;
    use crate::repaint::expect::QUIET;
    use makima_providers::{Effort, ThinkingConfig, ThinkingConfigExt};
    use ratatui::buffer::Buffer;
    use tempfile::TempDir;
    use test_case::test_case;

    const FLASH_TTL: Duration = Duration::from_secs(3600);
    const FLASH_MSG: &str = "Copied";
    const STALE_BRANCH: &str = "/nowhere:gone";
    const BAR_WIDTH: u16 = 120;
    const MODEL_ID: &str = "test-model";
    const MODE_LABEL: &str = "build";
    const CONTEXT_SIZE: u32 = 12_000;
    const CHAT_COST: f64 = 0.25;
    const CHAT_COST_TEXT: &str = "$0.250";
    const SESSION_COST: f64 = 1.5;
    const SESSION_COST_TEXT: &str = "\u{03a3}$1.500";
    const SIGMA: char = '\u{03a3}';
    const PLUGIN_TEXT: &str = "PLUGIN";
    const PLUGIN_CLICK: u32 = 7;
    const THINKING: &str = "high";
    const THINKING_TEXT: &str = " [high]";
    const AUTO_SCROLL_TEXT: &str = " auto-scroll paused";
    /// Wide enough for every item of [`full_context`] at its full width.
    const FULL_WIDTH: u16 = 200;
    /// Only guards against hangs; generous so a loaded runner cannot trip it.
    const WATCHER_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(30);

    fn test_cwd() -> PathBuf {
        env::current_dir().unwrap()
    }

    fn render_context(status_content: Option<&StatusContentSnapshot>, width: u16) -> String {
        render_context_with(status_content, width, false)
    }

    fn render_context_with(
        status_content: Option<&StatusContentSnapshot>,
        width: u16,
        model_switch_queued: bool,
    ) -> String {
        let ctx = StatusBarContext {
            model_switch_queued,
            status_content,
            ..context(&Status::Idle)
        };
        draw(&StatusBar::new(FLASH_TTL, test_cwd()), &ctx, width).0
    }

    fn context(status: &Status) -> StatusBarContext<'_> {
        StatusBarContext {
            status,
            mode_label: Cow::Borrowed(MODE_LABEL),
            mode_style: Style::default(),
            model_id: MODEL_ID,
            model_switch_queued: false,
            stats: UsageStats {
                global_cost: None,
                context_size: CONTEXT_SIZE,
                cost: Some(CHAT_COST),
                context_window: crate::components::TEST_CONTEXT_WINDOW,
                show_global: false,
            },
            auto_scroll: true,
            retry_info: None,
            thinking_label: None,
            fast: false,
            workflow: false,
            yolo: false,
            restricted: false,
            restoring: false,
            status_content: None,
            displayed_agent: None,
            suppress_status_content: false,
            hover: None,
            thinking_supported: Some(false),
            storage: StoreStatus::Connected,
            storage_refusal: None,
        }
    }

    fn plugin_content() -> StatusContentSnapshot {
        StatusContentSnapshot {
            entries: vec![(
                Arc::from("usage"),
                vec![StatusEntry {
                    text: PLUGIN_TEXT.into(),
                    style: "accent".into(),
                    click: Some(PLUGIN_CLICK),
                }],
            )],
            generation: 1,
            ..Default::default()
        }
    }

    /// Shows every item that can share the bar with the others.
    fn full_context(content: &StatusContentSnapshot) -> StatusBarContext<'_> {
        let mut ctx = StatusBarContext {
            auto_scroll: false,
            thinking_label: Some(Cow::Borrowed(THINKING)),
            fast: true,
            workflow: true,
            restricted: true,
            status_content: Some(content),
            ..context(&Status::Idle)
        };
        ctx.stats.global_cost = Some(SESSION_COST);
        ctx.stats.show_global = true;
        ctx
    }

    fn draw(
        bar: &StatusBar,
        ctx: &StatusBarContext,
        width: u16,
    ) -> (String, Buffer, Vec<HitTarget>) {
        let mut terminal =
            ratatui::Terminal::new(ratatui::backend::TestBackend::new(width, 1)).unwrap();
        let mut hits = Vec::new();
        terminal
            .draw(|f| {
                hits = bar.view(f, f.area(), ctx);
            })
            .unwrap();
        let buffer = terminal.backend().buffer().clone();
        (crate::components::buffer_text(&buffer), buffer, hits)
    }

    #[test]
    fn status_bar_puts_changing_items_inside_the_steady_ones() {
        let content = plugin_content();
        let mut bar = StatusBar::new(FLASH_TTL, test_cwd());
        bar.flash(FLASH_MSG.into());
        let ctx = StatusBarContext {
            status: &Status::Streaming,
            ..full_context(&content)
        };
        let text = draw(&bar, &ctx, FULL_WIDTH).0;
        let spinner = text.find(|ch: char| !ch.is_ascii()).unwrap();
        let [mode, rest @ ..] = [
            MODE_LABEL,
            AUTO_SCROLL_TEXT,
            FLASH_MSG,
            "12.0k/200.0k (6%)",
            CHAT_COST_TEXT,
            SESSION_COST_TEXT,
            PLUGIN_TEXT,
            MODEL_ID,
            THINKING_TEXT,
            FAST_LABEL,
            WORKFLOW_LABEL,
            RESTRICTED_LABEL,
            NORMAL_LABEL,
        ]
        .map(|item| text.find(item).unwrap_or_else(|| panic!("{item}: {text}")));
        assert!(mode < spinner && spinner < rest[0], "{text}");
        assert!(rest.is_sorted(), "{text}");
        assert!(text.ends_with(NORMAL_LABEL), "{text}");
    }

    #[test_case(|ctx| ctx.status = &Status::Streaming ; "streaming")]
    #[test_case(|ctx| ctx.restoring = true ; "restoring")]
    #[test_case(|ctx| { ctx.status = &Status::Streaming; ctx.restoring = true } ; "streaming_during_a_restore")]
    #[test_case(|ctx| ctx.stats.cost = Some(100.0 * CHAT_COST) ; "growing_cost")]
    #[test_case(|ctx| ctx.stats.context_size = 10 * CONTEXT_SIZE ; "growing_context")]
    #[test_case(|ctx| ctx.stats.show_global = false ; "no_session_total")]
    #[test_case(|ctx| ctx.status_content = None ; "no_plugin_content")]
    fn steady_items_stay_in_place(change: fn(&mut StatusBarContext)) {
        let content = plugin_content();
        let bar = StatusBar::new(FLASH_TTL, test_cwd());
        let places = |ctx: &StatusBarContext| {
            let (text, _, hits) = draw(&bar, ctx, FULL_WIDTH);
            let places: Vec<_> = hits
                .into_iter()
                .filter(|hit| !matches!(hit.target, ClickTarget::StatusEntry(_)))
                .map(|hit| (hit.target, hit.rect))
                .collect();
            (places, text)
        };
        let mut ctx = full_context(&content);
        let (before, before_text) = places(&ctx);
        change(&mut ctx);
        let (after, after_text) = places(&ctx);
        assert_ne!(before_text, after_text);
        assert_eq!(before, after, "\n{before_text}\n{after_text}");
    }

    #[test]
    fn click_targets_cover_their_text_at_every_width() {
        let content = plugin_content();
        let bar = StatusBar::new(FLASH_TTL, test_cwd());
        for width in 1..=FULL_WIDTH {
            let (text, buffer, hits) = draw(&bar, &full_context(&content), width);
            for HitTarget { rect, target } in hits {
                let label = match target {
                    ClickTarget::ModeChip => Cow::Owned(format!(" {MODE_LABEL}")),
                    ClickTarget::AutoScrollChip => AUTO_SCROLL_TEXT.into(),
                    ClickTarget::StatusEntry(PLUGIN_CLICK) => PLUGIN_TEXT.into(),
                    ClickTarget::ModelChip => truncate_tail(MODEL_ID, rect.width.into()),
                    ClickTarget::ThinkingChip => THINKING_TEXT.into(),
                    ClickTarget::PermissionChip => NORMAL_LABEL.into(),
                    other => panic!("unexpected {other:?}"),
                };
                let covered: String = (rect.x..rect.right())
                    .map(|x| buffer[(x, rect.y)].symbol())
                    .collect();
                assert!(
                    label.starts_with(&covered),
                    "{target:?} covers {covered:?} at {width}: {text}"
                );
            }
        }
    }

    #[test]
    fn a_bar_too_narrow_for_its_figures_keeps_the_settings() {
        let ctx = StatusBarContext {
            thinking_label: Some(Cow::Borrowed(THINKING)),
            restricted: true,
            ..context(&Status::Idle)
        };
        let text = draw(&StatusBar::new(FLASH_TTL, test_cwd()), &ctx, 40).0;
        assert!(!text.contains(CHAT_COST_TEXT), "{text}");
        assert!(
            text.contains(&format!("{THINKING_TEXT}{RESTRICTED_LABEL}")),
            "{text}"
        );
    }

    /// A run picks a changed model up at its next request, so between the
    /// change and that request the bar has to say the switch is pending: the
    /// new name alone would claim a switch that has not happened, and the old
    /// name alone looks like the change was ignored.
    #[test_case(true ; "queued_switch_is_marked")]
    #[test_case(false ; "no_queued_switch_shows_only_the_model")]
    fn status_bar_marks_a_queued_model_switch(queued: bool) {
        let text = render_context_with(None, 120, queued);
        assert!(text.contains(MODEL_ID), "the running model stays: {text}");
        assert_eq!(text.contains(MODEL_SWITCH_QUEUED), queued, "{text}");
    }

    #[test]
    fn status_bar_narrow_width_keeps_plugin_and_model_minimum() {
        let text = render_context(Some(&plugin_content()), 58);
        assert!(text.contains(PLUGIN_TEXT), "{text}");
        assert!(text.contains("..-model"), "{text}");
    }

    #[test]
    fn status_content_preserves_authored_span_spacing() {
        let snapshot = StatusContentSnapshot {
            entries: vec![(
                Arc::from("usage"),
                vec![
                    StatusEntry {
                        text: "5h30%".into(),
                        style: "accent".into(),
                        click: None,
                    },
                    StatusEntry {
                        text: " ".into(),
                        style: "dim".into(),
                        click: None,
                    },
                    StatusEntry {
                        text: "w90%".into(),
                        style: "accent".into(),
                        click: None,
                    },
                ],
            )],
            generation: 1,
            ..Default::default()
        };
        let (spans, _) = status_content_spans(&snapshot, None, 32);
        let text: String = spans.iter().map(|span| span.content.as_ref()).collect();
        assert_eq!(text, "5h30% w90%");
    }

    #[test]
    fn status_content_separates_plugin_entries_once() {
        let snapshot = StatusContentSnapshot {
            entries: vec![
                (
                    Arc::from("one"),
                    vec![StatusEntry {
                        text: "a".into(),
                        style: "accent".into(),
                        click: None,
                    }],
                ),
                (
                    Arc::from("two"),
                    vec![StatusEntry {
                        text: "b".into(),
                        style: "accent".into(),
                        click: None,
                    }],
                ),
            ],
            generation: 1,
            ..Default::default()
        };
        let (spans, _) = status_content_spans(&snapshot, None, 32);
        let text: String = spans.iter().map(|span| span.content.as_ref()).collect();
        assert_eq!(text, "a b");
    }

    fn render(global_cost: Option<f64>, show_global: bool) -> String {
        let status = Status::Idle;
        let mut ctx = context(&status);
        ctx.stats.global_cost = global_cost;
        ctx.stats.show_global = show_global;
        draw(&StatusBar::new(FLASH_TTL, test_cwd()), &ctx, BAR_WIDTH).0
    }

    /// A restricted folder says so for the whole session: the startup card is
    /// long gone by the time the user wonders why their project config did
    /// nothing.
    #[test_case(true  => true  ; "a_restricted_folder_says_so")]
    #[test_case(false => false ; "a_trusted_folder_stays_quiet")]
    fn the_bar_advertises_restricted(restricted: bool) -> bool {
        let ctx = StatusBarContext {
            restricted,
            ..context(&Status::Idle)
        };
        draw(&StatusBar::new(FLASH_TTL, test_cwd()), &ctx, BAR_WIDTH)
            .0
            .contains(RESTRICTED_LABEL.trim())
    }

    #[test_case(true, false, BAR_WIDTH, false ; "yolo_idle")]
    #[test_case(false, false, BAR_WIDTH, false ; "normal_idle")]
    #[test_case(true, true, BAR_WIDTH, false ; "yolo_error")]
    #[test_case(false, true, BAR_WIDTH, false ; "normal_error")]
    #[test_case(true, false, 12, true ; "yolo_narrow_hovered")]
    #[test_case(false, true, 12, true ; "normal_narrow_hovered")]
    fn permission_chip_is_visible_and_clickable(yolo: bool, error: bool, width: u16, hover: bool) {
        let mut bar = StatusBar::new(FLASH_TTL, test_cwd());
        bar.flash(FLASH_MSG.into());
        let status = if error {
            Status::error(FLASH_MSG.into())
        } else {
            Status::Idle
        };
        let ctx = StatusBarContext {
            mode_label: Cow::Borrowed("NORMAL"),
            yolo,
            hover: hover.then_some(ClickTarget::PermissionChip),
            ..context(&status)
        };
        let (text, buffer, hits) = draw(&bar, &ctx, width);
        let (label, other) = if yolo {
            (YOLO_LABEL, NORMAL_LABEL)
        } else {
            (NORMAL_LABEL, YOLO_LABEL)
        };
        assert!(text.ends_with(label), "{text}");
        assert!(!text.contains(other), "{text}");
        let hit = hits
            .iter()
            .find(|hit| hit.target == ClickTarget::PermissionChip)
            .unwrap();
        assert_eq!(
            hit.rect,
            Rect::new(width - label.width() as u16, 0, label.width() as u16, 1)
        );
        assert_eq!(
            buffer[(hit.rect.x + 1, 0)]
                .modifier
                .contains(Modifier::UNDERLINED),
            hover,
        );
    }

    /// The sigma is the whole session's bill, and only the session can hand it
    /// over. Pricing the focused chat's counters instead (what the bar used to
    /// do) tells the user a paid session was free, or bills another chat's
    /// tokens at this model's rates. A lone chat has nothing extra to show.
    #[test_case(Some(SESSION_COST), true  => true  ; "subagents_add_the_session_total")]
    #[test_case(Some(SESSION_COST), false => false ; "single_chat_shows_its_own_cost_only")]
    #[test_case(None,               true  => false ; "unpriced_session_claims_nothing")]
    fn session_total_appears_only_when_there_is_one_to_show(
        global_cost: Option<f64>,
        show_global: bool,
    ) -> bool {
        let text = render(global_cost, show_global);
        assert_eq!(text.matches(CHAT_COST_TEXT).count(), 1, "{text}");
        let shown = text.matches(SESSION_COST_TEXT).count() == 1;
        assert_eq!(
            text.contains(SIGMA),
            shown,
            "a sigma carrying another number is a misrender: {text}"
        );
        shown
    }

    #[test_case("/home/user/projects/app", "/home/user", "~/projects/app" ; "inside_home")]
    #[test_case("/tmp/other", "/home/user", "/tmp/other"                  ; "outside_home")]
    #[test_case("/home/user", "/home/user", "~"                           ; "exact_home")]
    fn collapse_home_cases(path: &str, home: &str, expected: &str) {
        assert_eq!(collapse_home_with(path, home), expected);
    }

    #[test_case("~/projects/makima:main", 30, "~/projects/makima:main" ; "fits_untouched")]
    #[test_case("~/projects/makima:main", 10, "..ima:main"          ; "ascii_tail")]
    #[test_case("~/文档/proj:分支", 8, "..j:分支"                  ; "cjk_path_and_branch")]
    #[test_case("release/🚀-v2", 6, "..-v2"                        ; "emoji_branch")]
    #[test_case("abc", 2, ".."                                     ; "prefix_only")]
    #[test_case("", 0, ""                                          ; "empty")]
    fn truncate_tail_cases(input: &str, max_width: usize, expected: &str) {
        assert_eq!(truncate_tail(input, max_width), expected);
    }

    fn tmp_with_head(content: Option<&str>) -> (TempDir, String) {
        let dir = TempDir::new().unwrap();
        if let Some(head) = content {
            let git = dir.path().join(".git");
            fs::create_dir(&git).unwrap();
            fs::write(git.join("HEAD"), head).unwrap();
        }
        let path = dir.path().to_string_lossy().into_owned();
        (dir, path)
    }

    #[test_case(Some("ref: refs/heads/feature/foo\n"), Some("feature/foo") ; "regular_ref")]
    #[test_case(Some("abc1234deadbeef\n"),            Some("abc1234")      ; "detached_head")]
    #[test_case(None,                                 None                 ; "no_git_dir")]
    fn detect_branch_cases(head: Option<&str>, expected: Option<&str>) {
        let (_dir, path) = tmp_with_head(head);
        assert_eq!(detect_branch(&path), expected.map(String::from));
    }

    #[test]
    fn detect_branch_from_subdirectory() {
        let (_dir, path) = tmp_with_head(Some("ref: refs/heads/main\n"));
        let sub = Path::new(&path).join("sub");
        fs::create_dir(&sub).unwrap();
        assert_eq!(
            detect_branch(&sub.to_string_lossy()),
            Some("main".to_string())
        );
    }

    #[test]
    fn detect_branch_from_worktree_gitfile() {
        let (_main, main_path) = tmp_with_head(None);
        let worktree = TempDir::new().unwrap();
        let git_dir = Path::new(&main_path).join(".git");
        fs::create_dir(&git_dir).unwrap();
        let worktree_git = git_dir.join("worktrees/feature");
        fs::create_dir_all(&worktree_git).unwrap();
        fs::write(worktree_git.join("HEAD"), "ref: refs/heads/feature\n").unwrap();
        fs::write(
            worktree.path().join(".git"),
            format!("gitdir: {}\n", worktree_git.display()),
        )
        .unwrap();

        assert_eq!(
            detect_branch(&worktree.path().to_string_lossy()),
            Some("feature".to_string())
        );
    }

    /// Once the flash is gone nothing clears the debt, so only the tick that
    /// removes it may report a change, or the loop never settles. The two
    /// lifetimes stand in for time passing: rewinding an `Instant` by an hour
    /// panics on a machine that booted less than an hour ago.
    #[test_case(false, FLASH_TTL      => Dirty::NO  ; "no_flash")]
    #[test_case(true,  FLASH_TTL      => Dirty::NO  ; "flash_still_visible")]
    #[test_case(true,  Duration::ZERO => Dirty::YES ; "flash_expired")]
    fn clear_expired_hint_owes_the_frame_only_once(flashing: bool, ttl: Duration) -> Dirty {
        let mut bar = StatusBar::new(ttl, test_cwd());
        if flashing {
            bar.flash(FLASH_MSG.into());
        }

        let first = bar.clear_expired_hint();
        assert_eq!(bar.clear_expired_hint(), Dirty::NO, "{QUIET}");
        first
    }

    /// The watcher fires for any write near `.git/HEAD`, most of which leave
    /// the branch alone, so repainting on each one means a repaint per commit,
    /// stash and index refresh while a build touches the repo. Either way the
    /// poll has to leave the bounded channel empty, or the watcher's
    /// `try_send` drops the next real switch.
    #[test_case(false => Dirty::NO  ; "unchanged_branch")]
    #[test_case(true  => Dirty::YES ; "switched_branch")]
    fn poll_branch_update_reports_only_real_changes(stale: bool) -> Dirty {
        let (_dir, path) = tmp_with_head(Some("ref: refs/heads/main\n"));
        let cwd = PathBuf::from(path);
        let label = cwd_branch_label(&cwd);
        let (tx, rx) = flume::bounded(1);
        let mut bar = StatusBar::new(FLASH_TTL, cwd);
        bar.cwd_branch = if stale {
            STALE_BRANCH.into()
        } else {
            label.clone()
        };
        bar.branch_watcher.as_mut().unwrap().rx = rx;
        tx.send(()).unwrap();

        let dirty = bar.poll_branch_update();
        assert_eq!(bar.cwd_branch, label);
        assert!(
            tx.try_send(()).is_ok(),
            "a full channel makes the watcher drop the next switch"
        );
        dirty
    }

    /// Dropping a watcher only asks notify's event thread to stop, and the
    /// sender dies on that thread, so wait for the channel to close instead of
    /// asserting on the spot.
    fn assert_watcher_dropped(rx: &flume::Receiver<()>) {
        let deadline = Instant::now() + WATCHER_SHUTDOWN_TIMEOUT;
        loop {
            match rx.recv_deadline(deadline) {
                Err(flume::RecvTimeoutError::Disconnected) => return,
                Ok(()) => {}
                Err(flume::RecvTimeoutError::Timeout) => {
                    panic!("the replaced watcher kept its event thread alive")
                }
            }
        }
    }

    /// A bar builds a watcher for its first cwd and another for every `/cd`,
    /// so a watcher that is only replaced leaves a thread and an inotify fd
    /// behind per directory the session ever visited.
    #[test]
    fn set_cwd_drops_the_previous_branch_watcher() {
        let (_first, first) = tmp_with_head(Some("ref: refs/heads/main\n"));
        let (_second, second) = tmp_with_head(Some("ref: refs/heads/main\n"));
        let (_third, third) = tmp_with_head(Some("ref: refs/heads/main\n"));

        let mut bar = StatusBar::new(FLASH_TTL, PathBuf::from(&first));
        let first_rx = bar.branch_watcher.as_ref().unwrap().rx.clone();
        bar.set_cwd(PathBuf::from(&second));
        let second_rx = bar.branch_watcher.as_ref().unwrap().rx.clone();
        bar.set_cwd(PathBuf::from(&third));

        assert_watcher_dropped(&first_rx);
        assert_watcher_dropped(&second_rx);
        assert!(
            !bar.branch_watcher.as_ref().unwrap().rx.is_disconnected(),
            "the bar must keep watching the cwd it moved to"
        );
    }

    #[test]
    fn writer_warning_survives_flash_expiry_until_recovery() {
        const WARNING: &str = "Session not saved: disk full";
        let mut bar = StatusBar::new(Duration::ZERO, test_cwd());
        assert_eq!(bar.set_writer_warning(Some(WARNING.into())), Dirty::YES);
        bar.flash(FLASH_MSG.into());
        assert_eq!(bar.clear_expired_hint(), Dirty::YES);
        bar.clear_flash();
        assert_eq!(bar.writer_warning.as_deref(), Some(WARNING));
        assert_eq!(bar.set_writer_warning(Some(WARNING.into())), Dirty::NO);
        assert_eq!(bar.set_writer_warning(None), Dirty::YES);
        assert!(bar.writer_warning.is_none());
    }

    /// Until discovery answers, the chosen level is kept but requests go out
    /// with thinking off, so the chip must not claim the level is in use.
    #[test_case(Some(true), " [thinking: high]"  ; "known_thinking_model_shows_the_level")]
    #[test_case(None,       " [thinking: high?]" ; "unknown_model_marks_the_level_pending")]
    fn thinking_chip_marks_an_unconfirmed_level(supported: Option<bool>, expected: &str) {
        let ctx = StatusBarContext {
            thinking_label: ThinkingConfig::Effort(Effort::High).status_label(),
            thinking_supported: supported,
            ..context(&Status::Idle)
        };
        let (text, _, hits) = draw(&StatusBar::new(FLASH_TTL, test_cwd()), &ctx, BAR_WIDTH);
        assert!(text.contains(expected), "{text}");
        assert!(
            hits.iter()
                .any(|hit| hit.target == ClickTarget::ThinkingChip),
            "a pending level must stay clickable"
        );
    }

    #[test_case(StoreStatus::Disconnected { since_ms: 0 } => true ; "disconnected_shows_the_outage")]
    #[test_case(StoreStatus::Connected => false ; "connected_stays_quiet")]
    fn status_bar_renders_storage_disconnected(storage: StoreStatus) -> bool {
        let ctx = StatusBarContext {
            storage,
            ..context(&Status::Idle)
        };
        let (text, buffer, _) = draw(&StatusBar::new(FLASH_TTL, test_cwd()), &ctx, BAR_WIDTH);
        let Some(column) = text.find(STORAGE_DISCONNECTED_LABEL) else {
            return false;
        };
        let cell = &buffer[(text[..column].chars().count() as u16, 0)];
        assert_eq!(cell.fg, theme::current().error.fg.unwrap());
        true
    }

    #[test_case(StoreStatus::Disconnected { since_ms: 0 } => true ; "disconnected_says_why")]
    #[test_case(StoreStatus::Connected => false ; "connected_says_nothing")]
    fn status_bar_renders_storage_refusal(storage: StoreStatus) -> bool {
        const REFUSAL: &str = "token rotated";
        let ctx = StatusBarContext {
            storage,
            storage_refusal: Some(REFUSAL),
            ..context(&Status::Idle)
        };
        let (text, _, _) = draw(&StatusBar::new(FLASH_TTL, test_cwd()), &ctx, BAR_WIDTH);
        text.contains(STORAGE_DISCONNECTED_LABEL) && text.contains(&format!(": {REFUSAL}"))
    }

    /// The model and context chips keep priority: a long refusal or
    /// not-saved warning shrinks to the width they leave, even on a narrow bar.
    #[test_case(true; "storage_refusal")]
    #[test_case(false; "writer_warning")]
    fn long_notice_leaves_the_model_chip_whole(refusal: bool) {
        const NARROW: u16 = 80;
        const LONG_MODEL: &str = "synthetic/hf:zai-org/GLM-4.6";
        const NOTICE_WORD: &str = "unsaved ";
        const NOTICE_REPEATS: usize = 40;
        let notice = NOTICE_WORD.repeat(NOTICE_REPEATS);
        let mut bar = StatusBar::new(FLASH_TTL, test_cwd());
        let ctx = if refusal {
            StatusBarContext {
                storage: StoreStatus::Disconnected { since_ms: 0 },
                storage_refusal: Some(&notice),
                model_id: LONG_MODEL,
                ..context(&Status::Idle)
            }
        } else {
            let _ = bar.set_writer_warning(Some(notice.clone()));
            StatusBarContext {
                model_id: LONG_MODEL,
                ..context(&Status::Idle)
            }
        };

        let (text, _, _) = draw(&bar, &ctx, NARROW);

        assert!(text.contains(LONG_MODEL), "{text}");
        assert!(text.contains(TRUNCATE_PREFIX), "{text}");
    }

    /// An emoji with a presentation selector is wider than its chars add up
    /// to; notices full of them still shrink to the room they have.
    #[test]
    fn emoji_notices_fit_their_room() {
        const HEART: &str = "❤\u{fe0f}";
        const REPEATS: usize = 80;
        let notice = HEART.repeat(REPEATS);
        let mut bar = StatusBar::new(FLASH_TTL, test_cwd());
        bar.flash(notice.clone());
        let ctx = StatusBarContext {
            storage: StoreStatus::Disconnected { since_ms: 0 },
            storage_refusal: Some(&notice),
            ..context(&Status::Idle)
        };

        let (text, _, _) = draw(&bar, &ctx, BAR_WIDTH);

        assert!(text.contains(STORAGE_DISCONNECTED_LABEL), "{text}");
        assert!(text.contains(TRUNCATE_PREFIX), "{text}");
    }

    #[test_case(1_000, 6_500 => "storage disconnected 5s" ; "seconds")]
    #[test_case(0, 125_000 => "storage disconnected 2m5s" ; "minutes")]
    #[test_case(0, 3_720_000 => "storage disconnected 1h2m" ; "hours")]
    #[test_case(9_000, 1_000 => "storage disconnected 0s" ; "clock_went_back")]
    fn disconnected_label_cases(since_ms: u64, now_ms: u64) -> String {
        disconnected_label(since_ms, now_ms)
    }

    #[test_case("task1", " [↳ task1]"            ; "named_subagent")]
    #[test_case("",       " [↳ ]"                ; "empty_name")]
    fn subagent_label_cases(name: &str, expected: &str) {
        assert_eq!(subagent_label(name), expected);
    }
}
