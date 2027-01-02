//! What a worker shows, as JSON, in the types that a frontend draws, and back: for a client that got
//! it from somebody else than the worker.

use std::collections::BTreeMap;
use std::sync::Arc;

use makima_agent::{BufferSnapshot, SnapshotLine};
use makima_config::ToolOutputLines;
use makima_protocol::{buffer, key, reference, status, ui, window};
use serde::Deserialize;
use serde_json::{Error, Value, from_str, from_value, json, to_string};

use super::convert::{list_picker, snapshot_line, wire_appearance, wire_event};
use crate::{
    BarSnapshot, FloatConfig, FloatConfigPatch, HintSnapshot, KeymapSnapshot, PickerConfig,
    PickerItemSpec, SplashLines, ToastSnapshot, WinEvent, WinView,
};

/// Of a list, which a frontend has only in its newest version.
const GENERATION: u64 = 0;
/// `null` clears them. Left out, they would stay as they were.
const CLEARABLE: [&str; 2] = ["row", "col"];

pub struct Window {
    pub config: FloatConfig,
    /// Makes any other configuration into this one.
    pub patch: FloatConfigPatch,
    pub has_focus: bool,
    pub lines: Vec<SnapshotLine>,
    /// Where the cursor was, and where it is.
    pub cursors: [Option<usize>; 2],
    /// Another number when both have to be brought into sight.
    pub moves: u64,
}

#[derive(Deserialize)]
struct WindowState {
    config: BTreeMap<String, Value>,
    focus: bool,
    buffer: Option<buffer::BufferSnapshot>,
    cursor: Option<usize>,
    cursor_before: Option<usize>,
    moves: u64,
}

#[derive(Deserialize)]
struct BarState {
    items: Vec<status::BarEntry>,
    provider_stale: bool,
}

/// How a plugin draws an intent token: its spans, and whether they are the parts of a chip.
pub fn rendering(look: &str) -> Result<(SnapshotLine, bool), Error> {
    let reference::Rendering { spans, chip, .. } = from_str(look)?;
    Ok((snapshot_line(&buffer::Line { spans }), chip))
}

pub fn window(state: &str) -> Result<Window, Error> {
    let WindowState {
        mut config,
        focus,
        buffer,
        cursor,
        cursor_before,
        moves,
    } = from_str(state)?;
    for name in CLEARABLE {
        config.entry(name.to_owned()).or_default();
    }
    let config = json!(config);
    let whole: window::WindowConfig = from_value(config.clone())?;
    let patch: window::WindowConfigPatch = from_value(config)?;
    let lines = buffer.iter().flat_map(|buffer| &buffer.lines);
    Ok(Window {
        config: whole.into(),
        patch: patch.into(),
        has_focus: focus,
        lines: lines.map(|line| snapshot_line(line)).collect(),
        cursors: [cursor_before, cursor],
        moves,
    })
}

/// `None` for a key that the worker cannot name.
pub fn window_event(event: WinEvent) -> Option<String> {
    to_string(&wire_event(event)?).ok()
}

pub fn picker(state: &str) -> Result<(Vec<PickerItemSpec>, PickerConfig), Error> {
    let (_, items, config) = list_picker(from_str::<ui::ListPicker>(state)?);
    Ok((items, config))
}

pub fn bars(state: &str) -> Result<BarSnapshot, Error> {
    let BarState {
        items,
        provider_stale,
    } = from_str(state)?;
    let snapshot = status::BarSnapshot {
        items,
        generation: GENERATION,
        provider_stale,
    };
    Ok(snapshot.into())
}

pub fn toasts(entries: &str) -> Result<ToastSnapshot, Error> {
    let entries = from_str(entries)?;
    let generation = GENERATION;
    Ok(status::ToastSnapshot {
        entries,
        generation,
    }
    .into())
}

pub fn hints(entries: &str) -> Result<HintSnapshot, Error> {
    let entries = from_str(entries)?;
    let generation = GENERATION;
    Ok(status::HintSnapshot {
        entries,
        generation,
    }
    .into())
}

pub fn keymaps(entries: &str) -> Result<KeymapSnapshot, Error> {
    let entries = from_str(entries)?;
    let generation = GENERATION;
    Ok(key::KeymapSnapshot {
        entries,
        generation,
    }
    .into())
}

pub fn body(styled: &str) -> Result<BufferSnapshot, Error> {
    let buffer::BufferSnapshot { lines, .. } = from_str(styled)?;
    let lines = lines.iter().map(|line| snapshot_line(line));
    Ok(BufferSnapshot::from_arc(Arc::new(lines.collect())))
}

/// A frame of the splash, which has a line for each row.
pub fn splash(styled: &str) -> Result<SplashLines, Error> {
    let buffer::BufferSnapshot { lines, .. } = from_str(styled)?;
    Ok(Arc::new(
        lines.iter().map(|line| snapshot_line(line)).collect(),
    ))
}

pub fn view(view: WinView) -> Result<String, Error> {
    to_string(&ui::WinView::from(view))
}

/// How this process draws tools: its theme, and {output_lines}.
pub fn appearance(output_lines: ToolOutputLines) -> Result<String, Error> {
    let theme = makima_highlight::current_theme();
    to_string(&wire_appearance(&theme, output_lines)?)
}
