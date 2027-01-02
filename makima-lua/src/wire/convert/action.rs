use std::time::Duration;

use makima_protocol::{session, ui};

use super::key::{terminal_key, wire_key};
use crate::{
    BuiltinAction, MessageLabel, NoticeLevel, PickerConfig, PickerItemSpec, PickerResult,
    SessionRequest, WinView,
};

mirror_enum!(NoticeLevel, ui::NoticeLevel { Info, Warn, Error });
mirror_enum!(
    MessageLabel,
    ui::MessageLabel {
        Assistant,
        Thinking
    }
);
mirror_enum!(
    BuiltinAction,
    ui::BuiltinAction {
        FilePicker,
        Search,
        Tasks,
        Help,
        PlanToggle,
        PlanEditor,
        PlanSubmit,
        EditInput,
        PopQueue,
        PrevChat,
        NextChat,
        ModelPicker,
        ShowAllThinking,
        CollapseAllThinking,
        ModeMenu,
        ThinkingMenu,
        PermissionMenu,
        ResumeAutoScroll,
        HistoryPrev,
        HistoryNext,
        MoveToBackground,
        ScrollHalfUp,
        ScrollHalfDown,
        ScrollTop,
        DeferInput,
        ToggleMode,
        CopyPrompt,
        CutPrompt,
        DeleteWord,
        KillLine,
        LineStart,
        LineEnd,
        Undo,
        PasteImage,
    }
);

impl From<WinView> for ui::WinView {
    fn from(view: WinView) -> Self {
        let WinView {
            scroll_top,
            line_count,
            height,
            auto_scroll,
        } = view;
        Self {
            scroll_top,
            line_count,
            height,
            auto_scroll,
        }
    }
}

impl From<ui::WinView> for WinView {
    fn from(view: ui::WinView) -> Self {
        let ui::WinView {
            scroll_top,
            line_count,
            height,
            auto_scroll,
        } = view;
        Self {
            scroll_top,
            line_count,
            height,
            auto_scroll,
        }
    }
}

pub(in crate::wire) fn wire_picker(
    asker: Option<ui::Asker>,
    picker: u64,
    items: Vec<PickerItemSpec>,
    config: PickerConfig,
) -> ui::ListPicker {
    let PickerConfig {
        title,
        footer,
        cursor,
        submit_keys,
        notify_initial,
        timeout,
    } = config;
    ui::ListPicker {
        asker,
        picker,
        items: items.into_iter().map(Into::into).collect(),
        title,
        footer,
        cursor,
        submit_keys: submit_keys.into_iter().filter_map(wire_key).collect(),
        notify_initial,
        timeout_ms: timeout.map(millis),
    }
}

pub(in crate::wire) fn list_picker(
    picker: ui::ListPicker,
) -> (u64, Vec<PickerItemSpec>, PickerConfig) {
    let ui::ListPicker {
        asker: _,
        picker,
        items,
        title,
        footer,
        cursor,
        submit_keys,
        notify_initial,
        timeout_ms,
    } = picker;
    (
        picker,
        items.into_iter().map(Into::into).collect(),
        PickerConfig {
            title,
            footer,
            cursor,
            submit_keys: submit_keys.into_iter().map(terminal_key).collect(),
            notify_initial,
            timeout: timeout_ms.map(Duration::from_millis),
        },
    )
}

pub(super) fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

impl From<PickerItemSpec> for ui::PickerItem {
    fn from(item: PickerItemSpec) -> Self {
        let PickerItemSpec {
            label,
            detail,
            section,
            section_detail,
            age,
        } = item;
        Self {
            label,
            detail,
            section,
            section_detail,
            since_ms: age.map(millis),
        }
    }
}

impl From<ui::PickerItem> for PickerItemSpec {
    fn from(item: ui::PickerItem) -> Self {
        let ui::PickerItem {
            label,
            detail,
            section,
            section_detail,
            since_ms,
        } = item;
        Self {
            label,
            detail,
            section,
            section_detail,
            age: since_ms.map(Duration::from_millis),
        }
    }
}

impl From<PickerResult> for ui::PickerResult {
    fn from(result: PickerResult) -> Self {
        match result {
            PickerResult::Choice(index) => Self::Choice { index },
            PickerResult::Delete(index) => Self::Delete { index },
            PickerResult::Close => Self::Close,
        }
    }
}

impl From<ui::PickerResult> for PickerResult {
    fn from(result: ui::PickerResult) -> Self {
        match result {
            ui::PickerResult::Choice { index } => Self::Choice(index),
            ui::PickerResult::Delete { index } => Self::Delete(index),
            ui::PickerResult::Close => Self::Close,
        }
    }
}

impl From<SessionRequest> for session::SessionRequest {
    fn from(request: SessionRequest) -> Self {
        match request {
            SessionRequest::List => Self::List,
            SessionRequest::ListAll => Self::ListAll,
            SessionRequest::Live => Self::Live,
            SessionRequest::Read { id } => Self::Read { id },
            SessionRequest::Messages { id, last } => Self::Messages { id, last },
            SessionRequest::New { prompt, focus } => Self::New { prompt, focus },
            SessionRequest::Focus { id } => Self::Focus { id },
            SessionRequest::Delete { id } => Self::Delete { id },
            SessionRequest::SetTitle { id, title } => Self::SetTitle { id, title },
            SessionRequest::HandOver { stops_jobs } => Self::HandOver { stops_jobs },
            SessionRequest::Notify(notify) => Self::Notify(notify),
        }
    }
}

impl From<session::SessionRequest> for SessionRequest {
    fn from(request: session::SessionRequest) -> Self {
        match request {
            session::SessionRequest::List => Self::List,
            session::SessionRequest::ListAll => Self::ListAll,
            session::SessionRequest::Live => Self::Live,
            session::SessionRequest::Read { id } => Self::Read { id },
            session::SessionRequest::Messages { id, last } => Self::Messages { id, last },
            session::SessionRequest::New { prompt, focus } => Self::New { prompt, focus },
            session::SessionRequest::Focus { id } => Self::Focus { id },
            session::SessionRequest::Delete { id } => Self::Delete { id },
            session::SessionRequest::SetTitle { id, title } => Self::SetTitle { id, title },
            session::SessionRequest::HandOver { stops_jobs } => Self::HandOver { stops_jobs },
            session::SessionRequest::Notify(notify) => Self::Notify(notify),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

    #[test]
    fn picker_survives_the_wire() {
        const PICKER: u64 = 7;
        let items = vec![
            PickerItemSpec {
                label: "alpha".into(),
                detail: Some("detail".into()),
                section: Some("section".into()),
                section_detail: Some("section detail".into()),
                age: Some(Duration::from_millis(1_700_000_000_400)),
            },
            PickerItemSpec::default(),
        ];
        let config = PickerConfig {
            title: Some("Pick".into()),
            footer: Some(vec![("Enter".into(), "open".into())]),
            cursor: Some(1),
            submit_keys: vec![
                KeyEvent::new(
                    KeyCode::Char('o'),
                    KeyModifiers::CONTROL | KeyModifiers::ALT,
                ),
                KeyEvent::new(KeyCode::BackTab, KeyModifiers::SHIFT),
            ],
            notify_initial: true,
            timeout: Some(Duration::from_millis(250)),
        };
        assert_eq!(
            list_picker(wire_picker(None, PICKER, items.clone(), config.clone())),
            (PICKER, items, config)
        );
    }
}
