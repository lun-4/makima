//! Bars, toasts, keymaps and hints: whole snapshots, pushed when they change,
//! and what the user does to them, sent back.

use std::future::pending;
use std::sync::Arc;

use futures::future::{LocalBoxFuture, select_all};
use makima_protocol::method::{BAR, HINTS, KEYMAPS, TOAST};
use makima_protocol::rpc::CodecError;
use makima_protocol::{key, status};
use serde::Serialize;

use super::encode_notification;
use crate::api::ui::toast::ToastEvent;
use crate::published::Published;
use crate::{
    BarReader, BarSnapshot, HintReader, HintSnapshot, KeymapReader, KeymapSnapshot, ToastReader,
    ToastSnapshot,
};

/// Every surface a frontend draws from a reader.
#[derive(Clone)]
pub struct Surfaces {
    pub keymaps: KeymapReader,
    pub hints: HintReader,
    pub bars: BarReader,
    pub toasts: ToastReader,
}

impl Surfaces {
    pub(super) fn empty() -> Self {
        Self {
            keymaps: KeymapReader::empty(),
            hints: HintReader::empty(),
            bars: BarReader::empty(),
            toasts: ToastReader::empty(),
        }
    }
}

/// What the user did to a bar item, or what became of a toast on screen.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SurfaceEvent {
    BarClick { handle: u32 },
    Toast { id: u32, event: ToastEvent },
}

pub(super) trait Snapshot: Send + Sync + 'static {
    const METHOD: &'static str;
    type Wire: Serialize;

    /// Whether a client that has {self} needs no message about {next}.
    fn covers(&self, next: &Self) -> bool;
    fn wire(&self) -> Self::Wire;
}

impl Snapshot for KeymapSnapshot {
    const METHOD: &'static str = KEYMAPS;
    type Wire = key::KeymapSnapshot;

    fn covers(&self, next: &Self) -> bool {
        self.entries == next.entries
    }

    fn wire(&self) -> Self::Wire {
        self.into()
    }
}

impl Snapshot for HintSnapshot {
    const METHOD: &'static str = HINTS;
    type Wire = status::HintSnapshot;

    fn covers(&self, next: &Self) -> bool {
        self.entries == next.entries
    }

    fn wire(&self) -> Self::Wire {
        self.into()
    }
}

impl Snapshot for ToastSnapshot {
    const METHOD: &'static str = TOAST;
    type Wire = status::ToastSnapshot;

    fn covers(&self, next: &Self) -> bool {
        self.entries == next.entries
    }

    fn wire(&self) -> Self::Wire {
        self.into()
    }
}

impl Snapshot for BarSnapshot {
    const METHOD: &'static str = BAR;
    type Wire = status::BarSnapshot;

    /// Counts the generation: a `ProviderUsageAck` names one, and the client
    /// hides provider items until its bars have reached it.
    fn covers(&self, next: &Self) -> bool {
        self == next
    }

    fn wire(&self) -> Self::Wire {
        self.into()
    }
}

/// The worker's side of one surface.
pub(super) trait Pushed: Send {
    /// Resolves once something was published that [`Self::next_message`] has
    /// not looked at.
    fn changed(&self) -> LocalBoxFuture<'_, ()>;

    /// The current snapshot as a message, or `None` when the client has it.
    fn next_message(&mut self) -> Result<Option<String>, CodecError>;
}

struct Push<T> {
    published: Arc<Published<T>>,
    seen: Option<Arc<T>>,
}

impl<T: Snapshot> Pushed for Push<T> {
    fn changed(&self) -> LocalBoxFuture<'_, ()> {
        Box::pin(async {
            loop {
                let changed = self.published.changed();
                let current = self.published.load_full();
                if !self
                    .seen
                    .as_ref()
                    .is_some_and(|seen| Arc::ptr_eq(seen, &current))
                {
                    return;
                }
                changed.await;
            }
        })
    }

    fn next_message(&mut self) -> Result<Option<String>, CodecError> {
        let current = self.published.load_full();
        let seen = self.seen.replace(Arc::clone(&current));
        if seen.is_some_and(|seen| Arc::ptr_eq(&seen, &current) || seen.covers(&current)) {
            return Ok(None);
        }
        encode_notification(T::METHOD, &current.wire()).map(Some)
    }
}

fn push<T: Snapshot>(published: Arc<Published<T>>) -> Box<dyn Pushed> {
    Box::new(Push {
        published,
        seen: None,
    })
}

/// Every surface of {surfaces}, none of them sent yet.
pub(super) fn pushed(surfaces: &Surfaces) -> Vec<Box<dyn Pushed>> {
    let Surfaces {
        keymaps,
        hints,
        bars,
        toasts,
    } = surfaces;
    vec![
        push(Arc::clone(&keymaps.0)),
        push(Arc::clone(&hints.0)),
        push(Arc::clone(&bars.0)),
        push(Arc::clone(&toasts.snapshot)),
    ]
}

pub(super) async fn any_changed(surfaces: &[Box<dyn Pushed>]) {
    if surfaces.is_empty() {
        return pending().await;
    }
    select_all(surfaces.iter().map(|surface| surface.changed())).await;
}

/// Marks a toast renderer as attached for as long as a client is, so without
/// one `makima.ui.toast` answers the no-UI error.
pub(super) struct AttachedRenderer(ToastReader);

impl AttachedRenderer {
    pub(super) fn attach(toasts: ToastReader) -> Self {
        toasts.attach();
        Self(toasts)
    }
}

impl Drop for AttachedRenderer {
    fn drop(&mut self) {
        self.0.detach();
    }
}
