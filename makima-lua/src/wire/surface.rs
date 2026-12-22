//! Bars, toasts, keymaps and hints: whole snapshots, pushed when they change.

use std::future::pending;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use futures::future::{LocalBoxFuture, select_all};
use makima_protocol::method::{BAR, HINTS, KEYMAPS, TOAST};
use makima_protocol::rpc::CodecError;
use makima_protocol::{key, status};
use serde::Serialize;

use super::encode_notification;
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
        Box::pin(changed_since(&self.published, self.seen.as_ref()))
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

/// The bars, marked while their provider-scoped items may show the previous
/// provider.
struct BarPush {
    published: Arc<Published<BarSnapshot>>,
    provider_stale: Arc<AtomicBool>,
    seen: Option<(Arc<BarSnapshot>, bool)>,
}

impl Pushed for BarPush {
    fn changed(&self) -> LocalBoxFuture<'_, ()> {
        Box::pin(changed_since(
            &self.published,
            self.seen.as_ref().map(|(seen, _)| seen),
        ))
    }

    fn next_message(&mut self) -> Result<Option<String>, CodecError> {
        let current = self.published.load_full();
        let stale = self.provider_stale.load(Ordering::Acquire);
        let seen = self.seen.replace((Arc::clone(&current), stale));
        if seen.is_some_and(|(seen, was_stale)| {
            was_stale == stale && (Arc::ptr_eq(&seen, &current) || seen == current)
        }) {
            return Ok(None);
        }
        let wire = status::BarSnapshot {
            provider_stale: stale,
            ..current.as_ref().into()
        };
        encode_notification(BAR, &wire).map(Some)
    }
}

/// Resolves once {published} holds another value than {seen}.
async fn changed_since<T>(published: &Published<T>, seen: Option<&Arc<T>>) {
    loop {
        let changed = published.changed();
        let current = published.load_full();
        if !seen.is_some_and(|seen| Arc::ptr_eq(seen, &current)) {
            return;
        }
        changed.await;
    }
}

fn push<T: Snapshot>(published: Arc<Published<T>>) -> Box<dyn Pushed> {
    Box::new(Push {
        published,
        seen: None,
    })
}

/// Every surface of {surfaces}, none of them sent yet. The bars go out as
/// stale while {provider_stale} is set.
pub(super) fn pushed(
    surfaces: &Surfaces,
    provider_stale: &Arc<AtomicBool>,
) -> Vec<Box<dyn Pushed>> {
    let Surfaces {
        keymaps,
        hints,
        bars,
        toasts,
    } = surfaces;
    vec![
        push(Arc::clone(&keymaps.0)),
        push(Arc::clone(&hints.0)),
        Box::new(BarPush {
            published: Arc::clone(&bars.0),
            provider_stale: Arc::clone(provider_stale),
            seen: None,
        }),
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
