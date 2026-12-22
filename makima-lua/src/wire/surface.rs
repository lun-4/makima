//! Bars, toasts, keymaps, hints and commands: whole snapshots, pushed when they change.

use std::future::pending;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use futures::future::{LocalBoxFuture, select_all};
use makima_agent::{McpHandle, McpServerStatus, ModeRegistry};
use makima_commands::{CommandMenu, CommandRegistry, RegistrySubscription};
use makima_protocol::mcp::{McpList, McpServer, McpStatus};
use makima_protocol::method::{
    BAR, COMMANDS_LIST, HANDOVER, HINTS, KEYMAPS, MCP_LIST, MODES_LIST, STORAGE, TOAST,
};
use makima_protocol::mode::{ModeInfo, ModeList};
use makima_protocol::rpc::CodecError;
use makima_protocol::session::{Handover, StorageState};
use makima_protocol::{command, key, status};
use serde::Serialize;

use super::convert::command::wire_menu;
use super::encode_notification;
use crate::command_menu::MenuSource;
use crate::published::Published;
use crate::session_host::SessionHost;
use crate::{
    BarReader, BarSnapshot, CommandMenuReader, EventHandle, HintReader, HintSnapshot, KeymapReader,
    KeymapSnapshot, ToastReader, ToastSnapshot,
};

/// Every surface a frontend draws from a reader.
#[derive(Clone)]
pub struct Surfaces {
    pub keymaps: KeymapReader,
    pub hints: HintReader,
    pub bars: BarReader,
    pub toasts: ToastReader,
    pub commands: CommandMenuReader,
    pub mcp: McpReader,
}

/// The MCP servers as the worker sent them last.
#[derive(Clone, Default)]
pub struct McpReader(pub(super) Arc<Published<McpList>>);

impl McpReader {
    pub fn load_full(&self) -> Arc<McpList> {
        self.0.load_full()
    }

    #[cfg(debug_assertions)]
    pub fn of(list: McpList) -> Self {
        let reader = Self::default();
        reader.0.store(list);
        reader
    }
}

impl Surfaces {
    pub(super) fn empty() -> Self {
        Self {
            keymaps: KeymapReader::empty(),
            hints: HintReader::empty(),
            bars: BarReader::empty(),
            toasts: ToastReader::empty(),
            commands: CommandMenuReader::empty(),
            mcp: McpReader::default(),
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

impl Snapshot for CommandMenu {
    const METHOD: &'static str = COMMANDS_LIST;
    type Wire = command::CommandList;

    fn covers(&self, next: &Self) -> bool {
        self == next
    }

    fn wire(&self) -> Self::Wire {
        wire_menu(self)
    }
}

/// The worker's side of one surface.
pub(super) trait Pushed: Send {
    /// Resolves once something was published that [`Self::next_message`] has
    /// not looked at.
    fn changed(&self) -> LocalBoxFuture<'_, ()>;

    /// The current snapshot as a message, or `None` when the client has it.
    fn next_message(&mut self) -> Result<Option<String>, CodecError>;

    /// The same surface for another client, who has nothing of it yet.
    fn for_client(&self) -> Box<dyn Pushed>;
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

    fn for_client(&self) -> Box<dyn Pushed> {
        push(Arc::clone(&self.published))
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

    fn for_client(&self) -> Box<dyn Pushed> {
        Box::new(Self {
            published: Arc::clone(&self.published),
            provider_stale: Arc::clone(&self.provider_stale),
            seen: None,
        })
    }
}

/// The commands, read from their registry.
struct MenuPush {
    registry: CommandRegistry,
    changes: RegistrySubscription,
    /// With the generation it was read at.
    seen: Option<(u64, CommandMenu)>,
}

impl Pushed for MenuPush {
    fn changed(&self) -> LocalBoxFuture<'_, ()> {
        Box::pin(async {
            if let Some((generation, _)) = &self.seen {
                self.changes.changed(*generation).await;
            }
        })
    }

    fn next_message(&mut self) -> Result<Option<String>, CodecError> {
        let generation = self.changes.generation();
        if self
            .seen
            .as_ref()
            .is_some_and(|(seen, _)| *seen == generation)
        {
            return Ok(None);
        }
        let menu = self.registry.menu();
        let covered = self
            .seen
            .as_ref()
            .is_some_and(|(_, seen)| seen.covers(&menu));
        let message = (!covered)
            .then(|| encode_notification(CommandMenu::METHOD, &menu.wire()))
            .transpose()?;
        self.seen = Some((generation, menu));
        Ok(message)
    }

    fn for_client(&self) -> Box<dyn Pushed> {
        Box::new(Self {
            registry: self.registry.clone(),
            changes: self.registry.subscribe(),
            seen: None,
        })
    }
}

pub(super) fn mode_list(host: &EventHandle) -> ModeList {
    ModeList {
        tools: host
            .tool_registry()
            .names()
            .iter()
            .map(|name| name.to_string())
            .collect(),
        modes: host
            .mode_registry()
            .list()
            .into_iter()
            .map(|mode| ModeInfo {
                id: mode.id.key().to_owned(),
                label: mode.label.to_string(),
                tools: mode.tools,
            })
            .collect(),
    }
}

/// The modes and tools, read from their registries. New tools alone wait for
/// the next message.
pub(super) struct ModePush {
    host: EventHandle,
    registry: Arc<ModeRegistry>,
    seen: Option<ModeList>,
}

impl ModePush {
    pub(super) fn new(host: EventHandle) -> Self {
        Self {
            registry: host.mode_registry(),
            host,
            seen: None,
        }
    }
}

impl Pushed for ModePush {
    fn changed(&self) -> LocalBoxFuture<'_, ()> {
        Box::pin(async {
            loop {
                let changed = self.registry.changed();
                if self.seen.as_ref() != Some(&mode_list(&self.host)) {
                    return;
                }
                changed.await;
            }
        })
    }

    fn next_message(&mut self) -> Result<Option<String>, CodecError> {
        let modes = mode_list(&self.host);
        if self.seen.as_ref() == Some(&modes) {
            return Ok(None);
        }
        let modes = self.seen.insert(modes);
        encode_notification(MODES_LIST, modes).map(Some)
    }

    fn for_client(&self) -> Box<dyn Pushed> {
        Box::new(Self::new(self.host.clone()))
    }
}

impl Snapshot for StorageState {
    const METHOD: &'static str = STORAGE;
    type Wire = Self;

    fn covers(&self, next: &Self) -> bool {
        self == next
    }

    fn wire(&self) -> Self {
        self.clone()
    }
}

impl Snapshot for Handover {
    const METHOD: &'static str = HANDOVER;
    type Wire = Self;

    fn covers(&self, next: &Self) -> bool {
        self == next
    }

    fn wire(&self) -> Self {
        self.clone()
    }
}

struct McpPush {
    /// `None` without a configured server.
    servers: Option<McpHandle>,
    config_error: Option<String>,
    seen: Option<McpList>,
}

impl McpPush {
    fn list(&self) -> McpList {
        let servers = self.servers.as_ref().map(|mcp| mcp.reader().load());
        McpList {
            servers: servers
                .iter()
                .flat_map(|snapshot| &snapshot.infos)
                .map(|info| McpServer {
                    name: info.name.clone(),
                    transport: info.transport_kind.to_owned(),
                    tools: info.tool_count,
                    prompts: info.prompt_count,
                    status: match &info.status {
                        McpServerStatus::Connecting => McpStatus::Connecting,
                        McpServerStatus::Running => McpStatus::Running,
                        McpServerStatus::Disabled => McpStatus::Disabled,
                        McpServerStatus::Failed(error) => McpStatus::Failed {
                            message: error.clone(),
                        },
                        McpServerStatus::NeedsAuth { .. } => McpStatus::NeedsAuth,
                    },
                })
                .collect(),
            config_error: self.config_error.clone(),
        }
    }
}

impl Pushed for McpPush {
    fn changed(&self) -> LocalBoxFuture<'_, ()> {
        Box::pin(async {
            let Some(servers) = &self.servers else {
                return pending().await;
            };
            loop {
                let changed = servers.changed();
                if self.seen.as_ref() != Some(&self.list()) {
                    return;
                }
                changed.await;
            }
        })
    }

    fn next_message(&mut self) -> Result<Option<String>, CodecError> {
        let list = self.list();
        if self.seen.as_ref() == Some(&list) {
            return Ok(None);
        }
        let list = self.seen.insert(list);
        encode_notification(MCP_LIST, list).map(Some)
    }

    fn for_client(&self) -> Box<dyn Pushed> {
        Box::new(Self {
            servers: self.servers.clone(),
            config_error: self.config_error.clone(),
            seen: None,
        })
    }
}

/// What {sessions} show of the worker itself. Nothing for a host that opens
/// no sessions.
pub(super) fn pushed_by_host(sessions: &SessionHost) -> Vec<Box<dyn Pushed>> {
    let Some((servers, config_error)) = sessions.mcp() else {
        return Vec::new();
    };
    let mut pushed = vec![
        push(Arc::clone(sessions.storage())),
        Box::new(McpPush {
            servers,
            config_error,
            seen: None,
        }),
    ];
    pushed.extend(
        sessions
            .custody()
            .map(|custody| push(Arc::clone(custody.shown()))),
    );
    pushed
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
        commands,
        mcp: _,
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
        match &commands.0 {
            MenuSource::Registry(registry) => Box::new(MenuPush {
                registry: registry.clone(),
                changes: registry.subscribe(),
                seen: None,
            }),
            MenuSource::Sent(menu) => push(Arc::clone(menu)),
        },
    ]
}

pub(super) async fn any_changed(surfaces: &[Box<dyn Pushed>]) {
    if surfaces.is_empty() {
        return pending().await;
    }
    select_all(surfaces.iter().map(|surface| surface.changed())).await;
}

/// Marks a toast renderer as attached for as long as any client is, so without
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
