use std::sync::{Arc, Mutex};

use makima_domain::LockExt;
use mlua::{Lua, RegistryKey, Result as LuaResult};

use crate::api::autocmd::{AutocmdStore, PendingAutocmdStore};
use crate::api::compaction::{PendingStrategies, StrategyStore};
use crate::api::completion::{CompletionStore, ExpanderStore, PendingPrefixFns};
use crate::api::keymap::{KeymapStore, PendingKeymapStore, PendingKeymaps};
use crate::api::options::{PendingPluginOptionSpecs, PluginOptionSpecs};
use crate::api::prompt::{FailedLoads, PendingPrompts, PromptStore};
use crate::api::provider::{PendingProviders, ProviderStore};
use crate::api::renderer::{PendingRenderers, Renderers};
use crate::api::session_option::PendingSessionOptions;
use crate::api::slot::{PendingSlotStore, SlotStore};
use crate::api::state::{PendingState, StateStore};
use crate::api::store::{PendingStore, Store};
use crate::api::timer::{PendingTimerStore, TimerStore};
use crate::api::tool::{PendingRules, PendingTools};
use crate::api::top::NotifyHandler;
use crate::api::ui::bar::BarStore;
use crate::api::ui::label::LabelPolicies;
use crate::api::ui::toast::ToastStore;
use crate::api::ui::{HintStore, PendingHintStore};
use crate::api::usage::UsageMirror;
use crate::api::util::command::{CommandEntry, PendingCommandMap};
use crate::runtime::{LastHintAnswers, PendingPromptHintCallbacks, PromptHintCallbacks};

/// A host-wide store of what plugins registered, keyed by owning plugin.
/// Every store must sit in [`unload_order!`], or it does not compile.
pub(crate) trait PluginRegistry: InUnloadOrder + 'static {
    type Released;

    fn clear_plugin(&mut self, plugin: &str) -> Self::Released;

    /// Runs once the store is no longer borrowed, so it may call back into Lua.
    fn settle(_lua: &Lua, _released: Self::Released) {}
}

/// Implemented only by [`unload_order!`], so a store left out of the order
/// is a compile error rather than a leak on unload.
pub(crate) trait InUnloadOrder {}

pub(crate) fn clear_plugin<R: PluginRegistry>(lua: &Lua, plugin: &str) {
    let released = lua
        .app_data_mut::<R>()
        .map(|mut registry| registry.clear_plugin(plugin));
    if let Some(released) = released {
        R::settle(lua, released);
    }
}

macro_rules! unload_order {
    ($($store:ty),+ $(,)?) => {
        $(impl InUnloadOrder for $store {})+

        /// Removes everything {plugin} left in the host-wide registries.
        pub(crate) fn unload_plugin(lua: &Lua, plugin: &str) {
            $(clear_plugin::<$store>(lua, plugin);)+
        }
    };
}

// Autocmds go before the store so the unloading plugin never hears its own
// removal.
unload_order!(
    StateStore,
    PluginOptionSpecs,
    ProviderStore,
    StrategyStore,
    AutocmdStore,
    UsageMirror,
    TimerStore,
    Store,
    SlotStore,
    PromptHintCallbacks,
    LastHintAnswers,
    PromptStore,
    FailedLoads,
    KeymapStore,
    HintStore,
    LabelPolicies,
    Renderers,
    BarStore,
    ToastStore,
    CompletionStore,
    ExpanderStore,
);

pub(crate) fn release_keys(lua: &Lua, keys: impl IntoIterator<Item = RegistryKey>) {
    for key in keys {
        if let Err(error) = lua.remove_registry_value(key) {
            tracing::warn!(%error, "failed to release lua registry key");
        }
    }
}

/// A store a loading plugin changes at once, instead of staging in
/// [`PluginRegistrations`]. The compiler does not notice a store missing from
/// [`live_during_load!`]: a failed load would then leave its changes behind.
/// The keys a method returns are released once the store is no longer borrowed.
pub(crate) trait LiveDuringLoad: 'static {
    /// Starts tracking what the copy of {plugin} at load {generation} changes.
    fn begin_load(&mut self, _plugin: &Arc<str>, _generation: u64) {}

    /// Undoes what the failed copy of {plugin} at load {generation} changed.
    fn abort_load(&mut self, plugin: &str, generation: u64) -> Vec<RegistryKey>;

    /// Drops what copies of {plugin} other than the one committing at
    /// {generation} left.
    fn commit_load(&mut self, plugin: &str, generation: u64) -> Vec<RegistryKey>;
}

fn release_from<S: LiveDuringLoad>(lua: &Lua, take: impl FnOnce(&mut S) -> Vec<RegistryKey>) {
    let keys = lua
        .app_data_mut::<S>()
        .map(|mut store| take(&mut store))
        .unwrap_or_default();
    release_keys(lua, keys);
}

macro_rules! live_during_load {
    ($($store:ty),+ $(,)?) => {
        pub(crate) fn begin_live_load(lua: &Lua, plugin: &Arc<str>, generation: u64) {
            $(if let Some(mut store) = lua.app_data_mut::<$store>() {
                store.begin_load(plugin, generation);
            })+
        }

        pub(crate) fn abort_live_load(lua: &Lua, plugin: &str, generation: u64) {
            $(release_from::<$store>(lua, |store| store.abort_load(plugin, generation));)+
        }

        pub(crate) fn commit_live_load(lua: &Lua, plugin: &str, generation: u64) {
            $(release_from::<$store>(lua, |store| store.commit_load(plugin, generation));)+
        }
    };
}

live_during_load!(BarStore, ToastStore, NotifyHandler);

/// Everything one plugin load registers, held apart from the live stores
/// until the load succeeds.
#[derive(Clone)]
pub(crate) struct PluginRegistrations {
    pub(crate) tools: PendingTools,
    pub(crate) rules: PendingRules,
    pub(crate) autocmds: PendingAutocmdStore,
    pub(crate) timers: PendingTimerStore,
    pub(crate) session_options: PendingSessionOptions,
    pub(crate) commands: PendingCommandMap,
    pub(crate) keymaps: PendingKeymapStore,
    pub(crate) store: PendingStore,
    pub(crate) state: PendingState,
    pub(crate) options: PendingPluginOptionSpecs,
    pub(crate) sources: PendingPrefixFns,
    pub(crate) expanders: PendingPrefixFns,
    pub(crate) renderers: PendingRenderers,
    pub(crate) slots: PendingSlotStore,
    pub(crate) prompts: PendingPromptHintCallbacks,
    pub(crate) templates: PendingPrompts,
    pub(crate) hint: PendingHintStore,
    pub(crate) providers: PendingProviders,
    pub(crate) strategies: PendingStrategies,
}

impl PluginRegistrations {
    /// Candidates start from the live stores minus {plugin}, so a reload
    /// validates against what other plugins hold.
    pub(crate) fn begin(lua: &Lua, plugin: &Arc<str>, generation: u64) -> LuaResult<Self> {
        let mut slots = lua
            .app_data_ref::<SlotStore>()
            .map(|store| store.candidate())
            .unwrap_or_default();
        slots.clear_plugin(plugin);
        let mut autocmds = lua
            .app_data_ref::<AutocmdStore>()
            .map(|store| store.clone())
            .unwrap_or_default();
        autocmds.clear_plugin(plugin);
        let registrations = Self {
            tools: Arc::default(),
            rules: Arc::default(),
            autocmds: Arc::new(Mutex::new(autocmds)),
            timers: Arc::new(Mutex::new(TimerStore::candidate(lua)?)),
            session_options: PendingSessionOptions::new(Arc::clone(plugin), generation),
            commands: Arc::default(),
            keymaps: Arc::new(Mutex::new(PendingKeymaps::new())),
            store: Arc::default(),
            state: PendingState::default(),
            options: Arc::default(),
            sources: Arc::default(),
            expanders: Arc::default(),
            renderers: Arc::default(),
            slots: Arc::new(Mutex::new(slots)),
            prompts: Arc::default(),
            templates: Arc::default(),
            hint: Arc::default(),
            providers: Arc::default(),
            strategies: Arc::default(),
        };
        lua.set_app_data(Arc::clone(&registrations.slots));
        Ok(registrations)
    }

    /// Rolls a failed load back: nothing it registered reaches a live store.
    pub(crate) fn discard(self, lua: &Lua) {
        lua.remove_app_data::<PendingSlotStore>();
        for tool in self.tools.lock_unpoisoned().drain(..) {
            release_keys(lua, tool.keys.into_keys());
        }
        let commands = std::mem::take(&mut *self.commands.lock_unpoisoned());
        release_keys(
            lua,
            commands.into_values().flat_map(CommandEntry::into_keys),
        );
        let (keymaps, _) = self.keymaps.lock_unpoisoned().drain();
        release_keys(lua, keymaps.into_callbacks());
        release_keys(lua, self.timers.lock_unpoisoned().discard_candidate());
        let prompts = std::mem::take(&mut *self.prompts.lock_unpoisoned());
        release_keys(
            lua,
            prompts
                .into_values()
                .flatten()
                .filter_map(|reg| reg.content.into_key()),
        );
        // The closures that registered them hold these maps, so they would go with the collector.
        drop(std::mem::take(&mut *self.sources.lock_unpoisoned()));
        drop(std::mem::take(&mut *self.expanders.lock_unpoisoned()));
        drop(std::mem::take(&mut *self.renderers.lock_unpoisoned()));
    }

    /// Publishes the plugin-owned registrations of a load that passed every
    /// check. Tools, rules, commands and session options are the caller's.
    pub(crate) fn commit(&self, lua: &Lua, plugin: &Arc<str>) {
        lua.remove_app_data::<PendingSlotStore>();
        crate::api::state::activate(lua, plugin, &self.state);
        self.commit_keymaps(lua, plugin);
        let autocmds = std::mem::take(&mut *self.autocmds.lock_unpoisoned());
        if let Some(mut live) = lua.app_data_mut::<AutocmdStore>() {
            live.replace_plugin(plugin, autocmds);
        }
        let timers = std::mem::replace(&mut *self.timers.lock_unpoisoned(), TimerStore::new());
        let old_timers = lua
            .app_data_mut::<TimerStore>()
            .map(|mut live| live.replace_plugin(plugin, timers))
            .unwrap_or_default();
        release_keys(lua, old_timers);
        let slots = std::mem::take(&mut *self.slots.lock_unpoisoned());
        if let Some(mut live) = lua.app_data_mut::<SlotStore>() {
            live.replace_plugin(plugin, slots);
        }
        self.commit_prompts(lua, plugin);
        let hint = self.hint.lock_unpoisoned().take();
        if let Some(mut live) = lua.app_data_mut::<HintStore>() {
            live.clear_plugin(plugin);
            if let Some(spans) = hint {
                live.set(Arc::clone(plugin), spans);
            }
        }
        crate::api::ui::publish_hint_snapshot(lua);
        crate::api::store::commit_pending(lua, plugin, &self.store);
        crate::api::provider::commit_pending(lua, plugin, &self.providers);
        crate::api::compaction::commit_pending(lua, plugin, &self.strategies);
        crate::api::prompt::commit_pending(lua, plugin, &self.templates);
        let options = self.options.lock_unpoisoned().take();
        if let Some(mut store) = lua.app_data_mut::<PluginOptionSpecs>() {
            match options {
                Some(specs) => store.insert(Arc::clone(plugin), specs),
                None => store.remove(plugin),
            };
        }
        let sources = std::mem::take(&mut *self.sources.lock_unpoisoned());
        if let Some(mut store) = lua.app_data_mut::<CompletionStore>() {
            store.0.insert(Arc::clone(plugin), sources);
        }
        let expanders = std::mem::take(&mut *self.expanders.lock_unpoisoned());
        if let Some(mut store) = lua.app_data_mut::<ExpanderStore>() {
            store.0.insert(Arc::clone(plugin), expanders);
        }
        crate::api::renderer::commit_pending(lua, plugin, &self.renderers);
    }

    fn commit_keymaps(&self, lua: &Lua, plugin: &Arc<str>) {
        let (candidate, deletions) = self.keymaps.lock_unpoisoned().drain();
        let mut old_callbacks = Vec::new();
        if let Some(mut live) = lua.app_data_mut::<KeymapStore>() {
            old_callbacks.extend(live.clear_plugin(plugin));
            for chord in deletions {
                old_callbacks.extend(live.del(chord, plugin));
            }
            let (bindings, functions) = candidate.into_parts();
            for function in functions {
                old_callbacks.extend(live.define(function));
            }
            for binding in bindings {
                old_callbacks.extend(live.set(binding).1);
            }
        }
        crate::api::keymap::publish_keymap_snapshot(lua);
        release_keys(lua, old_callbacks);
    }

    fn commit_prompts(&self, lua: &Lua, plugin: &Arc<str>) {
        let registered = self
            .prompts
            .lock_unpoisoned()
            .remove(plugin)
            .unwrap_or_default();
        let old = lua
            .app_data_mut::<PromptHintCallbacks>()
            .and_then(|mut live| live.insert(Arc::clone(plugin), registered));
        clear_plugin::<LastHintAnswers>(lua, plugin);
        release_keys(
            lua,
            old.into_iter()
                .flatten()
                .filter_map(|reg| reg.content.into_key()),
        );
    }
}

impl PluginRegistry for PromptHintCallbacks {
    type Released = Vec<RegistryKey>;

    fn clear_plugin(&mut self, plugin: &str) -> Vec<RegistryKey> {
        self.remove(plugin)
            .into_iter()
            .flatten()
            .filter_map(|reg| reg.content.into_key())
            .collect()
    }

    fn settle(lua: &Lua, keys: Vec<RegistryKey>) {
        release_keys(lua, keys);
    }
}
