//! Plugin labels for assistant and thinking messages. A label is a function
//! of (label, agent, config), so the answers are cached under that key
//! and asked of the Lua host without blocking: a miss renders the default
//! until the reply lands.

use std::collections::HashMap;
use std::sync::Arc;

use flume::TryRecvError;
use makima_agent::AgentId;
use makima_agent::journal::SessionJournalSnapshot;
use makima_agent::message_labels::{ConfigSeq, JournalMark, MessageConfigs, RecordedConfig};
use makima_domain::{ModelSelection, ModelSettings};
use makima_lua::{LuaPort, MessageLabel, MessageLabelAgent, MessageLabelContext};
use makima_providers::ModelReport;

use crate::components::tool_display::{
    assistant_prefix, chip_prefix, label_prefix, thinking_prefix,
};

type LabelKey = (MessageLabel, AgentId, ConfigSeq);

struct PendingLabel {
    key: LabelKey,
    reply: flume::Receiver<Option<String>>,
}

pub(crate) struct MessageLabels {
    lua: LuaPort,
    projection: Option<Arc<SessionJournalSnapshot>>,
    /// How far `configs` have read the journal.
    observed: Option<JournalMark>,
    configs: MessageConfigs,
    /// `None` keeps the default: no policy, or it errored or returned nil.
    resolved: HashMap<LabelKey, Option<Arc<str>>>,
    pending: Vec<PendingLabel>,
    /// Moves whenever a label of any agent may have changed.
    version: u64,
    /// Moves whenever a label of one agent may have changed.
    agent_versions: HashMap<AgentId, u64>,
}

impl MessageLabels {
    pub(crate) fn new(lua: LuaPort) -> Self {
        Self {
            lua,
            projection: None,
            observed: None,
            configs: MessageConfigs::default(),
            resolved: HashMap::new(),
            pending: Vec::new(),
            version: 0,
            agent_versions: HashMap::new(),
        }
    }

    /// Moves whenever a label of {agent} may have changed.
    pub(crate) fn version(&self, agent: AgentId) -> u64 {
        self.version + self.agent_versions.get(&agent).copied().unwrap_or_default()
    }

    pub(crate) fn is_pending(&self) -> bool {
        !self.pending.is_empty()
    }

    pub(crate) fn configs(&self) -> &MessageConfigs {
        &self.configs
    }

    /// Moves the message configs on when the journal moved since the last
    /// look.
    pub(crate) fn observe(&mut self, projection: &Arc<SessionJournalSnapshot>) {
        self.hold(projection);
        let mark = JournalMark::from(&**projection);
        let changed = match self.observed.replace(mark) {
            Some(seen) if seen == mark => return,
            Some(seen) => self.configs.update(seen, projection),
            None => {
                self.configs = MessageConfigs::project(projection);
                None
            }
        };
        match changed {
            Some(agents) => {
                for agent in agents {
                    *self.agent_versions.entry(agent).or_default() += 1;
                }
            }
            None => self.version += 1,
        }
    }

    /// Lets go of the projection, so that whoever holds it can change it in
    /// place, until [`Self::hold`].
    pub(crate) fn release(&mut self) {
        self.projection = None;
    }

    pub(crate) fn hold(&mut self, projection: &Arc<SessionJournalSnapshot>) {
        self.projection = Some(Arc::clone(projection));
    }

    /// Takes every reply that arrived; true when one did.
    pub(crate) fn poll(&mut self) -> bool {
        let before = self.pending.len();
        let resolved = &mut self.resolved;
        self.pending
            .retain(|pending| match pending.reply.try_recv() {
                Ok(label) => {
                    let prefix = match pending.key.0 {
                        MessageLabel::Assistant => chip_prefix,
                        MessageLabel::Thinking => label_prefix,
                    };
                    resolved.insert(pending.key, label.map(|label| prefix(&label)));
                    false
                }
                Err(TryRecvError::Disconnected) => {
                    resolved.insert(pending.key, None);
                    false
                }
                Err(TryRecvError::Empty) => true,
            });
        let arrived = self.pending.len() != before;
        if arrived {
            self.version += 1;
        }
        arrived
    }

    /// Blocks until every outstanding request is answered, keeping the
    /// answers queued so the next [`Self::poll`] applies them.
    #[cfg(test)]
    pub(crate) fn await_replies(&mut self, timeout: std::time::Duration) {
        for pending in &mut self.pending {
            let label = pending
                .reply
                .recv_timeout(timeout)
                .expect("label host answered");
            let (reply, receiver) = flume::bounded(1);
            reply.send(label).expect("the receiver outlives the send");
            pending.reply = receiver;
        }
    }

    /// A plugin replaced {label}'s policy: every answer it gave is stale.
    pub(crate) fn invalidate(&mut self, label: MessageLabel) {
        self.resolved.retain(|(kind, ..), _| *kind != label);
        self.pending.retain(|pending| pending.key.0 != label);
        self.version += 1;
    }

    /// The prefix {agent}'s {label} shows under {config}; `None` is a
    /// message of no surviving turn, which keeps the default.
    pub(crate) fn prefix(
        &mut self,
        label: MessageLabel,
        agent: AgentId,
        config: Option<ConfigSeq>,
    ) -> Arc<str> {
        let Some(config) = config else {
            return default_prefix(label);
        };
        let key = (label, agent, config);
        if let Some(resolved) = self.resolved.get(&key) {
            return resolved.clone().unwrap_or_else(|| default_prefix(label));
        }
        if !self.pending.iter().any(|pending| pending.key == key) {
            match self
                .context(agent, config)
                .and_then(|ctx| self.lua.request_message_label(label, ctx))
            {
                Some(reply) => self.pending.push(PendingLabel { key, reply }),
                None => {
                    self.resolved.insert(key, None);
                }
            }
        }
        default_prefix(label)
    }

    fn context(&self, agent: AgentId, seq: ConfigSeq) -> Option<MessageLabelContext> {
        let RecordedConfig {
            generation, config, ..
        } = self.configs.config(agent, seq)?;
        let record = self
            .projection
            .as_ref()?
            .agent_revisions
            .iter()
            .rev()
            .map(|(_, record)| record)
            .find(|record| record.id == agent);
        Some(MessageLabelContext {
            agent: MessageLabelAgent {
                id: agent,
                name: record.and_then(|record| record.label.clone()),
                parent: record.and_then(|record| record.parent),
            },
            model: ModelReport::Unresolved(ModelSelection {
                model: config.model.clone(),
                settings: ModelSettings {
                    thinking: config.thinking.into(),
                    fast: config.fast,
                },
            }),
            mode: config.mode.id.clone(),
            generation: *generation,
        })
    }
}

pub(crate) fn default_prefix(label: MessageLabel) -> Arc<str> {
    match label {
        MessageLabel::Assistant => assistant_prefix(),
        MessageLabel::Thinking => thinking_prefix(),
    }
}
