//! Plugin labels for assistant and thinking messages. A label is a function
//! of (label, agent, generation), so the answers are cached under that key
//! and asked of the Lua host without blocking: a miss renders the default
//! until the reply lands.

use std::collections::HashMap;
use std::sync::Arc;

use flume::TryRecvError;
use makima_agent::AgentId;
use makima_agent::journal::SessionJournalSnapshot;
use makima_agent::message_labels::MessageGenerations;
use makima_domain::{ModelSelection, ModelSettings};
use makima_lua::{EventHandle, MessageLabel, MessageLabelAgent, MessageLabelContext};
use makima_providers::ModelReport;

use crate::components::tool_display::{
    assistant_prefix, chip_prefix, label_prefix, thinking_prefix,
};

type LabelKey = (MessageLabel, AgentId, u64);

struct PendingLabel {
    key: LabelKey,
    reply: flume::Receiver<Option<String>>,
}

pub(crate) struct MessageLabels {
    lua: EventHandle,
    projection: Option<Arc<SessionJournalSnapshot>>,
    generations: MessageGenerations,
    /// `None` keeps the default: no policy, or it errored or returned nil.
    resolved: HashMap<LabelKey, Option<Arc<str>>>,
    pending: Vec<PendingLabel>,
    /// Moves whenever a label on screen may have changed.
    version: u64,
}

impl MessageLabels {
    pub(crate) fn new(lua: EventHandle) -> Self {
        Self {
            lua,
            projection: None,
            generations: MessageGenerations::default(),
            resolved: HashMap::new(),
            pending: Vec::new(),
            version: 0,
        }
    }

    pub(crate) fn version(&self) -> u64 {
        self.version
    }

    pub(crate) fn is_pending(&self) -> bool {
        !self.pending.is_empty()
    }

    pub(crate) fn generations(&self) -> &MessageGenerations {
        &self.generations
    }

    /// Re-projects message generations when the journal moved since the
    /// last look.
    pub(crate) fn observe(&mut self, projection: &Arc<SessionJournalSnapshot>) {
        if self
            .projection
            .as_ref()
            .is_some_and(|seen| seen.id == projection.id && seen.revision == projection.revision)
        {
            return;
        }
        self.generations = MessageGenerations::project(projection);
        self.projection = Some(Arc::clone(projection));
        self.version += 1;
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

    /// The prefix {agent}'s {label} shows at {generation}; `None` is a
    /// message of no surviving turn, which keeps the default.
    pub(crate) fn prefix(
        &mut self,
        label: MessageLabel,
        agent: AgentId,
        generation: Option<u64>,
    ) -> Arc<str> {
        let Some(generation) = generation else {
            return default_prefix(label);
        };
        let key = (label, agent, generation);
        if let Some(resolved) = self.resolved.get(&key) {
            return resolved.clone().unwrap_or_else(|| default_prefix(label));
        }
        if !self.pending.iter().any(|pending| pending.key == key) {
            match self
                .context(agent, generation)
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

    fn context(&self, agent: AgentId, generation: u64) -> Option<MessageLabelContext> {
        let config = self.generations.config(agent, generation)?;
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
            generation,
        })
    }
}

pub(crate) fn default_prefix(label: MessageLabel) -> Arc<str> {
    match label {
        MessageLabel::Assistant => assistant_prefix(),
        MessageLabel::Thinking => thinking_prefix(),
    }
}
