//! Makes the events of a session out of what the worker tells of them. A client reads each in its turn among
//! the lines, so what a tool draws follows the event that it began with.

use std::collections::HashMap;

use makima_agent::{AgentId, Envelope, HistorySnapshot, SubagentInfo};
use makima_domain::id::MakimaId;
use makima_protocol::event::{SessionEventParams, SubagentEntry};
use makima_protocol::method::TOOL_BUF_RESYNC;
use makima_protocol::rpc::CodecError;
use makima_protocol::tool::{ToolBufResync, ToolBufUpdate};
use serde_json::json;

use super::asking::Telling;
use super::convert::event::{agent_event, subagent_info, work_identity};
use super::session::CallBufs;
use super::shown::ShownBuffer;

#[derive(Default)]
pub struct EventReader {
    subagents: HashMap<AgentId, SubagentInfo>,
    bufs: CallBufs<ShownBuffer>,
}

impl EventReader {
    /// `None` for an agent that nobody described. A history that went back comes without its messages, as
    /// a client has those by itself.
    pub fn read(&mut self, params: SessionEventParams) -> Result<Option<Envelope>, CodecError> {
        self.read_with(params, |_, _| HistorySnapshot::default())
    }

    pub(super) fn read_with(
        &mut self,
        params: SessionEventParams,
        rewound: impl FnOnce(Option<AgentId>, Option<MakimaId>) -> HistorySnapshot,
    ) -> Result<Option<Envelope>, CodecError> {
        let SessionEventParams {
            session_id: _,
            event,
            work,
            subagent,
        } = params;
        let subagent = match subagent {
            Some(entry) => {
                let known = self.subagent(entry);
                if known.is_none() {
                    tracing::error!("an event of a subagent that was never described");
                    return Ok(None);
                }
                known
            }
            None => None,
        };
        let agent = subagent.as_ref().map(|subagent| subagent.agent_id);
        let bufs = &mut self.bufs;
        let event = agent_event(
            event,
            |last| rewound(agent, last),
            |call, buffer| {
                let shown = ShownBuffer::new(buffer);
                let lines = shown.lines();
                bufs.follow(agent, call, shown);
                lines
            },
        )?;
        bufs.observe(agent, &event);
        Ok(Some(Envelope {
            event,
            subagent,
            identity: work.map(work_identity),
        }))
    }

    fn subagent(&mut self, entry: SubagentEntry) -> Option<SubagentInfo> {
        match entry {
            SubagentEntry::New(subagent) => {
                let info = subagent_info(*subagent);
                self.subagents.insert(info.agent_id, info.clone());
                Some(info)
            }
            SubagentEntry::Known(agent) => self.subagents.get(&agent).cloned(),
        }
    }

    /// Answers what to ask the worker for when the update does not fit.
    pub fn draw(&mut self, params: ToolBufUpdate) -> Option<Telling> {
        let ToolBufUpdate {
            session_id,
            id,
            agent,
            part: _,
            update,
        } = params;
        let key = (agent, id);
        let shown = self.bufs.get(&key)?;
        let error = shown.update(update).err()?;
        let (agent, id) = key;
        tracing::warn!(%error, id, "asking for a fresh tool buffer");
        let resync = ToolBufResync {
            session_id,
            id,
            agent,
        };
        Some(Telling {
            method: TOOL_BUF_RESYNC,
            params: json!(resync),
        })
    }
}
