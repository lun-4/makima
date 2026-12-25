//! The model and working directory of a stored session, read without its
//! history. Whoever only has to know where a session belongs reads this, so
//! the one full load is the load under the session's lease.

use std::collections::HashMap;

use makima_domain::ModelId;
use makima_domain::id::AgentId;
use serde::Deserialize;

use super::{LOG_FORMAT_VERSION, SessionError, record_kind, session_error};
use crate::store::{LOAD_PAGE_BYTES, Store};

/// Every record with a config, and every root agent, holds one of these. A
/// quote inside a text is escaped, so no text can look like them, and most
/// records of the history are skipped without decoding them.
const CONFIG_MARK: &str = r#""kind":"config""#;
const ROOT_MARK: &str = r#""parent":null"#;
const HEADER_KIND: &str = "header";

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub(super) struct SessionHeader {
    pub model: ModelId,
    pub cwd: String,
}

#[derive(Deserialize)]
#[serde(tag = "t", rename_all = "snake_case")]
enum HeaderRecord {
    Group {
        records: Vec<Self>,
    },
    Header(SessionHeader),
    Agent {
        d: AgentParent,
    },
    State {
        d: ConfigState,
    },
    #[serde(other)]
    Other,
}

#[derive(Deserialize)]
struct AgentParent {
    id: AgentId,
    parent: Option<AgentId>,
}

#[derive(Deserialize)]
struct ConfigState {
    agent: Option<AgentId>,
    change: ConfigChange,
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum ConfigChange {
    Config(SessionHeader),
    #[serde(other)]
    Other,
}

#[derive(Default)]
struct HeaderFold {
    header: Option<SessionHeader>,
    root: Option<AgentId>,
    configs: HashMap<AgentId, SessionHeader>,
}

impl HeaderFold {
    fn push(&mut self, line: &str) -> Result<(), serde_json::Error> {
        if record_kind(line) == HEADER_KIND
            || line.contains(CONFIG_MARK)
            || line.contains(ROOT_MARK)
        {
            self.apply(serde_json::from_str(line)?);
        }
        Ok(())
    }

    fn apply(&mut self, record: HeaderRecord) {
        match record {
            HeaderRecord::Group { records } => {
                records.into_iter().for_each(|record| self.apply(record));
            }
            HeaderRecord::Header(header) => self.header = Some(header),
            HeaderRecord::Agent { d } if d.parent.is_none() => self.root = Some(d.id),
            HeaderRecord::State {
                d:
                    ConfigState {
                        agent: Some(agent),
                        change: ConfigChange::Config(config),
                    },
            } => {
                self.configs.insert(agent, config);
            }
            HeaderRecord::Agent { .. } | HeaderRecord::State { .. } | HeaderRecord::Other => {}
        }
    }

    /// The last config of the root wins over the first record, as in a load.
    fn finish(mut self) -> Option<SessionHeader> {
        self.root
            .and_then(|root| self.configs.remove(&root))
            .or(self.header)
    }
}

/// `None` for a log of an older format, whose records only a full load can
/// read, and for one without a header, which a full load reports.
pub(super) fn read(store: &dyn Store, id: &str) -> Result<Option<SessionHeader>, SessionError> {
    let mut fold = HeaderFold::default();
    let mut after = None;
    loop {
        let page = store
            .records(id, after, LOAD_PAGE_BYTES)
            .map_err(session_error)?;
        if page.log_version != LOG_FORMAT_VERSION {
            return Ok(None);
        }
        for record in &page.records {
            if fold.push(&record.payload).is_err() {
                return Ok(None);
            }
        }
        after = page.next_after;
        if after.is_none() {
            return Ok(fold.finish());
        }
    }
}
