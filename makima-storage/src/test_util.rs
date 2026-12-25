use std::sync::atomic::{AtomicU64, Ordering};

use crate::session_state::{StoredAgentLifecycle, StoredAgentRecord};
use makima_domain::id::{AgentId, MakimaId};

const BASE58: &[u8; 58] = b"123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";

/// A new id that was made at {epoch_ms}.
pub fn id_at(epoch_ms: u64) -> MakimaId {
    const UUID_V7: u128 = (7 << 76) | (2 << 62);
    static MADE: AtomicU64 = AtomicU64::new(1);
    let unique = u128::from(MADE.fetch_add(1, Ordering::Relaxed));
    let mut bits = (u128::from(epoch_ms) << 80) | UUID_V7 | unique;
    let mut digits = Vec::new();
    while bits > 0 {
        digits.push(char::from(BASE58[(bits % 58) as usize]));
        bits /= 58;
    }
    let text: String = digits.into_iter().rev().collect();
    text.parse().expect("base58 digits of a UUIDv7")
}

pub fn test_record(id: AgentId, parent: Option<AgentId>) -> StoredAgentRecord {
    StoredAgentRecord {
        id,
        parent,
        depth: u32::from(parent.is_some()),
        transcript_key: parent.map_or_else(String::new, |_| id.to_string()),
        lifecycle: StoredAgentLifecycle::Open,
        ancestry_unknown: false,
        label: None,
        spawned_by_tool_use_id: None,
        spec: None,
        restorable: Ok(()),
        usage: Default::default(),
        created_seq: 0,
        updated_seq: 0,
        legacy: false,
    }
}
