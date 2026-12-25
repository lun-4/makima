//! The calls of [`Store`](super::Store) as a list, for stores that pass them on to another one.

/// Hands {then} every method that reaches the store, as `read name(arguments) -> answer;`, or
/// `write` when it may change something. What it answers comes in a `Result` with a
/// [`StoreError`](crate::store::StoreError).
#[macro_export]
macro_rules! store_methods {
    ($then:ident) => {
        $then! {
            write publish_session(lease: &$crate::store::LeaseToken, head: $crate::store::NewSession, staged: u64, records: Vec<$crate::store::RecordIn>) -> $crate::store::AppendAck;
            write publish_stage(lease: &$crate::store::LeaseToken, session_id: &str, base_ord: u64, records: Vec<$crate::store::RecordIn>) -> ();
            write append(lease: &$crate::store::LeaseToken, session_id: &str, base_ord: u64, records: Vec<$crate::store::RecordIn>) -> $crate::store::AppendAck;
            write rewrite_legacy_stage(lease: &$crate::store::LeaseToken, session_id: &str, base_ord: u64, records: Vec<$crate::store::RecordIn>) -> ();
            write rewrite_legacy_commit(lease: &$crate::store::LeaseToken, session_id: &str, expected_log_version: u32, expected_next_ord: u64, staged_count: u64) -> $crate::store::AppendAck;
            read journal_head(session_id: &str) -> Option<$crate::store::JournalHead>;
            read records(session_id: &str, after_ord: Option<u64>, limit_bytes: usize) -> $crate::store::RecordPage;
            read list(filter: &$crate::store::ListFilter) -> Vec<$crate::store::SessionSummary>;
            read latest(cwd: &$crate::store::CwdKey) -> Option<String>;
            read schema_version() -> u32;
            write delete_session(session_id: &str, own: Option<&$crate::store::LeaseToken>) -> ();
            write claim(session_id: &str, pid: u32, previous: Option<&$crate::store::LeaseToken>) -> Option<$crate::store::LeaseToken>;
            write heartbeat(lease: &$crate::store::LeaseToken) -> $crate::store::LockBeat;
            write release(lease: &$crate::store::LeaseToken) -> ();
            read open_elsewhere(session_id: &str, own: Option<&$crate::store::LeaseToken>) -> bool;
            read settings(keys: &[String]) -> Vec<$crate::store::Setting>;
            write put_settings(expected: &[$crate::store::Setting], writes: &[$crate::store::Setting]) -> bool;
            write push_recent_model(model: &str, max: usize) -> Vec<String>;
            read recent_models(limit: usize) -> Vec<String>;
            write push_input_history(entry: &str, cap: usize) -> u64;
            read input_history(limit: usize) -> Vec<$crate::store::HistoryEntry>;
            write remove_input_history(id: u64) -> bool;
            read trusted_folders() -> Vec<$crate::store::TrustedFolder>;
            write trust_folder(path: &str, files: &[String]) -> bool;
            write cover_trusted_file(path: &str, file: &str) -> bool;
            write reject_folder(path: &str) -> bool;
            write forget_folder(candidates: &[String]) -> bool;
            read plugin_state_get(lease: &$crate::store::LeaseToken, plugin: &str, key: &str) -> Option<String>;
            write plugin_state_put(lease: &$crate::store::LeaseToken, plugin: &str, key: &str, value: &str) -> ();
            write plugin_state_delete(lease: &$crate::store::LeaseToken, plugin: &str, key: &str) -> ();
        }
    };
}
