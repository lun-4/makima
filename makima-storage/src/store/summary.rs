//! The listing summary of a session, folded from its journal lines. Both the
//! store (on append and import) and the legacy JSONL scan use this one fold,
//! so they can never disagree about a title or a message count.

use makima_domain::title::normalize_title;
use serde::Deserialize;
use serde::de::IgnoredAny;

use crate::sessions::DEFAULT_TITLE;

const MSG_PREFIX: &[u8] = br#"{"t":"msg""#;

#[derive(Deserialize)]
#[serde(tag = "t", rename_all = "snake_case")]
enum SummaryRecord {
    Group {
        records: Vec<Self>,
    },
    Msg,
    Input {
        messages: Vec<IgnoredAny>,
    },
    Title {
        title: String,
    },
    Meta {
        title: String,
        updated_at: u64,
        #[serde(default)]
        message_count: Option<usize>,
    },
    #[serde(other)]
    Other,
}

#[derive(Deserialize)]
struct Sequenced {
    seq: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SummaryFold {
    title: String,
    pub updated_at: u64,
    pub message_count: usize,
    /// One past the highest top-level JSON `seq` seen, the writer's next stamp.
    pub next_seq: u64,
}

impl Default for SummaryFold {
    fn default() -> Self {
        Self::resume(DEFAULT_TITLE.to_owned(), 0, 0, 0)
    }
}

impl SummaryFold {
    pub fn resume(title: String, updated_at: u64, message_count: usize, next_seq: u64) -> Self {
        Self {
            title,
            updated_at,
            message_count,
            next_seq,
        }
    }

    pub fn title(&self) -> String {
        normalize_title(&self.title)
    }

    /// Folds one complete journal line; a line that is not a summary record,
    /// or not JSON at all, changes nothing.
    pub fn push(&mut self, line: &[u8]) {
        if let Ok(Sequenced { seq: Some(seq) }) = serde_json::from_slice(line) {
            self.next_seq = self.next_seq.max(seq.saturating_add(1));
        }
        if line.starts_with(MSG_PREFIX) {
            self.message_count += 1;
        } else if let Ok(record) = serde_json::from_slice(line) {
            self.apply(record);
        }
    }

    fn apply(&mut self, record: SummaryRecord) {
        match record {
            SummaryRecord::Group { records } => {
                for record in records {
                    self.apply(record);
                }
            }
            SummaryRecord::Msg => self.message_count += 1,
            SummaryRecord::Input { messages } => self.message_count += messages.len(),
            SummaryRecord::Title { title } => self.title = normalize_title(&title),
            SummaryRecord::Meta {
                title,
                updated_at,
                message_count,
            } => {
                self.title = title;
                self.updated_at = updated_at;
                if let Some(count) = message_count {
                    self.message_count = count;
                }
            }
            SummaryRecord::Other => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::*;

    const HEADER: &str = r#"{"t":"header","v":2,"id":"x","model":"m","cwd":"/p","created_at":1}"#;
    const MSG: &str = r#"{"t":"msg","d":{"role":"user"},"seq":0}"#;
    const MSG_NO_SEQ: &str = r#"{"t":"msg","d":{}}"#;
    const INPUT_TWO: &str = r#"{"t":"input","d":{},"messages":[[1,{}],[2,{}]],"seq":4}"#;
    const TITLE: &str = r#"{"t":"title","title":"  Fix   the\tbug "}"#;
    const META: &str = r#"{"t":"meta","title":"Meta  title","updated_at":77,"token_usage":{}}"#;
    const META_COUNT: &str =
        r#"{"t":"meta","title":"Counted","updated_at":9,"message_count":40,"token_usage":{}}"#;
    const META_WITHOUT_UPDATED: &str = r#"{"t":"meta","title":"Ignored"}"#;
    const GROUP: &str =
        r#"{"t":"group","records":[{"t":"msg","d":{}},{"t":"title","title":"In group"}],"seq":9}"#;
    const AGENT: &str = r#"{"t":"agent","seq":2,"journal_seq":1,"d":{}}"#;
    const NOT_JSON: &str = "{not json";

    #[test_case(&[], DEFAULT_TITLE, 0, 0, 0; "empty_log_keeps_defaults")]
    #[test_case(&[HEADER], DEFAULT_TITLE, 0, 0, 0; "header_is_not_counted")]
    #[test_case(&[MSG, MSG_NO_SEQ], DEFAULT_TITLE, 0, 2, 1; "each_msg_counts_one")]
    #[test_case(&[INPUT_TWO], DEFAULT_TITLE, 0, 2, 5; "input_counts_its_messages")]
    #[test_case(&[TITLE], "Fix the bug", 0, 0, 0; "title_record_is_normalized")]
    #[test_case(&[TITLE, META], "Meta title", 77, 0, 0; "last_meta_title_wins")]
    #[test_case(&[META, TITLE], "Fix the bug", 77, 0, 0; "later_title_wins_over_meta")]
    #[test_case(&[MSG, MSG, META_COUNT, MSG], "Counted", 9, 41, 1; "meta_count_overrides_then_counts_on")]
    #[test_case(&[META_WITHOUT_UPDATED], DEFAULT_TITLE, 0, 0, 0; "incomplete_meta_is_ignored")]
    #[test_case(&[GROUP], "In group", 0, 1, 10; "group_applies_each_record")]
    #[test_case(&[AGENT], DEFAULT_TITLE, 0, 0, 3; "agent_seq_is_the_journal_counter")]
    #[test_case(&[NOT_JSON, MSG], DEFAULT_TITLE, 0, 1, 1; "garbage_line_changes_nothing")]
    fn summary_fold_matches_scan_rules(
        lines: &[&str],
        title: &str,
        updated_at: u64,
        message_count: usize,
        next_seq: u64,
    ) {
        let mut fold = SummaryFold::default();
        for line in lines {
            fold.push(line.as_bytes());
        }
        assert_eq!(fold.title(), title);
        assert_eq!(fold.updated_at, updated_at);
        assert_eq!(fold.message_count, message_count);
        assert_eq!(fold.next_seq, next_seq);
    }

    #[test]
    fn resumed_fold_continues_where_it_stopped() {
        let mut whole = SummaryFold::default();
        let mut first = SummaryFold::default();
        for line in [MSG, META_COUNT] {
            whole.push(line.as_bytes());
            first.push(line.as_bytes());
        }
        let mut resumed = SummaryFold::resume(
            first.title(),
            first.updated_at,
            first.message_count,
            first.next_seq,
        );
        for line in [MSG, INPUT_TWO] {
            whole.push(line.as_bytes());
            resumed.push(line.as_bytes());
        }
        assert_eq!(resumed.title(), whole.title());
        assert_eq!(
            (resumed.updated_at, resumed.message_count, resumed.next_seq),
            (whole.updated_at, whole.message_count, whole.next_seq)
        );
    }
}
