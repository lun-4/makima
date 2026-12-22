//! What the session keeps of the calls under one call of the model.

use std::io::{self, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use makima_config::AgentConfig;
use makima_storage::calls::{CallEnd, CallOp, CallStart};
use serde::Serialize;

use super::{CallRef, CallSpec};
use crate::journal::SessionJournal;
use crate::tools::offload::OutputLimits;
use crate::tools::truncation::truncate_output;
use crate::types::{AgentId, ToolDoneEvent, ToolOutput};

/// Every call has its record. The inputs and outputs of nested ones share an
/// allowance, since a script can make any number of calls.
pub struct CallSaver {
    journal: Arc<SessionJournal>,
    agent: Option<AgentId>,
    limits: OutputLimits,
    nested_bytes_left: AtomicUsize,
}

impl CallSaver {
    pub fn new(
        journal: Arc<SessionJournal>,
        agent: Option<AgentId>,
        config: &AgentConfig,
    ) -> Arc<Self> {
        Arc::new(Self {
            journal,
            agent,
            limits: OutputLimits::from_config(config),
            nested_bytes_left: AtomicUsize::new(config.max_nested_output_bytes),
        })
    }

    pub(crate) fn opened(&self, call: &CallRef, spec: &CallSpec) {
        let start = CallStart {
            parent: call.parent.clone(),
            agent: self.agent,
            tool: spec.tool.as_ref().to_owned(),
            summary: spec.summary.clone(),
            children: spec.children,
            input: (call.is_nested() && self.affords(&spec.input))
                .then(|| spec.input.as_ref().clone()),
        };
        self.journal.record_call(&call.id, CallOp::Opened(start));
    }

    pub(crate) fn ended(&self, done: &ToolDoneEvent, usage: Option<String>) {
        let output = if done.call.is_nested() {
            // The calling tool got all of the text; this is what a reader gets.
            Some(self.cut(done.output.clone())).filter(|output| self.affords(output))
        } else {
            Some(done.output.clone())
        };
        let end = CallEnd {
            output,
            is_error: done.is_error,
            cut_short: done.cut_short,
            annotation: done.annotation.clone(),
            usage,
            duration_ms: done
                .run
                .as_ref()
                .map(|run| u64::try_from(run.duration.as_millis()).unwrap_or(u64::MAX)),
            written_path: done.written_path.clone(),
        };
        self.journal.record_call(&done.call.id, CallOp::Ended(end));
    }

    fn cut(&self, mut output: ToolOutput) -> ToolOutput {
        if let ToolOutput::Plain(body) | ToolOutput::Markdown(body) | ToolOutput::ReadDir(body) =
            &mut output
        {
            let OutputLimits {
                max_lines,
                max_bytes,
            } = self.limits;
            body.text = truncate_output(std::mem::take(&mut body.text), max_lines, max_bytes);
        }
        output
    }

    /// Takes {value} out of the allowance, if it still fits.
    fn affords(&self, value: &impl Serialize) -> bool {
        let mut size = ByteCount(0);
        serde_json::to_writer(&mut size, value).is_ok()
            && self
                .nested_bytes_left
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                    left.checked_sub(size.0)
                })
                .is_ok()
    }
}

struct ByteCount(usize);

impl Write for ByteCount {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0 += bytes.len();
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::calls::ModelCall;
    use crate::cancel::CancelToken;
    use crate::{CallScope, EventSender};

    const SCRIPT: &str = "script";
    const CALLS: usize = 1_000;
    const OUTPUT_LINES: usize = 40;
    const LINES_SAVED: usize = 10;
    const LINE: &str = "line";

    fn saved_bytes(value: Option<&impl Serialize>) -> usize {
        let mut size = ByteCount(0);
        if let Some(value) = value {
            serde_json::to_writer(&mut size, value).unwrap();
        }
        size.0
    }

    /// A script that makes a thousand calls fills the session with rows, and
    /// not with what it read.
    #[test]
    fn every_nested_call_is_recorded_and_their_text_is_bounded() {
        let config = AgentConfig {
            max_output_lines: LINES_SAVED,
            max_nested_output_bytes: 4_096,
            ..AgentConfig::default()
        };
        let journal = Arc::new(SessionJournal::default());
        let run = CancelToken::none();
        let script = Arc::new(CallScope::new(
            ModelCall {
                saver: Some(CallSaver::new(Arc::clone(&journal), None, &config)),
                ..ModelCall::stub(SCRIPT, SCRIPT)
            },
            &run,
        ));
        let output = format!("{LINE}\n").repeat(OUTPUT_LINES);
        for _ in 0..CALLS {
            let spec = ModelCall::stub(SCRIPT, SCRIPT).spec;
            let call = CallScope::nested(Some(&script), spec, &EventSender::unheard(), &run);
            let done = ToolDoneEvent {
                output: ToolOutput::Plain(output.as_str().into()),
                is_error: false,
                ..ToolDoneEvent::error(call.feed().call().clone(), "")
            };
            call.settle(done);
        }
        script.settle(ToolDoneEvent::error(SCRIPT, output.as_str()));

        let calls = journal.projection().calls.clone();
        let nested: Vec<_> = calls.children(SCRIPT).map(|(_, call)| call).collect();
        assert_eq!(nested.len(), CALLS);
        assert!(nested.iter().all(|call| call.end.is_some()));
        let first = nested[0].output().unwrap().as_text();
        assert_eq!(
            first.lines().filter(|line| *line == LINE).count(),
            LINES_SAVED
        );
        assert!(nested[CALLS - 1].output().is_none());
        let saved: usize = nested
            .iter()
            .map(|call| {
                saved_bytes(call.start.as_ref().unwrap().input.as_ref())
                    + saved_bytes(call.output().map(Arc::as_ref))
            })
            .sum();
        assert!(saved <= config.max_nested_output_bytes, "saved {saved}");
        assert_eq!(calls.output(SCRIPT).unwrap().as_text(), output);
    }
}
