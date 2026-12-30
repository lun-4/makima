//! The saved tool calls of a session. Everything joins on the id of a call: a
//! row of the history, a call that another one made, and the row a frontend
//! draws all name the same one.

use std::sync::Arc;

use imbl::{OrdMap, Vector};
use makima_domain::calls::ChildCalls;
use makima_domain::id::AgentId;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// What is known of a call when it is made, before any hook changes it.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct CallStart {
    /// The call that made this one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<AgentId>,
    pub tool: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub summary: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub children: Option<ChildCalls>,
    /// Missing for a call the model made, whose input the history holds, and
    /// for one past the limit on what is saved.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CallEnd<O> {
    /// Missing past the limit on what is saved.
    #[serde(default = "Option::default", skip_serializing_if = "Option::is_none")]
    pub output: Option<O>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub is_error: bool,
    /// The host ended the call before its tool could answer.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub cut_short: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub annotation: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<String>,
    /// Missing for a call that never ran.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub written_path: Option<String>,
}

impl<O> CallEnd<O> {
    pub fn of(output: O) -> Self {
        Self {
            output: Some(output),
            is_error: false,
            cut_short: false,
            annotation: None,
            usage: None,
            duration_ms: None,
            written_path: None,
        }
    }

    pub fn map<P>(self, map: impl FnOnce(O) -> P) -> CallEnd<P> {
        CallEnd {
            output: self.output.map(map),
            is_error: self.is_error,
            cut_short: self.cut_short,
            annotation: self.annotation,
            usage: self.usage,
            duration_ms: self.duration_ms,
            written_path: self.written_path,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum CallOp<O> {
    Opened(CallStart),
    Ended(CallEnd<O>),
}

#[derive(Debug, PartialEq)]
pub struct SavedCall<O> {
    /// Missing for a call of an older version, which saved just the output.
    pub start: Option<CallStart>,
    /// Missing for a call that still runs, or that a crash cut off.
    pub end: Option<CallEnd<Arc<O>>>,
}

impl<O> SavedCall<O> {
    pub fn output(&self) -> Option<&Arc<O>> {
        self.end.as_ref()?.output.as_ref()
    }

    fn parent(&self) -> Option<&str> {
        self.start.as_ref()?.parent.as_deref()
    }
}

/// The calls by id, and by the call that made them. A clone is cheap, and
/// shares what does not change.
#[derive(Debug, PartialEq)]
pub struct SavedCalls<O> {
    calls: OrdMap<Arc<str>, Arc<SavedCall<O>>>,
    children: OrdMap<Arc<str>, Vector<Arc<str>>>,
}

impl<O> Clone for SavedCalls<O> {
    fn clone(&self) -> Self {
        Self {
            calls: self.calls.clone(),
            children: self.children.clone(),
        }
    }
}

impl<O> Default for SavedCalls<O> {
    fn default() -> Self {
        Self {
            calls: OrdMap::new(),
            children: OrdMap::new(),
        }
    }
}

impl<O> SavedCalls<O> {
    pub fn is_empty(&self) -> bool {
        self.calls.is_empty()
    }

    pub fn len(&self) -> usize {
        self.calls.len()
    }

    pub fn contains(&self, id: &str) -> bool {
        self.calls.contains_key(id)
    }

    pub fn get(&self, id: &str) -> Option<&SavedCall<O>> {
        self.calls.get(id).map(Arc::as_ref)
    }

    pub fn output(&self, id: &str) -> Option<&Arc<O>> {
        self.get(id)?.output()
    }

    /// The calls that {id} made, in the order it made them.
    pub fn children(&self, id: &str) -> impl Iterator<Item = (&str, &SavedCall<O>)> {
        self.children
            .get(id)
            .into_iter()
            .flatten()
            .filter_map(|child| Some((child.as_ref(), self.get(child)?)))
    }

    /// Every call, each before those it made.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &SavedCall<O>)> {
        let mut open: Vec<&str> = self
            .calls
            .iter()
            .filter(|(_, call)| call.parent().is_none_or(|parent| !self.contains(parent)))
            .map(|(id, _)| id.as_ref())
            .rev()
            .collect();
        std::iter::from_fn(move || {
            let id = open.pop()?;
            let mut made: Vec<_> = self.children(id).map(|(child, _)| child).collect();
            made.reverse();
            open.extend(made);
            Some((id, self.get(id)?))
        })
    }

    /// Opening a call that is already there replaces it, with all it made: it
    /// runs again. The end of an unknown call is ignored.
    pub fn apply(&mut self, id: &str, op: CallOp<O>) {
        match op {
            CallOp::Opened(start) => {
                self.remove(id);
                let id: Arc<str> = id.into();
                if let Some(parent) = &start.parent {
                    self.children
                        .entry(parent.as_str().into())
                        .or_default()
                        .push_back(Arc::clone(&id));
                }
                let call = SavedCall {
                    start: Some(start),
                    end: None,
                };
                self.calls.insert(id, Arc::new(call));
            }
            CallOp::Ended(end) => {
                if let Some(call) = self.calls.get_mut(id) {
                    *call = Arc::new(SavedCall {
                        start: call.start.clone(),
                        end: Some(end.map(Arc::new)),
                    });
                }
            }
        }
    }

    /// What ends the call {id} when it is given {output} in place of a result,
    /// whatever its run came to. {start} tells of a call that was never opened.
    pub fn cut_short(
        &self,
        id: &str,
        start: impl FnOnce() -> CallStart,
        output: O,
    ) -> impl Iterator<Item = CallOp<O>> {
        let opened = (!self.contains(id)).then(|| CallOp::Opened(start()));
        let ended = CallEnd {
            is_error: true,
            cut_short: true,
            ..CallEnd::of(output)
        };
        opened.into_iter().chain([CallOp::Ended(ended)])
    }

    /// The output of a call that an older version saved.
    pub fn insert_output(&mut self, id: &str, output: O) {
        let call = SavedCall {
            start: None,
            end: Some(CallEnd::of(Arc::new(output))),
        };
        self.calls.insert(id.into(), Arc::new(call));
    }

    fn remove(&mut self, id: &str) {
        let Some(call) = self.calls.get(id).cloned() else {
            return;
        };
        if let Some(siblings) = call
            .parent()
            .and_then(|parent| self.children.get_mut(parent))
        {
            siblings.retain(|sibling| sibling.as_ref() != id);
        }
        let mut gone: Vec<Arc<str>> = vec![id.into()];
        while let Some(id) = gone.pop() {
            self.calls.remove(&id);
            gone.extend(self.children.remove(&id).into_iter().flatten());
        }
    }
}

/// What a session writes for {call}, to load it again as it is.
pub(crate) fn ops<O>(call: &SavedCall<O>) -> impl Iterator<Item = CallOp<&O>> {
    let start = call.start.clone().map(CallOp::Opened);
    let end = call.end.as_ref().map(|end| {
        CallOp::Ended(CallEnd {
            output: end.output.as_deref(),
            is_error: end.is_error,
            cut_short: end.cut_short,
            annotation: end.annotation.clone(),
            usage: end.usage.clone(),
            duration_ms: end.duration_ms,
            written_path: end.written_path.clone(),
        })
    });
    start.into_iter().chain(end)
}

#[cfg(test)]
mod tests {
    use super::*;

    const BATCH: &str = "batch";
    const BASH: &str = "bash";
    const SCRIPT: &str = "script";
    const READ: &str = "read";

    fn opened(parent: Option<&str>, tool: &str) -> CallOp<u32> {
        CallOp::Opened(CallStart {
            parent: parent.map(str::to_owned),
            tool: tool.to_owned(),
            ..CallStart::default()
        })
    }

    /// A batch of a command and a script, which read a file.
    fn tree() -> SavedCalls<u32> {
        let mut calls = SavedCalls::default();
        calls.apply(BATCH, opened(None, BATCH));
        calls.apply(SCRIPT, opened(Some(BATCH), SCRIPT));
        calls.apply(READ, opened(Some(SCRIPT), READ));
        calls.apply(BASH, opened(Some(BATCH), BASH));
        calls.apply(READ, CallOp::Ended(CallEnd::of(1)));
        calls
    }

    fn ids(calls: &SavedCalls<u32>) -> Vec<&str> {
        calls.iter().map(|(id, _)| id).collect()
    }

    #[test]
    fn a_call_comes_before_those_it_made_in_the_order_it_made_them() {
        assert_eq!(ids(&tree()), [BATCH, SCRIPT, READ, BASH]);
    }

    #[test]
    fn opening_a_call_again_drops_what_its_earlier_run_made() {
        let mut calls = tree();
        let before = calls.clone();
        calls.apply(SCRIPT, opened(Some(BATCH), SCRIPT));
        assert_eq!(ids(&calls), [BATCH, BASH, SCRIPT]);
        assert!(!calls.contains(READ));

        calls.apply(BATCH, opened(None, BATCH));
        assert_eq!(ids(&calls), [BATCH]);
        assert_eq!(before, tree(), "a snapshot keeps what it saw");
    }

    #[test]
    fn the_end_of_an_unknown_call_is_ignored() {
        let mut calls = tree();
        calls.apply("unknown", CallOp::Ended(CallEnd::of(1)));
        assert_eq!(calls, tree());
    }

    #[test]
    fn what_is_written_loads_the_same_calls() {
        let mut calls = tree();
        calls.insert_output("from an older version", 2);
        let mut loaded = SavedCalls::default();
        for (id, call) in calls.iter() {
            if call.start.is_none() {
                loaded.insert_output(id, **call.output().unwrap());
            }
            for op in ops(call).filter(|_| call.start.is_some()) {
                let line = serde_json::to_string(&op).unwrap();
                loaded.apply(id, serde_json::from_str(&line).unwrap());
            }
        }
        assert_eq!(loaded, calls);
    }
}
