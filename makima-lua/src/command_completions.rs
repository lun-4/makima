//! The argument completions that one client has open.

use std::collections::HashMap;
use std::sync::Arc;

use makima_agent::manager::AgentIncarnation;
use makima_commands::{
    CommandId, CommandRegistry, CompletionCandidate, CompletionInput, CompletionProviders,
    CompletionResult, CompletionSession, CompletionSnapshotSink, TargetHandle,
};
use makima_domain::ModelPolicy;
use makima_protocol::command::{
    CompleteParams, CompletionEvent, CompletionEventParams, CompletionItem, CompletionUpdate,
};

use crate::wire::wire_candidate;

/// Where a question is asked.
#[derive(Default)]
pub struct CompletionScene {
    pub agent: Option<AgentIncarnation>,
    /// Which models the agent may use.
    pub policy: Option<Arc<ModelPolicy>>,
    pub cwd: Arc<str>,
    /// What completes the kinds of arguments.
    pub defaults: CompletionProviders,
}

/// Candidates as they come in. [`CommandCompletions::update`] makes a message
/// of it, unless it is outdated by then.
pub struct Offer {
    session_id: String,
    completion: u64,
    question: u64,
    finished: bool,
    candidates: Vec<CompletionCandidate>,
}

pub struct CommandCompletions {
    registry: CommandRegistry,
    target: TargetHandle,
    open: HashMap<u64, OpenCompletion>,
}

struct OpenCompletion {
    session: CompletionSession,
    subject: Subject,
    question: u64,
    /// What the client can choose from.
    offered: Vec<CompletionCandidate>,
}

/// What an open completion is about. For anything else it starts over.
struct Subject {
    command: CommandId,
    name: Arc<str>,
    agent: Option<AgentIncarnation>,
    policy: Option<Arc<ModelPolicy>>,
    cwd: Arc<str>,
}

impl Subject {
    fn is(&self, other: &Self) -> bool {
        let same_policy = match (&self.policy, &other.policy) {
            (Some(policy), Some(other)) => Arc::ptr_eq(policy, other),
            (None, None) => true,
            _ => false,
        };
        same_policy
            && self.command == other.command
            && self.name == other.name
            && self.agent == other.agent
            && self.cwd == other.cwd
    }
}

impl CommandCompletions {
    pub fn new(registry: CommandRegistry, target: TargetHandle) -> Self {
        Self {
            registry,
            target,
            open: HashMap::new(),
        }
    }

    /// Hands what comes in to {offer}, or answers at once when nothing will.
    pub fn ask(
        &mut self,
        params: CompleteParams,
        scene: CompletionScene,
        offer: impl Fn(Offer) + Send + Sync + 'static,
    ) -> Option<CompletionUpdate> {
        let CompleteParams {
            session_id,
            completion,
            question,
            agent: _,
            name,
            arguments,
            argument,
            index,
            range,
            mode,
        } = params;
        let Some(session) = arguments
            .get(range.clone())
            .and_then(|_| self.session(completion, question, &name, scene))
        else {
            self.close(completion);
            return Some(CompletionUpdate {
                session_id,
                completion,
                question,
                finished: true,
                items: Vec::new(),
            });
        };
        let input = CompletionInput {
            arguments: arguments.into(),
            argument: argument.into(),
            argument_index: index,
            argument_range: Some(range),
            mode: mode.into(),
        };
        let offer = Arc::new(move |finished, candidates| {
            offer(Offer {
                session_id: session_id.clone(),
                completion,
                question,
                finished,
                candidates,
            });
        });
        let sink = CompletionSnapshotSink::new({
            let offer = Arc::clone(&offer);
            move |snapshot| {
                if !snapshot.finished {
                    offer(false, snapshot.candidates);
                }
            }
        });
        let completed = session.complete_input_with_sink(input, Some(sink));
        smol::spawn(async move {
            let candidates = match completed.await {
                CompletionResult::Items(candidates) => candidates,
                CompletionResult::Stale | CompletionResult::Cancelled => Vec::new(),
            };
            offer(true, candidates);
        })
        .detach();
        None
    }

    fn session(
        &mut self,
        completion: u64,
        question: u64,
        name: &str,
        scene: CompletionScene,
    ) -> Option<CompletionSession> {
        let command = self.registry.resolve_for(&self.target, name).ok()?;
        let subject = Subject {
            command: command.command_id(),
            name: name.into(),
            agent: scene.agent,
            policy: scene.policy,
            cwd: Arc::clone(&scene.cwd),
        };
        if let Some(open) = self.open.get_mut(&completion)
            && open.subject.is(&subject)
        {
            open.question = question;
            return Some(open.session.clone());
        }
        self.close(completion);
        let session = self
            .registry
            .open_completion_with_defaults(command, self.target.id(), scene.defaults, scene.cwd)
            .ok()?;
        self.open.insert(
            completion,
            OpenCompletion {
                session: session.clone(),
                subject,
                question,
                offered: Vec::new(),
            },
        );
        Some(session)
    }

    fn close(&mut self, completion: u64) {
        if let Some(open) = self.open.remove(&completion) {
            let _ = open.session.cancel();
        }
    }

    /// `None` when the client has moved on.
    pub fn update(&mut self, offer: Offer) -> Option<CompletionUpdate> {
        let Offer {
            session_id,
            completion,
            question,
            finished,
            candidates,
        } = offer;
        let open = self
            .open
            .get_mut(&completion)
            .filter(|open| open.question == question)?;
        let items = candidates.iter().map(wire_candidate).collect();
        open.offered = candidates;
        Some(CompletionUpdate {
            session_id,
            completion,
            question,
            finished,
            items,
        })
    }

    pub fn tell(&mut self, params: CompletionEventParams) {
        let CompletionEventParams {
            session_id: _,
            completion,
            event,
        } = params;
        match event {
            CompletionEvent::Highlight { item } => {
                if let Some(open) = self.open.get(&completion)
                    && let Some(candidate) = open.candidate(&item)
                {
                    let _ = open.session.highlight(candidate);
                }
            }
            CompletionEvent::Accept { item } => {
                let accepted = self.open.get(&completion).is_some_and(|open| {
                    open.candidate(&item)
                        .is_some_and(|candidate| open.session.accept(candidate.clone()).is_ok())
                });
                if accepted {
                    self.open.remove(&completion);
                } else {
                    self.close(completion);
                }
            }
            CompletionEvent::Cancel => self.close(completion),
        }
    }
}

impl OpenCompletion {
    fn candidate(&self, item: &CompletionItem) -> Option<&CompletionCandidate> {
        self.offered
            .iter()
            .find(|candidate| wire_candidate(candidate) == *item)
    }
}

/// A client that left previews nothing any more.
impl Drop for CommandCompletions {
    fn drop(&mut self) {
        for open in self.open.values() {
            let _ = open.session.cancel();
        }
    }
}
