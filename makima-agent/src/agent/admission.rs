//! One turn setup for every backend: what a turn admits (mode definition, cwd,
//! instructions, tool bindings) and what it resolves before its first request
//! (prompt slots, MCP prompt messages).

use std::mem;
use std::sync::Arc;

use makima_providers::{ContentBlock, Message, Role};
use tracing::warn;

use super::instructions::{Instructions, load_instructions};
use super::turn_types::{ResolvedPromptInputs, TurnAdmissionSnapshot, TurnPromptInputs};
use crate::actor::{ActorError, AdmissionPreparation, EffectiveAgentConfig, PreparedReadiness};
use crate::context::{ContextBinding, ContextPolicy, ContextUpdate, RootContext};
use crate::mcp::protocol::{PromptMessage, PromptRole};
use crate::mcp::{McpSession, McpSnapshot, prompt_command};
use crate::prompt::ResolvedSlots;
use crate::state::{StateAccess, StateError};
use crate::tools::{LocalTools, ToolRegistry, TurnToolBindings};
use crate::{AgentError, AgentInput, AgentMode, McpPromptRef, ModeRegistry};

pub const PROMPT_SLOTS_CLOSED: &str =
    "the Lua plugin runtime stopped before returning prompt slots";
pub const PROMPT_INPUTS_CLOSED: &str = "prompt input preparation stopped before it finished";
const MCP_PROMPT_TOOL: &str = "mcp_prompt";
const PROMPT_INPUTS_TOOL: &str = "prompt_inputs";

type SlotRequest = dyn Fn() -> flume::Receiver<ResolvedSlots> + Send + Sync;

/// Asks the plugin host for a turn's prompt slots. The default source has no
/// host and answers with empty slots.
#[derive(Clone, Default)]
pub struct PromptSlotSource(Option<Arc<SlotRequest>>);

impl PromptSlotSource {
    pub fn new(
        request: impl Fn() -> flume::Receiver<ResolvedSlots> + Send + Sync + 'static,
    ) -> Self {
        Self(Some(Arc::new(request)))
    }

    fn request(&self) -> Option<flume::Receiver<ResolvedSlots>> {
        self.0.as_ref().map(|request| request())
    }

    /// The slots as they are now, empty with a warning when the host is gone.
    pub async fn current(&self) -> Arc<ResolvedSlots> {
        let (slots, error) = Self::collect(self.request()).await;
        if let Some(error) = error {
            warn!(%error, "using empty prompt slots after collection failed");
        }
        slots
    }

    async fn collect(
        request: Option<flume::Receiver<ResolvedSlots>>,
    ) -> (Arc<ResolvedSlots>, Option<String>) {
        let Some(request) = request else {
            return (Arc::default(), None);
        };
        match request.recv_async().await {
            Ok(slots) => (Arc::new(slots), None),
            Err(_) => (
                Arc::new(ResolvedSlots::uncollected(PROMPT_SLOTS_CLOSED.into())),
                Some(PROMPT_SLOTS_CLOSED.into()),
            ),
        }
    }
}

#[derive(Clone, Default)]
pub struct PromptContext {
    binding: Option<ContextBinding>,
    effective: Option<Arc<RootContext>>,
    /// The instructions and hints as they are now, which `effective` keeps
    /// as recorded.
    observed: Option<Arc<RootContext>>,
    update: Option<ContextUpdate>,
}

#[derive(Clone)]
pub struct TurnSetup {
    pub registry: Arc<ToolRegistry>,
    pub local_tools: LocalTools,
    pub mcp: Option<McpSession>,
    pub slots: PromptSlotSource,
    pub modes: Arc<ModeRegistry>,
    /// Lua agents build their own prompt and never inject instruction files.
    pub instructions: bool,
}

impl TurnSetup {
    /// A turn with no committed config admits no working directory, so its
    /// tools fail instead of running against the process cwd.
    pub fn snapshot(
        &self,
        input: &AgentInput,
        config: Option<&EffectiveAgentConfig>,
    ) -> TurnAdmissionSnapshot {
        let mode = config.map_or(&AgentMode::Build, |config| &config.mode);
        let mode_def = config
            .and_then(|config| config.mode_def.clone())
            .unwrap_or_else(|| self.modes.current(mode));
        TurnAdmissionSnapshot {
            mode_def: Some(Arc::new(mode_def)),
            prompt_inputs: config.map(|config| Arc::new(self.prompt_inputs(input, config))),
            bindings: Arc::new(TurnToolBindings::capture(
                &self.registry,
                &self.local_tools,
                self.mcp.as_ref(),
            )),
        }
    }

    fn prompt_inputs(&self, input: &AgentInput, config: &EffectiveAgentConfig) -> TurnPromptInputs {
        let cwd = config.context.cwd().to_path_buf();
        let instructions = if self.instructions {
            load_instructions(&cwd, makima_storage::paths::config_dir().ok().as_deref())
        } else {
            Instructions::default()
        };
        let (tx, rx) = flume::bounded(1);
        let slot_request = self.slots.request();
        smol::spawn(async move {
            let (slots, slots_error) = PromptSlotSource::collect(slot_request).await;
            let _ = tx.send(ResolvedPromptInputs { slots, slots_error });
        })
        .detach();
        TurnPromptInputs {
            cwd,
            instructions,
            mcp_prompt: input
                .prompt
                .as_ref()
                .and_then(|prompt| self.mcp.as_ref()?.prompt_binding(&prompt.qualified_name)),
            resolved: Some(rx),
            ready: None,
            context: self.instructions.then(PromptContext::default),
        }
    }

    pub fn preparation(self) -> AdmissionPreparation {
        Arc::new(move |input, config| self.snapshot(input, config))
    }

    /// Prepared (approval) admissions fail fast on prompt-slot errors, while
    /// ordinary turns fall back to empty slots with a warning: an
    /// implementation handoff must not silently start with wrong prompt slots.
    pub fn readiness() -> PreparedReadiness {
        Arc::new(|snapshot| Box::pin(prepare_prompt_inputs(snapshot)))
    }
}

impl TurnAdmissionSnapshot {
    /// Waits for all that the first request needs: every MCP server that
    /// still connects, then the prompt slots and the MCP prompt in {input}.
    /// An admission without prompt inputs has no slots.
    pub async fn resolve(
        &mut self,
        input: &mut AgentInput,
        mcp: Option<&McpSession>,
    ) -> Result<Option<Arc<ResolvedSlots>>, AgentError> {
        self.wait_for_mcp(mcp).await;
        match &self.prompt_inputs {
            Some(inputs) => inputs.resolve(input, mcp).await.map(Some),
            None => Ok(None),
        }
    }

    /// Waits until every MCP server has connected or failed. An admission
    /// made before that lacks the tools of the late servers and takes them now.
    async fn wait_for_mcp(&mut self, mcp: Option<&McpSession>) {
        let Some(mcp) = mcp else { return };
        mcp.ready().await;
        if self.bindings.connecting_mcp_servers().is_some() {
            Arc::make_mut(&mut self.bindings).refresh_mcp(mcp);
        }
    }
}

async fn prepare_prompt_inputs(
    snapshot: TurnAdmissionSnapshot,
) -> Result<TurnAdmissionSnapshot, ActorError> {
    resolve_prompt_inputs(snapshot, true, ContextPolicy::Admission).await
}

pub(crate) async fn resolve_prompt_inputs(
    mut snapshot: TurnAdmissionSnapshot,
    strict: bool,
    policy: ContextPolicy,
) -> Result<TurnAdmissionSnapshot, ActorError> {
    if let Some(prompt) = snapshot.prompt_inputs.as_mut() {
        let prompt = Arc::make_mut(prompt);
        if prompt.ready.is_none()
            && let Some(receiver) = prompt.resolved.take()
        {
            prompt.ready = Some(
                receiver
                    .recv_async()
                    .await
                    .map_err(|_| ActorError::InvalidConfig(PROMPT_INPUTS_CLOSED.into()))?,
            );
        }
        if strict
            && let Some(error) = prompt
                .ready
                .as_ref()
                .and_then(|ready| ready.slots_error.as_ref())
        {
            return Err(ActorError::InvalidConfig(error.clone()));
        }
        if let Some(context) = &mut prompt.context
            && context.update.is_none()
            && let Some(binding) = &context.binding
            && let Some(ready) = &mut prompt.ready
        {
            let collected = ready.slots_error.is_none();
            let (effective, update) = binding
                .prepare(&prompt.instructions, &ready.slots, collected, policy)
                .map_err(|error| ActorError::InvalidConfig(error.to_string()))?;
            let live = mem::replace(&mut ready.slots, Arc::clone(&effective.slots));
            context.observed = Some(Arc::new(RootContext {
                instructions: mem::replace(
                    &mut prompt.instructions,
                    effective.instructions.clone(),
                ),
                // Plugins that did not all answer, or no default template
                // (its plugin failed to load), changed nothing that was
                // recorded: the turn still runs on the recorded template.
                slots: if collected && live.fully_observed() && live.default_template().is_some() {
                    live
                } else {
                    Arc::clone(&effective.slots)
                },
            }));
            context.effective = Some(effective);
            context.update = Some(update);
        }
    }
    Ok(snapshot)
}

impl TurnPromptInputs {
    pub fn bind_context(&mut self, access: StateAccess) -> Result<(), StateError> {
        if let Some(context) = &mut self.context {
            context.binding = Some(ContextBinding::capture(access)?);
        }
        Ok(())
    }

    pub fn root_context(&self) -> Option<Arc<RootContext>> {
        self.context.as_ref()?.effective.clone()
    }

    /// The instructions and hints as they are now, where the root context
    /// keeps them as recorded.
    pub fn observed_context(&self) -> Option<Arc<RootContext>> {
        self.context.as_ref()?.observed.clone()
    }

    pub fn context_update(&self) -> Option<ContextUpdate> {
        self.context.as_ref()?.update.clone()
    }

    /// Expands the MCP prompt in {input} into its preamble and waits for the
    /// slots admitted with this turn.
    async fn resolve(
        &self,
        input: &mut AgentInput,
        mcp: Option<&McpSession>,
    ) -> Result<Arc<ResolvedSlots>, AgentError> {
        if let Some(prompt) = &input.prompt {
            let messages = self
                .prompt_messages(prompt, mcp)
                .await
                .map_err(mcp_prompt_error)?;
            input.preamble.extend(messages);
        }
        let resolved = match (&self.ready, &self.resolved) {
            (Some(ready), _) => ready.clone(),
            (None, Some(receiver)) => receiver
                .recv_async()
                .await
                .map_err(|error| prompt_inputs_error(error.to_string()))?,
            (None, None) => ResolvedPromptInputs {
                slots: Arc::default(),
                slots_error: None,
            },
        };
        if let Some(error) = &resolved.slots_error {
            warn!(%error, "using empty prompt slots after collection failed");
        }
        Ok(resolved.slots)
    }

    async fn prompt_messages(
        &self,
        prompt: &McpPromptRef,
        mcp: Option<&McpSession>,
    ) -> Result<Vec<Message>, String> {
        let name = &prompt.qualified_name;
        let mcp = mcp.ok_or_else(|| McpSnapshot::default().missing_prompt(name))?;
        let binding = match &self.mcp_prompt {
            Some(admitted) if !mcp.prompt_is_current(admitted) => {
                return Err(format!("{} is no longer available", prompt_command(name)));
            }
            Some(admitted) => admitted.clone(),
            // A restored turn is admitted before its server connects.
            None => mcp
                .prompt_binding(name)
                .ok_or_else(|| mcp.reader().load().missing_prompt(name))?,
        };
        let messages = mcp
            .get_bound_prompt(&binding, &prompt.arguments)
            .await
            .map_err(|error| format!("{} failed: {error}", prompt_command(name)))?;
        Ok(messages.into_iter().map(prompt_message).collect())
    }
}

fn mcp_prompt_error(message: String) -> AgentError {
    AgentError::Tool {
        tool: MCP_PROMPT_TOOL.into(),
        message,
    }
}

fn prompt_inputs_error(message: String) -> AgentError {
    AgentError::Tool {
        tool: PROMPT_INPUTS_TOOL.into(),
        message,
    }
}

fn prompt_message(message: PromptMessage) -> Message {
    let text = message.content.text.unwrap_or_default();
    match message.role {
        PromptRole::Assistant => Message {
            role: Role::Assistant,
            content: vec![ContentBlock::Text { text }],
            ..Default::default()
        },
        PromptRole::User => Message::user(text),
    }
}

#[cfg(test)]
mod tests {
    use makima_domain::ModelId;
    use std::collections::HashMap;
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use futures_lite::future::poll_once;
    use makima_providers::Model;
    use makima_storage::session_state::StateChange;
    use makima_storage::test_util::test_record;
    use test_case::test_case;

    use super::{
        PROMPT_SLOTS_CLOSED, PromptSlotSource, TurnSetup, mcp_prompt_error, resolve_prompt_inputs,
    };
    use crate::actor::{ActorError, AgentContextSnapshot, EffectiveAgentConfig};
    use crate::agent::{InstructionSource, Instructions, TurnAdmissionSnapshot};
    use crate::context::{CONTEXT_CHANGED_NOTICE, ContextPolicy, ContextUpdate, RootContext};
    use crate::journal::{JournalCommit, SessionJournal};
    use crate::mcp::test_support::{gated, stub_prompt_session};
    use crate::prompt::test_support::{TEST_TEMPLATE, with_test_template};
    use crate::prompt::{FailedLoad, PromptSource, ResolvedSlots, SlotEntry};
    use crate::state::StateAccess;
    use crate::tools::{LocalTools, NullProvider, ToolRegistry};
    use crate::{
        AgentEvent, AgentId, AgentInput, AgentMode, EventSender, HistorySnapshot, McpPromptRef,
        ModeRegistry, RunSettings,
    };

    const PROMPT: &str = "srv.review";
    const PROMPT_TEXT: &str = "review the diff";
    const CWD: &str = "/tmp/admitted";
    const MODEL: &str = "anthropic/claude-sonnet-4-20250514";
    const INSTRUCTION_PATH: &str = "/admission-context/project/AGENTS.md";
    const INSTRUCTION_LABEL: &str = "project instructions";
    const RECORDED_INSTRUCTIONS: &str = "recorded instructions";
    const CHANGED_INSTRUCTIONS: &str = "changed instructions";
    const RECORDED_SLOT: &str = "recorded identity";
    const CHANGED_SLOT: &str = "changed identity";
    const CONTEXT_PLUGIN: &str = "admission-context";
    const FAILED_PLUGIN: &str = "prompts";
    const CONTEXT_SLOT: &str = "identity";
    const CONTEXT_HINT: &str = "default";
    const FAILED_ERROR: &str = "syntax error near 'end'";
    const ANSWERED_PLUGIN: &str = "answered";
    const ANSWERED_SLOT: &str = "answered identity";

    fn setup(slots: PromptSlotSource) -> TurnSetup {
        TurnSetup {
            registry: Arc::new(ToolRegistry::default()),
            local_tools: LocalTools::default(),
            mcp: Some(stub_prompt_session(PROMPT, PROMPT_TEXT)),
            slots,
            modes: Arc::new(ModeRegistry::builtin()),
            instructions: false,
        }
    }

    fn config() -> EffectiveAgentConfig {
        EffectiveAgentConfig::new(
            RunSettings {
                provider: Arc::new(NullProvider),
                model: Model::from_id(ModelId::parse(MODEL).unwrap()),
                fast: false,
                workflow: false,
                thinking: Default::default(),
            },
            AgentMode::Build,
        )
        .with_context(AgentContextSnapshot::new(PathBuf::from(CWD)))
    }

    fn prompted(name: &str) -> AgentInput {
        let mut input = AgentInput::new(format!("/{name}"), Vec::new());
        input.prompt = Some(Box::new(McpPromptRef {
            qualified_name: name.into(),
            arguments: HashMap::new(),
        }));
        input
    }

    #[test]
    fn mcp_prompt_expands_into_the_preamble() {
        let mut input = prompted(PROMPT);
        let setup = setup(PromptSlotSource::default());
        let inputs = setup
            .snapshot(&input, Some(&config()))
            .prompt_inputs
            .unwrap();
        assert_eq!(inputs.cwd, Path::new(CWD));
        smol::block_on(inputs.resolve(&mut input, setup.mcp.as_ref())).unwrap();
        assert_eq!(input.preamble.len(), 1);
        assert_eq!(input.preamble[0].user_text(), Some(PROMPT_TEXT));
    }

    #[test]
    fn a_prompt_admitted_early_waits_for_its_server() {
        smol::block_on(async {
            let (mcp, publish, _commands) = gated(&stub_prompt_session(PROMPT, PROMPT_TEXT));
            let setup = TurnSetup {
                mcp: Some(mcp),
                ..setup(PromptSlotSource::default())
            };
            let mut input = prompted(PROMPT);
            let mut snapshot = setup.snapshot(&input, Some(&config()));
            {
                let mut resolve = Box::pin(snapshot.resolve(&mut input, setup.mcp.as_ref()));
                assert!(poll_once(&mut resolve).await.is_none());
                publish();
                resolve.await.unwrap();
            }
            assert_eq!(input.preamble[0].user_text(), Some(PROMPT_TEXT));
        });
    }

    #[test]
    fn a_prompt_lookup_ends_with_its_turn() {
        smol::block_on(async {
            let (mcp, _publish, commands) = gated(&stub_prompt_session(PROMPT, PROMPT_TEXT));
            let setup = TurnSetup {
                mcp: Some(mcp),
                ..setup(PromptSlotSource::default())
            };
            let mut input = prompted(PROMPT);
            let mut snapshot = setup.snapshot(&input, Some(&config()));
            assert!(
                poll_once(Box::pin(snapshot.resolve(&mut input, setup.mcp.as_ref())))
                    .await
                    .is_none()
            );
            drop(setup);
            // Every lookup needs a handle, and the channel closes with the last.
            assert!(commands.is_disconnected());
        });
    }

    #[test_case("stub.missing", "/stub:missing is not available: the MCP server 'stub' has no such prompt"; "unknown_prompt")]
    #[test_case("gone.hello", "/gone:hello is not available: the MCP server 'gone' is not configured"; "unknown_server")]
    fn an_mcp_prompt_that_is_not_there_fails_the_turn(name: &str, reason: &str) {
        let mut input = prompted(name);
        let setup = setup(PromptSlotSource::default());
        let mut snapshot = setup.snapshot(&input, Some(&config()));
        let Err(error) = smol::block_on(snapshot.resolve(&mut input, setup.mcp.as_ref())) else {
            panic!("an MCP prompt that is not there must fail the turn");
        };
        assert_eq!(
            error.to_string(),
            mcp_prompt_error(reason.into()).to_string()
        );
        assert!(input.preamble.is_empty());
    }

    #[test]
    fn a_turn_without_config_admits_no_cwd() {
        let snapshot = setup(PromptSlotSource::default())
            .snapshot(&AgentInput::new(String::new(), Vec::new()), None);
        assert!(snapshot.prompt_inputs.is_none());
        assert_eq!(snapshot.mode_def.unwrap().id, crate::ModeId::Build);
    }

    #[test_case(true ; "prepared_admission_fails")]
    #[test_case(false ; "ordinary_turn_warns")]
    fn closed_slot_source(prepared: bool) {
        let setup = setup(PromptSlotSource::new(|| flume::bounded(1).1));
        let mut input = AgentInput::new(String::new(), Vec::new());
        let snapshot = setup.snapshot(&input, Some(&config()));
        if prepared {
            let Err(ActorError::InvalidConfig(message)) =
                smol::block_on(TurnSetup::readiness()(snapshot))
            else {
                panic!("a closed slot channel must fail a prepared admission");
            };
            assert_eq!(message, PROMPT_SLOTS_CLOSED);
        } else {
            let inputs = snapshot.prompt_inputs.unwrap();
            let slots = smol::block_on(inputs.resolve(&mut input, setup.mcp.as_ref())).unwrap();
            assert!(slots.get("system", "identity").is_empty());
            assert!(slots.missing_default_template().is_some());
        }
    }

    fn root_journal() -> (Arc<SessionJournal>, StateAccess) {
        let journal = Arc::new(SessionJournal::default());
        let root = AgentId::generate();
        journal
            .commit(JournalCommit {
                agents: vec![test_record(root, None)],
                histories: [(root, HistorySnapshot::default())].into(),
                ..Default::default()
            })
            .unwrap();
        let access = journal.state_access(root, None);
        (journal, access)
    }

    fn context_snapshot(
        access: &StateAccess,
        slots: PromptSlotSource,
        content: &str,
    ) -> TurnAdmissionSnapshot {
        let mut setup = setup(slots);
        setup.instructions = true;
        let mut snapshot =
            setup.snapshot(&AgentInput::new(String::new(), Vec::new()), Some(&config()));
        let prompt = Arc::make_mut(snapshot.prompt_inputs.as_mut().unwrap());
        prompt.instructions = Instructions::from_sources(vec![InstructionSource {
            path: INSTRUCTION_PATH.into(),
            label: INSTRUCTION_LABEL.into(),
            content: content.into(),
        }]);
        prompt.bind_context(access.clone()).unwrap();
        snapshot
    }

    fn context_slots(content: Option<&str>) -> ResolvedSlots {
        let mut slots = ResolvedSlots::default();
        if let Some(content) = content {
            slots.insert(
                "system",
                "identity",
                SlotEntry {
                    plugin: CONTEXT_PLUGIN.into(),
                    name: "default".into(),
                    content: content.into(),
                },
            );
        } else {
            slots.observe(PromptSource {
                template: Arc::from("system"),
                slot: Arc::from("identity"),
                plugin: CONTEXT_PLUGIN.into(),
                name: "default".into(),
                content: None,
            });
        }
        slots
    }

    fn slot_source(content: Option<&'static str>) -> PromptSlotSource {
        source_of(context_slots(content))
    }

    fn source_of(slots: ResolvedSlots) -> PromptSlotSource {
        PromptSlotSource::new(move || {
            let (sender, receiver) = flume::bounded(1);
            sender.send(slots.clone()).unwrap();
            receiver
        })
    }

    fn effective_context(snapshot: &TurnAdmissionSnapshot) -> (Arc<RootContext>, ContextUpdate) {
        let prompt = snapshot.prompt_inputs.as_ref().unwrap();
        (
            prompt.root_context().unwrap(),
            prompt.context_update().unwrap(),
        )
    }

    fn assert_recorded_context(context: &RootContext) {
        assert_eq!(context.instructions.sources.len(), 1);
        let source = &context.instructions.sources[0];
        assert_eq!(source.path, Path::new(INSTRUCTION_PATH));
        assert_eq!(source.label, INSTRUCTION_LABEL);
        assert_eq!(source.content, RECORDED_INSTRUCTIONS);
        let slots = context.slots.get("system", "identity");
        assert_eq!(slots.len(), 1);
        assert_eq!(slots[0].plugin.as_ref(), CONTEXT_PLUGIN);
        assert_eq!(slots[0].name.as_ref(), "default");
        assert_eq!(slots[0].content, RECORDED_SLOT);
    }

    #[test_case(Some(CHANGED_SLOT); "changed_slot")]
    #[test_case(None; "empty_slot_observation")]
    fn context_preparation_is_pinned_and_notifies_only_after_commit(
        observed_slot: Option<&'static str>,
    ) {
        smol::block_on(async {
            let (journal, access) = root_journal();
            let before = journal.snapshot();
            let requests = Arc::new(AtomicUsize::new(0));
            let counted = Arc::clone(&requests);
            let snapshot = context_snapshot(
                &access,
                PromptSlotSource::new(move || {
                    counted.fetch_add(1, Ordering::SeqCst);
                    let (sender, receiver) = flume::bounded(1);
                    sender.send(context_slots(Some(RECORDED_SLOT))).unwrap();
                    receiver
                }),
                RECORDED_INSTRUCTIONS,
            );
            let prepared = resolve_prompt_inputs(snapshot, true, ContextPolicy::Admission)
                .await
                .unwrap();
            let (effective, update) = effective_context(&prepared);
            assert_recorded_context(&effective);
            assert_eq!(journal.snapshot().seq, before.seq);
            assert!(
                journal
                    .snapshot()
                    .state
                    .iter()
                    .all(|record| { !matches!(&record.change, StateChange::Context { .. }) })
            );
            let repeated = resolve_prompt_inputs(prepared, true, ContextPolicy::Admission)
                .await
                .unwrap();
            assert!(Arc::ptr_eq(&effective, &effective_context(&repeated).0));
            assert_eq!(requests.load(Ordering::SeqCst), 1);
            let (sender, events) = flume::unbounded();
            let sender = EventSender::new(sender);
            journal
                .commit(JournalCommit {
                    context_updates: vec![update.clone()],
                    ..Default::default()
                })
                .unwrap();
            update.notify(&sender);
            assert!(events.try_recv().is_err());
            assert!(journal.snapshot().state.iter().any(|record| {
                record.agent == Some(access.target())
                    && matches!(&record.change, StateChange::Context { .. })
            }));
            let committed = journal.snapshot().seq;
            let changed = resolve_prompt_inputs(
                context_snapshot(&access, slot_source(observed_slot), CHANGED_INSTRUCTIONS),
                true,
                ContextPolicy::Admission,
            )
            .await
            .unwrap();
            let (effective, update) = effective_context(&changed);
            assert_recorded_context(&effective);
            assert_eq!(journal.snapshot().seq, committed);
            assert!(events.try_recv().is_err());
            journal
                .commit(JournalCommit {
                    context_updates: vec![update.clone()],
                    ..Default::default()
                })
                .unwrap();
            assert!(events.try_recv().is_err());
            update.notify(&sender);
            assert!(matches!(
                events.try_recv().unwrap().event,
                AgentEvent::Post(post) if post.text == CONTEXT_CHANGED_NOTICE
            ));
            assert!(events.try_recv().is_err());
            let repeated = resolve_prompt_inputs(
                context_snapshot(&access, slot_source(observed_slot), CHANGED_INSTRUCTIONS),
                true,
                ContextPolicy::Admission,
            )
            .await
            .unwrap();
            let (effective, update) = effective_context(&repeated);
            assert_recorded_context(&effective);
            assert!(update.changes.is_empty());
            update.notify(&sender);
            assert!(events.try_recv().is_err());
        });
    }

    #[test_case(true; "strict_rejects_failed_slots")]
    #[test_case(false; "tolerant_preserves_recorded_slots")]
    fn failed_slots_do_not_replace_recorded_context(strict: bool) {
        smol::block_on(async {
            let (journal, access) = root_journal();
            let recorded = resolve_prompt_inputs(
                context_snapshot(
                    &access,
                    slot_source(Some(RECORDED_SLOT)),
                    RECORDED_INSTRUCTIONS,
                ),
                true,
                ContextPolicy::Admission,
            )
            .await
            .unwrap();
            journal
                .commit(JournalCommit {
                    context_updates: vec![effective_context(&recorded).1],
                    ..Default::default()
                })
                .unwrap();
            let before = journal.snapshot().seq;
            let result = resolve_prompt_inputs(
                context_snapshot(
                    &access,
                    PromptSlotSource::new(|| flume::bounded(1).1),
                    RECORDED_INSTRUCTIONS,
                ),
                strict,
                ContextPolicy::Admission,
            )
            .await;
            if strict {
                assert!(matches!(
                    result,
                    Err(ActorError::InvalidConfig(message)) if message == PROMPT_SLOTS_CLOSED
                ));
            } else {
                let snapshot = result.unwrap();
                let (effective, update) = effective_context(&snapshot);
                assert_recorded_context(&effective);
                assert!(update.changes.is_empty());
                let mut input = AgentInput::new(String::new(), Vec::new());
                let slots = snapshot
                    .prompt_inputs
                    .as_ref()
                    .unwrap()
                    .resolve(&mut input, None)
                    .await
                    .unwrap();
                assert!(Arc::ptr_eq(&slots, &effective.slots));
                let observed = snapshot.prompt_inputs.unwrap().observed_context().unwrap();
                assert!(Arc::ptr_eq(&observed.slots, &effective.slots));
            }
            assert_eq!(journal.snapshot().seq, before);
        });
    }

    fn failed_template_plugin() -> ResolvedSlots {
        let mut slots = ResolvedSlots::default();
        slots.set_failed_loads(vec![FailedLoad {
            plugin: Arc::from(FAILED_PLUGIN),
            error: FAILED_ERROR.into(),
        }]);
        slots
    }

    fn unanswered_source() -> PromptSource {
        PromptSource {
            template: Arc::from(TEST_TEMPLATE),
            slot: Arc::from(CONTEXT_SLOT),
            plugin: CONTEXT_PLUGIN.into(),
            name: CONTEXT_HINT.into(),
            content: None,
        }
    }

    fn unanswered_hint() -> ResolvedSlots {
        let mut slots = with_test_template();
        slots.mark_unanswered(unanswered_source());
        slots
    }

    fn without_template() -> ResolvedSlots {
        ResolvedSlots::default()
    }

    /// A hint that never answered hides only itself: the templates, the
    /// instructions and the hints that did answer are taken, in a new
    /// session and in one saved before templates were recorded, and the
    /// hint is not taken as gone.
    #[test_case(None ; "new_session")]
    #[test_case(Some(without_template as fn() -> ResolvedSlots) ; "manifest_without_template")]
    fn an_unanswered_hint_hides_only_itself(recorded: Option<fn() -> ResolvedSlots>) {
        smol::block_on(async {
            let (journal, access) = root_journal();
            if let Some(recorded) = recorded {
                let mut recorded = recorded();
                recorded.insert(
                    TEST_TEMPLATE,
                    CONTEXT_SLOT,
                    SlotEntry {
                        plugin: CONTEXT_PLUGIN.into(),
                        name: CONTEXT_HINT.into(),
                        content: RECORDED_SLOT.into(),
                    },
                );
                let started = resolve_prompt_inputs(
                    context_snapshot(&access, source_of(recorded), RECORDED_INSTRUCTIONS),
                    true,
                    ContextPolicy::Admission,
                )
                .await
                .unwrap();
                let (effective, update) = effective_context(&started);
                assert_eq!(effective.slots.default_template(), None);
                journal
                    .commit(JournalCommit {
                        context_updates: vec![update],
                        ..Default::default()
                    })
                    .unwrap();
            }
            let mut live = unanswered_hint();
            live.insert(
                TEST_TEMPLATE,
                CONTEXT_SLOT,
                SlotEntry {
                    plugin: ANSWERED_PLUGIN.into(),
                    name: CONTEXT_HINT.into(),
                    content: ANSWERED_SLOT.into(),
                },
            );
            let resumed = resolve_prompt_inputs(
                context_snapshot(&access, source_of(live), RECORDED_INSTRUCTIONS),
                true,
                ContextPolicy::Admission,
            )
            .await
            .unwrap();
            let (effective, update) = effective_context(&resumed);
            assert_eq!(effective.slots.default_template(), Some(TEST_TEMPLATE));
            assert_eq!(effective.slots.missing_default_template(), None);
            assert_eq!(effective.instructions.sources.len(), 1);
            let contents: Vec<_> = effective
                .slots
                .get(TEST_TEMPLATE, CONTEXT_SLOT)
                .iter()
                .map(|entry| entry.content.as_str())
                .collect();
            let expected = if recorded.is_some() {
                vec![RECORDED_SLOT, ANSWERED_SLOT]
            } else {
                vec![ANSWERED_SLOT]
            };
            assert_eq!(contents, expected);
            let (sender, events) = flume::unbounded();
            journal
                .commit(JournalCommit {
                    context_updates: vec![update.clone()],
                    ..Default::default()
                })
                .unwrap();
            update.notify(&EventSender::new(sender));
            assert!(events.try_recv().is_err());
        });
    }

    /// A session resumed while the plugin of its template fails to load,
    /// or while a hint fails before it ever answered, runs on what it
    /// recorded, and what the model is told is measured against that too.
    #[test_case(failed_template_plugin ; "template_plugin_failed")]
    #[test_case(unanswered_hint ; "hint_never_answered")]
    fn a_resumed_session_keeps_what_its_plugins_do_not_say(live: fn() -> ResolvedSlots) {
        smol::block_on(async {
            let (journal, access) = root_journal();
            let mut recorded = with_test_template();
            recorded.insert(
                TEST_TEMPLATE,
                CONTEXT_SLOT,
                SlotEntry {
                    plugin: CONTEXT_PLUGIN.into(),
                    name: CONTEXT_HINT.into(),
                    content: RECORDED_SLOT.into(),
                },
            );
            let started = resolve_prompt_inputs(
                context_snapshot(&access, source_of(recorded), RECORDED_INSTRUCTIONS),
                true,
                ContextPolicy::Admission,
            )
            .await
            .unwrap();
            journal
                .commit(JournalCommit {
                    context_updates: vec![effective_context(&started).1],
                    ..Default::default()
                })
                .unwrap();
            let resumed = resolve_prompt_inputs(
                context_snapshot(&access, source_of(live()), RECORDED_INSTRUCTIONS),
                true,
                ContextPolicy::Admission,
            )
            .await
            .unwrap();
            let (effective, _) = effective_context(&resumed);
            assert_eq!(effective.slots.default_template(), Some(TEST_TEMPLATE));
            assert_eq!(effective.slots.missing_default_template(), None);
            assert_eq!(
                effective.slots.get(TEST_TEMPLATE, CONTEXT_SLOT)[0].content,
                RECORDED_SLOT
            );
            let observed = resumed.prompt_inputs.unwrap().observed_context().unwrap();
            assert!(Arc::ptr_eq(&observed.slots, &effective.slots));
        });
    }

    #[test]
    fn dropping_unresolved_or_prepared_context_leaves_the_journal_unchanged() {
        smol::block_on(async {
            let (journal, access) = root_journal();
            let before = journal.snapshot();
            let (sender, receiver) = flume::bounded(1);
            let snapshot = context_snapshot(
                &access,
                PromptSlotSource::new(move || receiver.clone()),
                RECORDED_INSTRUCTIONS,
            );
            let mut resolving = Box::pin(resolve_prompt_inputs(
                snapshot,
                true,
                ContextPolicy::Admission,
            ));
            assert!(poll_once(resolving.as_mut()).await.is_none());
            drop(resolving);
            drop(sender);
            let prepared = resolve_prompt_inputs(
                context_snapshot(
                    &access,
                    slot_source(Some(RECORDED_SLOT)),
                    RECORDED_INSTRUCTIONS,
                ),
                true,
                ContextPolicy::Admission,
            )
            .await
            .unwrap();
            let (effective, update) = effective_context(&prepared);
            assert_recorded_context(&effective);
            drop(update);
            drop(prepared);
            let after = journal.snapshot();
            assert_eq!(after.seq, before.seq);
            assert_eq!(after.revision, before.revision);
            assert!(
                after
                    .state
                    .iter()
                    .all(|record| { !matches!(&record.change, StateChange::Context { .. }) })
            );
        });
    }
}
