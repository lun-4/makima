use makima_domain::LockExt;
use makima_lua::orchestration::{self, CommandRunner, PinnedCommandTarget, TrustedTarget};
#[cfg(test)]
use std::time::Duration;
use std::{
    any::Any,
    collections::HashMap,
    mem,
    sync::{Arc, Mutex},
};

use crate::components::arg_completion::{ModelArgSource, PathArgSource, ThemeArgSource};
use makima_agent::command::{self, StandardCommands, StandardCompletions};
use makima_commands::{
    BackgroundCommand, CommandContent, CommandError, CommandFuture, CommandHost, CommandOutcome,
    CommandRegistry, HostRequest, HostResponse, PreparedTarget, ResolvedCommand,
    TargetCapabilities, TargetHandle,
};

#[cfg(test)]
const QUEUE_IDLE_WINDOW: Duration = Duration::from_secs(1);

pub(crate) const CLOSED_TARGET_ERR: &str = "the selected agent has closed; switch to a live chat";

pub(crate) enum CommandEvent {
    Host {
        target: makima_commands::InvocationTargetId,
        request: HostRequest,
        admission: Option<Box<PinnedCommandTarget>>,
        reply: flume::Sender<Result<HostResponse, CommandError>>,
    },
    Outcome {
        target: makima_commands::InvocationTargetId,
        outcome: CommandOutcome,
        admission: Option<Box<PinnedCommandTarget>>,
    },
}

struct UiCommandHost {
    target: std::sync::OnceLock<makima_commands::InvocationTargetId>,
    tx: flume::Sender<CommandEvent>,
    admissions: Arc<Mutex<HashMap<makima_commands::InvocationTargetId, PinnedCommandTarget>>>,
}

pub(crate) struct PreparedCommandTarget {
    target: PreparedTarget,
    host: Arc<UiCommandHost>,
}

impl PreparedCommandTarget {
    pub(crate) fn handle(&self) -> &TargetHandle {
        self.target.handle()
    }

    pub(crate) fn snapshot(&self) -> makima_commands::RegistrySnapshot {
        self.target.snapshot()
    }

    pub(crate) fn activate(self) -> TargetHandle {
        let target = self.target.activate();
        self.host
            .target
            .set(target.id())
            .expect("new command host target is unset");
        target
    }
}

impl CommandHost for UiCommandHost {
    fn admission_context(&self) -> Option<Arc<dyn Any + Send + Sync>> {
        let target = self.target.get()?;
        self.admissions
            .lock_unpoisoned()
            .get(target)
            .cloned()
            .filter(|target| target.validate().is_ok())
            .map(|target| Arc::new(target) as Arc<dyn Any + Send + Sync>)
    }
    fn request(&self, request: HostRequest) -> CommandFuture<Result<HostResponse, CommandError>> {
        self.request_with_admission(request, self.admission_context())
    }

    fn request_with_admission(
        &self,
        request: HostRequest,
        admission: Option<Arc<dyn Any + Send + Sync>>,
    ) -> CommandFuture<Result<HostResponse, CommandError>> {
        let admission =
            admission.and_then(|value| value.downcast_ref::<PinnedCommandTarget>().cloned());
        let Some(target) = self.target.get().copied() else {
            return Box::pin(async { Err(CommandError::StaleTarget) });
        };
        let tx = self.tx.clone();
        Box::pin(async move {
            let (reply, rx) = flume::bounded(1);
            tx.send_async(CommandEvent::Host {
                target,
                request,
                admission: admission.map(Box::new),
                reply,
            })
            .await
            .map_err(|_| CommandError::StaleTarget)?;
            rx.recv_async()
                .await
                .unwrap_or(Err(CommandError::StaleTarget))
        })
    }
}

pub(crate) struct CommandRuntime {
    pub registry: CommandRegistry,
    admissions: Arc<Mutex<HashMap<makima_commands::InvocationTargetId, PinnedCommandTarget>>>,
    event_tx: flume::Sender<CommandEvent>,
    #[cfg(test)]
    event_rx: flume::Receiver<CommandEvent>,
    theme_completion: Arc<ThemeArgSource>,
    pub(crate) path_completion: Arc<PathArgSource>,
    pub(crate) model_completion: Arc<ModelArgSource>,
    _standard_commands: StandardCommands,
}

impl CommandRuntime {
    #[cfg(test)]
    pub fn new_for_test(
        custom_commands: &[command::CustomCommand],
        registry: CommandRegistry,
        model_completion: Arc<ModelArgSource>,
        theme_completion: Arc<ThemeArgSource>,
    ) -> Self {
        Self::new(
            custom_commands,
            registry,
            model_completion,
            theme_completion,
        )
        .0
    }

    pub fn new(
        custom_commands: &[command::CustomCommand],
        registry: CommandRegistry,
        model_completion: Arc<ModelArgSource>,
        theme_completion: Arc<ThemeArgSource>,
    ) -> (Self, flume::Receiver<CommandEvent>) {
        let (event_tx, event_rx) = flume::unbounded();
        let admissions = Arc::default();
        let model_completion = Arc::new(model_completion.with_targets(Arc::clone(&admissions)));
        let standard_commands = StandardCommands::register(
            &registry,
            custom_commands,
            StandardCompletions {
                model: Some(
                    Arc::clone(&model_completion) as Arc<dyn makima_commands::CommandCompletion>
                ),
                theme: Some(Arc::clone(&theme_completion) as Arc<_>),
            },
        )
        .expect("static and configured command metadata is valid");
        (
            Self {
                registry,
                admissions,
                event_tx,
                #[cfg(test)]
                event_rx: event_rx.clone(),
                path_completion: Arc::new(PathArgSource::new(makima_storage::paths::home())),
                model_completion,
                theme_completion,
                _standard_commands: standard_commands,
            },
            event_rx,
        )
    }

    pub(crate) fn sync_admissions(
        &self,
        targets: HashMap<makima_commands::InvocationTargetId, TrustedTarget>,
    ) {
        let admissions = targets
            .into_iter()
            .filter_map(|(id, target)| {
                PinnedCommandTarget::pin(target)
                    .ok()
                    .map(|target| (id, target))
            })
            .collect();
        // Dropped after the lock, as one may be the last to hold its session.
        let _replaced = mem::replace(&mut *self.admissions.lock_unpoisoned(), admissions);
    }

    pub(crate) fn target_admission(&self, target: &TargetHandle) -> Option<PinnedCommandTarget> {
        self.admissions
            .lock_unpoisoned()
            .get(&target.id())
            .cloned()
            .filter(|admission| admission.validate().is_ok())
    }

    pub(crate) fn target_agent(&self, target: &TargetHandle) -> Option<makima_agent::AgentRef> {
        self.target_admission(target)
            .map(|admission| admission.target.clone())
    }

    pub(crate) fn wakes_agent(&self, target: &TargetHandle, input: &str) -> bool {
        self.registry
            .resolve_input_for(target, input)
            .is_ok_and(|resolved| resolved.command.behavior().wakes_agent())
    }

    pub(crate) fn prepare_target(&self) -> PreparedCommandTarget {
        let host = Arc::new(UiCommandHost {
            target: std::sync::OnceLock::new(),
            tx: self.event_tx.clone(),
            admissions: self.admissions.clone(),
        });
        PreparedCommandTarget {
            target: self
                .registry
                .prepare_target(TargetCapabilities::ALL, host.clone()),
            host,
        }
    }

    #[cfg(test)]
    pub(crate) fn bind_target(&self) -> TargetHandle {
        self.prepare_target().activate()
    }

    pub(crate) fn dispatch_command(
        &self,
        target: &TargetHandle,
        command: ResolvedCommand,
        arguments: Arc<str>,
        content: CommandContent,
        depth: usize,
    ) {
        let admission = self.target_admission(target);
        let future = if let Some(admission) = &admission {
            self.registry.dispatch_command_with_admission(
                target,
                command,
                arguments,
                content,
                depth,
                Arc::new(admission.clone()),
            )
        } else {
            self.registry
                .dispatch_command_with_depth(target, command, arguments, content, depth)
        };
        self.send_outcome(target.id(), admission.map(Box::new), future)
            .detach();
    }

    /// Runs {command} off the event loop, which hears its reply as the
    /// outcome. Dropping the task stops the command.
    pub(crate) fn run_background(
        &self,
        target: makima_commands::InvocationTargetId,
        admission: Option<Box<PinnedCommandTarget>>,
        command: BackgroundCommand,
    ) -> smol::Task<()> {
        self.send_outcome(target, admission, async {
            command
                .reply
                .await
                .map_or_else(CommandOutcome::Failed, CommandOutcome::from)
        })
    }

    /// The plugin command runner for {target}: the shared runner, whose
    /// unfinished outcomes reach the event loop like a typed command's.
    pub(crate) fn command_runner(&self, target: &TargetHandle) -> CommandRunner {
        let tx = self.event_tx.clone();
        let id = target.id();
        orchestration::command_runner(
            self.registry.clone(),
            target.clone(),
            Arc::new(move |_, outcome, admission| {
                let tx = tx.clone();
                Box::pin(async move {
                    tx.send_async(CommandEvent::Outcome {
                        target: id,
                        outcome,
                        admission: Some(Box::new(admission)),
                    })
                    .await
                    .map_err(|_| CLOSED_TARGET_ERR.to_owned())
                })
            }),
        )
    }

    #[cfg(test)]
    pub(crate) fn dispatch_input(&self, target: &TargetHandle, content: CommandContent) {
        self.dispatch_input_to(target, self.target_admission(target), content);
    }

    /// Runs {content} on the agent of {admission}, which need not be the one
    /// on screen.
    pub(crate) fn dispatch_input_to(
        &self,
        target: &TargetHandle,
        admission: Option<PinnedCommandTarget>,
        content: CommandContent,
    ) {
        let future = match &admission {
            Some(admission) => self.registry.dispatch_input_with_admission(
                target,
                content,
                Arc::new(admission.clone()),
            ),
            None => self.registry.dispatch_input(target, content),
        };
        self.send_dispatched(target.id(), admission, future);
    }

    fn send_dispatched(
        &self,
        target: makima_commands::InvocationTargetId,
        admission: Option<PinnedCommandTarget>,
        future: CommandFuture<makima_commands::InputDispatch>,
    ) {
        let tx = self.event_tx.clone();
        smol::spawn(async move {
            let makima_commands::InputDispatch::Dispatched(outcome) = future.await else {
                return;
            };
            let _ = tx
                .send_async(CommandEvent::Outcome {
                    target,
                    outcome,
                    admission: admission.map(Box::new),
                })
                .await;
        })
        .detach();
    }

    fn send_outcome(
        &self,
        target: makima_commands::InvocationTargetId,
        admission: Option<Box<PinnedCommandTarget>>,
        future: impl Future<Output = CommandOutcome> + Send + 'static,
    ) -> smol::Task<()> {
        let tx = self.event_tx.clone();
        smol::spawn(async move {
            let outcome = future.await;
            let _ = tx
                .send_async(CommandEvent::Outcome {
                    target,
                    outcome,
                    admission,
                })
                .await;
        })
    }

    #[cfg(test)]
    pub(crate) fn recv_timeout_for_test(
        &self,
        timeout: std::time::Duration,
    ) -> Option<CommandEvent> {
        self.event_rx.recv_timeout(timeout).ok()
    }

    #[cfg(test)]
    pub(crate) fn recv_for_test(&self) -> Option<CommandEvent> {
        self.event_rx.recv_timeout(QUEUE_IDLE_WINDOW).ok()
    }

    pub(crate) fn finish_theme_preview(
        &self,
        target: makima_commands::InvocationTargetId,
        commit: bool,
    ) {
        self.theme_completion.finish(target, commit);
    }
}

#[cfg(test)]
mod tests {
    use super::{
        Arc, CommandContent, CommandEvent, CommandHost, CommandOutcome, CommandRegistry,
        CommandRuntime, HashMap, ModelArgSource, PinnedCommandTarget, ThemeArgSource,
        TrustedTarget, command,
    };
    use makima_agent::CompactionOutcome;
    use makima_agent::actor::ActorHistory;
    use makima_agent::{
        ActorBackend, AgentInput, AgentManagerHandle, BackendResult, TurnContext, WorkKind,
    };
    use makima_lua::orchestration::{self, ModelCatalog};
    use std::{future::Future, pin::Pin, time::Duration};
    use test_case::test_case;

    /// Only guards against hangs; generous so a loaded runner cannot trip it.
    const HANG_GUARD: Duration = Duration::from_secs(30);
    const COMMAND: &str = "/user:pinned";
    const CONTENT: &str = "captured command";

    struct IdleBackend;

    impl ActorBackend for IdleBackend {
        fn run_turn<'a>(
            &'a mut self,
            _: ActorHistory<'a>,
            _: TurnContext,
            _: AgentInput,
            _: WorkKind,
        ) -> Pin<Box<dyn Future<Output = BackendResult> + Send + 'a>> {
            Box::pin(std::future::pending())
        }

        fn run_compact<'a>(
            &'a mut self,
            _: ActorHistory<'a>,
            _: TurnContext,
            _: Option<&'a str>,
        ) -> Pin<Box<dyn Future<Output = BackendResult> + Send + 'a>> {
            Box::pin(async {
                BackendResult::compacted(CompactionOutcome::Completed { context_size: 0 })
            })
        }
    }

    fn pinned_runtime() -> CommandRuntime {
        CommandRuntime::new_for_test(
            &[command::CustomCommand {
                name: "pinned".into(),
                description: CONTENT.into(),
                content: CONTENT.into(),
                scope: command::CommandScope::User,
                accepts_args: false,
                argument_hint: None,
            }],
            CommandRegistry::new(),
            Arc::new(ModelArgSource::new(
                ModelCatalog::default(),
                crate::model_capabilities::test_support::seeded(&[], &[]),
            )),
            Arc::new(ThemeArgSource::new(Arc::new(
                crate::theme::InMemoryThemesProvider::bundled(),
            ))),
        )
    }

    #[test_case(false; "live_target")]
    #[test_case(true; "closed_target")]
    fn plugin_run_command_hands_its_turn_to_the_loop(close: bool) {
        let runtime = pinned_runtime();
        let handle = runtime.bind_target();
        let root = smol::block_on(
            AgentManagerHandle::new(Default::default())
                .unwrap()
                .create_root(Vec::new(), None, Box::new(IdleBackend)),
        )
        .unwrap();
        let admission = PinnedCommandTarget::pin(TrustedTarget {
            target: root.clone(),
            template: makima_agent::tools::cli_tool_ctx(std::env::current_dir().unwrap()),
        })
        .unwrap();
        if close {
            root.close_subtree().unwrap();
        }
        let result = smol::block_on(runtime.command_runner(&handle)(
            COMMAND.into(),
            0,
            admission,
        ));
        if close {
            assert_eq!(result, Err(orchestration::CLOSED_TARGET_ERR.to_owned()));
            assert!(runtime.recv_timeout_for_test(Duration::ZERO).is_none());
            return;
        }
        assert_eq!(result, Ok(()));
        let Some(CommandEvent::Outcome {
            outcome: CommandOutcome::AgentTurn(turn),
            admission: Some(admission),
            ..
        }) = runtime.recv_timeout_for_test(Duration::ZERO)
        else {
            panic!("the command's turn must reach the loop");
        };
        assert_eq!(turn.content.text.as_ref(), CONTENT);
        assert_eq!(admission.target.id(), root.id());
        root.close_subtree().unwrap();
    }

    #[test]
    fn cached_closed_target_has_no_admission_authority() {
        let runtime = pinned_runtime();
        let prepared = runtime.prepare_target();
        let host = Arc::clone(&prepared.host);
        let handle = prepared.activate();
        let root = smol::block_on(
            AgentManagerHandle::new(Default::default())
                .unwrap()
                .create_root(Vec::new(), None, Box::new(IdleBackend)),
        )
        .unwrap();
        runtime.sync_admissions(HashMap::from([(
            handle.id(),
            TrustedTarget {
                target: root.clone(),
                template: makima_agent::tools::cli_tool_ctx(std::env::current_dir().unwrap()),
            },
        )]));
        assert!(runtime.target_agent(&handle).is_some());
        assert!(host.admission_context().is_some());
        root.close_subtree().unwrap();
        assert!(runtime.target_agent(&handle).is_none());
        assert!(host.admission_context().is_none());
    }

    #[test_case(false, false; "input_focus_switch")]
    #[test_case(true, false; "resolved_focus_switch")]
    #[test_case(false, true; "input_closed_original")]
    #[test_case(true, true; "resolved_closed_original")]
    fn outcome_keeps_original_admission(resolved: bool, close: bool) {
        let runtime = pinned_runtime();
        let handle = runtime.bind_target();
        let manager = AgentManagerHandle::new(Default::default()).unwrap();
        let first =
            smol::block_on(manager.create_root(Vec::new(), None, Box::new(IdleBackend))).unwrap();
        let second = smol::block_on(
            AgentManagerHandle::new(Default::default())
                .unwrap()
                .create_root(Vec::new(), None, Box::new(IdleBackend)),
        )
        .unwrap();
        let admission = TrustedTarget {
            target: first.clone(),
            template: makima_agent::tools::cli_tool_ctx(std::env::current_dir().unwrap()),
        };
        runtime.sync_admissions(HashMap::from([(handle.id(), admission)]));
        if resolved {
            let command = runtime.registry.resolve_for(&handle, COMMAND).unwrap();
            runtime.dispatch_command(
                &handle,
                command,
                Arc::from(""),
                CommandContent::default(),
                0,
            );
        } else {
            runtime.dispatch_input(&handle, COMMAND.into());
        }
        runtime.sync_admissions(HashMap::from([(
            handle.id(),
            TrustedTarget {
                target: second.clone(),
                template: makima_agent::tools::cli_tool_ctx(std::env::current_dir().unwrap()),
            },
        )]));
        if close {
            first.close_subtree().unwrap();
        }
        let CommandEvent::Outcome {
            outcome,
            admission: Some(admission),
            ..
        } = runtime.recv_timeout_for_test(HANG_GUARD).unwrap()
        else {
            panic!("expected pinned outcome");
        };
        assert!(
            matches!(outcome, CommandOutcome::AgentTurn(turn) if turn.content.text.as_ref() == CONTENT)
        );
        assert_eq!(admission.target.id(), first.id());
        assert_ne!(admission.target.id(), second.id());
        assert_eq!(admission.target.validate_live().is_err(), close);
        assert!(second.actor().unwrap().latest_ticket().is_none());
        if !close {
            first.close_subtree().unwrap();
        }
        second.close_subtree().unwrap();
    }
}
