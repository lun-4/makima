use makima_storage::{checkpoint::CheckpointPublication, sessions::HistorySnapshot};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use makima_providers::Message;
use test_case::test_case;

use super::ConfigChange;
use crate::AgentMode;
use crate::actor::tests::{ScriptedBackend, policy};
use crate::actor::{ActorError, EffectiveAgentConfig};
use crate::agent::{
    PromptContext, ResolvedPromptInputs, TurnAdmissionSnapshot, TurnPromptInputs,
    resolve_prompt_inputs,
};
use crate::context::{ContextPolicy, root_context};
use crate::journal::JournalError;
use crate::manager::{AgentLimits, AgentManagerHandle};
use crate::tools::TurnToolBindings;

#[test_case(false; "preclaim_failure_does_not_finalize")]
#[test_case(true; "accepted_unsaved_publication_finalizes")]
fn publication_failure_preserves_only_installed_transactions(accepted: bool) {
    smol::block_on(async {
        const FAILURE: &str = "durability failure";
        let finalized = Arc::new(AtomicBool::new(false));
        let observed = Arc::clone(&finalized);
        let config = Arc::new(EffectiveAgentConfig::new(policy(false), AgentMode::Build));
        let commit = super::ConfigCommit {
            identity: crate::actor::ActorIdentity::default(),
            generation: 1,
            config: Arc::clone(&config),
        };
        let transaction = super::PreparedTransaction {
            publication: CheckpointPublication::default(),
            options: None,
            state_edits: Vec::new(),
            history_changed: false,
            publish: Box::new(move |snapshot, publication| {
                Box::pin(async move {
                    if accepted {
                        assert!(publication.try_publish());
                        snapshot.install.unwrap()().unwrap();
                    }
                    Err(FAILURE.into())
                })
            }),
            finalize: Box::new(move |_| observed.store(true, Ordering::SeqCst)),
        };
        let result = transaction
            .publish(super::PreparedTransactionSnapshot {
                config,
                history: HistorySnapshot::default(),
                commit: commit.clone(),
                journal: None,
                clear_pending_fast: false,
                install: None,
                journal_context: None,
                temporary: false,
                context_updates: Vec::new(),
                context_event_sender: None,
            })
            .await;
        if accepted {
            let (finalize, error) = result.unwrap();
            assert!(
                matches!(error, Some(ActorError::HistoryCheckpoint(message)) if message == FAILURE)
            );
            finalize(&commit);
        } else {
            assert!(
                matches!(result, Err(ActorError::HistoryCheckpoint(message)) if message == FAILURE)
            );
        }
        assert_eq!(finalized.load(Ordering::SeqCst), accepted);
    });
}

#[test_case("commit"; "config_and_context_commit_together")]
#[test_case("invalid_config"; "invalid_config_preserves_context")]
#[test_case("stale_incarnation"; "stale_incarnation_preserves_context")]
fn nondurable_context_commit_is_atomic(action: &str) {
    smol::block_on(async {
        let manager = AgentManagerHandle::new(AgentLimits::default()).unwrap();
        let agent = manager
            .create_root(
                Vec::<Message>::new(),
                None,
                Box::new(ScriptedBackend::new()),
            )
            .await
            .unwrap();
        let actor = agent.actor().unwrap();
        actor
            .initialize_config(EffectiveAgentConfig::new(policy(false), AgentMode::Build))
            .unwrap();
        let journal = manager.journal();
        let access = journal.state_access(agent.id(), None);
        let mut prompt = TurnPromptInputs {
            cwd: actor
                .effective_config()
                .unwrap()
                .context
                .cwd()
                .to_path_buf(),
            instructions: Default::default(),
            mcp_prompt: None,
            resolved: None,
            ready: Some(ResolvedPromptInputs {
                slots: Arc::default(),
                slots_error: None,
                mcp_messages: None,
            }),
            context: Some(PromptContext::default()),
        };
        prompt.bind_context(access.clone()).unwrap();
        let snapshot = resolve_prompt_inputs(
            TurnAdmissionSnapshot {
                mode_def: None,
                bindings: Arc::new(TurnToolBindings::default()),
                prompt_inputs: Some(Arc::new(prompt)),
                mcp_startup_notice: None,
            },
            true,
            ContextPolicy::Admission,
        )
        .await
        .unwrap();
        let operation = actor.reserve_prepared_operation(None).unwrap();
        operation
            .resolve(Some(ConfigChange::ToggleWorkflow))
            .unwrap();
        operation.wait_ready().await.unwrap();
        {
            let mut state = actor.inner.state.lock().unwrap();
            let pending = state.pending_prepared(operation.id).unwrap();
            let (config, admission) = pending.ready.as_mut().unwrap();
            if action == "invalid_config" {
                Arc::make_mut(config).mode_def = None;
            }
            *admission = Some(snapshot);
        }
        if action == "stale_incarnation" {
            let incarnation = journal.incarnation(agent.id());
            journal.set_incarnation(agent.id(), incarnation.reservation.wrapping_add(1));
        }
        let before = journal.snapshot();
        assert!(root_context(&access).unwrap().is_none());
        let result = operation.commit();
        match action {
            "commit" => {
                assert!(result.unwrap().config.config.workflow);
                assert!(root_context(&access).unwrap().is_some());
                assert!(actor.effective_config().unwrap().workflow);
                assert_eq!(journal.snapshot().revision, before.revision + 1);
            }
            "invalid_config" => {
                assert!(matches!(result, Err(ActorError::InvalidConfig(_))));
                assert_eq!(journal.snapshot().state, before.state);
                assert!(!actor.effective_config().unwrap().workflow);
                assert!(root_context(&access).unwrap().is_none());
            }
            "stale_incarnation" => {
                assert!(matches!(result, Err(ActorError::HistoryCheckpoint(error))
                    if error == JournalError::StaleIncarnation(agent.id()).to_string()));
                assert_eq!(journal.snapshot().state, before.state);
                assert!(!actor.effective_config().unwrap().workflow);
                assert!(root_context(&access).unwrap().is_none());
            }
            _ => unreachable!(),
        }
        actor.shutdown();
    });
}
