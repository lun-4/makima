use makima_providers::PreparedProvider;
use std::{path::Path, sync::Arc};

use makima_storage::StateDir;

use makima_domain::id::MakimaId;
use makima_domain::title::normalize_title;
use makima_domain::{ModelId, StoredThinking};
use makima_storage::{session_lock, sessions::SessionRecord};

use crate::permissions::{PermissionManager, PermissionSnapshot};
use crate::session::writer::{SessionWriter, StoredSession};
use crate::{AgentId, AgentRef, EffectiveAgentConfig, ManagerError};

mod answers;
pub mod checkpoint;
pub mod coordinator;
pub mod defaults;
mod events;
mod open;
pub mod options;
pub mod recovery;
pub mod writer;

pub use answers::{AnswerError, AnswerKey, AnswerRouter, PendingAnswer};
pub use events::{SessionEvent, SessionEventPump, SessionSubscription};
pub use open::{
    Durability, FrontendObserver, FrontendServices, OpenRequest, PrepareOptions, PreparedSession,
    SessionHandle, SessionPersistence, SessionReuse, open, prepare,
};
pub use recovery::{OpenSessionError, SessionSource};

/// A fresh session and optional runtime configuration carried over on reset.
pub struct ResetSeed {
    pub(super) session: StoredSession,
    pub(super) config: Option<(Arc<EffectiveAgentConfig>, PermissionSnapshot)>,
}

impl ResetSeed {
    pub fn new(model: ModelId, cwd: &Path) -> Self {
        Self {
            session: StoredSession::new(model, &cwd.to_string_lossy()),
            config: None,
        }
    }

    pub fn from_root(
        root: &AgentRef,
        permissions: &PermissionManager,
    ) -> Result<Self, ManagerError> {
        let config = root
            .effective_config()?
            .ok_or_else(|| ManagerError::NonLiveAgent(root.id()))?;
        let mut seed = Self::new(config.model.id.clone(), config.context.cwd());
        seed.config = Some((config, permissions.snapshot()));
        Ok(seed)
    }

    /// Starts on `model` (`None` keeps the carried one) and `thinking`, for
    /// a reset that takes the saved defaults. A model known not to think
    /// starts with thinking off, and one without fast support with fast off.
    pub fn with_defaults(
        mut self,
        model: Option<PreparedProvider>,
        thinking: Option<StoredThinking>,
    ) -> Self {
        if let Some((config, _)) = &mut self.config {
            let settings = &mut Arc::make_mut(config).settings;
            if let Some(prepared) = model {
                settings.model = prepared.model;
                settings.provider = prepared.provider;
            }
            settings.fast &= settings.model.supports_fast();
            settings.thinking = thinking
                .filter(|_| settings.model.supports_thinking() != Some(false))
                .into();
        }
        self
    }

    pub fn with_session(mut self, session: StoredSession) -> Self {
        self.session = session;
        self
    }

    pub fn session(&self) -> &StoredSession {
        &self.session
    }

    pub fn into_session(self) -> StoredSession {
        self.session
    }

    pub fn into_source(self) -> SessionSource {
        SessionSource::New(self.into_session())
    }
}

pub async fn set_title(
    storage: &StateDir,
    id: MakimaId,
    title: String,
) -> Result<(), OpenSessionError> {
    let claiming = storage.clone();
    let (mut lease, mut session) = smol::unblock(move || {
        let lease = session_lock::claim(&claiming, &id)?.ok_or(OpenSessionError::Busy(id))?;
        let session = StoredSession::load(id, &claiming)?;
        Ok::<_, OpenSessionError>((lease, session))
    })
    .await?;
    let titled = async {
        let root = session.root_agent_id().unwrap_or_else(AgentId::generate);
        session.bind_root_id(root)?;
        recovery::adopt_legacy_queue(&mut session, root)?;
        let writer = SessionWriter::open_leased(storage, &session, &mut lease)?;
        writer
            .append(vec![SessionRecord::Title {
                title: normalize_title(&title),
            }])
            .await?;
        Ok::<_, OpenSessionError>(())
    }
    .await;
    let released = smol::unblock(move || lease.release()).await;
    titled?;
    Ok(released?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_util::{ForbidStoreCalls, GateCall, GateStore};
    use crate::{AgentMode, RunSettings};
    use makima_providers::Model;
    use makima_providers::model::FastSupport;
    use makima_providers::provider::unconfigured;
    use makima_storage::store::{StoreError, install};
    use test_case::test_case;

    const SPEC: &str = "anthropic/claude-opus-5";
    const TITLE: &str = "never stored";
    const INJECTED: &str = "injected append failure";

    fn model(fast: FastSupport) -> Model {
        let mut model = Model::from_id(ModelId::parse(SPEC).unwrap());
        model.fast_support = Some(fast);
        model
    }

    fn fast_seed() -> ResetSeed {
        let settings = RunSettings {
            provider: unconfigured(),
            model: model(FastSupport::Supported),
            fast: true,
            workflow: false,
            thinking: Default::default(),
        };
        let mut seed = ResetSeed::new(ModelId::parse(SPEC).unwrap(), Path::new("."));
        seed.config = Some((
            Arc::new(EffectiveAgentConfig::new(settings, AgentMode::Build)),
            PermissionSnapshot::default(),
        ));
        seed
    }

    #[test_case(FastSupport::Supported, true ; "supported_keeps_fast")]
    #[test_case(FastSupport::Unsupported, false ; "unsupported_clears_fast")]
    fn with_defaults_keeps_fast_only_on_a_model_that_supports_it(
        target: FastSupport,
        expected: bool,
    ) {
        let prepared = PreparedProvider {
            model: model(target),
            provider: unconfigured(),
        };
        let seed = fast_seed().with_defaults(Some(prepared), None);
        assert_eq!(seed.config.unwrap().0.fast, expected);
    }

    /// The lease of a failed retitle is released off the executor thread.
    #[test]
    fn failed_set_title_releases_the_lease_off_the_calling_thread() {
        let tmp = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(tmp.path().to_path_buf());
        let mut session = StoredSession::new(ModelId::parse(SPEC).unwrap(), ".");
        session.save(&storage).unwrap();
        let gate = GateStore::new(storage.store().unwrap(), |call| match call {
            GateCall::Append(_) => Err(StoreError::Io(INJECTED.into())),
            _ => Ok(()),
        });
        install(&storage, Arc::new(gate));
        {
            let _executor = ForbidStoreCalls::on_this_thread();
            let titled = smol::block_on(set_title(&storage, session.id, TITLE.into()));
            assert!(titled.unwrap_err().to_string().contains(INJECTED));
        }
        assert!(
            session_lock::claim(&storage, &session.id)
                .unwrap()
                .is_some()
        );
    }
}
