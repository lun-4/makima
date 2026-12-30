use crate::{
    actor::EffectiveAgentConfig,
    cancel::CancelToken,
    config_change::ConfigChangeError,
    journal::{JournalIncarnation, JournalPrepared, SessionJournal},
    session::coordinator::SessionCheckpoint,
    session::writer::{SessionWriter, WriterError},
};
use makima_domain::id::MakimaId;
use makima_storage::{
    checkpoint::CheckpointAck,
    checkpoint::CheckpointClaim,
    checkpoint::CheckpointError,
    checkpoint::CheckpointFuture,
    checkpoint::CheckpointPublication,
    checkpoint::CheckpointRequest,
    checkpoint::CheckpointWriter,
    session_state::{StoredAgentConfig, StoredOptions},
};
use std::sync::Arc;

const CONFIG_MODE_UNRESOLVED: &str = "agent mode definition is not resolved";

/// Why a checkpoint did not publish. Carried as the message of a storage
/// `CheckpointError::Save` or a claim error, so the wording is the contract.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum CheckpointFailure {
    #[error("checkpoint cancelled")]
    Cancelled,
    #[error("checkpoint publication was cancelled")]
    PublicationCancelled,
    #[error("checkpoint acknowledgement did not match request")]
    AckMismatch,
    #[error("checkpoint belongs to a different session")]
    SessionMismatch,
}

impl CheckpointFailure {
    pub fn save(self, session_id: MakimaId) -> CheckpointError {
        CheckpointError::Save {
            session_id,
            message: self.into(),
        }
    }
}

impl From<CheckpointFailure> for Arc<str> {
    fn from(failure: CheckpointFailure) -> Self {
        Arc::from(failure.to_string())
    }
}

impl From<WriterError> for CheckpointError {
    fn from(error: WriterError) -> Self {
        Self::Save {
            session_id: error.session_id,
            message: error.message,
        }
    }
}

impl SessionWriter {
    pub async fn bind_journal(&self, journal: Arc<SessionJournal>) -> Result<(), CheckpointError> {
        journal
            .bind_session(self.session_id())
            .map_err(|error| CheckpointError::Save {
                session_id: self.session_id(),
                message: error.to_string().into(),
            })?;
        journal
            .bind_writer(self.clone())
            .map_err(|error| CheckpointError::Save {
                session_id: self.session_id(),
                message: error.to_string().into(),
            })?;
        self.attach_journal(&journal);
        self.drain().await
    }

    /// Resolves once every record queued before it is saved, or with the error
    /// of a write that fails, also while its retry waits. [`Self::settle`] waits
    /// for the retries.
    pub async fn drain(&self) -> Result<(), CheckpointError> {
        self.drained().await?;
        Ok(())
    }

    async fn flush_journals(&self) -> Result<(), CheckpointError> {
        for journal in self.journals() {
            journal
                .flush()
                .await
                .map_err(|message| CheckpointError::Save {
                    session_id: self.session_id(),
                    message: message.into(),
                })?;
        }

        self.drain().await
    }

    pub async fn publish_prepared(
        &self,
        mut prepared: JournalPrepared,
        cancel: CancelToken,
        incarnation: JournalIncarnation,
        journal: Arc<SessionJournal>,
    ) -> Result<(), CheckpointError> {
        let publication = CheckpointPublication::default();
        let _registration = cancel.register_publication(&publication);
        if !cancel.claim_publication_if(&publication, || {
            journal.incarnation(incarnation.agent) == incarnation
        }) {
            return Err(CheckpointFailure::PublicationCancelled.save(self.session_id()));
        }
        prepared.install().map_err(|error| CheckpointError::Save {
            session_id: self.session_id(),
            message: error.to_string().into(),
        })?;
        journal
            .flush()
            .await
            .map_err(|message| CheckpointError::Save {
                session_id: self.session_id(),
                message: message.into(),
            })?;
        self.drain().await
    }
}

impl CheckpointWriter<SessionCheckpoint> for SessionWriter {
    fn checkpoint(&self, request: CheckpointRequest<SessionCheckpoint>) -> CheckpointFuture {
        let writer = self.clone();
        Box::pin(async move {
            validate_session(&writer, &request)?;
            writer.flush_journals().await?;
            Ok(CheckpointAck::for_request(&request))
        })
    }

    fn checkpoint_guarded(
        &self,
        request: CheckpointRequest<SessionCheckpoint>,
        publication: CheckpointPublication,
        claim: CheckpointClaim,
    ) -> CheckpointFuture {
        let writer = self.clone();
        Box::pin(async move {
            validate_session(&writer, &request)?;

            claim(&publication).map_err(|message| CheckpointError::Save {
                session_id: request.session_id,
                message,
            })?;
            // The claim installs the prepared changes before the flush captures its target.
            writer.flush_journals().await?;
            Ok(CheckpointAck::for_request(&request))
        })
    }
}

fn validate_session(
    writer: &SessionWriter,
    request: &CheckpointRequest<SessionCheckpoint>,
) -> Result<(), CheckpointError> {
    if writer.session_id() != request.session_id {
        return Err(CheckpointFailure::SessionMismatch.save(request.session_id));
    }
    Ok(())
}

pub fn stored_agent_config(
    config: &EffectiveAgentConfig,
    options: StoredOptions,
) -> Result<StoredAgentConfig, ConfigChangeError> {
    let definition = config
        .mode_def
        .as_ref()
        .ok_or_else(|| ConfigChangeError::Rejected(Arc::from(CONFIG_MODE_UNRESOLVED)))?;
    Ok(StoredAgentConfig {
        cwd: config.context.cwd().to_string_lossy().into_owned(),
        model: config.model.id.clone(),
        thinking: Some(config.thinking.into()),
        fast: config.fast,
        workflow: config.workflow,
        compaction: config.compaction.clone(),
        mode: definition.stored_snapshot(&config.mode),
        options,
    })
}

#[cfg(test)]
mod tests;
