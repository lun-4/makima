use std::{io, path::PathBuf, string::FromUtf8Error};

use makima_domain::StoredTokenUsage;
use makima_providers::TokenUsage;

use makima_domain::id::MakimaId;
use makima_storage::{
    session_state::MAX_INLINE_TURN_RESULT_BYTES, session_state::StoredCancellationReason,
    session_state::StoredDoneReason, session_state::StoredOffloadRef, session_state::StoredPayload,
    session_state::StoredTurnFailure, session_state::StoredTurnFailureKind,
    session_state::StoredTurnOrigin, session_state::StoredTurnOutcome,
    session_state::StoredTurnProvenance, session_state::StoredTurnResult,
    session_state::StoredTurnStatus,
};
use serde_json::Value;
use thiserror::Error;

use super::{TurnOrigin, TurnProvenance, TurnResult};
use crate::{
    tools::offload::{OffloadError, OffloadStore},
    types::{DoneReason, TurnCancellationReason, TurnFailure, TurnFailureKind, TurnOutcome},
};

#[derive(Debug, Error)]
pub enum TurnResultStorageError {
    #[error("a session offload store is required for oversized turn results")]
    MissingOffloadStore,
    #[error(transparent)]
    Offload(#[from] OffloadError),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error("result_unavailable: {0}")]
    Unavailable(#[source] io::Error),
    #[error("result_unavailable: invalid offload artifact reference")]
    InvalidReference,
    #[error("result_unavailable: expected {expected} artifact bytes, found {actual}")]
    LengthMismatch { expected: u64, actual: u64 },
    #[error("result_unavailable: {0}")]
    Utf8(#[from] FromUtf8Error),
}

#[derive(Debug, Clone, Default)]
pub struct StoredTurnProgress {
    text: Option<StoredPayload<String>>,
    output: Option<StoredPayload<Vec<Value>>>,
}

impl TurnResult {
    pub fn to_stored(
        &self,
        session: MakimaId,
        store: Option<&OffloadStore>,
    ) -> Result<StoredTurnResult, TurnResultStorageError> {
        self.to_stored_with_progress(&mut StoredTurnProgress::default(), session, store)
    }

    pub fn to_stored_with_progress(
        &self,
        progress: &mut StoredTurnProgress,
        session: MakimaId,
        store: Option<&OffloadStore>,
    ) -> Result<StoredTurnResult, TurnResultStorageError> {
        let text = match &progress.text {
            Some(text) => text.clone(),
            None => {
                let text = match offload(&self.text, session, store)? {
                    Some(reference) => StoredPayload::Offloaded(reference),
                    None => StoredPayload::Inline(self.text.clone()),
                };
                progress.text = Some(text.clone());
                text
            }
        };
        let output = match &progress.output {
            Some(output) => output.clone(),
            None => {
                let encoded = serde_json::to_string(&self.output)?;
                let output = match offload(&encoded, session, store)? {
                    Some(reference) => StoredPayload::Offloaded(reference),
                    None => StoredPayload::Inline(self.output.clone()),
                };
                progress.output = Some(output.clone());
                output
            }
        };
        Ok(StoredTurnResult {
            outcome: self.outcome.clone().into(),
            text,
            output,
            provenance: self.provenance.clone().into(),
            duration_ms: self.duration_ms,
            background_calls: self.background_calls.clone(),
        })
    }

    pub fn from_stored(
        stored: StoredTurnResult,
        mut resolve: impl FnMut(&StoredOffloadRef) -> io::Result<Vec<u8>>,
    ) -> Result<Self, TurnResultStorageError> {
        let text = match stored.text {
            StoredPayload::Inline(text) => text,
            StoredPayload::Offloaded(reference) => {
                String::from_utf8(resolve_payload(&reference, &mut resolve)?)?
            }
        };
        let output = match stored.output {
            StoredPayload::Inline(output) => output,
            StoredPayload::Offloaded(reference) => {
                serde_json::from_slice(&resolve_payload(&reference, &mut resolve)?)?
            }
        };
        Ok(Self {
            outcome: stored.outcome.into(),
            text,
            output,
            provenance: stored.provenance.into(),
            duration_ms: stored.duration_ms,
            background_calls: stored.background_calls,
        })
    }
}

fn offload(
    body: &str,
    session: MakimaId,
    store: Option<&OffloadStore>,
) -> Result<Option<StoredOffloadRef>, TurnResultStorageError> {
    if body.len() <= MAX_INLINE_TURN_RESULT_BYTES {
        return Ok(None);
    }
    let saved = store
        .ok_or(TurnResultStorageError::MissingOffloadStore)?
        .put_exact(body)?;
    Ok(Some(StoredOffloadRef {
        session,
        path: PathBuf::from(saved.name),
        bytes: saved.saved_bytes as u64,
    }))
}

fn resolve_payload(
    reference: &StoredOffloadRef,
    resolve: &mut impl FnMut(&StoredOffloadRef) -> io::Result<Vec<u8>>,
) -> Result<Vec<u8>, TurnResultStorageError> {
    let Some(name) = reference.path.to_str() else {
        return Err(TurnResultStorageError::InvalidReference);
    };
    if name.is_empty() || matches!(name, "." | "..") || name.contains(['/', '\\', ':', '\0']) {
        return Err(TurnResultStorageError::InvalidReference);
    }
    let bytes = resolve(reference).map_err(TurnResultStorageError::Unavailable)?;
    let actual = bytes.len() as u64;
    if actual != reference.bytes {
        return Err(TurnResultStorageError::LengthMismatch {
            expected: reference.bytes,
            actual,
        });
    }
    Ok(bytes)
}

impl From<TurnOrigin> for StoredTurnOrigin {
    fn from(origin: TurnOrigin) -> Self {
        match origin {
            TurnOrigin::Internal => Self::Internal,
            TurnOrigin::User => Self::User,
            TurnOrigin::Plugin => Self::Plugin,
        }
    }
}

impl From<StoredTurnOrigin> for TurnOrigin {
    fn from(origin: StoredTurnOrigin) -> Self {
        match origin {
            StoredTurnOrigin::Internal => Self::Internal,
            StoredTurnOrigin::User => Self::User,
            StoredTurnOrigin::Plugin => Self::Plugin,
        }
    }
}

impl From<TurnProvenance> for StoredTurnProvenance {
    fn from(provenance: TurnProvenance) -> Self {
        Self {
            origin: provenance.origin.into(),
            plugin: provenance.plugin,
            plugin_generation: provenance.plugin_generation,
            source_agent: provenance.source_agent,
            source_turn: provenance.source_turn,
        }
    }
}

impl From<StoredTurnProvenance> for TurnProvenance {
    fn from(provenance: StoredTurnProvenance) -> Self {
        Self {
            origin: provenance.origin.into(),
            plugin: provenance.plugin,
            plugin_generation: provenance.plugin_generation,
            source_agent: provenance.source_agent,
            source_turn: provenance.source_turn,
        }
    }
}

impl From<DoneReason> for StoredDoneReason {
    fn from(reason: DoneReason) -> Self {
        match reason {
            DoneReason::EndTurn => Self::EndTurn,
            DoneReason::MaxTokens => Self::MaxTokens,
            DoneReason::MaxTurns => Self::MaxTurns,
            DoneReason::Compact => Self::Compact,
        }
    }
}

impl From<StoredDoneReason> for DoneReason {
    fn from(reason: StoredDoneReason) -> Self {
        match reason {
            StoredDoneReason::EndTurn => Self::EndTurn,
            StoredDoneReason::MaxTokens => Self::MaxTokens,
            StoredDoneReason::MaxTurns => Self::MaxTurns,
            StoredDoneReason::Compact => Self::Compact,
        }
    }
}

impl From<TurnCancellationReason> for StoredCancellationReason {
    fn from(reason: TurnCancellationReason) -> Self {
        match reason {
            TurnCancellationReason::User => Self::User,
            TurnCancellationReason::Closed => Self::Closed,
            TurnCancellationReason::Shutdown => Self::Shutdown,
            TurnCancellationReason::Interrupted => Self::Interrupted,
            TurnCancellationReason::Withdrawn => Self::Withdrawn,
        }
    }
}

impl From<StoredCancellationReason> for TurnCancellationReason {
    fn from(reason: StoredCancellationReason) -> Self {
        match reason {
            StoredCancellationReason::User => Self::User,
            StoredCancellationReason::Closed => Self::Closed,
            StoredCancellationReason::Shutdown => Self::Shutdown,
            StoredCancellationReason::Interrupted => Self::Interrupted,
            StoredCancellationReason::Withdrawn => Self::Withdrawn,
        }
    }
}

impl From<TurnFailureKind> for StoredTurnFailureKind {
    fn from(kind: TurnFailureKind) -> Self {
        match kind {
            TurnFailureKind::Provider => Self::Provider,
            TurnFailureKind::Authentication => Self::Authentication,
            TurnFailureKind::Timeout => Self::Timeout,
            TurnFailureKind::Tool => Self::Tool,
            TurnFailureKind::Transport => Self::Transport,
            TurnFailureKind::InvalidResponse => Self::InvalidResponse,
            TurnFailureKind::Internal => Self::Internal,
            TurnFailureKind::Compaction => Self::Compaction,
            TurnFailureKind::ContextOverflow => Self::ContextOverflow,
            TurnFailureKind::Aborted => Self::Aborted,
        }
    }
}

impl From<StoredTurnFailureKind> for TurnFailureKind {
    fn from(kind: StoredTurnFailureKind) -> Self {
        match kind {
            StoredTurnFailureKind::Provider => Self::Provider,
            StoredTurnFailureKind::Authentication => Self::Authentication,
            StoredTurnFailureKind::Timeout => Self::Timeout,
            StoredTurnFailureKind::Tool => Self::Tool,
            StoredTurnFailureKind::Transport => Self::Transport,
            StoredTurnFailureKind::InvalidResponse => Self::InvalidResponse,
            StoredTurnFailureKind::Internal => Self::Internal,
            StoredTurnFailureKind::Compaction => Self::Compaction,
            StoredTurnFailureKind::ContextOverflow => Self::ContextOverflow,
            StoredTurnFailureKind::Aborted => Self::Aborted,
        }
    }
}

impl From<TurnFailure> for StoredTurnFailure {
    fn from(failure: TurnFailure) -> Self {
        Self {
            kind: failure.kind.into(),
            diagnostic: failure.diagnostic,
            user_message: failure.user_message,
            retryable: failure.retryable,
        }
    }
}

impl From<StoredTurnFailure> for TurnFailure {
    fn from(failure: StoredTurnFailure) -> Self {
        Self {
            kind: failure.kind.into(),
            diagnostic: failure.diagnostic,
            user_message: failure.user_message,
            retryable: failure.retryable,
        }
    }
}

impl From<TurnOutcome> for StoredTurnOutcome {
    fn from(outcome: TurnOutcome) -> Self {
        let usage = outcome.usage();
        Self {
            agent_id: outcome.agent_id(),
            turn_id: outcome.turn_id(),
            usage: StoredTokenUsage {
                input: usage.input,
                output: usage.output,
                cache_creation: usage.cache_creation,
                cache_read: usage.cache_read,
                cost: None,
            },
            num_turns: outcome.num_turns(),
            cost: outcome.cost(),
            list_cost: outcome.list_cost(),
            context_size: outcome.context_size(),
            context_window: outcome.context_window(),
            measured_tip: outcome.measured_tip(),
            request_end: outcome.request_end(),
            status: match outcome {
                TurnOutcome::Completed { reason, .. } => StoredTurnStatus::Completed {
                    reason: reason.into(),
                },
                TurnOutcome::Failed { failure, .. } => StoredTurnStatus::Failed {
                    failure: failure.into(),
                },
                TurnOutcome::Cancelled { reason, .. } => StoredTurnStatus::Cancelled {
                    reason: reason.into(),
                },
            },
        }
    }
}

impl From<StoredTurnOutcome> for TurnOutcome {
    fn from(outcome: StoredTurnOutcome) -> Self {
        let StoredTurnOutcome {
            agent_id,
            turn_id,
            usage,
            num_turns,
            cost,
            list_cost,
            context_size,
            context_window,
            measured_tip,
            request_end,
            status,
        } = outcome;
        let usage = TokenUsage {
            input: usage.input,
            output: usage.output,
            cache_creation: usage.cache_creation,
            cache_read: usage.cache_read,
        };
        match status {
            StoredTurnStatus::Completed { reason } => Self::Completed {
                agent_id,
                turn_id,
                usage,
                num_turns,
                cost,
                list_cost,
                context_size,
                context_window,
                measured_tip,
                request_end,
                reason: reason.into(),
            },
            StoredTurnStatus::Failed { failure } => Self::Failed {
                agent_id,
                turn_id,
                usage,
                num_turns,
                cost,
                list_cost,
                context_size,
                context_window,
                request_end,
                failure: failure.into(),
            },
            StoredTurnStatus::Cancelled { reason } => Self::Cancelled {
                agent_id,
                turn_id,
                usage,
                num_turns,
                cost,
                list_cost,
                context_size,
                context_window,
                request_end,
                reason: reason.into(),
            },
        }
    }
}

#[cfg(test)]
mod tests;
