use super::ActorInner;
use crate::agent::CompactSettlements;
use crate::agent::compaction::{CompactionOutcome, CompactionReport};
use crate::types::{EventSender, RunLedger};
use makima_domain::LockExt;
use makima_storage::id::MakimaId;
use std::sync::Arc;

/// Settles the compactions a turn runs, through the actor that admitted it.
#[derive(Clone)]
pub struct CompactionSettler {
    pub(super) inner: Arc<ActorInner>,
    pub(super) settlements: CompactSettlements,
}

impl CompactionSettler {
    /// Settles {op} (or an anonymous compaction), charging its spend to the
    /// turn's {ledger} and reporting on the turn's {events}. A queued
    /// request is reported only once its settlement is on disk, unless
    /// suspension {interrupted} it before the user cancelled it. Returns the outcome reported, which the
    /// turn goes on with.
    pub async fn settle(
        &self,
        op: Option<MakimaId>,
        mut report: CompactionReport,
        interrupted: bool,
        events: &EventSender,
        ledger: &RunLedger,
    ) -> CompactionOutcome {
        if let Some(op) = op {
            // Cancelling the request itself takes it off the turn first.
            let user_cancelled = self
                .inner
                .state
                .lock_unpoisoned()
                .extracted_compaction
                .as_ref()
                .is_none_or(|extracted| extracted.journal_id != op);
            persist_compact_settlement(
                &self.inner,
                &self.settlements,
                op,
                &mut report,
                interrupted && !user_cancelled,
            )
            .await;
        }
        let outcome = report.outcome.clone();
        self.inner.state.lock_unpoisoned().settle_compaction(
            &self.inner,
            op,
            report,
            Some(events),
            Some(ledger),
        );
        outcome
    }
}

/// Waits until the journal has the settlement of the queued compact {op} on
/// disk, so a result reported afterwards never runs again after a crash: the
/// replacement's commit when one settled it, otherwise a `CompactSettled`
/// recorded here. Only a request suspension {interrupted} records nothing,
/// so it runs again after restart. A settlement that cannot be saved makes
/// {report} a failure. Returns whether {op} was still pending.
pub(crate) async fn persist_compact_settlement(
    inner: &ActorInner,
    settlements: &CompactSettlements,
    op: MakimaId,
    report: &mut CompactionReport,
    interrupted: bool,
) -> bool {
    let pending = {
        let mut settlements = settlements.lock_unpoisoned();
        settlements
            .iter()
            .position(|(id, _)| *id == op)
            .map(|index| settlements.remove(index))
    };
    let recorded = match pending {
        Some(_) if interrupted => Ok(()),
        Some((id, generation)) => inner
            .record_compacts_settled(generation, [id])
            .map_err(|error| error.to_string()),
        None => Ok(()),
    };
    let saved = match (recorded, &inner.journal) {
        (Ok(()), Some(journal)) if journal.has_writer() => journal.flush().await,
        (recorded, _) => recorded,
    };
    if let Err(error) = saved {
        tracing::warn!(%error, agent_id = %inner.agent_id, "compact settlement could not be persisted");
        report.outcome = report.outcome.clone().unsaved(&error);
    }
    pending.is_some()
}
