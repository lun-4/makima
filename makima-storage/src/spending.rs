//! What sessions spent, and when, read back from their journals.
//!
//! A journal records usage as snapshots: the session's running totals per
//! model, without a time. One response spent the difference between two
//! successive snapshots, and it ended when the messages around its snapshot
//! were made, which their ids tell.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::mem;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use makima_domain::id::{MakimaId, TurnId};
use makima_domain::{ModelId, StoredTokenUsage, TokenTotals};
use serde::de::{IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::Value;

use crate::sessions::legacy_models::{LegacyModels, upgrade_header};
use crate::sessions::{LOG_FORMAT_VERSION, record_kind};
use crate::store::{ListFilter, Store, StoreError};

const HEADER: &str = "header";
const USAGE: &str = "usage";
const META: &str = "meta";
const GROUP: &str = "group";
const TURN_CHANGE: &str = "turn";
const MS_PER_SEC: u64 = 1000;

/// What was billed for a [`Spend`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum SpendCost {
    Recorded(f64),
    /// The journal holds no price for it.
    Unrecorded,
    /// The journal holds one price for this and earlier spends together:
    /// `SessionSpending::settlements` at this index. Reopening a session
    /// prices what it spent unpriced, all at once.
    Settled(usize),
}

#[derive(Debug, Clone, PartialEq)]
pub struct Spend {
    pub at_ms: u64,
    pub model: ModelId,
    pub tokens: TokenTotals,
    pub cost: SpendCost,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SessionSpending {
    pub id: MakimaId,
    pub title: String,
    pub cwd: String,
    pub spends: Vec<Spend>,
    pub settlements: Vec<f64>,
}

#[derive(Debug, Default, PartialEq)]
pub struct Spending {
    pub sessions: Vec<SessionSpending>,
    /// Sessions no reader sees right now, because their journal is being
    /// imported or rewritten.
    pub unavailable: usize,
}

/// Reads every session through {store}, whole journals at a time: slow, but
/// all a remote store offers.
pub fn read_store(store: &dyn Store) -> Result<Spending, StoreError> {
    let mut spending = Spending::default();
    for summary in store.list(&ListFilter::default())? {
        let records = match store.load_all(&summary.id.to_string()) {
            Ok(records) => records,
            Err(StoreError::NotFound(_)) => {
                spending.unavailable += 1;
                continue;
            }
            Err(error) => return Err(error),
        };
        let mut journal = JournalSpending::default();
        for record in &records {
            journal.push(record.ord, &record.payload);
        }
        let (spends, settlements) = journal.finish();
        spending.sessions.push(SessionSpending {
            id: summary.id,
            title: summary.title,
            cwd: summary.cwd,
            spends,
            settlements,
        });
    }
    Ok(spending)
}

/// Folds the records of one journal, in order, into what it spent. Records
/// that say nothing about usage or time may be left out.
#[derive(Default)]
pub(crate) struct JournalSpending {
    model: Option<ModelId>,
    created_at_ms: u64,
    legacy: Option<LegacyModels>,
    snapshots: Vec<Snapshot>,
    times: BTreeMap<u64, u64>,
    turns: Vec<(u64, TurnId, u64)>,
}

struct Snapshot {
    ord: u64,
    /// Set on a `meta` record, the one kind that says when it was written.
    updated_at_ms: Option<u64>,
    total: TokenTotals,
    by_model: Vec<(ModelId, StoredTokenUsage)>,
}

impl Snapshot {
    fn is_zero(&self) -> bool {
        self.total == TokenTotals::default() && self.by_model.is_empty()
    }
}

impl JournalSpending {
    pub fn push(&mut self, ord: u64, payload: &str) {
        if !self.push_usage(ord, payload) {
            self.push_time_and_turns(ord, payload);
        }
    }

    /// Takes the record's usage, or what it tells about the models of usage.
    /// False if there may be a time or a turn in it as well.
    pub fn push_usage(&mut self, ord: u64, payload: &str) -> bool {
        match record_kind(payload) {
            HEADER => self.push_header(payload),
            USAGE | META => self.push_snapshot(ord, payload),
            _ => {
                self.learn_models(payload);
                return false;
            }
        }
        true
    }

    /// Whether the oldest usage came as one lump in a `meta` record, which is
    /// what rewriting a journal leaves. Its finished turns then tell the days.
    pub fn lump_ord(&self) -> Option<u64> {
        let first = self
            .first_split()
            .or_else(|| self.snapshots.iter().find(|snapshot| !snapshot.is_zero()))?;
        first.updated_at_ms.map(|_| first.ord)
    }

    fn first_split(&self) -> Option<&Snapshot> {
        let mut snapshots = self.snapshots.iter();
        snapshots.find(|snapshot| !snapshot.by_model.is_empty())
    }

    /// The `ord` of every snapshot that has to be dated by its neighbours.
    pub fn undated(&self) -> Vec<u64> {
        self.snapshots
            .iter()
            .filter(|snapshot| snapshot.updated_at_ms.is_none())
            .map(|snapshot| snapshot.ord)
            .collect()
    }

    pub fn is_dated(&self, ord: u64) -> bool {
        self.times.contains_key(&ord)
    }

    /// The last record before {ord} whose time is known, or the first of all.
    pub fn dated_before(&self, ord: u64) -> u64 {
        let before = self.times.range(..ord).next_back();
        before.map_or(0, |(ord, _)| *ord)
    }

    fn push_header(&mut self, payload: &str) {
        let Ok(mut header) = serde_json::from_str::<Value>(payload) else {
            return;
        };
        if header["v"].as_u64() < Some(LOG_FORMAT_VERSION.into()) {
            self.legacy = upgrade_header(&mut header).ok();
        }
        self.created_at_ms = header["created_at"].as_u64().unwrap_or_default() * MS_PER_SEC;
        self.model = ModelId::deserialize(&header["model"]).ok();
    }

    /// A v2 or v3 log keys usage by the bare model id; the records before it
    /// tell the provider.
    fn learn_models(&mut self, payload: &str) {
        let Some(legacy) = &mut self.legacy else {
            return;
        };
        if !LegacyModels::may_name_model(payload) {
            return;
        }
        let Ok(mut record) = serde_json::from_str::<Value>(payload) else {
            return;
        };
        let grouped = record["t"] == GROUP;
        let records = match record["records"].as_array_mut() {
            Some(records) if grouped => mem::take(records),
            _ => vec![record],
        };
        for mut record in records {
            // An unreadable model only leaves its usage with the header's provider.
            let _ = legacy.upgrade_record(&mut record);
        }
    }

    fn push_snapshot(&mut self, ord: u64, payload: &str) {
        let by_id = |legacy: &LegacyModels| {
            let row: UsageRow<HashMap<Arc<str>, StoredTokenUsage>> =
                serde_json::from_str(payload).ok()?;
            Some(row.map(|by_id| {
                let usage = by_id.into_iter();
                usage
                    .map(|(id, usage)| (legacy.resolve(&id), usage))
                    .collect()
            }))
        };
        let by_model = || {
            let row: UsageRow<Vec<ModelUsage>> = serde_json::from_str(payload).ok()?;
            Some(row.map(|usage| usage.into_iter().map(ModelUsage::into_entry).collect()))
        };
        let Some(row) = self.legacy.as_ref().and_then(by_id).or_else(by_model) else {
            return;
        };
        let updated_at_ms = row.updated_at.map(|secs| secs * MS_PER_SEC);
        if let Some(at) = updated_at_ms {
            self.times.insert(ord, at);
        }
        self.snapshots.push(Snapshot {
            ord,
            updated_at_ms,
            total: row.token_usage.into(),
            by_model: row.usage_by_model,
        });
    }

    fn push_time_and_turns(&mut self, ord: u64, payload: &str) {
        let Ok(record) = serde_json::from_str::<DatedRecord>(payload) else {
            return;
        };
        if let Some(at) = record.made_at_ms() {
            self.times.insert(ord, at);
        }
        let grouped = record.records.into_iter().map(|record| record.d);
        for body in grouped.chain([record.d]).flatten() {
            if let Some((turn, tokens)) = body.finished_turn() {
                self.turns.push((ord, turn, tokens));
            }
        }
    }

    /// The time of the record nearest to {ord}. Of two as near, the later
    /// one: a response's usage is written just before its message.
    fn time_near(&self, ord: u64) -> Option<u64> {
        let before = self.times.range(..ord).next_back();
        let after = self.times.range(ord + 1..).next();
        match (before, after) {
            (Some((before, at)), Some((after, _))) if ord - before < after - ord => Some(*at),
            (_, Some((_, at))) | (Some((_, at)), None) => Some(*at),
            (None, None) => None,
        }
    }

    /// When the lump at {ord} was spent: each finished turn before it with
    /// its tokens as weight.
    fn lump_shares(&self, ord: u64) -> Vec<(u64, u64)> {
        let newest: HashMap<TurnId, u64> = self
            .turns
            .iter()
            .filter(|(turn_ord, _, tokens)| *turn_ord < ord && *tokens > 0)
            .map(|(_, turn, tokens)| (*turn, *tokens))
            .collect();
        let mut shares: Vec<_> = newest
            .into_iter()
            .filter_map(|(turn, tokens)| Some((epoch_ms(turn.created_at()?)?, tokens)))
            .collect();
        shares.sort_unstable();
        shares
    }

    fn time_of(&self, snapshot: &Snapshot) -> Option<u64> {
        snapshot
            .updated_at_ms
            .or_else(|| self.time_near(snapshot.ord))
    }

    /// When {snapshot} was spent: at {at}, unless it is the {lump}.
    fn shares(&self, snapshot: &Snapshot, lump: Option<u64>, at: u64) -> Vec<(u64, u64)> {
        let shares = match lump {
            Some(ord) if ord == snapshot.ord => self.lump_shares(ord),
            _ => Vec::new(),
        };
        if shares.is_empty() {
            return vec![(at, 1)];
        }
        shares
    }

    /// What the total of the first snapshot with models has beyond them, and
    /// when it was spent. In the summer of 2026 makima started an empty split
    /// for a session that already had a total.
    fn unsplit_rest(&self, lump: Option<u64>) -> Option<(TokenTotals, Vec<(u64, u64)>)> {
        let split = self.first_split()?;
        let models = split.by_model.iter();
        let rest = models.fold(split.total, |rest, (_, usage)| {
            rest.zip_with((*usage).into(), u64::saturating_sub)
        });
        if rest == TokenTotals::default() {
            return None;
        }
        let mut before = self.snapshots.iter().rev();
        let dated = before
            .find(|snapshot| snapshot.ord < split.ord && !snapshot.is_zero())
            .unwrap_or(split);
        let at = self.time_of(dated).unwrap_or(self.created_at_ms);
        Some((rest, self.shares(dated, lump, at)))
    }

    pub fn finish(mut self) -> (Vec<Spend>, Vec<f64>) {
        let lump = self.lump_ord();
        let mut ledger = Ledger {
            provider_unknown: self.legacy.is_some(),
            ..Ledger::default()
        };
        if let Some(model) = &self.model
            && let Some((rest, shares)) = self.unsplit_rest(lump)
        {
            spend(&mut ledger.spends, model, rest, None, &shares);
        }
        // Totals without models are from before usage was split by model. With
        // the rest, the snapshots that have models count the same tokens.
        if self.first_split().is_some() {
            self.snapshots.retain(|row| !row.by_model.is_empty());
        }
        let mut last_at = self.created_at_ms;
        for snapshot in mem::take(&mut self.snapshots) {
            last_at = self.time_of(&snapshot).unwrap_or(last_at);
            let shares = self.shares(&snapshot, lump, last_at);
            if snapshot.by_model.is_empty() {
                if let Some(model) = &self.model {
                    ledger.advance(model, snapshot.total, None, &shares);
                }
                continue;
            }
            ledger.forget_unlisted(&snapshot.by_model);
            for (model, usage) in snapshot.by_model {
                ledger.advance(&model, usage.into(), usage.cost, &shares);
            }
        }
        (ledger.spends, ledger.settlements)
    }
}

/// Turns running totals into what each step added.
#[derive(Default)]
struct Ledger {
    /// The provider of a total is a guess that can change between two
    /// snapshots, while the total goes on counting.
    provider_unknown: bool,
    totals: HashMap<(Option<Arc<str>>, Arc<str>), RunningTotal>,
    spends: Vec<Spend>,
    settlements: Vec<f64>,
}

#[derive(Default)]
struct RunningTotal {
    tokens: TokenTotals,
    cost: Option<f64>,
    unpriced: Vec<usize>,
}

impl Ledger {
    /// A snapshot lists every model of the session, and makima goes on from
    /// the last one alone. So a model it does not list starts from zero when
    /// it returns.
    fn forget_unlisted(&mut self, listed: &[(ModelId, StoredTokenUsage)]) {
        self.totals.retain(|(provider, id), _| {
            listed.iter().any(|(model, _)| {
                model.id == *id && provider.as_ref().is_none_or(|it| model.provider == *it)
            })
        });
    }

    /// No known version of makima writes a lower total into the same journal.
    /// Should one go down, what it held was counted before: the drop adds
    /// nothing, and the next step counts from the lower total.
    fn advance(
        &mut self,
        model: &ModelId,
        tokens: TokenTotals,
        cost: Option<f64>,
        shares: &[(u64, u64)],
    ) {
        let provider = (!self.provider_unknown).then(|| Arc::clone(&model.provider));
        let total = self
            .totals
            .entry((provider, Arc::clone(&model.id)))
            .or_default();
        let added = tokens.zip_with(total.tokens, u64::saturating_sub);
        let billed = cost
            .map(|cost| cost - total.cost.unwrap_or_default())
            .filter(|billed| *billed > 0.0);
        let settled = billed.filter(|_| total.cost.is_none() && !total.unpriced.is_empty());
        total.tokens = tokens;
        total.cost = cost.or(total.cost);

        if added != TokenTotals::default() || billed.is_some() && settled.is_none() {
            if settled.is_some() || total.cost.is_none() {
                total
                    .unpriced
                    .extend(self.spends.len()..self.spends.len() + shares.len());
            }
            spend(&mut self.spends, model, added, billed, shares);
        }
        if let Some(settled) = settled {
            let settlement = SpendCost::Settled(self.settlements.len());
            for index in mem::take(&mut total.unpriced) {
                self.spends[index].cost = settlement;
            }
            self.settlements.push(settled);
        }
    }
}

/// Adds what was {billed} for {tokens}, split over {shares}.
fn spend(
    spends: &mut Vec<Spend>,
    model: &ModelId,
    tokens: TokenTotals,
    billed: Option<f64>,
    shares: &[(u64, u64)],
) {
    let whole: u64 = shares.iter().map(|(_, weight)| weight).sum();
    let mut from = 0;
    for (at_ms, weight) in shares {
        let to = from + weight;
        spends.push(Spend {
            at_ms: *at_ms,
            model: model.clone(),
            tokens: tokens.zip_with(tokens, |tokens, _| {
                portion(tokens, to, whole) - portion(tokens, from, whole)
            }),
            cost: billed.map_or(SpendCost::Unrecorded, |billed| {
                SpendCost::Recorded(billed * *weight as f64 / whole as f64)
            }),
        });
        from = to;
    }
}

/// The part of {tokens} that falls to the first {weight} of {whole}, so that
/// successive parts add up to all of them.
fn portion(tokens: u64, weight: u64, whole: u64) -> u64 {
    (u128::from(tokens) * u128::from(weight) / u128::from(whole)) as u64
}

fn epoch_ms(at: SystemTime) -> Option<u64> {
    let since = at.duration_since(UNIX_EPOCH).ok()?;
    u64::try_from(since.as_millis()).ok()
}

/// A `usage` or `meta` record.
#[derive(Deserialize)]
struct UsageRow<U> {
    #[serde(default)]
    updated_at: Option<u64>,
    #[serde(default)]
    token_usage: SessionTotal,
    #[serde(default)]
    usage_by_model: U,
}

impl<U> UsageRow<U> {
    fn map<T>(self, f: impl FnOnce(U) -> T) -> UsageRow<T> {
        UsageRow {
            updated_at: self.updated_at,
            token_usage: self.token_usage,
            usage_by_model: f(self.usage_by_model),
        }
    }
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct SessionTotal {
    input_tokens: u32,
    output_tokens: u32,
    cache_creation_input_tokens: u32,
    cache_read_input_tokens: u32,
}

impl From<SessionTotal> for TokenTotals {
    fn from(total: SessionTotal) -> Self {
        Self {
            input: total.input_tokens.into(),
            output: total.output_tokens.into(),
            cache_creation: total.cache_creation_input_tokens.into(),
            cache_read: total.cache_read_input_tokens.into(),
        }
    }
}

/// The fields of a [`ModelId`] and a [`StoredTokenUsage`] side by side.
/// Flattening the two would buffer every entry.
#[derive(Deserialize)]
struct ModelUsage {
    provider: Arc<str>,
    id: Arc<str>,
    #[serde(default)]
    input: u32,
    #[serde(default)]
    output: u32,
    #[serde(default)]
    cache_creation: u32,
    #[serde(default)]
    cache_read: u32,
    #[serde(default)]
    cost: Option<f64>,
}

impl ModelUsage {
    fn into_entry(self) -> (ModelId, StoredTokenUsage) {
        (
            ModelId::new(self.provider, self.id),
            StoredTokenUsage {
                input: self.input,
                output: self.output,
                cache_creation: self.cache_creation,
                cache_read: self.cache_read,
                cost: self.cost,
            },
        )
    }
}

/// Every place where a record that adds to a history keeps the ids it made.
#[derive(Deserialize)]
struct DatedRecord {
    #[serde(default)]
    t: RecordKind,
    /// Of a `msg`.
    #[serde(default)]
    id: MadeId,
    /// Of a `fork`.
    #[serde(default)]
    note_id: MadeId,
    /// Of a `compaction`.
    #[serde(default)]
    ids: Vec<MadeId>,
    /// Of an `input`.
    #[serde(default)]
    messages: Vec<InputId>,
    /// Of a `group`.
    #[serde(default)]
    records: Vec<Self>,
    /// Of a `state`.
    #[serde(default)]
    d: Option<StateBody>,
}

impl DatedRecord {
    fn made_at_ms(&self) -> Option<u64> {
        let own = [&self.id, &self.note_id]
            .into_iter()
            .chain(&self.ids)
            .chain(self.messages.iter().map(|InputId(id)| id))
            .filter_map(|MadeId(id)| epoch_ms(id.as_ref()?.created_at()?))
            .filter(|_| self.t == RecordKind::History);
        own.chain(self.records.iter().filter_map(Self::made_at_ms))
            .max()
    }
}

#[derive(Default, PartialEq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum RecordKind {
    #[serde(alias = "msg", alias = "input", alias = "compaction", alias = "fork")]
    History,
    #[default]
    #[serde(other)]
    Other,
}

/// The id in a field that other records use for other ids.
#[derive(Default)]
struct MadeId(Option<MakimaId>);

impl<'de> Deserialize<'de> for MadeId {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = Option::<String>::deserialize(deserializer)?;
        Ok(Self(text.and_then(|text| text.parse().ok())))
    }
}

/// The id of an `[id, message]` pair. A `compaction` keeps bare messages in
/// the same field, and those have none.
struct InputId(MadeId);

impl<'de> Deserialize<'de> for InputId {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct InputIdVisitor;
        impl<'de> Visitor<'de> for InputIdVisitor {
            type Value = InputId;

            fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
                formatter.write_str("a message, or its id and the message")
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut pair: A) -> Result<InputId, A::Error> {
                let id = pair.next_element()?.unwrap_or_default();
                while pair.next_element::<IgnoredAny>()?.is_some() {}
                Ok(InputId(id))
            }

            fn visit_map<A: MapAccess<'de>>(self, mut message: A) -> Result<InputId, A::Error> {
                while message.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
                Ok(InputId(MadeId::default()))
            }
        }
        deserializer.deserialize_any(InputIdVisitor)
    }
}

#[derive(Deserialize)]
struct StateBody {
    #[serde(default)]
    change: Option<Value>,
}

impl StateBody {
    /// The turn a `turn` change finished, with every token it took.
    fn finished_turn(self) -> Option<(TurnId, u64)> {
        let change = self.change.filter(|change| change["kind"] == TURN_CHANGE)?;
        let turn = TurnId::deserialize(&change["turn"]).ok()?;
        let usage = StoredTokenUsage::deserialize(&change["result"]["outcome"]["usage"]).ok()?;
        Some((turn, TokenTotals::from(usage).total()))
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use test_case::test_case;

    use super::*;
    use crate::sessions::encode_record;
    use crate::test_util::id_at;

    const START_MS: u64 = 1_790_000_000_000;
    const START_SECS: u64 = START_MS / MS_PER_SEC;
    const HOUR_MS: u64 = 3_600_000;
    const HOUR_SECS: u64 = HOUR_MS / MS_PER_SEC;
    const PROVIDER: &str = "acme";
    const OTHER_PROVIDER: &str = "zenith";
    const MODEL: &str = "large";
    const OTHER_MODEL: &str = "small";

    fn header(v: u32) -> Value {
        let model = match v {
            LOG_FORMAT_VERSION => json!({"provider": PROVIDER, "id": MODEL}),
            _ => json!(format!("{PROVIDER}/{MODEL}")),
        };
        json!({"t": "header", "v": v, "id": id_at(START_MS), "model": model, "cwd": "/w", "created_at": START_SECS})
    }

    fn msg(at_ms: u64) -> Value {
        json!({"t": "msg", "d": {"role": "assistant", "content": []}, "id": id_at(at_ms), "agent": id_at(START_MS)})
    }

    fn input(at_ms: u64) -> Value {
        json!({"t": "input", "messages": [[id_at(at_ms), {"role": "user"}]], "d": {"seq": 1, "change": {"kind": "admitted"}}})
    }

    fn turn(turn: MakimaId, tokens: u32) -> Value {
        json!({"t": "state", "d": {"seq": 1, "change": {"kind": "turn", "turn": turn,
            "result": {"outcome": {"usage": {"input": tokens}}}}}})
    }

    /// The running total of one model: its input tokens and cost.
    fn total(provider: &str, id: &str, input: u32, cost: Option<f64>) -> Value {
        let mut entry = json!({"provider": provider, "id": id, "input": input});
        if let Some(cost) = cost {
            entry["cost"] = json!(cost);
        }
        entry
    }

    fn usage(totals: &[Value]) -> Value {
        json!({"t": "usage", "usage_by_model": totals, "token_usage": {}})
    }

    fn unpriced(input: u32) -> Value {
        usage(&[total(PROVIDER, MODEL, input, None)])
    }

    fn meta(updated_at: u64, by_model: Value) -> Value {
        json!({"t": "meta", "title": "", "token_usage": {}, "updated_at": updated_at, "usage_by_model": by_model})
    }

    fn fold(records: &[Value]) -> (Vec<Spend>, Vec<f64>) {
        let mut journal = JournalSpending::default();
        for (ord, record) in (0..).zip(records) {
            let line = encode_record(record).unwrap();
            journal.push(ord, std::str::from_utf8(&line).unwrap().trim_end());
        }
        journal.finish()
    }

    /// Hours after the start, model, input tokens and cost of every spend.
    fn spent(records: &[Value]) -> Vec<(u64, String, u64, SpendCost)> {
        let row = |spend: Spend| {
            assert_eq!(spend.tokens.total(), spend.tokens.input);
            let hours = (spend.at_ms - START_MS) / HOUR_MS;
            (
                hours,
                spend.model.to_string(),
                spend.tokens.input,
                spend.cost,
            )
        };
        fold(records).0.into_iter().map(row).collect()
    }

    fn tokens_by_hour(records: &[Value]) -> Vec<(u64, u64)> {
        let spends = spent(records).into_iter();
        spends
            .map(|(hours, _, tokens, _)| (hours, tokens))
            .collect()
    }

    #[test]
    fn a_spend_is_the_difference_to_the_snapshot_before() {
        let (spends, settlements) = fold(&[
            header(LOG_FORMAT_VERSION),
            json!({"t": "usage", "token_usage": {}, "usage_by_model": [
                {"provider": PROVIDER, "id": MODEL, "input": 1, "output": 2, "cache_creation": 3, "cache_read": 4, "cost": 0.5},
            ]}),
            msg(START_MS),
            json!({"t": "usage", "token_usage": {}, "usage_by_model": [
                {"provider": PROVIDER, "id": MODEL, "input": 11, "output": 22, "cache_creation": 33, "cache_read": 44, "cost": 0.75},
                {"provider": OTHER_PROVIDER, "id": MODEL, "output": 5},
            ]}),
            msg(START_MS + HOUR_MS),
        ]);
        let spend = |at_ms, provider: &str, tokens, cost| Spend {
            at_ms,
            model: ModelId::new(provider, MODEL),
            tokens,
            cost,
        };
        let first = TokenTotals {
            input: 1,
            output: 2,
            cache_creation: 3,
            cache_read: 4,
        };
        let second = TokenTotals {
            input: 10,
            output: 20,
            cache_creation: 30,
            cache_read: 40,
        };
        let other = TokenTotals {
            output: 5,
            ..TokenTotals::default()
        };
        let later = START_MS + HOUR_MS;
        assert_eq!(
            spends,
            [
                spend(START_MS, PROVIDER, first, SpendCost::Recorded(0.5)),
                spend(later, PROVIDER, second, SpendCost::Recorded(0.25)),
                spend(later, OTHER_PROVIDER, other, SpendCost::Unrecorded),
            ]
        );
        assert!(settlements.is_empty());
    }

    #[test_case(&[input(START_MS), unpriced(5), msg(START_MS + HOUR_MS)], 1 ; "next_message_wins_a_tie")]
    #[test_case(&[input(START_MS + HOUR_MS), unpriced(5)], 1 ; "journal_ends_at_the_usage")]
    #[test_case(&[msg(START_MS), unpriced(5), json!({"t": "out", "id": "call", "d": "text"}), msg(START_MS + HOUR_MS)], 0 ; "nearer_message_before")]
    #[test_case(&[unpriced(5), json!({"t": "group", "records": [msg(START_MS + HOUR_MS), turn(id_at(START_MS), 9)]})], 1 ; "message_in_a_group")]
    #[test_case(&[unpriced(5), json!({"t": "compaction", "agent": id_at(START_MS), "messages": [{"role": "user"}], "ids": [id_at(START_MS + HOUR_MS)]})], 1 ; "compaction")]
    #[test_case(&[unpriced(5), json!({"t": "out", "id": id_at(START_MS + HOUR_MS), "d": {}})], 0 ; "ids_of_other_things_are_no_time")]
    fn usage_is_dated_by_the_nearest_message(records: &[Value], hours: u64) {
        let records = [&[header(LOG_FORMAT_VERSION)], records].concat();
        assert_eq!(tokens_by_hour(&records), [(hours, 5)]);
    }

    /// What was spent before stays counted, and nothing is counted twice.
    #[test]
    fn a_counter_that_goes_down_adds_nothing() {
        let records = [
            header(LOG_FORMAT_VERSION),
            unpriced(1500),
            msg(START_MS),
            unpriced(1000),
            msg(START_MS + HOUR_MS),
            unpriced(1100),
            msg(START_MS + 2 * HOUR_MS),
        ];
        assert_eq!(tokens_by_hour(&records), [(0, 1500), (2, 100)]);
    }

    #[test]
    fn a_model_that_was_gone_starts_from_zero() {
        let small = |input, cost| total(PROVIDER, OTHER_MODEL, input, cost);
        let large = |input| total(PROVIDER, MODEL, input, Some(f64::from(input)));
        let records = [
            header(LOG_FORMAT_VERSION),
            usage(&[large(100), small(1000, None)]),
            msg(START_MS),
            usage(&[large(200)]),
            msg(START_MS + HOUR_MS),
            usage(&[large(200), small(900, Some(9.0))]),
            msg(START_MS + 2 * HOUR_MS),
        ];
        let model = |id| format!("{PROVIDER}/{id}");
        assert_eq!(
            spent(&records),
            [
                (0, model(MODEL), 100, SpendCost::Recorded(100.0)),
                (0, model(OTHER_MODEL), 1000, SpendCost::Unrecorded),
                (1, model(MODEL), 100, SpendCost::Recorded(100.0)),
                (2, model(OTHER_MODEL), 900, SpendCost::Recorded(9.0)),
            ]
        );
    }

    /// Only a whole snapshot says that a model is gone.
    #[test_case(json!({"t": "usage", "usage_by_model": [total(PROVIDER, MODEL, 5, None), {"provider": PROVIDER}]}) ; "partly_written")]
    #[test_case(json!({"t": "group", "records": [unpriced(5), msg(START_MS)]}) ; "in_a_group")]
    #[test_case(json!({"t": "meta", "updated_at": START_SECS, "token_usage": {"input_tokens": 1005}}) ; "without_models")]
    fn an_incomplete_snapshot_counts_nothing_twice(incomplete: Value) {
        let whole = |input| {
            usage(&[
                total(PROVIDER, MODEL, input, None),
                total(PROVIDER, OTHER_MODEL, 1000, None),
            ])
        };
        let records = [
            header(LOG_FORMAT_VERSION),
            whole(5),
            msg(START_MS),
            incomplete,
            whole(7),
            msg(START_MS + HOUR_MS),
        ];
        assert_eq!(tokens_by_hour(&records), [(0, 5), (0, 1000), (1, 2)]);
    }

    /// Reopening a session prices its old tokens, so the next snapshot holds
    /// one cost for all of them, also for a model that spent nothing since.
    #[test]
    fn a_price_that_covers_earlier_spends_is_shared_with_them() {
        let old = |input| total(PROVIDER, MODEL, input, None);
        let idle = |cost| total(PROVIDER, OTHER_MODEL, 7, cost);
        let records = [
            header(LOG_FORMAT_VERSION),
            usage(&[old(100)]),
            msg(START_MS),
            usage(&[old(300), idle(None)]),
            msg(START_MS + HOUR_MS),
            usage(&[total(PROVIDER, MODEL, 600, Some(6.0)), idle(Some(2.0))]),
            msg(START_MS + 2 * HOUR_MS),
            usage(&[total(PROVIDER, MODEL, 700, Some(7.0)), idle(Some(2.0))]),
            msg(START_MS + 3 * HOUR_MS),
        ];
        let (large, small) = (
            format!("{PROVIDER}/{MODEL}"),
            format!("{PROVIDER}/{OTHER_MODEL}"),
        );
        assert_eq!(
            spent(&records),
            [
                (0, large.clone(), 100, SpendCost::Settled(0)),
                (1, large.clone(), 200, SpendCost::Settled(0)),
                (1, small, 7, SpendCost::Settled(1)),
                (2, large.clone(), 300, SpendCost::Settled(0)),
                (3, large, 100, SpendCost::Recorded(1.0)),
            ]
        );
        assert_eq!(fold(&records).1, [6.0, 2.0]);
    }

    /// The provider stopped having a price, or a counter is full and only the
    /// cost still grows.
    #[test_case((200, Some(1.0)), (100, SpendCost::Unrecorded) ; "tokens_without_cost")]
    #[test_case((100, Some(3.0)), (0, SpendCost::Recorded(2.0)) ; "cost_without_tokens")]
    fn tokens_and_cost_can_grow_alone(then: (u32, Option<f64>), expected: (u64, SpendCost)) {
        let records = [
            header(LOG_FORMAT_VERSION),
            usage(&[total(PROVIDER, MODEL, 100, Some(1.0))]),
            msg(START_MS),
            usage(&[total(PROVIDER, MODEL, then.0, then.1)]),
            msg(START_MS),
        ];
        let (_, _, tokens, cost) = spent(&records).remove(1);
        assert_eq!((tokens, cost), expected);
    }

    /// A fork starts with copies of the messages, under their old ids, and
    /// with no usage.
    #[test]
    fn a_fork_spends_only_what_it_adds() {
        let records = [
            header(LOG_FORMAT_VERSION),
            msg(START_MS),
            msg(START_MS),
            meta(START_SECS, json!([])),
            input(START_MS + HOUR_MS),
            unpriced(5),
            msg(START_MS + HOUR_MS),
        ];
        assert_eq!(tokens_by_hour(&records), [(1, 5)]);
    }

    /// Rewriting an old log leaves one `meta` with all it spent. The finished
    /// turns tell the days, the newest record of a turn being right.
    #[test]
    fn a_lump_is_spread_over_the_finished_turns() {
        let (first, second) = (id_at(START_MS), id_at(START_MS + 24 * HOUR_MS));
        let by_model = json!([
            total(PROVIDER, MODEL, 1001, Some(8.0)),
            total(PROVIDER, OTHER_MODEL, 8, None),
        ]);
        let records = [
            header(LOG_FORMAT_VERSION),
            turn(first, 999),
            turn(first, 10),
            turn(second, 30),
            meta(START_SECS + 25 * HOUR_SECS, by_model),
            unpriced(1001),
            turn(id_at(START_MS + 50 * HOUR_MS), 500),
        ];
        let (large, small) = (
            format!("{PROVIDER}/{MODEL}"),
            format!("{PROVIDER}/{OTHER_MODEL}"),
        );
        assert_eq!(
            spent(&records),
            [
                (0, large.clone(), 250, SpendCost::Recorded(2.0)),
                (24, large, 751, SpendCost::Recorded(6.0)),
                (0, small.clone(), 2, SpendCost::Unrecorded),
                (24, small, 6, SpendCost::Unrecorded),
            ]
        );
    }

    #[test]
    fn a_lump_without_finished_turns_is_spent_when_it_was_last_updated() {
        let by_model = json!([total(PROVIDER, MODEL, 9, None)]);
        let records = [
            header(LOG_FORMAT_VERSION),
            msg(START_MS + 90 * HOUR_MS),
            meta(START_SECS + 25 * HOUR_SECS, by_model),
        ];
        assert_eq!(tokens_by_hour(&records), [(25, 9)]);
    }

    /// An old log counts per bare model id. Switching the provider goes on
    /// with the same counter.
    #[test]
    fn a_legacy_counter_survives_a_change_of_provider() {
        const LEGACY: u32 = 3;
        let config = format!("{OTHER_PROVIDER}/{MODEL}");
        let records = [
            header(LEGACY),
            meta(START_SECS, json!({MODEL: {"input": 100}})),
            json!({"t": "group", "records": [
                {"t": "state", "d": {"change": {"kind": "config", "model": config}}},
            ]}),
            meta(START_SECS + HOUR_SECS, json!({MODEL: {"input": 130}})),
        ];
        assert_eq!(
            spent(&records),
            [
                (0, format!("{PROVIDER}/{MODEL}"), 100, SpendCost::Unrecorded),
                (1, config, 30, SpendCost::Unrecorded),
            ]
        );
    }

    /// The oldest logs have totals without models, which belong to the
    /// header's model until a snapshot names models for the same tokens.
    #[test_case(None, &[(0, 40), (1, 20)] ; "never_split")]
    #[test_case(Some(json!({OTHER_MODEL: {"input": 60}})), &[(1, 60)] ; "split_later")]
    fn totals_without_models(by_model: Option<Value>, expected: &[(u64, u64)]) {
        let row = |hours: u64, input: u32, by_model| {
            let mut row = meta(START_SECS + hours * HOUR_SECS, by_model);
            row["token_usage"] = json!({"input_tokens": input});
            row
        };
        let records = [
            header(2),
            row(0, 40, json!({})),
            row(1, 60, by_model.unwrap_or(json!({}))),
        ];
        assert_eq!(tokens_by_hour(&records), expected);
    }

    /// A session from before the split went on with an empty split for a
    /// while, so its first one can lack what the total before it has.
    #[test_case(100, &[(1, 60), (2, 40), (3, 5)] ; "old_part_left_out")]
    #[test_case(40, &[(2, 40), (3, 5)] ; "everything_included")]
    #[test_case(30, &[(2, 40), (3, 5)] ; "total_below_the_split")]
    fn a_split_is_completed_from_its_total(total: u32, expected: &[(u64, u64)]) {
        let row = |hours: u64, total: u32, by_model| {
            let mut row = meta(START_SECS + hours * HOUR_SECS, by_model);
            row["token_usage"] = json!({"input_tokens": total});
            row
        };
        let split = |input| json!({OTHER_MODEL: {"input": input}});
        let records = [
            header(2),
            row(0, 50, json!({})),
            row(1, 60, json!({})),
            row(2, total, split(40)),
            row(3, total + 5, split(45)),
        ];
        assert_eq!(tokens_by_hour(&records), expected);
    }

    /// The rest has no price of its own, so one that settles later is not for
    /// it, and it belongs to the header's model even if the split has that.
    #[test]
    fn the_rest_of_a_lump_goes_to_the_model_of_the_header() {
        let (first, second) = (id_at(START_MS), id_at(START_MS + 24 * HOUR_MS));
        let mut lump = meta(
            START_SECS + 25 * HOUR_SECS,
            json!([total(PROVIDER, MODEL, 8, None)]),
        );
        lump["token_usage"] = json!({"input_tokens": 108});
        let records = [
            header(LOG_FORMAT_VERSION),
            turn(first, 10),
            turn(second, 30),
            lump,
            usage(&[total(PROVIDER, MODEL, 9, Some(9.0))]),
            msg(START_MS + 48 * HOUR_MS),
        ];
        let model = format!("{PROVIDER}/{MODEL}");
        assert_eq!(
            spent(&records),
            [
                (0, model.clone(), 25, SpendCost::Unrecorded),
                (24, model.clone(), 75, SpendCost::Unrecorded),
                (0, model.clone(), 2, SpendCost::Settled(0)),
                (24, model.clone(), 6, SpendCost::Settled(0)),
                (48, model, 1, SpendCost::Settled(0)),
            ]
        );
    }

    #[test_case(json!("not an object") ; "wrong_shape")]
    #[test_case(json!({"t": "usage", "usage_by_model": 3}) ; "wrong_field")]
    fn an_unreadable_record_is_left_out(record: Value) {
        let records = [
            header(LOG_FORMAT_VERSION),
            record,
            unpriced(5),
            msg(START_MS),
        ];
        assert_eq!(tokens_by_hour(&records), [(0, 5)]);
    }
}
