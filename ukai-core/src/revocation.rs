//! The question before a machine is shut out: whom it takes along, and whom it had shut out itself.
//!
//! `Open` asks the daemon for the impact (`RevocationImpactOf`), and so does every choice, since
//! whoever stays takes others along. Only the newest answer counts. A choice holds while a machine is
//! no question for a moment, and one whose impact cannot be known is taken back. `Confirm` sends what
//! is on screen, and does nothing while that may still change.

use std::collections::BTreeSet;

use makima_client::{Call, Failure, Raw, Time};
use ukai_protocol::{KEPT_ENROLL_AGAIN, REVOKED_THREADS_GO_ON};

use crate::{
    action::RevokeAction,
    known::Known,
    part::{Part, Turn, read},
    questions::Asker,
    values::{AskId, StreamId},
    view::{Fate, Revocation, View},
    wire::{IMPACT_OF, Impact, REVOKE, RevocationOf},
};

/// Before the id of a machine that came in through one that leaves.
const LET_IN: &str = "in ";
/// Before the id of a machine that one that leaves had shut out.
const SHUT_OUT: &str = "out ";
const IMPACT: &str = "what a revocation does";
const SHORT_ID_CHARS: usize = 8;

/// What the user decides, and what the daemon said to it.
#[derive(Clone, Default)]
struct Decided {
    /// `None` until the daemon said what there is to decide.
    fates: Option<Vec<Fate>>,
    /// Those that were shut out and that the user lets back in.
    back: BTreeSet<String>,
}

struct Asking {
    machine: String,
    name: String,
    decided: Decided,
    /// As it was with the last answer.
    answered: Decided,
    /// The newest question, until it is answered.
    asked: Option<AskId>,
}

impl Asking {
    fn chosen(&self, kind: &str, is_kept: bool) -> Vec<String> {
        let fates = self.decided.fates.iter().flatten();
        let chosen = fates.filter(|fate| fate.is_kept == is_kept);
        let ids = chosen.filter_map(|fate| fate.key.strip_prefix(kind));
        ids.map(str::to_owned).collect()
    }

    fn call(&self, method: &str, decline_revocations: Vec<String>) -> Call {
        let of = RevocationOf {
            node: &self.machine,
            keep_nodes: self.chosen(LET_IN, true),
            decline_revocations,
        };
        Call::new(method, &of)
    }

    fn ask(&mut self, turn: &mut Turn<'_>) {
        let back = self.decided.back.iter().cloned().collect();
        let call = self.call(IMPACT_OF, back);
        self.asked = Some(turn.out.ask(Asker::Revocation, call));
    }

    fn take(&mut self, known: &Known, impact: Impact) {
        let kept = self.chosen(LET_IN, true);
        let let_in = impact.introduced.into_iter().map(|id| Fate {
            key: format!("{LET_IN}{id}"),
            label: format!("Keep {}", name_of(known, &id)),
            is_kept: kept.contains(&id),
        });
        let shut_out = impact.revoked.into_iter().map(|id| Fate {
            key: format!("{SHUT_OUT}{id}"),
            label: format!("Keep {} out", name_of(known, &id)),
            is_kept: !self.decided.back.contains(&id),
        });
        self.decided.fates = Some(let_in.chain(shut_out).collect());
        self.answered.clone_from(&self.decided);
    }

    fn choose(&mut self, turn: &mut Turn<'_>, key: &str, is_kept: bool) {
        let mut fates = self.decided.fates.iter_mut().flatten();
        let Some(fate) = fates.find(|fate| fate.key == key) else {
            return;
        };
        fate.is_kept = is_kept;
        if let Some(id) = key.strip_prefix(SHUT_OUT) {
            if is_kept {
                self.decided.back.remove(id);
            } else {
                self.decided.back.insert(id.to_owned());
            }
        }
        self.ask(turn);
    }

    fn view(&self) -> Option<Revocation> {
        let keeps = !self.chosen(LET_IN, true).is_empty();
        Some(Revocation {
            machine: self.machine.clone(),
            name: self.name.clone(),
            fates: self.decided.fates.clone()?,
            goes_on: REVOKED_THREADS_GO_ON.to_owned(),
            after_keeping: keeps.then(|| KEPT_ENROLL_AGAIN.to_owned()),
            is_asking: self.asked.is_some(),
        })
    }
}

/// Two may have the same name here, and one that was shut out before has none.
fn name_of(known: &Known, id: &str) -> String {
    let short: String = id.chars().take(SHORT_ID_CHARS).collect();
    let name = known.machine_name(id).unwrap_or("another machine");
    format!("{name} ({short})")
}

#[derive(Default)]
pub(crate) struct Revoking {
    asking: Option<Asking>,
    shown: Option<Revocation>,
}

impl Revoking {
    pub(crate) fn act(&mut self, turn: &mut Turn<'_>, action: RevokeAction) {
        match (action, &mut self.asking) {
            (RevokeAction::Open { machine }, _) => {
                let name = turn.known.machine_name(&machine).unwrap_or(&machine);
                let mut asking = Asking {
                    name: name.to_owned(),
                    machine,
                    decided: Decided::default(),
                    answered: Decided::default(),
                    asked: None,
                };
                asking.ask(turn);
                self.asking = Some(asking);
            }
            (RevokeAction::Choose { key, is_kept }, Some(asking)) => {
                asking.choose(turn, &key, is_kept);
            }
            // The screen may not have the last answer yet.
            (RevokeAction::Confirm, Some(asking))
                if asking.asked.is_none() && asking.view() == self.shown =>
            {
                let call = asking.call(REVOKE, asking.chosen(SHUT_OUT, false));
                let done = format!("{} is shut out", asking.name);
                turn.out.ask(Asker::Told(done), call);
                self.asking = None;
            }
            (RevokeAction::Close, _) => self.asking = None,
            (RevokeAction::Choose { .. } | RevokeAction::Confirm, _) => {}
        }
    }
}

impl Part for Revoking {
    fn moved(&mut self, _turn: &mut Turn<'_>) {}

    fn received(&mut self, _turn: &mut Turn<'_>, _stream: StreamId, _bytes: &[u8]) -> bool {
        false
    }

    fn closed(&mut self, _: &mut Turn<'_>, _stream: StreamId, _reason: Option<&str>) -> bool {
        false
    }

    fn answered(
        &mut self,
        turn: &mut Turn<'_>,
        asker: &Asker,
        ask: AskId,
        answer: &Result<Raw, Failure>,
    ) -> bool {
        if *asker != Asker::Revocation {
            return false;
        }
        let Some(asking) = self.asking.as_mut().filter(|it| it.asked == Some(ask)) else {
            return true;
        };
        asking.asked = None;
        let impact = match answer {
            Ok(impact) => read(turn.out, IMPACT, impact),
            Err(error) => {
                turn.out.notice(error.message.clone(), true);
                None
            }
        };
        if let Some(impact) = impact {
            asking.take(turn.known, impact);
        } else if asking.answered.fates.is_none() {
            self.asking = None;
        } else {
            asking.decided.clone_from(&asking.answered);
        }
        true
    }

    fn forgot(&mut self, _turn: &mut Turn<'_>) {
        self.asking = None;
    }

    fn deadline(&self) -> Option<Time> {
        None
    }

    fn late(&mut self, _turn: &mut Turn<'_>) {}

    fn show(&mut self, _known: &Known, views: &mut Vec<View>) {
        let view = self.asking.as_ref().and_then(Asking::view);
        if view != self.shown {
            views.push(View::Revocation(view.clone()));
            self.shown = view;
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use ukai_protocol::FAILED_CODE;

    use super::*;
    use crate::{Action, out::Out, questions::desk::Desk, replay::Replay, stored::Stored};

    const REASON: &str = "laptop is offline";

    fn shown(desk: &mut Desk) -> Vec<Option<Revocation>> {
        let views = desk.views().into_iter();
        let shown = views.filter_map(|view| match view {
            View::Revocation(revocation) => Some(revocation),
            _ => None,
        });
        shown.collect()
    }

    fn notices(desk: &mut Desk) -> Vec<String> {
        let views = desk.views().into_iter();
        let notices = views.filter_map(|view| match view {
            View::Notice(notice) => Some(notice.text),
            _ => None,
        });
        notices.collect()
    }

    fn act(desk: &mut Desk, act: RevokeAction) {
        desk.act(Action::Revoke(act));
    }

    fn choose(desk: &mut Desk, key: &str, is_kept: bool) {
        let key = key.to_owned();
        act(desk, RevokeAction::Choose { key, is_kept });
    }

    fn opened() -> Desk {
        let mut desk = Desk::new(&["desk", "laptop"], &[]);
        let machine = "laptop".to_owned();
        act(&mut desk, RevokeAction::Open { machine });
        desk.views();
        desk
    }

    fn fates(desk: &mut Desk) -> Vec<(String, bool)> {
        let last = shown(desk).pop().flatten().expect("it is open");
        let fates = last.fates.into_iter();
        fates.map(|fate| (fate.key, fate.is_kept)).collect()
    }

    #[test]
    fn keeping_a_machine_says_that_it_may_have_to_be_enrolled_again() {
        let mut desk = opened();
        let impact = json!({ "introduced": ["phone"], "revoked": ["old"] });
        desk.answer(IMPACT_OF, &impact);
        let after_keeping = |desk: &mut Desk| shown(desk).pop().flatten().unwrap().after_keeping;
        assert_eq!(after_keeping(&mut desk), None);
        choose(&mut desk, "out old", false);
        assert_eq!(after_keeping(&mut desk), None);
        choose(&mut desk, "in phone", true);
        assert_eq!(after_keeping(&mut desk).as_deref(), Some(KEPT_ENROLL_AGAIN));
    }

    #[test]
    fn a_choice_holds_while_a_machine_is_no_question() {
        let mut desk = opened();
        assert!(shown(&mut desk).is_empty());
        let impact = json!({ "introduced": ["phone"], "revoked": ["old"] });
        desk.answer(IMPACT_OF, &impact);
        let asked = shown(&mut desk).pop().flatten().unwrap();
        let labels: Vec<&str> = asked.fates.iter().map(|fate| fate.label.as_str()).collect();
        let expected = [
            "Keep another machine (phone)",
            "Keep another machine (old) out",
        ];
        assert_eq!(labels, expected);
        assert_eq!(asked.goes_on, REVOKED_THREADS_GO_ON);

        choose(&mut desk, "out old", false);
        choose(&mut desk, "in phone", true);
        let newest = json!({
            "node": "laptop",
            "keep_nodes": ["phone"],
            "decline_revocations": ["old"],
        });
        assert_eq!(desk.asked(IMPACT_OF), [&newest]);
        desk.answer(
            IMPACT_OF,
            &json!({ "introduced": ["phone"], "revoked": [] }),
        );
        assert_eq!(fates(&mut desk), [("in phone".to_owned(), true)]);

        choose(&mut desk, "in phone", false);
        desk.answer(IMPACT_OF, &impact);
        let expected = [
            ("in phone".to_owned(), false),
            ("out old".to_owned(), false),
        ];
        assert_eq!(fates(&mut desk), expected);

        act(&mut desk, RevokeAction::Confirm);
        let decided = json!({
            "node": "laptop",
            "keep_nodes": [],
            "decline_revocations": ["old"],
        });
        assert_eq!(desk.asked(REVOKE), [&decided]);
        assert_eq!(shown(&mut desk), [None]);
        desk.fail(REVOKE, FAILED_CODE, REASON, &json!(null));
        assert_eq!(notices(&mut desk), [REASON]);
    }

    #[test]
    fn the_user_hears_that_a_machine_is_shut_out() {
        let mut desk = opened();
        desk.answer(IMPACT_OF, &json!({ "introduced": [], "revoked": [] }));
        shown(&mut desk);
        act(&mut desk, RevokeAction::Confirm);
        assert!(notices(&mut desk).is_empty());
        desk.answer(REVOKE, &json!(null));
        assert_eq!(notices(&mut desk), ["laptop is shut out"]);
    }

    #[test]
    fn nothing_is_revoked_before_the_user_saw_what_it_does() {
        let mut desk = opened();
        act(&mut desk, RevokeAction::Confirm);
        assert!(desk.asked(REVOKE).is_empty());
        desk.fail(IMPACT_OF, FAILED_CODE, REASON, &json!(null));
        assert_eq!(notices(&mut desk), [REASON]);
        act(&mut desk, RevokeAction::Confirm);
        assert!(desk.asked(REVOKE).is_empty());
    }

    #[test]
    fn a_choice_whose_impact_is_not_known_is_taken_back() {
        let mut desk = opened();
        desk.answer(
            IMPACT_OF,
            &json!({ "introduced": ["phone"], "revoked": [] }),
        );
        choose(&mut desk, "in phone", true);
        assert_eq!(fates(&mut desk), [("in phone".to_owned(), true)]);
        desk.fail(IMPACT_OF, FAILED_CODE, REASON, &json!(null));
        assert_eq!(fates(&mut desk), [("in phone".to_owned(), false)]);
        act(&mut desk, RevokeAction::Confirm);
        assert_eq!(desk.asked(REVOKE)[0]["keep_nodes"], json!([]));
    }

    #[test]
    fn nothing_is_confirmed_until_the_last_choice_is_answered() {
        let mut desk = opened();
        desk.answer(
            IMPACT_OF,
            &json!({ "introduced": ["phone"], "revoked": [] }),
        );
        choose(&mut desk, "in phone", true);
        let is_asking = |desk: &mut Desk| shown(desk).pop().flatten().map(|it| it.is_asking);
        assert_eq!(is_asking(&mut desk), Some(true));
        act(&mut desk, RevokeAction::Confirm);
        assert!(desk.asked(REVOKE).is_empty());

        // It brings a question that was not there, so the first confirmation counts for nothing.
        let more = json!({ "introduced": ["phone"], "revoked": ["old"] });
        desk.answer(IMPACT_OF, &more);
        assert_eq!(is_asking(&mut desk), Some(false));
        assert!(desk.asked(REVOKE).is_empty());
        act(&mut desk, RevokeAction::Confirm);
        assert_eq!(desk.asked(REVOKE)[0]["keep_nodes"], json!(["phone"]));
    }

    #[test]
    fn nothing_is_confirmed_that_the_screen_does_not_have() {
        let mut known = Known::new(&Replay::start(""), Stored::default());
        let (mut revoking, mut out) = (Revoking::default(), Out::default());
        let now = Time::default();
        let mut turn = Turn {
            now,
            known: &mut known,
            out: &mut out,
        };
        let machine = "laptop".to_owned();
        revoking.act(&mut turn, RevokeAction::Open { machine });
        let ask = turn.out.take_asked().remove(0).id;
        let impact = serde_json::from_str(r#"{"introduced":["phone"],"revoked":[]}"#).unwrap();
        revoking.answered(&mut turn, &Asker::Revocation, ask, &Ok(impact));
        revoking.act(&mut turn, RevokeAction::Confirm);
        assert!(turn.out.take_asked().is_empty());
        revoking.show(turn.known, &mut Vec::new());
        revoking.act(&mut turn, RevokeAction::Confirm);
        assert_eq!(turn.out.take_asked().len(), 1);
    }
}
