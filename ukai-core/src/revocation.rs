//! The question before a machine is shut out: whom it takes along, and whom it had shut out itself.
//!
//! `Open` asks the daemon for the impact (`RevocationImpactOf`), and so does every choice, since
//! whoever stays takes others along. Only the newest answer counts. A choice holds while a machine is
//! no question for a moment. `Confirm` sends what is on screen.

use std::collections::BTreeSet;

use crate::{
    action::RevokeAction,
    connection::Call,
    known::Known,
    part::{Part, Turn, read},
    questions::Asker,
    time::Time,
    values::{AskId, Raw, StreamId},
    view::{Fate, Revocation, View},
    wire::{Failure, IMPACT_OF, Impact, REVOKE, RevocationOf},
};

/// Before the id of a machine that came in through one that leaves.
const LET_IN: &str = "in ";
/// Before the id of a machine that one that leaves had shut out.
const SHUT_OUT: &str = "out ";
const IMPACT: &str = "what a revocation does";
const SHORT_ID_CHARS: usize = 8;

struct Asking {
    machine: String,
    name: String,
    /// `None` until the daemon said what there is to decide.
    fates: Option<Vec<Fate>>,
    /// Those that were shut out and that the user lets back in.
    back: BTreeSet<String>,
    newest: AskId,
}

impl Asking {
    fn chosen(&self, kind: &str, is_kept: bool) -> Vec<String> {
        let fates = self.fates.iter().flatten();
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
        let back = self.back.iter().cloned().collect();
        let call = self.call(IMPACT_OF, back);
        self.newest = turn.out.ask(Asker::Revocation, call);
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
            is_kept: !self.back.contains(&id),
        });
        self.fates = Some(let_in.chain(shut_out).collect());
    }

    fn choose(&mut self, turn: &mut Turn<'_>, key: &str, is_kept: bool) {
        let mut fates = self.fates.iter_mut().flatten();
        let Some(fate) = fates.find(|fate| fate.key == key) else {
            return;
        };
        fate.is_kept = is_kept;
        if let Some(id) = key.strip_prefix(SHUT_OUT) {
            if is_kept {
                self.back.remove(id);
            } else {
                self.back.insert(id.to_owned());
            }
        }
        self.ask(turn);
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
                    fates: None,
                    back: BTreeSet::new(),
                    newest: AskId::default(),
                };
                asking.ask(turn);
                self.asking = Some(asking);
            }
            (RevokeAction::Choose { key, is_kept }, Some(asking)) => {
                asking.choose(turn, &key, is_kept);
            }
            (RevokeAction::Confirm, Some(asking)) if asking.fates.is_some() => {
                let call = asking.call(REVOKE, asking.chosen(SHUT_OUT, false));
                turn.out.ask(Asker::Nobody, call);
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
        let Some(asking) = self.asking.as_mut().filter(|it| it.newest == ask) else {
            return true;
        };
        let impact = match answer {
            Ok(impact) => read(turn.out, IMPACT, impact),
            Err(error) => {
                turn.out.notice(error.message.clone(), true);
                None
            }
        };
        if let Some(impact) = impact {
            asking.take(turn.known, impact);
        } else if asking.fates.is_none() {
            self.asking = None;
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
        let view = self.asking.as_ref().and_then(|asking| {
            Some(Revocation {
                machine: asking.machine.clone(),
                name: asking.name.clone(),
                fates: asking.fates.clone()?,
            })
        });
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
    use crate::{Action, questions::desk::Desk};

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
    fn a_failure_leaves_what_is_on_screen() {
        let mut desk = opened();
        desk.answer(
            IMPACT_OF,
            &json!({ "introduced": ["phone"], "revoked": [] }),
        );
        choose(&mut desk, "in phone", true);
        assert_eq!(fates(&mut desk), [("in phone".to_owned(), true)]);
        desk.fail(IMPACT_OF, FAILED_CODE, REASON, &json!(null));
        assert!(shown(&mut desk).is_empty());
        act(&mut desk, RevokeAction::Confirm);
        assert_eq!(desk.asked(REVOKE)[0]["keep_nodes"], json!(["phone"]));
    }
}
