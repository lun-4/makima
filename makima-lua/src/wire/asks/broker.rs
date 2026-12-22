//! Which client was asked what. An ask goes to every client that follows its
//! session, the first answer wins, and one that nobody answered waits without
//! limit for the next client.
//!
//! [`AskBroker`] only keeps the books: its caller sends the [`Effect`]s, in
//! order, and routes the winning answer to the session.

use std::sync::Arc;

use makima_protocol::ask::{Answered, Withdrawn};
use makima_protocol::hello::ClientId;
use makima_protocol::method::{ANSWERED, ASK_WITHDRAWN};
use makima_protocol::rpc::{CodecError, RequestId, encode_notification};
use thiserror::Error;

use super::Ask;

/// Keeps these ids apart from the numbers the worker gives its other requests.
const REQUEST_PREFIX: &str = "ask-";

/// What the caller has to send, and to whom.
#[derive(Debug, Clone, PartialEq)]
pub(in crate::wire) enum Effect {
    Send {
        client: ClientId,
        request: RequestId,
        ask: Arc<Ask>,
    },
    /// Another client was faster.
    Answered {
        client: ClientId,
        answered: Answered,
    },
    /// The session no longer waits for an answer.
    Withdrawn {
        client: ClientId,
        withdrawn: Withdrawn,
    },
}

impl Effect {
    pub(super) fn target(&self) -> (ClientId, &str) {
        match self {
            Self::Send { client, ask, .. } => (*client, &ask.session_id),
            Self::Answered { client, answered } => (*client, &answered.session_id),
            Self::Withdrawn { client, withdrawn } => (*client, &withdrawn.session_id),
        }
    }

    pub(in crate::wire) fn encode(self) -> Result<String, CodecError> {
        match self {
            Self::Send { request, ask, .. } => ask.request(request),
            Self::Answered { answered, .. } => encode_notification(ANSWERED, &answered),
            Self::Withdrawn { withdrawn, .. } => encode_notification(ASK_WITHDRAWN, &withdrawn),
        }
    }
}

/// The winning answer belongs to `ask`, which is no longer open.
#[derive(Debug, PartialEq)]
pub(super) struct Resolved {
    pub(super) ask: Arc<Ask>,
    pub(super) effects: Vec<Effect>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("this client has no such ask open")]
pub(super) struct StaleAnswer;

#[derive(Debug, Default)]
pub(super) struct AskBroker {
    clients: Vec<AttachedClient>,
    /// Oldest first.
    open: Vec<OpenAsk>,
    last_request: u64,
}

/// A client that follows one session.
#[derive(Debug)]
struct AttachedClient {
    id: ClientId,
    session_id: String,
    name: String,
}

impl AttachedClient {
    fn follows(&self, id: ClientId, session_id: &str) -> bool {
        self.id == id && self.session_id == session_id
    }
}

#[derive(Debug)]
struct OpenAsk {
    ask: Arc<Ask>,
    /// The clients that still show it.
    shown: Vec<Shown>,
}

#[derive(Debug)]
struct Shown {
    client: ClientId,
    request: RequestId,
}

impl OpenAsk {
    fn send_to(&mut self, client: ClientId, last_request: &mut u64) -> Effect {
        *last_request += 1;
        let request = RequestId::Text(format!("{REQUEST_PREFIX}{last_request}"));
        self.shown.push(Shown {
            client,
            request: request.clone(),
        });
        Effect::Send {
            client,
            request,
            ask: Arc::clone(&self.ask),
        }
    }
}

impl AskBroker {
    /// Sends the client every open ask of the session, oldest first. A client
    /// that follows the session already has them, so it gets nothing.
    pub(super) fn attach(&mut self, id: ClientId, session_id: &str, name: String) -> Vec<Effect> {
        if self
            .clients
            .iter()
            .any(|client| client.follows(id, session_id))
        {
            return Vec::new();
        }
        self.clients.push(AttachedClient {
            id,
            session_id: session_id.to_owned(),
            name,
        });
        self.open
            .iter_mut()
            .filter(|open| open.ask.session_id == session_id)
            .map(|open| open.send_to(id, &mut self.last_request))
            .collect()
    }

    /// The session's asks stay open for the other clients and for later ones.
    pub(super) fn detach(&mut self, id: ClientId, session_id: &str) {
        self.clients
            .retain(|client| !client.follows(id, session_id));
        for open in &mut self.open {
            if open.ask.session_id == session_id {
                open.shown.retain(|shown| shown.client != id);
            }
        }
    }

    /// Like [`Self::detach`], for every session.
    pub(super) fn leave(&mut self, id: ClientId) {
        self.clients.retain(|client| client.id != id);
        for open in &mut self.open {
            open.shown.retain(|shown| shown.client != id);
        }
    }

    /// An ask that is already open is not sent again.
    pub(super) fn ask(&mut self, ask: Ask) -> Vec<Effect> {
        if self.open.iter().any(|open| open.ask.key == ask.key) {
            return Vec::new();
        }
        let mut open = OpenAsk {
            ask: Arc::new(ask),
            shown: Vec::new(),
        };
        let ask = Arc::clone(&open.ask);
        let sends = self
            .clients
            .iter()
            .filter(|client| client.session_id == ask.session_id)
            .map(|client| open.send_to(client.id, &mut self.last_request))
            .collect();
        self.open.push(open);
        sends
    }

    /// What a response is about. The ask says how to decode the response,
    /// which has to work before [`Self::answer`] closes the ask.
    pub(super) fn asked(&self, client: ClientId, request: &RequestId) -> Result<&Ask, StaleAnswer> {
        let (open, _) = self.find(client, request)?;
        Ok(&self.open[open].ask)
    }

    /// Closes the ask with this client as the winner.
    pub(super) fn answer(
        &mut self,
        client: ClientId,
        request: &RequestId,
    ) -> Result<Resolved, StaleAnswer> {
        let (open, winner) = self.find(client, request)?;
        let name = self
            .clients
            .iter()
            .find(|attached| attached.follows(client, &self.open[open].ask.session_id))
            .map(|attached| attached.name.clone())
            .ok_or(StaleAnswer)?;
        let OpenAsk { ask, mut shown } = self.open.remove(open);
        shown.remove(winner);
        let answered = Answered {
            session_id: ask.session_id.clone(),
            ask: ask.key,
            client: name,
        };
        let effects = shown
            .into_iter()
            .map(|shown| Effect::Answered {
                client: shown.client,
                answered: answered.clone(),
            })
            .collect();
        Ok(Resolved { ask, effects })
    }

    /// The client responded with an error or with something unreadable. The
    /// ask stays open, and this client gets it again only after it detaches
    /// and attaches.
    pub(super) fn decline(
        &mut self,
        client: ClientId,
        request: &RequestId,
    ) -> Result<(), StaleAnswer> {
        let (open, declined) = self.find(client, request)?;
        self.open[open].shown.remove(declined);
        Ok(())
    }

    /// Closes the asks the session gave up on: one key, or all of an agent or
    /// a session.
    pub(super) fn withdraw(&mut self, gone: impl Fn(&Ask) -> bool) -> Vec<Effect> {
        self.open
            .extract_if(.., |open| gone(&open.ask))
            .flat_map(|OpenAsk { ask, shown }| {
                shown.into_iter().map(move |shown| Effect::Withdrawn {
                    client: shown.client,
                    withdrawn: Withdrawn {
                        session_id: ask.session_id.clone(),
                        ask: ask.key,
                    },
                })
            })
            .collect()
    }

    pub(super) fn has_open(&self) -> bool {
        !self.open.is_empty()
    }

    /// Where the request is in `open` and in that ask's `shown`.
    fn find(&self, client: ClientId, request: &RequestId) -> Result<(usize, usize), StaleAnswer> {
        self.open
            .iter()
            .enumerate()
            .find_map(|(index, open)| {
                let shown = open
                    .shown
                    .iter()
                    .position(|shown| shown.client == client && shown.request == *request)?;
                Some((index, shown))
            })
            .ok_or(StaleAnswer)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, HashSet};

    use makima_domain::id::{AgentId, MakimaId};
    use makima_protocol::ask::AnswerKey;
    use proptest::collection::vec;
    use proptest::prelude::{Just, Strategy, any, prop_oneof, proptest};
    use proptest::sample::Index;
    use serde_json::json;
    use test_case::test_case;

    use super::*;
    use crate::wire::asks::AskKind;

    const LAPTOP: ClientId = ClientId(1);
    const PHONE: ClientId = ClientId(2);
    const TABLET: ClientId = ClientId(3);
    const STRANGER: ClientId = ClientId(9);
    const LAPTOP_NAME: &str = "laptop";
    const PHONE_NAME: &str = "phone";
    const TABLET_NAME: &str = "tablet";
    const SESSION: &str = "session";
    const OTHER_SESSION: &str = "other session";
    const CALL: &str = "call-1";
    const TOOL: &str = "bash";
    const SCOPE: &str = "ls";
    const CLIENTS: u64 = 4;
    const MAX_STEPS: usize = 60;
    const NOT_A_SEND: &str = "expected only sends";
    const NOT_SHOWN: &str = "told a client about an ask it does not show";

    fn key() -> AnswerKey {
        AnswerKey {
            agent_id: AgentId::generate(),
            ask_id: MakimaId::generate(),
        }
    }

    fn permission() -> AskKind {
        AskKind::Permission {
            id: CALL.into(),
            tool: TOOL.into(),
            scopes: vec![SCOPE.into()],
        }
    }

    fn question() -> AskKind {
        AskKind::Question {
            id: CALL.into(),
            questions: json!([]),
        }
    }

    fn ask_in(session_id: &str, kind: AskKind) -> Ask {
        Ask {
            session_id: session_id.into(),
            key: key(),
            subagent: None,
            kind,
        }
    }

    fn new_ask() -> Ask {
        ask_in(SESSION, permission())
    }

    fn sends(effects: Vec<Effect>) -> Vec<(ClientId, RequestId, AnswerKey)> {
        effects
            .into_iter()
            .map(|effect| match effect {
                Effect::Send {
                    client,
                    request,
                    ask,
                } => (client, request, ask.key),
                Effect::Answered { .. } | Effect::Withdrawn { .. } => panic!("{NOT_A_SEND}"),
            })
            .collect()
    }

    fn laptop_and_phone() -> AskBroker {
        let mut broker = AskBroker::default();
        assert!(
            broker
                .attach(LAPTOP, SESSION, LAPTOP_NAME.into())
                .is_empty()
        );
        assert!(broker.attach(PHONE, SESSION, PHONE_NAME.into()).is_empty());
        broker
    }

    /// Opens an ask on the laptop and the phone, and returns their requests.
    fn ask_both(broker: &mut AskBroker, ask: Ask) -> (RequestId, RequestId) {
        let key = ask.key;
        let sent = sends(broker.ask(ask));
        let [
            (LAPTOP, on_laptop, laptop_key),
            (PHONE, on_phone, phone_key),
        ] = sent.as_slice()
        else {
            panic!("expected one send per client, got {sent:?}");
        };
        assert_eq!((*laptop_key, *phone_key), (key, key));
        assert_ne!(on_laptop, on_phone);
        (on_laptop.clone(), on_phone.clone())
    }

    #[test_case(permission() ; "a_permission")]
    #[test_case(question() ; "a_question")]
    #[test_case(AskKind::AuthRequired ; "auth_required")]
    fn the_first_answer_wins_and_the_others_learn_who_gave_it(kind: AskKind) {
        let mut broker = laptop_and_phone();
        broker.attach(TABLET, SESSION, TABLET_NAME.into());
        let ask = ask_in(SESSION, kind);
        let sent = sends(broker.ask(ask.clone()));
        let on_phone = &sent[1].1;

        assert_eq!(broker.asked(PHONE, on_phone), Ok(&ask));
        let resolved = broker.answer(PHONE, on_phone).unwrap();

        assert_eq!(*resolved.ask, ask);
        let told = |client| Effect::Answered {
            client,
            answered: Answered {
                session_id: SESSION.into(),
                ask: ask.key,
                client: PHONE_NAME.into(),
            },
        };
        assert_eq!(resolved.effects, [told(LAPTOP), told(TABLET)]);
        assert!(!broker.has_open());
        for (client, request, _) in &sent {
            assert_eq!(broker.answer(*client, request), Err(StaleAnswer));
        }
    }

    #[test]
    fn a_request_id_only_works_for_the_client_it_was_sent_to() {
        let mut broker = laptop_and_phone();
        let (on_laptop, on_phone) = ask_both(&mut broker, new_ask());

        assert_eq!(broker.answer(STRANGER, &on_laptop), Err(StaleAnswer));
        assert_eq!(broker.answer(LAPTOP, &on_phone), Err(StaleAnswer));
        assert_eq!(broker.decline(LAPTOP, &on_phone), Err(StaleAnswer));
        assert!(broker.answer(LAPTOP, &on_laptop).is_ok());
    }

    #[test]
    fn asks_wait_for_a_client_and_reach_it_oldest_first() {
        let mut broker = AskBroker::default();
        let asks = [new_ask(), new_ask(), new_ask()];
        for ask in &asks {
            assert!(broker.ask(ask.clone()).is_empty());
        }
        assert!(broker.has_open());

        let sent = sends(broker.attach(LAPTOP, SESSION, LAPTOP_NAME.into()));

        let keys: Vec<_> = sent.iter().map(|(_, _, key)| *key).collect();
        assert_eq!(keys, asks.each_ref().map(|ask| ask.key));
        assert!(
            broker
                .attach(LAPTOP, SESSION, LAPTOP_NAME.into())
                .is_empty()
        );
    }

    #[test]
    fn an_open_ask_is_not_sent_twice() {
        let mut broker = laptop_and_phone();
        let ask = new_ask();
        ask_both(&mut broker, ask.clone());
        assert!(broker.ask(ask).is_empty());
    }

    #[test]
    fn a_client_that_leaves_loses_its_request_but_not_the_ask() {
        let mut broker = laptop_and_phone();
        let ask = new_ask();
        let (on_laptop, on_phone) = ask_both(&mut broker, ask.clone());

        broker.detach(LAPTOP, SESSION);
        broker.detach(PHONE, SESSION);
        assert_eq!(broker.answer(LAPTOP, &on_laptop), Err(StaleAnswer));
        assert!(broker.has_open());

        let sent = sends(broker.attach(PHONE, SESSION, PHONE_NAME.into()));
        let [(PHONE, again, sent_key)] = sent.as_slice() else {
            panic!("expected the ask again, got {sent:?}");
        };
        assert_eq!(*sent_key, ask.key);
        assert_ne!(*again, on_phone);
        assert_eq!(broker.answer(PHONE, &on_phone), Err(StaleAnswer));
        assert!(broker.answer(PHONE, again).unwrap().effects.is_empty());
    }

    #[test]
    fn a_client_that_declined_is_asked_again_only_once_it_reattaches() {
        let mut broker = laptop_and_phone();
        let (on_laptop, on_phone) = ask_both(&mut broker, new_ask());

        broker.decline(LAPTOP, &on_laptop).unwrap();
        assert_eq!(broker.answer(LAPTOP, &on_laptop), Err(StaleAnswer));
        assert!(
            broker
                .attach(LAPTOP, SESSION, LAPTOP_NAME.into())
                .is_empty()
        );
        broker.decline(PHONE, &on_phone).unwrap();
        assert!(broker.has_open());

        broker.detach(LAPTOP, SESSION);
        let sent = sends(broker.attach(LAPTOP, SESSION, LAPTOP_NAME.into()));
        let resolved = broker.answer(LAPTOP, &sent[0].1).unwrap();
        assert!(resolved.effects.is_empty());
    }

    #[test_case(|ask: &Ask, gone: &Ask| ask.key == gone.key ; "one_ask")]
    #[test_case(|ask: &Ask, gone: &Ask| ask.key.agent_id == gone.key.agent_id ; "closed_agent")]
    fn a_withdrawn_ask_leaves_every_client_that_shows_it(matches: fn(&Ask, &Ask) -> bool) {
        let mut broker = laptop_and_phone();
        let (gone, kept) = (new_ask(), new_ask());
        let (on_laptop, _) = ask_both(&mut broker, gone.clone());
        ask_both(&mut broker, kept.clone());

        let effects = broker.withdraw(|ask| matches(ask, &gone));

        let told = |client| Effect::Withdrawn {
            client,
            withdrawn: Withdrawn {
                session_id: SESSION.into(),
                ask: gone.key,
            },
        };
        assert_eq!(effects, [told(LAPTOP), told(PHONE)]);
        assert_eq!(broker.answer(LAPTOP, &on_laptop), Err(StaleAnswer));
        let left = sends(broker.attach(TABLET, SESSION, TABLET_NAME.into()));
        let keys: Vec<_> = left.iter().map(|(_, _, key)| *key).collect();
        assert_eq!(keys, [kept.key]);
    }

    #[test]
    fn an_ask_reaches_only_the_clients_of_its_session() {
        let mut broker = AskBroker::default();
        broker.attach(LAPTOP, SESSION, LAPTOP_NAME.into());
        broker.attach(PHONE, OTHER_SESSION, PHONE_NAME.into());
        let (here, there) = (new_ask(), ask_in(OTHER_SESSION, question()));
        for (ask, client) in [(&here, LAPTOP), (&there, PHONE)] {
            let sent = sends(broker.ask(ask.clone()));
            let [(asked, _, _)] = sent.as_slice() else {
                panic!("expected one send, got {sent:?}");
            };
            assert_eq!(*asked, client);
        }
        let sent = sends(broker.attach(LAPTOP, OTHER_SESSION, LAPTOP_NAME.into()));
        let keys: Vec<_> = sent.iter().map(|(_, _, key)| *key).collect();
        assert_eq!(keys, [there.key]);

        broker.detach(LAPTOP, SESSION);
        assert_eq!(
            broker.answer(LAPTOP, &sent[0].1).unwrap().ask.key,
            there.key
        );
        broker.leave(PHONE);
        assert!(broker.has_open());
    }

    #[derive(Debug, Clone)]
    enum Step {
        Attach(u64),
        Detach(u64),
        Ask,
        /// Any request ever sent, so many of these are stale.
        Answer(Index),
        Decline(Index),
        Withdraw(Index),
    }

    fn steps() -> impl Strategy<Value = Vec<Step>> {
        vec(
            prop_oneof![
                (0..CLIENTS).prop_map(Step::Attach),
                (0..CLIENTS).prop_map(Step::Detach),
                Just(Step::Ask),
                any::<Index>().prop_map(Step::Answer),
                any::<Index>().prop_map(Step::Decline),
                any::<Index>().prop_map(Step::Withdraw),
            ],
            0..MAX_STEPS,
        )
    }

    /// What each attached client has on screen, going only by the effects.
    #[derive(Default)]
    struct Screens {
        shown: BTreeMap<u64, Vec<(RequestId, AnswerKey)>>,
        sent: Vec<(ClientId, RequestId)>,
    }

    impl Screens {
        fn apply(&mut self, effects: Vec<Effect>) {
            for effect in effects {
                match effect {
                    Effect::Send {
                        client,
                        request,
                        ask,
                    } => {
                        assert!(self.sent.iter().all(|(_, earlier)| *earlier != request));
                        self.sent.push((client, request.clone()));
                        self.shown
                            .get_mut(&client.0)
                            .expect(NOT_SHOWN)
                            .push((request, ask.key));
                    }
                    Effect::Answered { client, answered } => self.clear(client, answered.ask),
                    Effect::Withdrawn { client, withdrawn } => self.clear(client, withdrawn.ask),
                }
            }
        }

        fn clear(&mut self, client: ClientId, ask: AnswerKey) {
            let shown = self.shown.get_mut(&client.0).expect(NOT_SHOWN);
            let index = shown.iter().position(|(_, key)| *key == ask);
            shown.remove(index.expect(NOT_SHOWN));
        }

        fn pick(&self, index: Index) -> Option<(ClientId, RequestId, Option<AnswerKey>)> {
            if self.sent.is_empty() {
                return None;
            }
            let (client, request) = index.get(&self.sent).clone();
            let key = self.shown.get(&client.0).and_then(|shown| {
                shown
                    .iter()
                    .find_map(|(id, key)| (*id == request).then_some(*key))
            });
            Some((client, request, key))
        }
    }

    proptest! {
        #[test]
        fn every_client_shows_exactly_the_open_asks(steps in steps()) {
            let mut broker = AskBroker::default();
            let mut screens = Screens::default();
            let mut open: Vec<AnswerKey> = Vec::new();
            let mut resolved = HashSet::new();
            let mut declined = HashSet::new();
            for step in steps {
                match step {
                    Step::Attach(client) => {
                        screens.shown.entry(client).or_default();
                        screens.apply(broker.attach(
                            ClientId(client),
                            SESSION,
                            client.to_string(),
                        ));
                    }
                    Step::Detach(client) => {
                        broker.detach(ClientId(client), SESSION);
                        screens.shown.remove(&client);
                        declined.retain(|(by, _)| *by != client);
                    }
                    Step::Ask => {
                        let ask = new_ask();
                        open.push(ask.key);
                        screens.apply(broker.ask(ask));
                    }
                    Step::Answer(index) => {
                        let Some((client, request, shown)) = screens.pick(index) else {
                            continue;
                        };
                        let answer = broker.answer(client, &request);
                        assert_eq!(answer.as_ref().ok().map(|won| won.ask.key), shown);
                        if let Ok(won) = answer {
                            let key = won.ask.key;
                            assert!(resolved.insert(key));
                            open.retain(|ask| *ask != key);
                            screens.clear(client, key);
                            screens.apply(won.effects);
                        }
                    }
                    Step::Decline(index) => {
                        let Some((client, request, shown)) = screens.pick(index) else {
                            continue;
                        };
                        assert_eq!(broker.decline(client, &request).is_ok(), shown.is_some());
                        if let Some(key) = shown {
                            declined.insert((client.0, key));
                            screens.clear(client, key);
                        }
                    }
                    Step::Withdraw(index) => {
                        if open.is_empty() {
                            continue;
                        }
                        let key = open.remove(index.index(open.len()));
                        screens.apply(broker.withdraw(|ask| ask.key == key));
                    }
                }
                assert_eq!(broker.has_open(), !open.is_empty());
                for (client, shown) in &screens.shown {
                    let shown: Vec<_> = shown.iter().map(|(_, key)| *key).collect();
                    let expected: Vec<_> = open
                        .iter()
                        .copied()
                        .filter(|key| !declined.contains(&(*client, *key)))
                        .collect();
                    assert_eq!(shown, expected);
                }
            }
        }
    }
}
