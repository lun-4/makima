use std::time::Duration;

use makima_client::{Call, Cells, Time};

use crate::{
    action::Action,
    daemon::Daemon,
    effect::{Effect, Via},
    input::{Input, Start},
    known::Known,
    network::Network,
    new_thread::Form,
    out::Out,
    part::{Part, Turn},
    questions::{Answered, Asker, Questions},
    revocation::Revoking,
    stored::{DRAFTS_SLOT, Drafts, SLOT, Stored},
    thread::Threads,
    values::SaveId,
    view::View,
};

/// How long what is being sent keeps the network once the app is in the background.
const SENDING_LIMIT: Duration = Duration::from_secs(30);
/// The same for a login, which the user goes on with in a browser.
const LOGIN_LIMIT: Duration = Duration::from_mins(10);

/// A client of ukai. See the [crate] for what whoever holds it has to do.
pub struct Core {
    known: Known,
    out: Out,
    network: Network,
    daemon: Daemon,
    questions: Questions,
    new_thread: Form,
    revoking: Revoking,
    threads: Threads,
    /// As the parts know it.
    way: Result<Via, String>,
    /// As it is in its slot, or on the way there.
    saved: Option<Stored>,
    /// Slots that are to be deleted once `moving` is safe.
    old_slots: Vec<String>,
    moving: Option<SaveId>,
    /// The one that the network part waits for.
    network_save: Option<SaveId>,
    /// The screen has not drawn what it was shown last.
    is_drawing: bool,
    /// Since then the app is in the background. What the user began may go on for a while.
    hidden_since: Option<Time>,
    wake_at: Option<Time>,
}

impl Core {
    #[must_use]
    pub fn new(start: &Start) -> Self {
        let loaded = Stored::load(&start.stored);
        let (drafts, drafts_problem) = Drafts::load(&start.stored);
        let mut out = Out::default();
        for problem in loaded.problem.into_iter().chain(drafts_problem) {
            let text = format!("What this device had stored cannot be read: {problem}");
            out.notice(text, true);
        }
        let saved = (!loaded.is_moved).then(|| loaded.stored.clone());
        let mut known = Known::new(start, loaded.stored);
        known.drafts = drafts;
        known.drafts.sender = known.fresh_id(Time::default());
        Self {
            network: Network::new(start, &mut known),
            daemon: Daemon::new(),
            questions: Questions::default(),
            new_thread: Form::default(),
            revoking: Revoking::default(),
            threads: Threads::new(start),
            way: known.way.clone(),
            known,
            out,
            saved,
            old_slots: loaded.old_slots,
            moving: None,
            network_save: None,
            is_drawing: false,
            hidden_since: None,
            wake_at: None,
        }
    }

    /// What there is to do after `input`, in this order.
    pub fn handle(&mut self, now: Time, input: Input) -> Vec<Effect> {
        self.known.drafts.now = now;
        self.take(now, input);
        if self.sleeps_at().is_some_and(|at| at <= now) {
            self.fall_asleep(now);
        }
        if self.network.deadline().is_some_and(|at| at <= now) {
            let mut turn = turn_of(now, &mut self.known, &mut self.out);
            self.network.late(&mut turn);
        }
        let has_moved = self.way != self.known.way;
        self.way.clone_from(&self.known.way);
        let (mut turn, parts) = self.split(now);
        for part in parts {
            if has_moved {
                part.moved(&mut turn);
            }
            if part.deadline().is_some_and(|at| at <= now) {
                part.late(&mut turn);
            }
        }
        let mut turn = turn_of(now, &mut self.known, &mut self.out);
        self.threads.look_around(&mut turn);
        self.pass_on(now);
        self.threads.keep_sent(&mut self.known);
        self.save();
        self.known.drafts.save(&mut self.out);
        self.show();
        self.tell_deadline(now);
        self.out.take()
    }

    /// Between the parts that ask the daemon and [`Questions`], until nobody asks more.
    fn pass_on(&mut self, now: Time) {
        loop {
            let asked = self.out.take_asked();
            let answered = self.out.take_answered();
            if asked.is_empty() && answered.is_empty() {
                return;
            }
            for asked in asked {
                let mut turn = turn_of(now, &mut self.known, &mut self.out);
                self.questions.ask(&mut turn, asked);
            }
            for Answered { id, asker, answer } in answered {
                let (mut turn, parts) = self.split(now);
                for part in parts {
                    if part.answered(&mut turn, &asker, id, &answer) {
                        break;
                    }
                }
            }
        }
    }

    /// Every part, with what they have at hand.
    fn split(&mut self, now: Time) -> (Turn<'_>, [&mut dyn Part; 6]) {
        let Self {
            known,
            out,
            network,
            daemon,
            questions,
            new_thread,
            revoking,
            threads,
            ..
        } = self;
        let parts: [&mut dyn Part; 6] = [network, daemon, questions, new_thread, revoking, threads];
        (Turn { now, known, out }, parts)
    }

    fn take(&mut self, now: Time, input: Input) {
        let (mut turn, parts) = self.split(now);
        match input {
            Input::Received { stream, bytes } => {
                for part in parts {
                    if part.received(&mut turn, stream, &bytes) {
                        return;
                    }
                }
            }
            Input::Closed { stream, reason } => {
                for part in parts {
                    if part.closed(&mut turn, stream, reason.as_deref()) {
                        return;
                    }
                }
            }
            Input::Awake => {
                self.hidden_since = None;
                let mut turn = turn_of(now, &mut self.known, &mut self.out);
                self.network.awake(&mut turn);
                self.daemon.awake(&mut turn);
                self.threads.awake(&mut turn);
            }
            Input::Token(token) => {
                let mut turn = turn_of(now, &mut self.known, &mut self.out);
                turn.known.local_token = Some(token);
                self.daemon.let_in(&mut turn);
            }
            Input::Asleep => {
                // The app may be killed any time from here on.
                self.known.drafts.hurry();
                self.hidden_since.get_or_insert(now);
            }
            Input::Joined { node } => self.known.node = Some(node),
            Input::Saved { save, problem } => self.was_saved(now, save, problem),
            Input::Stored { slot, text } if slot == DRAFTS_SLOT => {
                if let Err(problem) = self.known.drafts.merge(text.as_deref()) {
                    self.out.log(format!(
                        "another tab saved drafts that cannot be read: {problem}"
                    ));
                }
                self.threads.drafts_changed(&mut self.known);
            }
            Input::Stored { slot, text } if slot == SLOT => self.follow(now, text.as_deref()),
            Input::Stored { .. } => {}
            Input::Drawn => self.is_drawing = false,
            // Its timer is gone, also when it came too early.
            Input::Tick => self.wake_at = None,
            Input::Act(action) => self.act(now, action),
            Input::LinkUp { link } => {
                let mut turn = turn_of(now, &mut self.known, &mut self.out);
                self.network.link_up(&mut turn, link);
            }
            Input::LinkPath { link, is_direct } => {
                let mut turn = turn_of(now, &mut self.known, &mut self.out);
                self.network.link_path(&mut turn, link, is_direct);
            }
            Input::LinkLost { link, reason } => {
                let mut turn = turn_of(now, &mut self.known, &mut self.out);
                self.network.link_lost(&mut turn, link, reason);
            }
        }
    }

    fn sleeps_at(&self) -> Option<Time> {
        let since = self.hidden_since?;
        let is_sending = self.threads.is_sending()
            || self.new_thread.is_starting()
            || self.questions.has_orders();
        Some(match self.threads.is_logging_in() {
            true => since.after(LOGIN_LIMIT),
            false if is_sending => since.after(SENDING_LIMIT),
            false => since,
        })
    }

    fn fall_asleep(&mut self, now: Time) {
        self.hidden_since = None;
        let mut turn = turn_of(now, &mut self.known, &mut self.out);
        turn.known.drafts.hurry();
        self.network.asleep(&mut turn);
        self.daemon.asleep(&mut turn);
        self.threads.asleep(&mut turn);
    }

    fn act(&mut self, now: Time, action: Action) {
        match action {
            Action::Ask {
                question,
                method,
                params,
            } => {
                let asker = question.map_or(Asker::Nobody, Asker::Screen);
                self.out.ask(asker, Call::new(&method, &params));
            }
            Action::Enroll { ticket, name, key } => {
                let mut turn = turn_of(now, &mut self.known, &mut self.out);
                if self.network.enroll(&mut turn, &ticket, &name, key) {
                    self.forget(now);
                }
            }
            Action::Rename { name } => {
                let mut turn = turn_of(now, &mut self.known, &mut self.out);
                self.network.rename(&mut turn, &name);
            }
            Action::Forget => {
                let mut turn = turn_of(now, &mut self.known, &mut self.out);
                self.network.begin_anew(&mut turn, Stored::default());
                turn.known.must_save = true;
                self.forget(now);
            }
            Action::Revoke(act) => {
                let mut turn = turn_of(now, &mut self.known, &mut self.out);
                self.revoking.act(&mut turn, act);
            }
            Action::NewThread(act) => {
                let mut turn = turn_of(now, &mut self.known, &mut self.out);
                self.new_thread.act(&mut turn, act);
            }
            Action::Open { thread } => {
                let mut turn = turn_of(now, &mut self.known, &mut self.out);
                self.threads.open(&mut turn, thread);
            }
            Action::Appear { appearance } => {
                let mut turn = turn_of(now, &mut self.known, &mut self.out);
                self.threads.appear(&mut turn, appearance);
            }
            Action::Resize { width, height } => {
                let mut turn = turn_of(now, &mut self.known, &mut self.out);
                self.threads.resize(&mut turn, Cells { width, height });
            }
            Action::Leave { thread } => {
                let mut turn = turn_of(now, &mut self.known, &mut self.out);
                self.threads.leave(&mut turn, &thread);
            }
            Action::Thread { thread, act } => {
                let mut turn = turn_of(now, &mut self.known, &mut self.out);
                self.threads.act(&mut turn, &thread, act);
            }
        }
    }

    /// Another core of this device wrote what the device is, or deleted it. One that is no device
    /// follows nobody: what it hears may have been written before the other one knew.
    fn follow(&mut self, now: Time, text: Option<&str>) {
        let ours = &mut self.known.stored;
        if *ours == Stored::default() {
            return;
        }
        let theirs = match text.map(Stored::read).transpose() {
            Ok(theirs) => theirs,
            Err(problem) => {
                let text = format!("another tab saved something that cannot be read: {problem}");
                return self.out.log(text);
            }
        };
        match theirs {
            Some(theirs) if ours.is_same_device(&theirs) => {
                ours.follow(theirs);
                self.saved = Some(ours.clone());
            }
            Some(_) if ours.device.is_none() => {}
            theirs => {
                // Without any, what this core may have written since is deleted again.
                if theirs.is_some() {
                    self.saved.clone_from(&theirs);
                }
                let mut turn = turn_of(now, &mut self.known, &mut self.out);
                self.network
                    .begin_anew(&mut turn, theirs.unwrap_or_default());
                self.let_go(now);
            }
        }
    }

    fn forget(&mut self, now: Time) {
        self.known.drafts.forget();
        self.let_go(now);
    }

    /// Of all that came from a daemon.
    fn let_go(&mut self, now: Time) {
        let (mut turn, parts) = self.split(now);
        for part in parts {
            part.forgot(&mut turn);
        }
    }

    /// Whatever the parts changed goes out once.
    fn save(&mut self) {
        let is_awaited = std::mem::take(&mut self.known.must_save);
        let stored = &self.known.stored;
        if !is_awaited && self.saved.as_ref() == Some(stored) {
            return;
        }
        let has_any = *stored != Stored::default();
        let save = self.out.save(SLOT, has_any.then(|| stored.text()));
        self.saved = Some(stored.clone());
        if is_awaited {
            self.network_save = Some(save);
        }
        if !self.old_slots.is_empty() {
            self.moving = Some(save);
        }
    }

    fn was_saved(&mut self, now: Time, save: SaveId, problem: Option<String>) {
        if self
            .network_save
            .take_if(|awaited| *awaited == save)
            .is_some()
        {
            let mut turn = turn_of(now, &mut self.known, &mut self.out);
            self.network.saved(&mut turn, problem.as_deref());
        }
        if let Some(problem) = problem {
            let text = format!("What this device knows was not stored: {problem}");
            return self.out.notice(text, true);
        }
        if self.moving.take_if(|moving| *moving == save).is_some() {
            for slot in std::mem::take(&mut self.old_slots) {
                self.out.save(&slot, None);
            }
        }
    }

    fn show(&mut self) {
        if self.is_drawing {
            return;
        }
        let mut views = Vec::new();
        self.network.show(&self.known, &mut views);
        self.daemon.show(&self.known, &mut views);
        self.questions.show(&self.known, &mut views);
        self.new_thread.show(&self.known, &mut views);
        self.revoking.show(&self.known, &mut views);
        self.threads.show(&self.known, &mut views);
        views.extend(self.out.take_notices().into_iter().map(View::Notice));
        if !views.is_empty() {
            self.is_drawing = true;
            self.out.push(Effect::Show(views));
        }
    }

    fn tell_deadline(&mut self, now: Time) {
        let sleeps_at = self.sleeps_at().map(|at| at.max(now));
        let (turn, parts) = self.split(now);
        let of_drafts = turn.known.drafts.deadline();
        let of_parts = parts.into_iter().filter_map(|part| part.deadline());
        let next = of_parts.chain(of_drafts).chain(sleeps_at).min();
        if self.wake_at != next {
            self.wake_at = next;
            self.out.push(Effect::WakeAt(next));
        }
    }
}

fn turn_of<'a>(now: Time, known: &'a mut Known, out: &'a mut Out) -> Turn<'a> {
    Turn { now, known, out }
}

#[cfg(test)]
mod tests {
    use makima_client::NOT_CONNECTED;
    use makima_protocol::rpc::METHOD_NOT_FOUND;
    use serde_json::{Value, json};
    use test_case::test_case;
    use ukai_protocol::{PROTOCOL_VERSION, REFUSED_CODE, Refusal};

    use super::*;
    use crate::{
        effect::Failed,
        questions::BROKEN,
        replay::Replay,
        values::{LinkId, StreamId},
        view::Contact,
        wire::{LIST_NODES, LIST_PROJECTS, LIST_THREADS},
    };
    use makima_client::QuestionId;

    const MAIN: StreamId = StreamId(1);
    const SECOND: StreamId = StreamId(2);
    const CODE: &str = "c0de";
    const TOKEN: &str = "a token";
    const OLD_TOKEN_SLOT: &str = "ukai.token";
    const LIST_COMMANDS: &str = "_ukai/commands/list";
    const QUESTION: QuestionId = QuestionId(7);

    fn served(text: &str, token: Option<&str>) -> Start {
        let mut start = Replay::start(text);
        start.is_served = true;
        let token = token.map(|token| (OLD_TOKEN_SLOT.to_owned(), token.to_owned()));
        start.stored.extend(token);
        start
    }

    /// The daemon may come long after the client that reads its token.
    #[test_case(false ; "that_waits")]
    #[test_case(true ; "that_was_refused")]
    fn a_local_client_is_let_in_at_once_and_stores_no_token(was_refused: bool) {
        let mut replay = Replay::new(served("", None));
        replay.give(Input::Awake);
        if was_refused {
            replay.says(MAIN, &refusal());
        } else {
            let (stream, reason) = (MAIN, None);
            replay.give(Input::Closed { stream, reason });
        }
        let effects = replay.give(Input::Token(TOKEN.to_owned()));
        assert_eq!(Replay::opened(&effects), [SECOND]);
        let hello = &Replay::written(&effects, SECOND)[0];
        assert_eq!(hello["params"]["token"], TOKEN);
        let effects = replay.says(SECOND, &welcome(None));
        assert!(Replay::saves(&effects).is_empty());
    }

    fn answer(id: u64, result: Value) -> Value {
        json!({ "jsonrpc": "2.0", "id": id, "result": result })
    }

    fn welcome(token: Option<&str>) -> Value {
        let mut welcome =
            json!({ "protocol_version": PROTOCOL_VERSION, "makima_version": "", "node": "desk" });
        if let Some(token) = token {
            welcome["device_token"] = token.into();
        }
        answer(1, welcome)
    }

    fn refusal() -> Value {
        let error = json!({ "code": REFUSED_CODE, "message": Refusal::WrongToken.to_string() });
        json!({ "jsonrpc": "2.0", "id": 1, "error": error })
    }

    fn nodes(names: &[&str]) -> Value {
        let node = |name: &&str| json!({ "id": name, "name": name, "online": true, "this": *name == "desk" });
        names.iter().map(node).collect()
    }

    /// What the daemon says to the first question for each list.
    fn lists(names: &[&str]) -> [Value; 3] {
        [nodes(names), json!([]), json!([])]
    }

    fn contact(effects: &[Effect]) -> Option<Contact> {
        Replay::views(effects)
            .into_iter()
            .find_map(|view| match view {
                View::Contact(contact) => Some(contact),
                _ => None,
            })
    }

    fn machines(effects: &[Effect]) -> Option<Vec<String>> {
        Replay::views(effects)
            .into_iter()
            .find_map(|view| match view {
                View::Machines(machines) => Some(machines.into_iter().map(|it| it.name).collect()),
                _ => None,
            })
    }

    fn connected() -> Replay {
        let mut replay = Replay::new(served("", Some(TOKEN)));
        replay.give(Input::Awake);
        replay.give(Input::Drawn);
        replay.says(MAIN, &welcome(None));
        for (id, list) in (2..).zip(lists(&["desk"])) {
            replay.says(MAIN, &answer(id, list));
            replay.give(Input::Drawn);
        }
        replay
    }

    #[test]
    fn a_page_says_hello_and_shows_the_machines() {
        let mut replay = Replay::new(served("", Some(TOKEN)));
        let effects = replay.give(Input::Awake);
        let via = Via::Daemon;
        assert_eq!(effects[0], Effect::Open { stream: MAIN, via });
        let hello = &Replay::written(&effects, MAIN)[0];
        assert_eq!(hello["params"]["token"], TOKEN);
        assert_eq!(contact(&effects), Some(Contact::Connecting));

        let effects = replay.says(MAIN, &welcome(None));
        let asked = Replay::written(&effects, MAIN);
        let methods: Vec<&Value> = asked.iter().map(|asked| &asked["method"]).collect();
        assert_eq!(methods, [LIST_NODES, LIST_PROJECTS, LIST_THREADS]);

        // The screen is still busy with what came first.
        for (id, list) in (2..).zip(lists(&["desk", "laptop"])) {
            let effects = replay.says(MAIN, &answer(id, list));
            assert_eq!(Replay::views(&effects), []);
        }
        let effects = replay.give(Input::Drawn);
        assert!(matches!(
            contact(&effects),
            Some(Contact::Connected { machine, .. }) if machine == "desk"
        ));
        assert_eq!(machines(&effects).unwrap(), ["desk", "laptop"]);
        replay.assert_same_again();
    }

    #[test]
    fn a_change_that_comes_while_a_list_is_asked_for_is_seen() {
        let mut replay = connected();
        let changed = json!({ "jsonrpc": "2.0", "method": "_ukai/event", "params": { "type": "threads_changed" } });
        let asked = Replay::written(&replay.says(MAIN, &changed), MAIN);
        let methods: Vec<&Value> = asked.iter().map(|asked| &asked["method"]).collect();
        assert_eq!(methods, [LIST_THREADS, LIST_PROJECTS]);
        assert!(Replay::written(&replay.says(MAIN, &changed), MAIN).is_empty());
        let effects = replay.says(MAIN, &answer(5, json!([])));
        assert_eq!(Replay::written(&effects, MAIN).len(), 1);
    }

    #[test]
    fn a_request_that_nobody_here_knows_is_refused() {
        let asked = json!({ "jsonrpc": "2.0", "id": "a", "method": "from_the_future" });
        let refused = &Replay::written(&connected().says(MAIN, &asked), MAIN)[0];
        assert_eq!(refused["id"], "a");
        assert_eq!(refused["error"]["code"], METHOD_NOT_FOUND);
    }

    #[test]
    fn a_list_that_fails_changes_nothing_that_is_shown() {
        let mut replay = connected();
        replay.give(Input::Awake);
        let error = json!({ "code": 1, "message": BROKEN });
        let failed = json!({ "jsonrpc": "2.0", "id": 5, "error": error });
        let effects = replay.says(MAIN, &failed);
        assert_eq!(Replay::views(&effects), []);
        assert!(!effects.contains(&Effect::Close { stream: MAIN }));
        assert!(Replay::written(&replay.give(Input::Awake), MAIN).len() == 1);
    }

    #[test]
    fn a_lost_connection_comes_back_after_its_pause() {
        let mut replay = connected();
        let since = replay.now();
        let closed = |stream| Input::Closed {
            stream,
            reason: None,
        };
        let effects = replay.give(closed(MAIN));
        let reason = BROKEN.to_owned();
        assert_eq!(contact(&effects), Some(Contact::Lost { since, reason }));
        assert!(effects.contains(&Effect::WakeAt(Some(Time(since.0 + 250)))));
        let too_early = replay.give(Input::Tick);
        assert_eq!(too_early, [Effect::WakeAt(Some(Time(since.0 + 250)))]);
        replay.wait(250);
        assert_eq!(Replay::opened(&replay.give(Input::Tick)), [SECOND]);
        // What is said about a stream that is gone counts for nothing.
        assert!(replay.give(closed(MAIN)).is_empty());
        let effects = replay.give(closed(SECOND));
        assert!(effects.contains(&Effect::WakeAt(Some(Time(replay.now().0 + 500)))));
        replay.assert_same_again();
    }

    #[test]
    fn a_connection_that_only_looks_alive_is_given_up() {
        let mut replay = connected();
        replay.give(Input::Awake);
        replay.wait(4_000);
        let effects = replay.give(Input::Tick);
        assert!(effects.contains(&Effect::Close { stream: MAIN }));
        assert!(matches!(
            contact(&effects),
            Some(Contact::Lost { reason, .. }) if reason == "desk does not answer"
        ));
    }

    #[test]
    fn a_code_becomes_a_token_that_is_stored() {
        let mut replay = Replay::new(served(&format!("login={CODE}"), None));
        let effects = replay.give(Input::Awake);
        let hello = &Replay::written(&effects, MAIN)[0];
        assert_eq!(hello["params"]["token"], CODE);
        let effects = replay.says(MAIN, &welcome(Some(TOKEN)));
        let (_, slot, text) = Replay::saves(&effects)[0].clone();
        let mut again = Replay::start("");
        again.is_served = true;
        again.stored.insert(slot, text.unwrap());
        let effects = Replay::new(again).give(Input::Awake);
        let hello = &Replay::written(&effects, MAIN)[0];
        assert_eq!(hello["params"]["token"], TOKEN);
    }

    #[test_case("login=c0de", Some(TOKEN), true ; "a_used_code_leaves_the_token")]
    #[test_case("", Some(TOKEN), false ; "a_wrong_token_is_the_end")]
    fn whoever_is_turned_away(text: &str, token: Option<&str>, tries_again: bool) {
        let mut replay = Replay::new(served(text, token));
        replay.give(Input::Awake);
        replay.give(Input::Drawn);
        let effects = replay.says(MAIN, &refusal());
        assert_eq!(!Replay::opened(&effects).is_empty(), tries_again);
        let is_refused = matches!(contact(&effects), Some(Contact::Refused { .. }));
        assert_eq!(is_refused, !tries_again);
    }

    /// A tab that saves before it hears that the other one forgot everything.
    #[test]
    fn no_tab_brings_back_what_another_one_forgot() {
        let text = json!({ "token": TOKEN }).to_string();
        let mut start = served("", None);
        start.stored.insert(SLOT.to_owned(), text);
        let tab = || Replay::new(start.clone());
        let (mut one, mut other) = (tab(), tab());
        let saved = |effects: &[Effect]| {
            let saves = Replay::saves(effects).into_iter();
            let mut texts = saves.filter(|(_, slot, _)| slot == SLOT);
            texts.next().map(|(_, _, text)| text)
        };
        let stored = |text| Input::Stored {
            slot: SLOT.to_owned(),
            text,
        };
        let forgets = one.give(Input::Act(Action::Forget));
        assert_eq!(saved(&forgets), Some(None));
        let name = "my browser".to_owned();
        let late = saved(&other.give(Input::Act(Action::Rename { name })));
        let late = late.unwrap();
        assert!(late.is_some());
        assert_eq!(saved(&one.give(stored(late))), None);
        assert_eq!(saved(&other.give(stored(None))), Some(None));
        assert_eq!(saved(&one.give(stored(None))), None);
        for mut tab in [one, other] {
            assert_eq!(Replay::opened(&tab.give(Input::Awake)), []);
        }
    }

    /// Neither of them answers, so they do not go on forever.
    #[test]
    fn a_tab_has_the_name_and_the_token_that_another_one_saved() {
        const NAME: &str = "my browser";
        let mut replay = connected();
        let text = json!({ "version": 2, "name": NAME, "token": CODE }).to_string();
        let slot = SLOT.to_owned();
        let effects = replay.give(Input::Stored {
            slot,
            text: Some(text),
        });
        assert!(Replay::saves(&effects).is_empty());
        assert!(Replay::views(&effects).contains(&View::Name(NAME.to_owned())));
        replay.give(Input::Asleep);
        let effects = replay.give(Input::Awake);
        let stream = Replay::opened(&effects)[0];
        let hello = &Replay::written(&effects, stream)[0];
        assert_eq!(hello["params"]["token"], CODE);
    }

    #[test]
    fn old_slots_go_only_once_the_new_one_is_safe() {
        let mut replay = Replay::new(served("", Some(TOKEN)));
        let effects = replay.give(Input::Awake);
        let saves = Replay::saves(&effects);
        let [(save, slot, Some(_))] = saves.as_slice() else {
            panic!("{saves:?}");
        };
        assert_eq!(slot, SLOT);
        let effects = replay.give(Input::Saved {
            save: *save,
            problem: None,
        });
        let saves = Replay::saves(&effects);
        assert!(matches!(saves.as_slice(), [(_, slot, None)] if slot == OLD_TOKEN_SLOT));
    }

    #[test]
    fn everything_follows_the_way() {
        let mut core = Core::new(&served("", Some(TOKEN)));
        core.handle(Time::default(), Input::Awake);
        core.handle(Time::default(), ask());
        core.known.way = Err(BROKEN.to_owned());
        let effects = core.handle(Time::default(), Input::Drawn);
        assert!(matches!(contact(&effects), Some(Contact::Lost { .. })));
        assert!(effects.contains(&Effect::Answer {
            question: QUESTION,
            answer: Err(Failed::undone(BROKEN)),
        }));
        core.known.way = Ok(Via::Link(LinkId(1)));
        let effects = core.handle(Time::default(), Input::Drawn);
        assert_eq!(Replay::opened(&effects).len(), 1);
    }

    fn ask() -> Input {
        Input::Act(Action::Ask {
            question: Some(QUESTION),
            method: LIST_COMMANDS.to_owned(),
            params: serde_json::from_str("{\n}").unwrap(),
        })
    }

    #[test_case(answer(2, json!([])), Ok("[]") ; "with_an_answer")]
    #[test_case(json!({ "jsonrpc": "2.0", "id": 2, "error": { "code": 1, "message": BROKEN } }), Err(BROKEN) ; "with_a_failure")]
    fn a_question_has_a_connection_of_its_own(said: Value, expected: Result<&str, &str>) {
        let mut replay = connected();
        assert_eq!(Replay::opened(&replay.give(ask())), [SECOND]);
        let asked = Replay::written(&replay.says(SECOND, &welcome(None)), SECOND);
        assert_eq!(asked[0]["method"], LIST_COMMANDS);
        let effects = replay.says(SECOND, &said);
        let answered = effects.iter().find_map(|effect| match effect {
            Effect::Answer { question, answer } => Some((*question, answer.clone())),
            _ => None,
        });
        let (question, answered) = answered.unwrap();
        assert_eq!(question, QUESTION);
        let answered = answered
            .as_ref()
            .map(|it| it.text())
            .map_err(|it| it.text.as_str());
        assert_eq!(answered, expected);
        assert!(effects.contains(&Effect::Close { stream: SECOND }));
    }

    /// The daemon may have done it before the connection closed.
    #[test]
    fn a_question_whose_connection_closes_after_it_went_out_may_have_been_done() {
        const CLOSED: &str = "the daemon closed the connection";
        let mut replay = connected();
        assert_eq!(Replay::opened(&replay.give(ask())), [SECOND]);
        let asked = Replay::written(&replay.says(SECOND, &welcome(None)), SECOND);
        assert_eq!(asked[0]["method"], LIST_COMMANDS);
        let reason = Some(CLOSED.to_owned());
        let effects = replay.give(Input::Closed {
            stream: SECOND,
            reason,
        });
        let failed = Failed {
            text: CLOSED.to_owned(),
            may_be_done: true,
        };
        let answer = Err(failed);
        let expected = Effect::Answer {
            question: QUESTION,
            answer,
        };
        assert!(effects.contains(&expected), "{effects:?}");
    }

    #[test]
    fn a_question_without_a_way_is_answered_at_once() {
        let answer = Err(Failed::undone(NOT_CONNECTED));
        let expected = Effect::Answer {
            question: QUESTION,
            answer,
        };
        assert!(
            Replay::new(Replay::start(""))
                .give(ask())
                .contains(&expected)
        );
    }
}
