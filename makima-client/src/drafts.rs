//! Drafts that the session keeps, where every client of it finds them: one for each agent, with its
//! pictures. A draft is what left the field and nobody else is known to have, and behind it what is in
//! the field. So a client may end at any moment, and the next one has what was not sent.
//!
//! ```text
//! found --> written here --> has arrived --> whatever is there later is newer
//!             ^     \-- link lost --> may be lost --+
//!             +--------- written once more ---------+
//! ```
//!
//! - Another client may write a draft for the same agent. This one compares with what it kept last, and
//!   not with the session: whoever types nothing leaves the draft of the other one alone.
//! - Nothing is written before the session is [shown](Drafts::show), as nobody typed the empty field
//!   that is there until then.
//! - The holder has the fields, and brings what is to be [written](NewDraft) to the session.

use std::{
    collections::{BTreeMap, BTreeSet},
    iter, mem,
};

use makima_domain::id::{AgentId, MakimaId};

const LINE_BREAK: char = '\n';

/// Whose draft it is: `None` for the main agent.
pub type Chat = Option<AgentId>;

/// Where a text is that is not in its field.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Whereabouts {
    /// Only this client knows of it.
    Here,
    /// The worker has it, and may have taken it. As a draft it would be sent twice.
    WithWorker,
    /// It comes back from the queue of the worker, so soon it may be nowhere else.
    ComesBack,
}

/// What left the field, or is on its way back.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Departed<P> {
    pub chat: Chat,
    pub text: String,
    pub pictures: Vec<P>,
    pub whereabouts: Whereabouts,
}

impl<P> Departed<P> {
    fn is_draft_of(&self, chat: Chat) -> bool {
        self.chat == chat && self.whereabouts != Whereabouts::WithWorker
    }
}

/// The session is to have this draft.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NewDraft<P> {
    /// It stays the same for all drafts of this client for one agent.
    pub id: MakimaId,
    pub text: String,
    /// `None` for those that were written under this id last.
    pub pictures: Option<Vec<P>>,
}

/// The draft for one agent, as this client wrote it last or found it.
struct Kept<P> {
    text: String,
    pictures: Vec<P>,
    /// Since this client wrote it. What it only found is of somebody else.
    own: Option<MakimaId>,
    /// The session had it since. Whatever is there later is newer.
    has_arrived: bool,
    may_be_lost: bool,
    /// The worker has the pictures under that id. Another worker does not know them.
    has_given_pictures: bool,
}

impl<P> Default for Kept<P> {
    fn default() -> Self {
        Self::found(String::new(), Vec::new())
    }
}

impl<P> Kept<P> {
    fn found(text: String, pictures: Vec<P>) -> Self {
        Self {
            text,
            pictures,
            own: None,
            has_arrived: false,
            may_be_lost: false,
            has_given_pictures: false,
        }
    }

    /// Tells by the text and the number of pictures: the session does not say which client a draft
    /// is of.
    fn is(&self, (text, pictures): (&str, usize)) -> bool {
        text == self.text && pictures == self.pictures.len()
    }
}

/// The drafts of one client of a session.
pub struct Drafts<P> {
    is_shown: bool,
    kept: BTreeMap<Chat, Kept<P>>,
    /// In the order they left.
    departed: Vec<Departed<P>>,
}

impl<P> Default for Drafts<P> {
    /// Of a session that nobody wrote a draft in yet.
    fn default() -> Self {
        Self {
            is_shown: true,
            kept: BTreeMap::new(),
            departed: Vec::new(),
        }
    }
}

impl<P: Clone + PartialEq> Drafts<P> {
    /// The session is open and not on screen yet, so what is in the fields is no draft.
    pub fn hide(&mut self) {
        self.is_shown = false;
    }

    pub fn show(&mut self) {
        self.is_shown = true;
    }

    #[must_use]
    pub fn is_shown(&self) -> bool {
        self.is_shown
    }

    /// The session has this draft for an agent, which goes into the field.
    pub fn found(&mut self, chat: Chat, text: String, pictures: Vec<P>) {
        self.kept.insert(chat, Kept::found(text, pictures));
    }

    /// The agent went back to this prompt, and the worker made it the draft of this client.
    pub fn went_back(&mut self, chat: Chat, prompt: String, id: MakimaId) {
        let kept = Kept {
            own: Some(id),
            has_arrived: true,
            ..Kept::found(prompt, Vec::new())
        };
        self.kept.insert(chat, kept);
    }

    /// The lines of the draft with these in the field.
    fn lines<'a, 'field: 'a>(
        &'a self,
        chat: Chat,
        field: impl Iterator<Item = &'field str> + Clone,
    ) -> impl Iterator<Item = &'a str> + Clone {
        let unsent = self.unsent(chat);
        let is_empty = field.clone().eq(iter::once(""));
        let has_field = !is_empty || unsent.clone().next().is_none();
        let field = has_field.then_some(field).into_iter().flatten();
        let unsent = unsent.flat_map(|departed| departed.text.split(LINE_BREAK));
        unsent.chain(field.map(|line| -> &'a str { line }))
    }

    /// Whether the session was given this text already.
    pub fn has_text<'a>(&self, chat: Chat, field: impl Iterator<Item = &'a str> + Clone) -> bool {
        let kept = self.kept.get(&chat);
        let text = kept.map_or("", |kept| &kept.text);
        !kept.is_some_and(|kept| kept.may_be_lost)
            && text.split(LINE_BREAK).eq(self.lines(chat, field))
    }

    /// What is to be written, if the session was not given it yet. `field` has the lines in the
    /// field.
    ///
    /// The session keeps every draft that it ever had, and pictures are large. So one that was only
    /// added to the field is written when `gives_added` says so, as when its client leaves, or else
    /// with the first draft and with whatever has to write them all again.
    pub fn keep<'a>(
        &mut self,
        chat: Chat,
        field: impl Iterator<Item = &'a str> + Clone,
        pictures: impl Iterator<Item = &'a P> + Clone,
        gives_added: bool,
        fresh_id: impl FnOnce() -> MakimaId,
    ) -> Option<NewDraft<P>>
    where
        P: 'a,
    {
        if !self.is_shown {
            return None;
        }
        let nothing = Kept::default();
        let kept = self.kept.get(&chat).unwrap_or(&nothing);
        let lines = self.lines(chat, field);
        let unsent = self.unsent(chat).flat_map(|departed| &departed.pictures);
        let pictures = unsent.chain(pictures.map(|picture| -> &P { picture }));
        let mut left_field = self.unsent(chat).flat_map(|departed| &departed.pictures);
        let has_new_departed = left_field.any(|picture| !kept.pictures.contains(picture));
        drop(left_field);
        // One that was sent or taken out must not be sent with the draft.
        let is_gone = |known: &P| !pictures.clone().any(|picture| picture == known);
        let changes_pictures = !pictures.clone().eq(&kept.pictures)
            && (gives_added || has_new_departed || kept.pictures.iter().any(is_gone));
        let has_text = kept.text.split(LINE_BREAK).eq(lines.clone());
        if !changes_pictures && !kept.may_be_lost && has_text {
            return None;
        }
        // Another client may have put its draft there since this one looked.
        let gives_pictures = changes_pictures || kept.may_be_lost || !kept.has_given_pictures;
        let text = lines.collect::<Vec<_>>().join("\n");
        let given: Option<Vec<P>> = gives_pictures.then(move || pictures.cloned().collect());
        let pictures = given.clone().unwrap_or_else(|| kept.pictures.clone());
        let id = kept.own.unwrap_or_else(fresh_id);
        let new = NewDraft {
            id,
            text: text.clone(),
            pictures: given,
        };
        let kept = Kept {
            text,
            pictures,
            own: Some(id),
            has_arrived: false,
            may_be_lost: false,
            has_given_pictures: true,
        };
        self.kept.insert(chat, kept);
        Some(new)
    }

    /// Looks whether what this client wrote last is in the session by now. `there` has the text of
    /// its draft for an agent, and the number of pictures.
    pub fn follow<'a>(&mut self, there: impl Fn(Chat) -> (&'a str, usize)) {
        for (chat, kept) in &mut self.kept {
            kept.has_arrived |= kept.is(there(*chat));
        }
    }

    /// What this client wrote last may have got lost with the link, unless it was seen there.
    pub fn doubt(&mut self) {
        for kept in self.kept.values_mut() {
            kept.may_be_lost = kept.own.is_some() && !kept.has_arrived;
        }
    }

    /// The agents whose drafts have to be written again.
    #[must_use]
    pub fn doubted(&self) -> Vec<Chat> {
        let doubted = self.kept.iter().filter(|(_, kept)| kept.may_be_lost);
        doubted.map(|(chat, _)| *chat).collect()
    }

    /// Whether the session was not seen to have what is in the field.
    pub fn is_unsaved(&self, chat: Chat, text: &str, pictures: &[P]) -> bool {
        match self.kept.get(&chat) {
            None => !(text.is_empty() && pictures.is_empty()),
            Some(kept) => {
                (kept.own.is_some() && !kept.has_arrived)
                    || text != kept.text
                    || pictures != kept.pictures
            }
        }
    }

    /// Whether this client wrote the last draft that it knows of.
    #[must_use]
    pub fn is_own(&self, chat: Chat) -> bool {
        self.kept.get(&chat).is_some_and(|kept| kept.own.is_some())
    }

    /// Whether another client wrote over the draft of this one. `there` is as in [`Self::follow`].
    #[must_use]
    pub fn is_replaced(&self, chat: Chat, there: (&str, usize)) -> bool {
        let kept = self.kept.get(&chat);
        kept.is_some_and(|kept| kept.own.is_some() && kept.has_arrived && !kept.is(there))
    }

    /// Goes on with the drafts of a client whose worker is gone, but for the one of the main agent.
    pub fn go_on_from(&mut self, other: &mut Self) {
        other.doubt();
        let mut kept = mem::take(&mut other.kept);
        other.kept.extend(kept.remove_entry(&None));
        for kept in kept.values_mut() {
            kept.has_given_pictures = false;
        }
        self.kept.append(&mut kept);
    }

    // What is not in its field

    /// All that is on its way now, the oldest first. Gives the agents whose drafts are others by
    /// that.
    pub fn depart(&mut self, departed: Vec<Departed<P>>) -> BTreeSet<Chat> {
        let before = mem::replace(&mut self.departed, departed);
        let of = |all: &[Departed<P>], chat: Chat| -> Vec<Departed<P>> {
            all.iter()
                .filter(|it| it.is_draft_of(chat))
                .cloned()
                .collect()
        };
        let chats = before.iter().chain(&self.departed).map(|it| it.chat);
        let chats: BTreeSet<Chat> = chats.collect();
        let is_another = |chat: &Chat| of(&before, *chat) != of(&self.departed, *chat);
        chats.into_iter().filter(is_another).collect()
    }

    /// The oldest first.
    #[must_use]
    pub fn departed(&self) -> &[Departed<P>] {
        &self.departed
    }

    fn unsent(&self, chat: Chat) -> impl Iterator<Item = &Departed<P>> + Clone {
        let departed = self.departed.iter();
        departed.filter(move |it| it.is_draft_of(chat))
    }
}

#[cfg(test)]
mod tests {
    use makima_domain::id::RANDOM_BYTES;
    use proptest::{collection::vec, prelude::*};

    use super::*;
    use crate::drafts::Whereabouts::{ComesBack, Here, WithWorker};

    const CHATS: usize = 2;
    const MOST_STEPS: usize = 60;
    const TEXT: &str = "typed";
    const LATER: &str = "typed since";
    const THEIRS: &str = "of another client";
    const PICTURE: &str = "a picture";

    fn id(number: u64) -> MakimaId {
        MakimaId::from_parts(number, &[0; RANDOM_BYTES])
    }

    fn chat(number: usize) -> Chat {
        (number > 0).then(|| id(number as u64).to_string().parse().unwrap())
    }

    #[derive(Clone, Debug, Default, PartialEq)]
    struct Draft {
        text: String,
        pictures: Vec<String>,
    }

    impl Draft {
        fn is_empty(&self) -> bool {
            self.text.is_empty() && self.pictures.is_empty()
        }

        /// Puts this one before what is in the field.
        fn before(self, field: &mut Self) {
            let since = mem::replace(field, self);
            if !field.text.is_empty() && !since.text.is_empty() {
                field.text.push(LINE_BREAK);
            }
            field.text += &since.text;
            field.pictures.extend(since.pictures);
        }

        fn names(&self) -> impl Iterator<Item = &str> {
            let words = self.text.split_whitespace();
            words.chain(self.pictures.iter().map(String::as_str))
        }
    }

    #[derive(Clone, Debug)]
    enum Step {
        Write(usize),
        Attach(usize),
        Send(usize),
        /// What only this client knew of goes to the worker.
        Deliver(prop::sample::Index),
        /// The worker says what became of something.
        Answer(prop::sample::Index, bool),
        /// Something is to come back from the queue, if it is still there.
        TakeBack(usize, prop::sample::Index, bool),
        OtherWrites(usize),
        /// Whether the worker has what was on its way to it.
        Cut(bool),
        Connect,
        /// The client is killed, and somebody begins another one.
        Die,
    }

    fn step() -> impl Strategy<Value = Step> {
        let index = any::<prop::sample::Index>;
        prop_oneof![
            4 => (0..CHATS).prop_map(Step::Write),
            2 => (0..CHATS).prop_map(Step::Attach),
            4 => (0..CHATS).prop_map(Step::Send),
            3 => index().prop_map(Step::Deliver),
            3 => (index(), any::<bool>()).prop_map(|(at, takes)| Step::Answer(at, takes)),
            2 => (0..CHATS, index(), any::<bool>())
                .prop_map(|(chat, at, is_there)| Step::TakeBack(chat, at, is_there)),
            1 => (0..CHATS).prop_map(Step::OtherWrites),
            1 => any::<bool>().prop_map(Step::Cut),
            2 => Just(Step::Connect),
            2 => Just(Step::Die),
        ]
    }

    /// A session with one client that this is about, and another one that writes drafts too.
    #[derive(Default)]
    struct World {
        drafts: Drafts<String>,
        fields: [Draft; CHATS],
        /// The flag says whether the worker let go of what comes back.
        waiting: Vec<(Departed<String>, usize, bool)>,
        /// What the session keeps, and whether it is of the other client.
        there: [(Draft, bool); CHATS],
        /// By the id of the draft.
        given: BTreeMap<MakimaId, Vec<String>>,
        /// What the agents got.
        taken: Vec<Draft>,
        is_cut: bool,
        named: u64,
        names: BTreeSet<String>,
        /// Nobody can know whether an agent got these.
        doubtful: BTreeSet<String>,
    }

    impl World {
        fn name(&mut self, kind: &str) -> String {
            self.named += 1;
            format!("{kind}{}", self.named)
        }

        fn write(&mut self, chat: usize) {
            let word = self.name("word");
            let text = &mut self.fields[chat].text;
            text.push_str(if text.is_empty() { "" } else { " " });
            text.push_str(&word);
            self.names.insert(word);
        }

        fn attach(&mut self, chat: usize) {
            let picture = self.name("picture");
            self.fields[chat].pictures.push(picture.clone());
            self.names.insert(picture);
        }

        fn depart(&mut self, chat_at: usize, draft: Draft, whereabouts: Whereabouts, is_out: bool) {
            let departed = Departed {
                chat: chat(chat_at),
                text: draft.text,
                pictures: draft.pictures,
                whereabouts,
            };
            self.waiting.push((departed, chat_at, is_out));
            self.tell_departed();
        }

        fn tell_departed(&mut self) {
            let departed = self.waiting.iter().map(|(departed, ..)| departed.clone());
            self.drafts.depart(departed.collect());
        }

        /// One that waits and is there, if there is any.
        fn arrive(
            &mut self,
            at: impl Fn(usize) -> usize,
            which: impl Fn(Whereabouts) -> bool,
        ) -> Option<(usize, Draft, Whereabouts, bool)> {
            let waiting = self.waiting.iter().enumerate();
            let places = waiting.filter(|(_, (it, ..))| which(it.whereabouts));
            let places: Vec<usize> = places.map(|(place, _)| place).collect();
            let some = Some(places.len()).filter(|len| *len > 0);
            let (departed, chat, is_out) = self.waiting.remove(places[at(some?)]);
            self.tell_departed();
            let draft = Draft {
                text: departed.text,
                pictures: departed.pictures,
            };
            Some((chat, draft, departed.whereabouts, is_out))
        }

        fn does(&mut self, step: &Step) {
            match step {
                Step::Write(chat) => self.write(*chat),
                Step::Attach(chat) => self.attach(*chat),
                Step::Send(chat) => {
                    let draft = mem::take(&mut self.fields[*chat]);
                    if !draft.is_empty() {
                        self.depart(*chat, draft, Here, false);
                    }
                }
                Step::Deliver(at) if !self.is_cut => {
                    if let Some((chat, draft, ..)) =
                        self.arrive(|len| at.index(len), |it| it == Here)
                    {
                        self.depart(chat, draft, WithWorker, false);
                    }
                }
                Step::Answer(at, takes) if !self.is_cut => {
                    let arrived = self.arrive(|len| at.index(len), |it| it != Here);
                    let Some((chat, draft, whereabouts, is_out)) = arrived else {
                        return;
                    };
                    let is_back = match whereabouts {
                        ComesBack => is_out,
                        _ => !takes,
                    };
                    if is_back {
                        draft.before(&mut self.fields[chat]);
                    } else if whereabouts == WithWorker {
                        self.taken.push(draft);
                    }
                }
                Step::TakeBack(chat, at, is_there) if !self.is_cut => {
                    if self.taken.is_empty() {
                        return;
                    }
                    let at = at.index(self.taken.len());
                    let draft = self.taken[at].clone();
                    // It is kept before the worker is asked for it.
                    self.depart(*chat, draft, ComesBack, *is_there);
                    self.frame();
                    if *is_there {
                        self.taken.remove(at);
                    }
                }
                Step::OtherWrites(chat) => {
                    self.frame();
                    let theirs = Draft {
                        text: self.name("their-word"),
                        pictures: vec![self.name("their-picture")],
                    };
                    self.there[*chat] = (theirs, true);
                }
                Step::Cut(has_arrived) if !self.is_cut => {
                    self.frame();
                    self.is_cut = true;
                    while let Some((chat, draft, whereabouts, is_out)) =
                        self.arrive(|_| 0, |it| it != Here)
                    {
                        self.doubtful.extend(draft.names().map(str::to_owned));
                        if whereabouts == WithWorker && *has_arrived {
                            self.taken.push(draft.clone());
                        }
                        if whereabouts == WithWorker || is_out {
                            draft.before(&mut self.fields[chat]);
                        }
                    }
                }
                Step::Connect if self.is_cut => {
                    self.is_cut = false;
                    self.drafts.doubt();
                }
                Step::Die if !self.is_cut => self.die(),
                _ => {}
            }
        }

        /// What the client does before it draws.
        fn frame(&mut self) {
            for at in 0..CHATS {
                self.named += 1;
                let field = &self.fields[at];
                let new = self.drafts.keep(
                    chat(at),
                    field.text.split(LINE_BREAK),
                    field.pictures.iter(),
                    true,
                    || id(self.named),
                );
                // Without a link it goes nowhere.
                if let Some(NewDraft { id, text, pictures }) = new.filter(|_| !self.is_cut) {
                    if let Some(pictures) = pictures {
                        self.given.insert(id, pictures);
                    }
                    let pictures = self.given[&id].clone();
                    self.there[at] = (Draft { text, pictures }, false);
                }
            }
            if !self.is_cut {
                let there = &self.there;
                self.drafts.follow(|of| {
                    let at = usize::from(of.is_some());
                    (&there[at].0.text, there[at].0.pictures.len())
                });
            }
        }

        fn die(&mut self) {
            self.frame();
            let drafts = mem::take(&mut self.drafts);
            for departed in &drafts.departed {
                let draft = Draft {
                    text: departed.text.clone(),
                    pictures: departed.pictures.clone(),
                };
                match departed.whereabouts {
                    WithWorker => self.taken.push(draft),
                    ComesBack => self.doubtful.extend(draft.names().map(str::to_owned)),
                    Here => {}
                }
            }
            self.waiting.clear();
            let taken = self.taken.iter().flat_map(Draft::names);
            let there = self.there.iter().flat_map(|(draft, _)| draft.names());
            let known: Vec<&str> = taken.chain(there).collect();
            let is_written_over = self.there.iter().any(|(_, is_theirs)| *is_theirs);
            for name in &self.names {
                let count = known.iter().filter(|known| *known == name).count();
                assert!(count > 0 || is_written_over, "{name} is lost");
                assert!(
                    count < 2 || self.doubtful.contains(name),
                    "{name} is there twice"
                );
            }
            let known: BTreeSet<String> = known.into_iter().map(str::to_owned).collect();
            self.names = known;
            for (at, (found, is_theirs)) in self.there.iter_mut().enumerate() {
                *is_theirs = false;
                self.fields[at] = found.clone();
                let Draft { text, pictures } = found.clone();
                self.drafts.found(chat(at), text, pictures);
            }
        }
    }

    proptest! {
        /// Whatever the user gave is with an agent or in a draft, and not in both, whenever the client
        /// ends.
        #[test]
        fn a_client_that_is_killed_loses_nothing_and_sends_nothing_twice(
            steps in vec(step(), 0..MOST_STEPS),
        ) {
            let mut world = World::default();
            for step in steps {
                world.does(&step);
                world.frame();
            }
            world.is_cut = false;
            world.drafts.doubt();
            world.die();
        }
    }

    fn keep(
        drafts: &mut Drafts<String>,
        text: &str,
        pictures: &[String],
    ) -> Option<NewDraft<String>> {
        drafts.keep(None, text.split(LINE_BREAK), pictures.iter(), true, || {
            id(1)
        })
    }

    /// Else each picture would write all the others once more.
    #[test]
    fn a_picture_that_is_only_added_waits() {
        let mut drafts = Drafts::default();
        let all = [1, 2, 3].map(|number| format!("{PICTURE} {number}"));
        let mut keep = |text: &str, pictures: &[String], gives_added| {
            let lines = text.split(LINE_BREAK);
            let new = drafts.keep(None, lines, pictures.iter(), gives_added, || id(1));
            new.map(|new| new.pictures.map(|pictures| pictures.len()))
        };
        assert_eq!(keep("", &all[..1], false), None);
        assert_eq!(keep(TEXT, &all[..1], false), Some(Some(1)));
        assert_eq!(keep(TEXT, &all[..2], false), None);
        assert_eq!(keep(LATER, &all, false), Some(None));
        assert_eq!(keep(LATER, &all, true), Some(Some(3)));
        assert_eq!(keep(LATER, &all[1..], false), Some(Some(2)));
    }

    /// Only this client knows of it.
    #[test]
    fn a_picture_that_left_the_field_is_written_at_once() {
        let mut drafts = Drafts::default();
        drafts.depart(vec![Departed {
            chat: None,
            text: TEXT.to_owned(),
            pictures: vec![PICTURE.to_owned()],
            whereabouts: Here,
        }]);
        let new = drafts.keep(None, iter::once(""), iter::empty(), false, || id(1));
        assert_eq!(new.unwrap().pictures, Some(vec![PICTURE.to_owned()]));
    }

    #[test]
    fn pictures_are_written_only_when_they_change() {
        let mut drafts = Drafts::default();
        let picture = [PICTURE.to_owned()];
        let written = [
            keep(&mut drafts, "", &[]),
            keep(&mut drafts, TEXT, &picture),
            keep(&mut drafts, LATER, &picture),
            keep(&mut drafts, LATER, &picture),
            keep(&mut drafts, LATER, &[]),
        ];
        let pictures = written.map(|new| new.map(|new| new.pictures.map(|all| all.len())));
        assert_eq!(
            pictures,
            [None, Some(Some(1)), Some(None), None, Some(Some(0))]
        );
    }

    /// Two clients show the same session, and one of them types.
    #[test]
    fn whoever_types_nothing_leaves_the_draft_of_another_alone() {
        let mut drafts = Drafts::default();
        assert_eq!(keep(&mut drafts, "", &[]), None);
        assert!(keep(&mut drafts, TEXT, &[]).is_some());
        drafts.follow(|_| (TEXT, 0));
        assert!(drafts.is_replaced(None, (THEIRS, 0)));
        drafts.doubt();
        assert!(drafts.doubted().is_empty() && keep(&mut drafts, TEXT, &[]).is_none());
        // This one did not arrive.
        assert!(keep(&mut drafts, LATER, &[]).is_some());
        drafts.follow(|_| (THEIRS, 0));
        drafts.doubt();
        assert_eq!(drafts.doubted(), [None]);
        assert_eq!(keep(&mut drafts, LATER, &[]).unwrap().text, LATER);
    }

    #[test]
    fn what_is_in_the_field_before_the_session_is_shown_is_no_draft() {
        let mut drafts = Drafts::default();
        drafts.hide();
        assert_eq!(keep(&mut drafts, TEXT, &[]), None);
        drafts.show();
        drafts.found(None, THEIRS.to_owned(), Vec::new());
        assert_eq!(keep(&mut drafts, THEIRS, &[]), None);
        assert_eq!(
            keep(&mut drafts, "", &[]).unwrap().text,
            "",
            "it was cleared"
        );
    }
}
