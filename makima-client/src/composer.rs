//! Where the user writes: text, pictures, choices for what is being typed, and earlier messages.
//!
//! ```text
//! Writing -- Send --> Writing (empty)
//!    ^  \-- Send while a picture is read --> Held -- all are read --> sent
//!    +------------- Unhold, a picture fails ---+
//! ```
//!
//! Each agent has a [`Draft`] of its own, with its pictures, and the one of the agent on screen is
//! in front. A message that comes back goes to the agent that it was for, before what was written
//! since, but one that a stop took out of the queue goes behind that. All of it works without a link too, and outlives the session that it is for. Whoever holds
//! it keeps the [drafts](Composer::take_drafts).

use std::{iter, mem};

use crate::{
    action::Written,
    commands::{BLANK, MARK},
    field::Writing,
    out::Out,
    view::{Attached, Draft, SessionPart},
};

const MEDIA_TYPES: [&str; 4] = ["image/png", "image/jpeg", "image/gif", "image/webp"];
const MOST_BYTES: u64 = 20 << 20;
/// In base64. A worker takes no message above 128 MB, and the text needs some room as well.
const MOST_TOGETHER: usize = 120 << 20;
/// As many as the TUI keeps by default.
pub(crate) const MOST_RECALLED: usize = 100;
/// The ids of pictures that came back begin here. A shell counts its own up from the beginning.
const FIRST_RETURNED: u32 = 1 << 31;
const NO_PICTURES: &str = "This model takes no images.";
const STILL_HELD: &str = "The message before this one still waits for its images";
const TOO_LARGE: &str = "the images are too large together";
const NOT_SENT: &str = "The message was not sent";
/// Between texts that become one draft.
pub const BETWEEN: &str = "\n\n";
const LINE_BREAK: &str = "\n";
/// The main agent among those that have a draft. Its own id is known only once the journal is.
pub const MAIN: &str = "";
/// For the user, when a message comes back that was sent.
pub const MAY_HAVE_ARRIVED: &str =
    "The link broke, and this may have arrived. Look before you send it again.";

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Picture {
    pub name: String,
    pub media_type: String,
    /// In base64.
    pub data: String,
}

/// What the user sends at once.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Message {
    /// From a holder that [has the fields](crate::Session::without_fields), who tells its messages apart by
    /// it. Zero for all others.
    pub number: u64,
    pub text: String,
    pub pictures: Vec<Picture>,
}

struct Attachment {
    id: u32,
    /// Without data while it is read.
    picture: Picture,
    is_read: bool,
}

/// A place in the history.
struct Recalled {
    at: usize,
    /// What was in the field before.
    written: String,
    /// Those that belong to what was written, if that has a text.
    pictures: Vec<Attachment>,
}

/// What the user writes to one agent.
#[derive(Default)]
struct Input {
    /// As in [`MAIN`].
    agent: String,
    writing: Writing,
    /// Whoever keeps the draft does not know it yet.
    is_unkept: bool,
    attachments: Vec<Attachment>,
    /// The message waits for its pictures.
    is_held: bool,
    recalled: Option<Recalled>,
    /// The text as a stop left it, if there was none of the user in it.
    stopped: String,
}

/// Where the user writes to a session.
pub struct Composer {
    /// Those of the main agent and of the others that somebody wrote to.
    inputs: Vec<Input>,
    /// The place of the one for the agent on screen.
    front: usize,
    returned: u32,
    /// The oldest first.
    history: Vec<String>,
    /// What the screen has.
    told: Option<Draft>,
}

impl Input {
    fn new(agent: &str, text: &str) -> Self {
        let mut input = Self {
            agent: agent.to_owned(),
            ..Self::default()
        };
        input.writing.change(text.to_owned(), text.len());
        input
    }

    /// An earlier message is only looked at, so the draft is still what was written before.
    fn draft(&self) -> &str {
        let recalled = self.recalled.as_ref();
        recalled.map_or(&self.writing.field().text, |it| &it.written)
    }

    /// The draft with its pictures, also those still read, for whoever puts something else into the
    /// field. Pictures without a text stay, with what comes.
    fn aside(&mut self, at: usize) -> Recalled {
        if let Some(recalled) = self.recalled.take() {
            return Recalled { at, ..recalled };
        }
        let written = self.writing.field().text.clone();
        let pictures = if !written.trim().is_empty() {
            mem::take(&mut self.attachments)
        } else {
            Vec::new()
        };
        Recalled {
            at,
            written,
            pictures,
        }
    }

    /// The pictures of the draft are back, before those attached since. Its text goes into the field.
    fn back(
        &mut self,
        Recalled {
            written, pictures, ..
        }: Recalled,
    ) -> String {
        self.attachments.splice(0..0, pictures);
        written
    }

    /// What was written is gone, as the user changed the earlier message. Its pictures stay.
    fn leave_recalled(&mut self) {
        if let Some(Recalled { pictures, .. }) = self.recalled.take() {
            self.attachments.splice(0..0, pictures);
        }
    }

    /// What was written behind the text `before`, which stays.
    fn written_behind(&mut self, before: &str) -> Option<String> {
        if self.is_held || self.recalled.is_some() {
            return None;
        }
        let typed = self.writing.field().text.strip_prefix(before)?.trim();
        if typed.is_empty() {
            return None;
        }
        let typed = typed.to_owned();
        self.writing.change(before.to_owned(), before.len());
        self.keep();
        Some(typed)
    }

    fn keep(&mut self) {
        self.is_unkept = true;
    }

    fn follow(&mut self, text: &str) {
        if self.is_held {
            return;
        }
        if let Some(recalled) = &mut self.recalled {
            text.clone_into(&mut recalled.written);
        } else if self.writing.field().text != text {
            self.writing.change(text.to_owned(), text.len());
        }
    }

    /// What goes on in the field, and where the caret is.
    fn since(&mut self) -> (String, usize) {
        match self.recalled.take() {
            Some(recalled) => {
                let written = self.back(recalled);
                let caret = written.len();
                (written, caret)
            }
            None => (self.writing.field().text.clone(), self.writing.caret()),
        }
    }

    fn is_read(&self) -> bool {
        self.attachments.iter().all(|it| it.is_read)
    }

    /// Those that this picture is read for: of the field, or of the draft aside.
    fn reading(&mut self, id: u32) -> Option<&mut Vec<Attachment>> {
        let aside = self.recalled.as_mut().map(|it| &mut it.pictures);
        let mut batches = iter::once(&mut self.attachments).chain(aside);
        batches.find(|batch| batch.iter().any(|it| it.id == id && !it.is_read))
    }

    fn reads(&self, id: u32) -> bool {
        let aside = self.recalled.iter().flat_map(|it| &it.pictures);
        let mut attachments = self.attachments.iter().chain(aside);
        attachments.any(|it| it.id == id && !it.is_read)
    }

    /// It will not be read, so a message of the field cannot go out either.
    fn drops(&mut self, out: &mut Out, id: u32, problem: &str) {
        let is_aside = !self.attachments.iter().any(|it| it.id == id);
        let Some(batch) = self.reading(id) else {
            return;
        };
        let Some(place) = batch.iter().position(|it| it.id == id) else {
            return;
        };
        let Attachment { picture, .. } = batch.remove(place);
        let reason = format!("{} {problem}", picture.name);
        if is_aside {
            out.notice(reason, true);
        } else {
            self.stays(out, &reason);
        }
    }

    /// What was to go out stays in the field.
    fn stays(&mut self, out: &mut Out, reason: &str) {
        let text = if mem::take(&mut self.is_held) {
            format!("{reason}. {NOT_SENT}")
        } else {
            reason.to_owned()
        };
        out.notice(text, true);
    }

    fn take(&mut self) -> Message {
        let text = self.writing.field().text.trim().to_owned();
        let pictures = self.attachments.drain(..).map(|it| it.picture).collect();
        self.is_held = false;
        // An earlier message that goes out as it was gives the field back to what was there.
        let written = match self.recalled.take() {
            Some(recalled) => self.back(recalled),
            None => String::new(),
        };
        let caret = written.len();
        self.writing.change(written, caret);
        self.keep();
        Message {
            number: 0,
            text,
            pictures,
        }
    }
}

impl Composer {
    /// `kept` are the drafts that were kept, by agent.
    #[must_use]
    pub fn new<'a>(kept: impl Iterator<Item = (&'a str, &'a str)>) -> Self {
        let mut inputs = vec![Input::new(MAIN, "")];
        for (agent, text) in kept {
            match agent {
                MAIN => inputs[0] = Input::new(agent, text),
                _ => inputs.push(Input::new(agent, text)),
            }
        }
        Self {
            inputs,
            front: 0,
            returned: 0,
            history: Vec::new(),
            told: None,
        }
    }

    /// The drafts that are others than before, by agent, to be kept.
    pub fn take_drafts(&mut self) -> impl Iterator<Item = (&str, &str)> {
        self.inputs.iter_mut().filter_map(|input| {
            let is_unkept = mem::take(&mut input.is_unkept);
            is_unkept.then(|| (input.agent.as_str(), input.draft()))
        })
    }

    fn front(&mut self) -> &mut Input {
        &mut self.inputs[self.front]
    }

    pub(crate) fn writing(&mut self) -> &mut Writing {
        &mut self.front().writing
    }

    /// Brings the draft of this agent to the front. What was typed for the one before does not get
    /// into it: no draft had its revision.
    pub(crate) fn turn_to(&mut self, agent: &str) {
        let place = self.place(agent);
        if place != self.front {
            let revision = self.front().writing.field().revision;
            self.front = place;
            self.front().writing.supersede(revision);
        }
    }

    /// On a new screen, which has nothing in its field yet.
    pub fn opens(&mut self) {
        self.told = None;
        let writing = &mut self.front().writing;
        let text = writing.field().text.clone();
        let caret = writing.caret();
        writing.change(text, caret);
    }

    /// Somebody else may have written the drafts, which `kept` finds by agent. What waits for its
    /// pictures stays as it is.
    pub fn follow<'a>(&mut self, kept: impl Iterator<Item = (&'a str, &'a str)>) {
        let kept: Vec<(&str, &str)> = kept.collect();
        for (agent, _) in &kept {
            self.place(agent);
        }
        for input in &mut self.inputs {
            let text = kept.iter().find(|(agent, _)| *agent == input.agent);
            input.follow(text.map_or("", |(_, text)| text));
        }
    }

    /// Where the input for this agent is, which begins with that.
    fn place(&mut self, agent: &str) -> usize {
        let place = self.inputs.iter().position(|input| input.agent == agent);
        place.unwrap_or_else(|| {
            self.inputs.push(Input::new(agent, ""));
            self.inputs.len() - 1
        })
    }

    fn of(&mut self, agent: &str) -> &mut Input {
        let place = self.place(agent);
        &mut self.inputs[place]
    }

    /// The one that has this picture while it is read.
    fn that_reads(&mut self, id: u32) -> Option<&mut Input> {
        let mut inputs = self.inputs.iter_mut();
        inputs.find(|input| input.reads(id))
    }

    pub(crate) fn is_empty(&self) -> bool {
        let front = &self.inputs[self.front];
        front.attachments.is_empty() && front.writing.field().text.is_empty()
    }

    /// Whether it has more than the texts, which are stored.
    pub fn has_pictures(&self) -> bool {
        self.inputs.iter().any(|input| {
            let recalled = input.recalled.as_ref();
            !input.attachments.is_empty() || recalled.is_some_and(|it| !it.pictures.is_empty())
        })
    }

    pub fn is_held(&self) -> bool {
        self.inputs.iter().any(|input| input.is_held)
    }

    /// Whether it counts.
    pub(crate) fn write(&mut self, written: Written) -> bool {
        let front = self.front();
        let is_same = front.writing.field().text == written.text;
        let counts = front.writing.write(written);
        // Whoever only moves the caret still looks at an earlier message.
        if counts && !is_same {
            front.leave_recalled();
            front.keep();
        }
        counts
    }

    /// Whether there was such a choice.
    pub(crate) fn choose(&mut self, choice: u32) -> bool {
        let front = self.front();
        let has_changed = front.writing.take(choice);
        if has_changed {
            front.leave_recalled();
            front.keep();
        }
        has_changed
    }

    // Earlier messages

    /// What the user sent, on any client. It does not change under somebody who looks through it.
    pub(crate) fn remembers(&mut self, history: Vec<String>) {
        if self.front().recalled.is_none() {
            self.history = history;
        }
    }

    /// Whether it is another one than the last.
    pub(crate) fn remember(&mut self, text: &str) -> bool {
        let is_new = !text.is_empty() && self.history.last().is_none_or(|last| last != text);
        if is_new {
            self.history.push(text.to_owned());
            let surplus = self.history.len().saturating_sub(MOST_RECALLED);
            self.history.drain(..surplus);
        }
        is_new
    }

    /// Behind the newest one is what was written before.
    pub(crate) fn recall(&mut self, is_older: bool) {
        let front = &mut self.inputs[self.front];
        let newest = self.history.len();
        let at = front.recalled.as_ref().map_or(newest, |it| it.at);
        let next = if is_older {
            at.checked_sub(1)
        } else {
            Some(at + 1).filter(|next| *next <= newest)
        };
        let Some(next) = next.filter(|_| !front.is_held) else {
            return;
        };
        let aside = front.aside(next);
        let text = match self.history.get(next) {
            Some(earlier) => {
                front.recalled = Some(aside);
                earlier.clone()
            }
            None => front.back(aside),
        };
        let caret = text.len();
        front.writing.change(text, caret);
    }

    /// What was written is in the field again, as behind the newest earlier message.
    pub(crate) fn unrecall(&mut self) {
        let front = self.front();
        if !front.is_held
            && let Some(aside) = front.recalled.take()
        {
            let written = front.back(aside);
            let caret = written.len();
            front.writing.change(written, caret);
        }
    }

    /// The one at `at` of `listed`, as going back to it does. Whether there is one.
    pub(crate) fn recall_one(&mut self, listed: Vec<String>, at: usize) -> bool {
        let does_take = at < listed.len() && !self.front().is_held;
        if does_take {
            let aside = self.front().aside(at + 1);
            self.history = listed;
            self.front().recalled = Some(aside);
            self.recall(true);
        }
        does_take
    }

    // Pictures

    /// The shell reads it now. `picture` has no data yet.
    pub(crate) fn attach(&mut self, out: &mut Out, id: u32, picture: Picture, bytes: u64) {
        let name = &picture.name;
        let problem = if self.front().is_held {
            STILL_HELD.to_owned()
        } else if !MEDIA_TYPES.contains(&picture.media_type.as_str()) {
            format!("{name} is no PNG, JPEG, GIF or WebP image")
        } else if bytes > MOST_BYTES {
            format!("{name} is larger than {} MB", MOST_BYTES >> 20)
        } else {
            self.front().attachments.push(Attachment {
                id,
                picture,
                is_read: false,
            });
            return;
        };
        out.notice(problem, true);
    }

    /// The agent that it is for need not be on screen any more.
    pub fn attached(&mut self, out: &mut Out, id: u32, data: String) {
        let Some(input) = self.that_reads(id) else {
            return;
        };
        let Some(batch) = input.reading(id) else {
            return;
        };
        let read = batch.iter().map(|it| it.picture.data.len());
        let room = MOST_TOGETHER.saturating_sub(read.sum());
        if data.len() > room {
            return input.drops(out, id, &format!("does not fit: {TOO_LARGE}"));
        }
        if let Some(attachment) = batch.iter_mut().find(|it| it.id == id) {
            attachment.picture.data = data;
            attachment.is_read = true;
        }
    }

    pub fn unreadable(&mut self, out: &mut Out, id: u32, reason: &str) {
        if let Some(input) = self.that_reads(id) {
            input.drops(out, id, &format!("cannot be read: {reason}"));
        }
    }

    /// Once it is read.
    pub(crate) fn picture(&self, id: u32) -> Option<&Picture> {
        let mut attachments = self.inputs.iter().flat_map(|input| &input.attachments);
        let attachment = attachments.find(|it| it.id == id && it.is_read);
        attachment.map(|it| &it.picture)
    }

    pub(crate) fn detach(&mut self, id: u32) {
        self.front().attachments.retain(|it| it.id != id);
    }

    // Sending

    /// Whether there is anything to send.
    pub(crate) fn has_message(&mut self) -> bool {
        let front = self.front();
        !front.writing.field().text.trim().is_empty() || !front.attachments.is_empty()
    }

    /// Gives the message for the agent on screen if it can go out now. `barred` is why nothing can.
    pub(crate) fn send(&mut self, out: &mut Out, barred: Option<&str>) -> Option<Message> {
        if self.front().is_held || !self.has_message() {
            return None;
        }
        let front = self.front();
        if let Some(reason) = barred {
            front.stays(out, reason);
            return None;
        }
        if front.is_read() {
            return Some(front.take());
        }
        front.is_held = true;
        None
    }

    /// An agent with a held message whose pictures are all read.
    pub(crate) fn due(&self) -> Option<String> {
        let mut inputs = self.inputs.iter();
        let due = inputs.find(|input| input.is_held && input.is_read());
        due.map(|input| input.agent.clone())
    }

    /// What is in the field on screen.
    pub(crate) fn text(&mut self) -> &str {
        &self.front().writing.field().text
    }

    /// Takes what the user wrote behind the text `before`.
    pub(crate) fn take_behind(&mut self, before: &str) -> Option<String> {
        self.front().written_behind(before)
    }

    pub(crate) fn unhold(&mut self) {
        self.front().is_held = false;
    }

    /// What waits for its pictures to go out to this agent stays in the field.
    pub(crate) fn stops(&mut self, agent: &str) {
        self.of(agent).is_held = false;
    }

    /// No message that waits for its pictures goes out.
    pub fn stays(&mut self, out: &mut Out, reason: &str) {
        for input in self.inputs.iter_mut().filter(|input| input.is_held) {
            input.stays(out, reason);
        }
    }

    pub(crate) fn take(&mut self, agent: &str) -> Message {
        self.of(agent).take()
    }

    /// Begins a mention of a file where the user writes.
    pub(crate) fn mention(&mut self) {
        let front = self.front();
        let mut text = front.writing.before().to_owned();
        let rest = front.writing.field().text[text.len()..].to_owned();
        if text.ends_with(|letter: char| !letter.is_whitespace()) {
            text.push(BLANK);
        }
        text.push(MARK);
        let caret = text.len();
        front.writing.change(text + &rest, caret);
        front.keep();
    }

    /// They go before what was written to this agent since, in their order. Nothing goes out again by
    /// itself, so a message that was held waits for the user now.
    pub(crate) fn take_back(&mut self, agent: &str, messages: Vec<Message>) {
        if messages.is_empty() {
            return;
        }
        let (mut text, mut attachments) = self.returned(messages);
        let input = self.of(agent);
        let (since, caret) = input.since();
        attachments.append(&mut input.attachments);
        input.attachments = attachments;
        input.is_held = false;
        if !text.is_empty() && !since.is_empty() {
            text.push_str(BETWEEN);
        }
        let caret = text.len() + caret;
        input.writing.change(text + &since, caret);
        input.keep();
    }

    /// What waited when the user stopped the agent. It goes below what is in the field, and the caret stays
    /// where it was. If the user wrote nothing there, they go on in a new line behind it.
    pub(crate) fn take_back_stopped(&mut self, agent: &str, messages: Vec<Message>) {
        if messages.is_empty() {
            return;
        }
        let (text, mut attachments) = self.returned(messages);
        let input = self.of(agent);
        input.attachments.append(&mut attachments);
        input.is_held = false;
        if text.is_empty() {
            return;
        }
        let (since, caret) = input.since();
        if since.trim().is_empty() {
            input.stopped = text + LINE_BREAK;
        } else if since == input.stopped {
            input.stopped = since + LINE_BREAK + &text + LINE_BREAK;
        } else {
            input.writing.change(since + BETWEEN + &text, caret);
            return input.keep();
        }
        let end = input.stopped.len();
        input.writing.change(input.stopped.clone(), end);
        input.keep();
    }

    /// Their texts and pictures, to go into a field.
    fn returned(&mut self, messages: Vec<Message>) -> (String, Vec<Attachment>) {
        let mut texts = Vec::new();
        let mut attachments = Vec::new();
        for Message { text, pictures, .. } in messages {
            texts.extend(Some(text).filter(|text| !text.is_empty()));
            for picture in pictures {
                attachments.push(Attachment {
                    id: FIRST_RETURNED + self.returned,
                    picture,
                    is_read: true,
                });
                self.returned += 1;
            }
        }
        (texts.join(BETWEEN), attachments)
    }

    pub(crate) fn show(&mut self, parts: &mut Vec<SessionPart>) {
        let front = &self.inputs[self.front];
        let pictures = front.attachments.iter().map(|it| Attached {
            id: it.id,
            name: it.picture.name.clone(),
            is_read: it.is_read,
        });
        let draft = Draft {
            field: front.writing.field().clone(),
            choices: front.writing.choices(),
            pictures: pictures.collect(),
            is_held: front.is_held,
            is_earlier: front.recalled.is_some(),
        };
        // The screen is ahead with what the user typed, so that alone is nothing new.
        if let Some(told) = &mut self.told
            && told.field.revision == draft.field.revision
        {
            told.field.clone_from(&draft.field);
        }
        if self.told.as_ref() != Some(&draft) {
            self.told = Some(draft.clone());
            parts.push(SessionPart::Draft(draft));
        }
    }
}

/// Why a model that has no eyes gets no pictures.
pub(crate) fn refuse_pictures(out: &mut Out) {
    out.notice(NO_PICTURES.to_owned(), true);
}

#[cfg(test)]
mod tests {
    use std::iter;

    use test_case::test_case;

    use super::*;
    const CHILD: &str = "child";
    const PNG: &str = "image/png";
    const DATA: &str = "aW1n";
    const TYPED: &str = "typed";
    const BACK: &str = "back";
    const EARLIER: &str = "earlier";

    fn picture(media_type: &str) -> Picture {
        Picture {
            name: "a picture".to_owned(),
            media_type: media_type.to_owned(),
            data: String::new(),
        }
    }

    fn typing(text: &str) -> Composer {
        let mut composer = Composer::new(iter::empty());
        write(&mut composer, text);
        composer
    }

    fn write(composer: &mut Composer, text: &str) {
        let written = Written {
            revision: composer.front().writing.field().revision,
            text: text.to_owned(),
            caret: u32::MAX,
        };
        assert!(composer.write(written));
    }

    fn kept(composer: &mut Composer) -> String {
        let mut drafts = composer.take_drafts();
        let (agent, text) = drafts.next().expect("the draft changed");
        assert!(agent == MAIN && drafts.next().is_none());
        text.to_owned()
    }

    fn text(composer: &Composer) -> &str {
        &composer.inputs[composer.front].writing.field().text
    }

    fn follow(composer: &mut Composer, text: &str) {
        composer.follow(iter::once((MAIN, text)));
    }

    fn message(text: &str) -> Message {
        Message {
            text: text.to_owned(),
            pictures: vec![picture(PNG)],
            ..Message::default()
        }
    }

    #[test_case(PNG, 1, true ; "a_picture")]
    #[test_case(PNG, MOST_BYTES + 1, false ; "a_large_one")]
    #[test_case("image/svg+xml", 1, false ; "a_drawing")]
    fn only_some_pictures_are_taken(media_type: &str, bytes: u64, is_taken: bool) {
        let mut out = Out::default();
        let mut composer = Composer::new(iter::empty());
        composer.attach(&mut out, 1, picture(media_type), bytes);
        assert_eq!(composer.has_pictures(), is_taken);
        assert_eq!(out.take_notices().is_empty(), is_taken);
    }

    #[test]
    fn a_message_goes_out_once_the_last_picture_is_read_or_gone() {
        let mut out = Out::default();
        let mut composer = typing(TYPED);
        for id in [1, 2] {
            composer.attach(&mut out, id, picture(PNG), 1);
        }
        let sent = composer.send(&mut out, None);
        assert!(sent.is_none() && composer.is_held());
        composer.attached(&mut out, 1, DATA.to_owned());
        assert_eq!(composer.due(), None);
        composer.detach(2);
        assert_eq!(composer.due().as_deref(), Some(MAIN));
        let message = composer.take(MAIN);
        assert_eq!((message.text.as_str(), message.pictures.len()), (TYPED, 1));
        assert!(composer.is_empty() && kept(&mut composer).is_empty());
    }

    #[test]
    fn what_comes_back_goes_before_the_rest_and_holds_nothing() {
        let mut out = Out::default();
        let mut composer = typing(TYPED);
        composer.attach(&mut out, 1, picture(PNG), 1);
        composer.send(&mut out, None);
        composer.take_back(MAIN, vec![message(BACK), message("")]);
        assert!(!composer.is_held());
        let expected = format!("{BACK}{BETWEEN}{TYPED}");
        assert_eq!(text(&composer), expected);
        assert_eq!(composer.front().writing.caret(), expected.len());
        assert_eq!(kept(&mut composer), expected);
        let ids: Vec<u32> = composer
            .front()
            .attachments
            .iter()
            .map(|it| it.id)
            .collect();
        assert_eq!(ids, [FIRST_RETURNED, FIRST_RETURNED + 1, 1]);
    }

    /// `|` is the caret.
    #[test_case("|", &[&["a"]], "a\n|" ; "to_an_empty_field")]
    #[test_case(" |", &[&["a"]], "a\n|" ; "to_a_blank_one")]
    #[test_case("|", &[&["a", "b"]], "a\n\nb\n|" ; "two_together")]
    #[test_case("|", &[&["a"], &["b"]], "a\n\nb\n|" ; "two_after_each_other")]
    #[test_case("typ|ed", &[&["a", "b"]], "typ|ed\n\na\n\nb" ; "two_below_a_text")]
    #[test_case("typ|ed", &[&["a"], &["b"]], "typ|ed\n\na\n\nb" ; "one_more_below_a_text")]
    #[test_case("typ|ed", &[&[""]], "typ|ed" ; "only_pictures")]
    #[test_case("|", &[&[""]], "|" ; "only_pictures_to_an_empty_field")]
    fn what_waited_when_the_user_stopped(typed: &str, back: &[&[&str]], expected: &str) {
        let (before, after) = typed.split_once('|').unwrap();
        for in_front in [true, false] {
            let mut composer = Composer::new(iter::empty());
            composer.turn_to(CHILD);
            composer
                .writing()
                .change(format!("{before}{after}"), before.len());
            if !in_front {
                composer.turn_to(MAIN);
            }
            for texts in back {
                let messages = texts.iter().copied().map(message).collect();
                composer.take_back_stopped(CHILD, messages);
            }
            assert_eq!(text(&composer).is_empty(), !in_front || expected == "|");
            composer.turn_to(CHILD);
            let caret = composer.front().writing.caret();
            let mut shown = text(&composer).to_owned();
            shown.insert(caret, '|');
            assert_eq!(shown, expected);
            let count = back.iter().copied().flatten().count();
            assert_eq!(composer.front().attachments.len(), count);
            // Nothing that was added goes to the model.
            let sent = composer.take(CHILD).text;
            assert_eq!(sent, expected.replace('|', "").trim());
        }
    }

    #[test]
    fn what_the_user_wrote_behind_a_stopped_message_stays_where_it_is() {
        let mut composer = Composer::new(iter::empty());
        composer.take_back_stopped(MAIN, vec![message("a")]);
        let caret = "a\ndo th".len();
        composer.writing().change("a\ndo this".to_owned(), caret);
        composer.take_back_stopped(MAIN, vec![message("b")]);
        assert_eq!(text(&composer), "a\ndo this\n\nb");
        assert_eq!(composer.front().writing.caret(), caret);
    }

    #[test_case(TYPED, 1, 0 ; "those_of_a_text_go_aside_with_it")]
    #[test_case("", 1, 1 ; "those_alone_go_with_the_earlier_one")]
    fn pictures_of_the_draft_on_an_earlier_message(typed: &str, drafted: usize, sent: usize) {
        let mut out = Out::default();
        let mut composer = typing(typed);
        composer.attach(&mut out, 1, picture(PNG), 1);
        composer.attached(&mut out, 1, DATA.to_owned());
        composer.remembers(vec!["a".to_owned()]);
        composer.recall(true);
        composer.recall(false);
        assert_eq!(composer.front().attachments.len(), drafted);
        composer.recall(true);
        assert_eq!(composer.take(MAIN).pictures.len(), sent);
        assert_eq!(text(&composer), typed);
        assert_eq!(composer.front().attachments.len(), drafted - sent);
    }

    #[test_case(true ; "read")]
    #[test_case(false ; "unreadable")]
    fn pictures_still_read_go_aside_with_their_draft(is_read: bool) {
        let mut out = Out::default();
        let mut composer = typing(TYPED);
        for id in [1, 2] {
            composer.attach(&mut out, id, picture(PNG), 1);
        }
        composer.attached(&mut out, 1, DATA.to_owned());
        composer.remembers(vec!["a".to_owned()]);
        composer.recall(true);
        let sent = composer
            .send(&mut out, None)
            .expect("the earlier one has no pictures");
        assert_eq!((sent.text.as_str(), sent.pictures.len()), ("a", 0));
        if is_read {
            composer.attached(&mut out, 2, DATA.to_owned());
        } else {
            composer.unreadable(&mut out, 2, BACK);
        }
        assert_eq!(out.take_notices().len(), usize::from(!is_read));
        let draft = composer.send(&mut out, None).expect("the draft is read");
        let expected = 1 + usize::from(is_read);
        assert_eq!(
            (draft.text.as_str(), draft.pictures.len()),
            (TYPED, expected)
        );
    }

    #[test]
    fn pictures_of_the_draft_stay_when_the_earlier_message_changes() {
        let mut out = Out::default();
        let mut composer = typing(TYPED);
        composer.attach(&mut out, 1, picture(PNG), 1);
        composer.attached(&mut out, 1, DATA.to_owned());
        composer.remembers(vec!["a".to_owned()]);
        composer.recall(true);
        write(&mut composer, "a!");
        let sent = composer.take(MAIN);
        assert_eq!((sent.text.as_str(), sent.pictures.len()), ("a!", 1));
    }

    #[test]
    fn earlier_messages_give_the_field_back() {
        let mut composer = typing(TYPED);
        composer.remembers(vec!["a".to_owned(), "b".to_owned()]);
        let mut seen = Vec::new();
        for is_older in [true, true, true, false, false, false] {
            composer.recall(is_older);
            seen.push(text(&composer).to_owned());
        }
        assert_eq!(seen, ["b", "a", "a", "b", TYPED, TYPED]);
        composer.recall(true);
        assert_eq!(kept(&mut composer), TYPED);
        composer.take_back(MAIN, vec![message(BACK)]);
        assert_eq!(text(&composer), format!("{BACK}{BETWEEN}{TYPED}"));
    }

    #[test]
    fn what_was_written_comes_back_from_any_earlier_message() {
        let mut out = Out::default();
        let mut composer = typing(TYPED);
        composer.attach(&mut out, 1, picture(PNG), 1);
        composer.remembers(vec!["a".to_owned(), "b".to_owned()]);
        composer.recall(true);
        composer.recall(true);
        let mut parts = Vec::new();
        composer.show(&mut parts);
        assert!(matches!(&parts[..], [SessionPart::Draft(draft)] if draft.is_earlier));
        composer.unrecall();
        composer.show(&mut parts);
        let [_, SessionPart::Draft(draft)] = &parts[..] else {
            panic!("the draft is shown again");
        };
        assert_eq!(
            (draft.field.text.as_str(), draft.pictures.len()),
            (TYPED, 1)
        );
        assert!(!draft.is_earlier);
    }

    #[test]
    fn an_earlier_message_that_waits_for_its_picture_stays_chosen() {
        let mut out = Out::default();
        let mut composer = typing(TYPED);
        composer.remembers(vec![EARLIER.to_owned()]);
        composer.recall(true);
        composer.attach(&mut out, 1, picture(PNG), 1);
        composer.send(&mut out, None);
        composer.unrecall();
        composer.attached(&mut out, 1, DATA.to_owned());
        assert_eq!(composer.due().as_deref(), Some(MAIN));
        assert_eq!(composer.take(MAIN).text, EARLIER);
        assert_eq!(text(&composer), TYPED);
    }

    #[test]
    fn an_earlier_message_that_goes_out_again_leaves_what_was_written() {
        let mut composer = typing(TYPED);
        composer.remembers(vec!["a".to_owned()]);
        composer.recall(true);
        assert_eq!(composer.take(MAIN).text, "a");
        assert_eq!(text(&composer), TYPED);
        assert_eq!(kept(&mut composer), TYPED);
        assert_eq!(composer.take(MAIN).text, TYPED);
        assert_eq!(text(&composer), "");
    }

    #[test]
    fn moving_through_an_earlier_message_does_not_leave_it() {
        let mut composer = typing(TYPED);
        composer.remembers(vec!["a".to_owned(), "b".to_owned()]);
        composer.recall(true);
        write(&mut composer, "b");
        assert_eq!(kept(&mut composer), TYPED);
        composer.recall(true);
        assert_eq!(text(&composer), "a");
        write(&mut composer, "a!");
        assert_eq!(kept(&mut composer), "a!");
    }

    #[test]
    fn a_draft_from_another_tab_takes_its_place_but_not_that_of_a_held_message() {
        let mut composer = typing(TYPED);
        composer.remembers(vec![BACK.to_owned()]);
        composer.recall(true);
        follow(&mut composer, "a");
        assert_eq!(text(&composer), BACK);
        composer.recall(false);
        assert_eq!(text(&composer), "a");
        let before = composer.front().writing.field().clone();
        follow(&mut composer, "a");
        assert_eq!(*composer.front().writing.field(), before);
        let mut out = Out::default();
        composer.attach(&mut out, 1, picture(PNG), 1);
        composer.send(&mut out, None);
        follow(&mut composer, "b");
        assert_eq!(text(&composer), "a");
    }

    #[test]
    fn only_another_message_is_remembered() {
        let mut composer = Composer::new(iter::empty());
        let remembered = ["a", "a", "", "b"].map(|text| composer.remember(text));
        assert_eq!(remembered, [true, false, false, true]);
        for number in 0..MOST_RECALLED {
            composer.remember(&number.to_string());
        }
        assert_eq!(composer.history.len(), MOST_RECALLED);
        assert_eq!(composer.history[0], "0");
    }

    #[test]
    fn what_is_typed_is_not_told_back() {
        let mut composer = Composer::new(iter::empty());
        let mut parts = Vec::new();
        composer.show(&mut parts);
        write(&mut composer, TYPED);
        composer.show(&mut parts);
        assert_eq!(parts.len(), 1);
        composer.opens();
        composer.show(&mut parts);
        assert!(matches!(&parts[1], SessionPart::Draft(draft) if draft.field.text == TYPED));
    }

    #[test]
    fn each_agent_has_a_draft_of_its_own() {
        let mut composer = Composer::new([(MAIN, "kept"), (CHILD, BACK)].into_iter());
        assert_eq!(text(&composer), "kept");
        let before = composer.front().writing.field().revision;
        composer.turn_to(CHILD);
        assert_eq!(text(&composer), BACK);
        let late = Written {
            revision: before,
            text: TYPED.to_owned(),
            caret: 0,
        };
        assert!(!composer.write(late), "it was typed to the main agent");
        write(&mut composer, TYPED);
        composer.take_back(MAIN, vec![message("refused")]);
        let kept: Vec<(String, String)> = composer
            .take_drafts()
            .map(|(agent, text)| (agent.to_owned(), text.to_owned()))
            .collect();
        let refused = format!("refused{BETWEEN}kept");
        let expected = [(MAIN, refused.as_str()), (CHILD, TYPED)];
        assert_eq!(
            kept,
            expected.map(|(agent, text)| (agent.to_owned(), text.to_owned()))
        );
        assert!(composer.front().attachments.is_empty());
        composer.turn_to(MAIN);
        assert_eq!(text(&composer), refused);
        assert_eq!(composer.front().attachments.len(), 1);
    }

    #[test]
    fn a_picture_is_read_for_the_agent_that_it_was_attached_for() {
        let mut out = Out::default();
        let mut composer = typing(TYPED);
        composer.attach(&mut out, 1, picture(PNG), 1);
        assert!(composer.send(&mut out, None).is_none());
        composer.turn_to(CHILD);
        write(&mut composer, BACK);
        composer.attached(&mut out, 1, DATA.to_owned());
        assert_eq!(composer.due().as_deref(), Some(MAIN));
        let message = composer.take(MAIN);
        assert_eq!((message.text.as_str(), message.pictures.len()), (TYPED, 1));
        assert_eq!((text(&composer), composer.is_held()), (BACK, false));
    }

    #[test]
    fn a_draft_from_another_tab_is_for_its_agent() {
        let mut composer = typing(TYPED);
        composer.follow([(MAIN, TYPED), (CHILD, BACK)].into_iter());
        assert_eq!(text(&composer), TYPED);
        composer.turn_to(CHILD);
        assert_eq!(text(&composer), BACK);
        follow(&mut composer, TYPED);
        assert_eq!(text(&composer), "", "it was sent there");
    }
}
