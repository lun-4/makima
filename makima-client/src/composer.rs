//! Where the user writes: text, pictures, choices for what is being typed, and earlier messages.
//!
//! ```text
//! Writing -- Send --> Writing (empty)
//!    ^  \-- Send while a picture is read --> Held -- all are read --> sent
//!    +------------- Unhold, a picture fails ---+
//! ```
//!
//! A message that comes back goes before what was written since, with its pictures. It works without
//! a link too, and outlives the session that it is for. Whoever holds it keeps the
//! [draft](Composer::take_draft).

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
/// For the user, when a message comes back that was sent.
pub const MAY_HAVE_ARRIVED: &str =
    "The link broke, and this may have arrived. Look before you send it again.";

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Picture {
    pub(crate) name: String,
    pub(crate) media_type: String,
    /// In base64.
    pub(crate) data: String,
}

/// What the user sends at once.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct Message {
    pub(crate) text: String,
    pub(crate) pictures: Vec<Picture>,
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
}

/// Where the user writes to a session.
pub struct Composer {
    writing: Writing,
    /// The draft that whoever keeps it does not know yet.
    unkept: Option<String>,
    attachments: Vec<Attachment>,
    /// The agent that the message is for, while it waits for its pictures.
    held_for: Option<String>,
    returned: u32,
    /// The oldest first.
    history: Vec<String>,
    recalled: Option<Recalled>,
    /// What the screen has.
    told: Option<Draft>,
}

impl Composer {
    /// `draft` is what was kept.
    #[must_use]
    pub fn new(draft: &str) -> Self {
        let mut writing = Writing::default();
        writing.change(draft.to_owned(), draft.len());
        Self {
            writing,
            unkept: None,
            attachments: Vec::new(),
            held_for: None,
            returned: 0,
            history: Vec::new(),
            recalled: None,
            told: None,
        }
    }

    /// The draft if it is another one than before, to be kept.
    #[must_use]
    pub fn take_draft(&mut self) -> Option<String> {
        self.unkept.take()
    }

    pub(crate) fn writing(&mut self) -> &mut Writing {
        &mut self.writing
    }

    /// On a new screen, which has nothing in its field yet.
    pub fn opens(&mut self) {
        self.told = None;
        let text = self.writing.field().text.clone();
        let caret = self.writing.caret();
        self.writing.change(text, caret);
    }

    /// Somebody else may have written the draft. What waits for its pictures stays as it is.
    pub fn follow(&mut self, text: &str) {
        if self.is_held() {
            return;
        }
        if let Some(recalled) = &mut self.recalled {
            text.clone_into(&mut recalled.written);
        } else if self.writing.field().text != text {
            self.writing.change(text.to_owned(), text.len());
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.attachments.is_empty() && self.writing.field().text.is_empty()
    }

    /// Whether it has more than the text, which is stored.
    pub fn has_pictures(&self) -> bool {
        !self.attachments.is_empty()
    }

    pub fn is_held(&self) -> bool {
        self.held_for.is_some()
    }

    /// An earlier message is only looked at, so the draft is still what was written before.
    fn keep(&mut self) {
        if self.recalled.is_none() {
            self.unkept = Some(self.writing.field().text.clone());
        }
    }

    /// Whether it counts.
    pub(crate) fn write(&mut self, written: Written) -> bool {
        let is_same = self.writing.field().text == written.text;
        let counts = self.writing.write(written);
        // Whoever only moves the caret still looks at an earlier message.
        if counts && !is_same {
            self.recalled = None;
            self.keep();
        }
        counts
    }

    /// Whether there was such a choice.
    pub(crate) fn choose(&mut self, choice: u32) -> bool {
        let has_changed = self.writing.take(choice);
        if has_changed {
            self.recalled = None;
            self.keep();
        }
        has_changed
    }

    // Earlier messages

    /// What the user sent, on any client. It does not change under somebody who looks through it.
    pub(crate) fn remembers(&mut self, history: Vec<String>) {
        if self.recalled.is_none() {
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
        let newest = self.history.len();
        let at = self.recalled.as_ref().map_or(newest, |it| it.at);
        let next = if is_older {
            at.checked_sub(1)
        } else {
            Some(at + 1).filter(|next| *next <= newest)
        };
        let Some(next) = next.filter(|_| !self.is_held()) else {
            return;
        };
        let written = match self.recalled.take() {
            Some(recalled) => recalled.written,
            None => self.writing.field().text.clone(),
        };
        let text = match self.history.get(next) {
            Some(earlier) => {
                let at = next;
                self.recalled = Some(Recalled { at, written });
                earlier.clone()
            }
            None => written,
        };
        let caret = text.len();
        self.writing.change(text, caret);
    }

    /// The one at `at` of `listed`, as going back to it does. Whether there is one.
    pub(crate) fn recall_one(&mut self, listed: Vec<String>, at: usize) -> bool {
        let does_take = at < listed.len() && !self.is_held();
        if does_take {
            let recalled = self.recalled.take().map(|recalled| recalled.written);
            let written = recalled.unwrap_or_else(|| self.writing.field().text.clone());
            self.history = listed;
            self.recalled = Some(Recalled {
                at: at + 1,
                written,
            });
            self.recall(true);
        }
        does_take
    }

    // Pictures

    /// The shell reads it now. `picture` has no data yet.
    pub(crate) fn attach(&mut self, out: &mut Out, id: u32, picture: Picture, bytes: u64) {
        let name = &picture.name;
        let problem = if self.is_held() {
            STILL_HELD.to_owned()
        } else if !MEDIA_TYPES.contains(&picture.media_type.as_str()) {
            format!("{name} is no PNG, JPEG, GIF or WebP image")
        } else if bytes > MOST_BYTES {
            format!("{name} is larger than {} MB", MOST_BYTES >> 20)
        } else {
            self.attachments.push(Attachment {
                id,
                picture,
                is_read: false,
            });
            return;
        };
        out.notice(problem, true);
    }

    pub fn attached(&mut self, out: &mut Out, id: u32, data: String) {
        let read = self.attachments.iter().map(|it| it.picture.data.len());
        let room = MOST_TOGETHER.saturating_sub(read.sum());
        if data.len() > room {
            return self.drops(out, id, &format!("does not fit: {TOO_LARGE}"));
        }
        let mut attachments = self.attachments.iter_mut();
        if let Some(attachment) = attachments.find(|it| it.id == id && !it.is_read) {
            attachment.picture.data = data;
            attachment.is_read = true;
        }
    }

    pub fn unreadable(&mut self, out: &mut Out, id: u32, reason: &str) {
        self.drops(out, id, &format!("cannot be read: {reason}"));
    }

    fn drops(&mut self, out: &mut Out, id: u32, problem: &str) {
        let mut attachments = self.attachments.iter();
        if let Some(place) = attachments.position(|it| it.id == id && !it.is_read) {
            let Attachment { picture, .. } = self.attachments.remove(place);
            self.stays(out, &format!("{} {problem}", picture.name));
        }
    }

    /// Once it is read.
    pub(crate) fn picture(&self, id: u32) -> Option<&Picture> {
        let mut attachments = self.attachments.iter();
        let attachment = attachments.find(|it| it.id == id && it.is_read);
        attachment.map(|it| &it.picture)
    }

    pub(crate) fn detach(&mut self, id: u32) {
        self.attachments.retain(|it| it.id != id);
    }

    // Sending

    /// Gives the message if it can go out now. `barred` is why nothing can.
    pub(crate) fn send(
        &mut self,
        out: &mut Out,
        agent: &str,
        barred: Option<&str>,
    ) -> Option<Message> {
        let has_text = !self.writing.field().text.trim().is_empty();
        if self.is_held() || !(has_text || self.has_pictures()) {
            return None;
        }
        if let Some(reason) = barred {
            self.stays(out, reason);
            return None;
        }
        if self.attachments.iter().all(|it| it.is_read) {
            return Some(self.take());
        }
        self.held_for = Some(agent.to_owned());
        None
    }

    /// The agent that a held message is for, once every picture is read.
    pub(crate) fn due(&self) -> Option<String> {
        let is_read = self.attachments.iter().all(|it| it.is_read);
        self.held_for.clone().filter(|_| is_read)
    }

    pub(crate) fn unhold(&mut self) {
        self.held_for = None;
    }

    /// What waits for its pictures to go out to this agent stays in the field.
    pub(crate) fn stops(&mut self, agent: &str) {
        self.held_for.take_if(|of| of == agent);
    }

    /// What was to go out stays in the field.
    pub fn stays(&mut self, out: &mut Out, reason: &str) {
        let text = if self.held_for.take().is_some() {
            format!("{reason}. {NOT_SENT}")
        } else {
            reason.to_owned()
        };
        out.notice(text, true);
    }

    pub(crate) fn take(&mut self) -> Message {
        let text = self.writing.field().text.trim().to_owned();
        let pictures = self.attachments.drain(..).map(|it| it.picture).collect();
        self.held_for = None;
        // An earlier message that goes out as it was gives the field back to what was there.
        let written = self.recalled.take().map(|recalled| recalled.written);
        let written = written.unwrap_or_default();
        let caret = written.len();
        self.writing.change(written, caret);
        self.keep();
        Message { text, pictures }
    }

    /// Begins a mention of a file where the user writes.
    pub(crate) fn mention(&mut self) {
        let mut text = self.writing.before().to_owned();
        let rest = self.writing.field().text[text.len()..].to_owned();
        if text.ends_with(|letter: char| !letter.is_whitespace()) {
            text.push(BLANK);
        }
        text.push(MARK);
        let caret = text.len();
        self.writing.change(text + &rest, caret);
        self.keep();
    }

    /// They go before what was written since, in their order. Nothing goes out again by itself, so a
    /// message that was held waits for the user now.
    pub(crate) fn take_back(&mut self, messages: Vec<Message>) {
        if messages.is_empty() {
            return;
        }
        let (since, caret) = match self.recalled.take() {
            Some(Recalled { written, .. }) => {
                let caret = written.len();
                (written, caret)
            }
            None => (self.writing.field().text.clone(), self.writing.caret()),
        };
        let mut texts = Vec::new();
        let mut attachments = Vec::new();
        for Message { text, pictures } in messages {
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
        attachments.append(&mut self.attachments);
        self.attachments = attachments;
        self.held_for = None;
        let mut text = texts.join(BETWEEN);
        if !text.is_empty() && !since.is_empty() {
            text.push_str(BETWEEN);
        }
        let caret = text.len() + caret;
        self.writing.change(text + &since, caret);
        self.keep();
    }

    pub(crate) fn show(&mut self, parts: &mut Vec<SessionPart>) {
        let pictures = self.attachments.iter().map(|it| Attached {
            id: it.id,
            name: it.picture.name.clone(),
            is_read: it.is_read,
        });
        let draft = Draft {
            field: self.writing.field().clone(),
            choices: self.writing.choices(),
            pictures: pictures.collect(),
            is_held: self.is_held(),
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
    use test_case::test_case;

    use super::*;
    const AGENT: &str = "root";
    const PNG: &str = "image/png";
    const DATA: &str = "aW1n";
    const TYPED: &str = "typed";
    const BACK: &str = "back";

    fn picture(media_type: &str) -> Picture {
        Picture {
            name: "a picture".to_owned(),
            media_type: media_type.to_owned(),
            data: String::new(),
        }
    }

    fn typing(text: &str) -> Composer {
        let mut composer = Composer::new("");
        write(&mut composer, text);
        composer
    }

    fn write(composer: &mut Composer, text: &str) {
        let written = Written {
            revision: composer.writing.field().revision,
            text: text.to_owned(),
            caret: u32::MAX,
        };
        assert!(composer.write(written));
    }

    fn kept(composer: &mut Composer) -> String {
        composer.take_draft().expect("the draft changed")
    }

    fn text(composer: &Composer) -> &str {
        &composer.writing.field().text
    }

    fn message(text: &str) -> Message {
        Message {
            text: text.to_owned(),
            pictures: vec![picture(PNG)],
        }
    }

    #[test_case(PNG, 1, true ; "a_picture")]
    #[test_case(PNG, MOST_BYTES + 1, false ; "a_large_one")]
    #[test_case("image/svg+xml", 1, false ; "a_drawing")]
    fn only_some_pictures_are_taken(media_type: &str, bytes: u64, is_taken: bool) {
        let mut out = Out::default();
        let mut composer = Composer::new("");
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
        let sent = composer.send(&mut out, AGENT, None);
        assert!(sent.is_none() && composer.is_held());
        composer.attached(&mut out, 1, DATA.to_owned());
        assert_eq!(composer.due(), None);
        composer.detach(2);
        assert_eq!(composer.due().as_deref(), Some(AGENT));
        let message = composer.take();
        assert_eq!((message.text.as_str(), message.pictures.len()), (TYPED, 1));
        assert!(composer.is_empty() && kept(&mut composer).is_empty());
    }

    #[test]
    fn what_comes_back_goes_before_the_rest_and_holds_nothing() {
        let mut out = Out::default();
        let mut composer = typing(TYPED);
        composer.attach(&mut out, 1, picture(PNG), 1);
        composer.send(&mut out, AGENT, None);
        composer.take_back(vec![message(BACK), message("")]);
        assert!(!composer.is_held());
        let expected = format!("{BACK}{BETWEEN}{TYPED}");
        assert_eq!(text(&composer), expected);
        assert_eq!(composer.writing.caret(), expected.len());
        assert_eq!(kept(&mut composer), expected);
        let ids: Vec<u32> = composer.attachments.iter().map(|it| it.id).collect();
        assert_eq!(ids, [FIRST_RETURNED, FIRST_RETURNED + 1, 1]);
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
        composer.take_back(vec![message(BACK)]);
        assert_eq!(text(&composer), format!("{BACK}{BETWEEN}{TYPED}"));
    }

    #[test]
    fn an_earlier_message_that_goes_out_again_leaves_what_was_written() {
        let mut composer = typing(TYPED);
        composer.remembers(vec!["a".to_owned()]);
        composer.recall(true);
        assert_eq!(composer.take().text, "a");
        assert_eq!(text(&composer), TYPED);
        assert_eq!(kept(&mut composer), TYPED);
        assert_eq!(composer.take().text, TYPED);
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
        composer.follow("a");
        assert_eq!(text(&composer), BACK);
        composer.recall(false);
        assert_eq!(text(&composer), "a");
        let before = composer.writing.field().clone();
        composer.follow("a");
        assert_eq!(*composer.writing.field(), before);
        let mut out = Out::default();
        composer.attach(&mut out, 1, picture(PNG), 1);
        composer.send(&mut out, AGENT, None);
        composer.follow("b");
        assert_eq!(text(&composer), "a");
    }

    #[test]
    fn only_another_message_is_remembered() {
        let mut composer = Composer::new("");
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
        let mut composer = Composer::new("");
        let mut parts = Vec::new();
        composer.show(&mut parts);
        write(&mut composer, TYPED);
        composer.show(&mut parts);
        assert_eq!(parts.len(), 1);
        composer.opens();
        composer.show(&mut parts);
        assert!(matches!(&parts[1], SessionPart::Draft(draft) if draft.field.text == TYPED));
    }
}
