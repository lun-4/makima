//! What the user typed and has not sent, and how it becomes the draft of the session. What is kept and
//! when it is written is up to [`Drafts`](makima_client::Drafts), and this file has the fields.
//!
//! Everything that replaces the text or pictures in the input box goes through [`App::show_typed`],
//! and everything that writes a draft through [`App::keep_draft_of`].

use std::mem;
use std::time::Instant;

use makima_client::{Chat, NewDraft, Whereabouts};
use makima_domain::id::MakimaId;
use makima_providers::ImageSource;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::components::input::{InputBox, ParkedInput, Submission};
use crate::repaint::Dirty;
use crate::text_buffer::markers::without_markers;

use super::late::Sent;
use super::phase::Phase;
use super::saved::SavedSession;
use super::session::{DRAFT_SAVE_LIMIT, DRAFT_SAVE_PAUSE, UnsavedTyping};
use super::{App, Notice};

pub(super) const MAYBE_SENT: &str = "This may not have arrived. Look before you send it again";
const KEPT_AS_DRAFT: &str = "This was not sent yet, and is the draft of its session now";
const IMAGE_NOT_KEPT: &str =
    "An image that you pasted was not read in time, and is not in the draft";
pub(crate) const NOT_KEPT: &str = "This was not sent and could not be kept";
pub(crate) const REPLACED: &str = "This was not sent, and another client wrote its own draft since";
const MADE_WAY: &str = "This made way for the prompt that you went back to";
pub(crate) const DRAFT_CARRIED: &str = "Kept your unsent prompt in the new session";

/// An image of a draft, with the name that its chip shows. Drafts of older makimas have none.
#[derive(Serialize, Deserialize)]
struct DraftImage {
    #[serde(flatten)]
    source: ImageSource,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    name: Option<String>,
}

/// The text of the draft that {session} has for {chat}, and the number of its images.
fn draft_in(session: SavedSession<'_>, chat: Chat) -> (&str, usize) {
    let draft = session.draft(chat);
    draft.map_or(("", 0), |draft| (draft.text(), draft.pictures().len()))
}

/// The draft that {session} has for {chat}, and the names of its images that have one.
fn found_draft(session: SavedSession<'_>, chat: Chat) -> (Submission, Vec<(ImageSource, String)>) {
    let Some(draft) = session.draft(chat) else {
        return Default::default();
    };
    let images: Vec<DraftImage> = draft
        .pictures()
        .iter()
        .filter_map(|image| {
            serde_json::from_str(image.text())
                .inspect_err(
                    |error| tracing::warn!(%error, "an image of the draft is not readable"),
                )
                .ok()
        })
        .collect();
    let submission = Submission {
        text: draft.text().to_owned(),
        images: images.iter().map(|image| image.source.clone()).collect(),
    };
    let names = images
        .into_iter()
        .filter_map(|DraftImage { source, name }| Some((source, name?)));
    (submission, names.collect())
}

pub(super) fn with_images(count: usize) -> String {
    match count {
        0 => String::new(),
        count => format!(" (with images: {count})"),
    }
}

fn maybe_sent(Sent { text, pictures, .. }: Sent) -> String {
    format!("{MAYBE_SENT}{}:\n{text}", with_images(pictures.len()))
}

impl App {
    /// Whether an image that the user pasted is not here yet.
    pub(crate) fn reads_images(&self) -> bool {
        !self.image_paste_rx.is_empty()
            || self
                .parked_inputs
                .values()
                .flat_map(|parked| &parked.image_pastes)
                .any(|paste| paste.reading.is_empty() && !paste.reading.is_disconnected())
    }

    pub(crate) fn has_images(&self) -> bool {
        self.reads_images() || !self.input_box.pending_images().is_empty()
    }

    /// For a session that is open and not on screen yet: its draft is not in
    /// the empty input box, which must not be taken for it.
    pub(crate) fn hold_draft(&mut self) {
        self.drafts.hide();
    }

    pub(crate) fn is_shown(&self) -> bool {
        self.drafts.is_shown()
    }

    pub(super) fn restore_draft(&mut self) {
        self.drafts.show();
        if self.saved().draft(self.loaded_chat).is_some() {
            let found = self.find_draft(self.loaded_chat);
            self.show_typed(found);
        }
    }

    fn find_draft(&mut self, chat: Chat) -> Submission {
        let (found, names) = found_draft(self.saved(), chat);
        for (source, name) in names {
            self.input_box.name_image(&source, name);
        }
        self.drafts
            .found(chat, found.text.clone(), found.images.clone());
        found
    }

    /// Brings the input of {chat} to the front, and keeps the one that was
    /// there, with the images it waits for.
    pub(super) fn swap_input(&mut self, chat: Chat) {
        self.keep_draft_with(self.loaded_chat, true);
        let mut input = match self.parked_inputs.remove(&chat) {
            Some(input) => input,
            None => self.stored_input(chat),
        };
        self.input_box.swap(&mut input);
        mem::swap(&mut self.image_paste_rx, &mut input.image_pastes);
        let left = mem::replace(&mut self.loaded_chat, chat);
        self.parked_inputs.insert(left, input);
        self.close_command_palette();
        self.file_completion.close();
        self.refresh_at_ref_labels(&self.input_box.buffer.value());
        self.pending_dirty |= Dirty::YES;
    }

    /// The input of a chat that was not in front yet.
    fn stored_input(&mut self, chat: Chat) -> ParkedInput {
        ParkedInput::new(self.find_draft(chat))
    }

    /// Runs {change} on the input of {chat}, which is not in front, and keeps
    /// what that leaves as its draft.
    pub(super) fn change_parked<T>(
        &mut self,
        chat: Chat,
        change: impl FnOnce(&mut InputBox) -> T,
    ) -> T {
        let mut parked = match self.parked_inputs.remove(&chat) {
            Some(parked) => parked,
            None => self.stored_input(chat),
        };
        let changed = self.input_box.with_parked(&mut parked, change);
        self.parked_inputs.insert(chat, parked);
        self.keep_draft_of(chat);
        changed
    }

    /// Keeps the draft of the chat in front.
    pub(super) fn keep_draft(&mut self) {
        self.keep_draft_of(self.loaded_chat);
    }

    /// Puts what is typed in {chat} into the session, with what was sent and only this client knows
    /// of, unless the session was given that already. Pictures that were pasted into the chat in front
    /// wait until it is left.
    pub(super) fn keep_draft_of(&mut self, chat: Chat) {
        self.keep_draft_with(chat, chat != self.loaded_chat);
    }

    fn keep_draft_with(&mut self, chat: Chat, gives_added: bool) {
        if !self.phase.has_draft() {
            return;
        }
        let (drafts, fresh_id) = (&mut self.drafts, MakimaId::generate);
        let new = if chat == self.loaded_chat {
            let (lines, images) = (self.input_box.draft_lines(), self.input_box.draft_images());
            let lines = lines.iter().map(String::as_str);
            drafts.keep(chat, lines, images, gives_added, fresh_id)
        } else if let Some(parked) = self.parked_inputs.get(&chat) {
            let (lines, images) = (parked.draft_lines(), parked.draft_images());
            let lines = lines.iter().map(String::as_str);
            drafts.keep(chat, lines, images, gives_added, fresh_id)
        } else {
            None
        };
        let Some(NewDraft { id, text, pictures }) = new else {
            return;
        };
        let text = (!text.is_empty()).then_some(text);
        let kept = |source: &ImageSource| DraftImage {
            source: source.clone(),
            name: self.input_box.given_image_name(source).map(str::to_owned),
        };
        let images = pictures.map(|images| images.iter().map(|image| json!(kept(image))).collect());
        match self.follows_worker {
            true => self.tell(|calls| calls.set_draft(id, chat, text, images)),
            false => self.save_fixture_draft(id, chat, text, images),
        }
    }

    pub(super) fn show_typed(&mut self, typed: Submission) {
        self.refresh_at_ref_labels(&typed.text);
        self.input_box.replace(typed);
        self.pending_dirty |= Dirty::YES;
    }

    /// Keeps what is typed in front, and the drafts that may have got lost.
    pub(crate) fn persist_input(&mut self) {
        self.keep_draft();
        self.unsaved_typing = None;
        for chat in self.drafts.doubted() {
            self.keep_draft_of(chat);
        }
    }

    /// Keeps the draft once typing pauses, or has gone on for a while. Every
    /// save writes a whole draft to the log, so not every key gets one.
    pub(crate) fn persist_typing(&mut self, now: Instant) {
        let lines = self.input_box.draft_lines().iter().map(String::as_str);
        if self.drafts.has_text(self.loaded_chat, lines) {
            // Images that come or go are no typing.
            return self.persist_input();
        }
        let buffer = &self.input_box.buffer;
        let text_version = (buffer.generation(), buffer.version());
        let typing = self.unsaved_typing.get_or_insert(UnsavedTyping {
            since: now,
            last_edit: now,
            text_version,
        });
        if typing.text_version != text_version {
            typing.text_version = text_version;
            typing.last_edit = now;
        }
        let paused = now.saturating_duration_since(typing.last_edit) >= DRAFT_SAVE_PAUSE;
        if paused || now.saturating_duration_since(typing.since) >= DRAFT_SAVE_LIMIT {
            self.persist_input();
        }
    }

    /// Looks whether what this client wrote last is in the session by now.
    pub(super) fn follow_draft(&mut self) {
        let mut drafts = mem::take(&mut self.drafts);
        let session = self.saved();
        drafts.follow(|chat| draft_in(session, chat));
        self.drafts = drafts;
    }

    /// What this client wrote last may have got lost with the connection, unless
    /// it was seen there.
    pub(crate) fn doubt_draft(&mut self) {
        self.drafts.doubt();
    }

    #[cfg(not(test))]
    fn save_fixture_draft(&self, _: MakimaId, _: Chat, _: Option<String>, _: Option<Vec<Value>>) {}

    #[cfg(test)]
    fn save_fixture_draft(
        &self,
        id: MakimaId,
        chat: Chat,
        draft: Option<String>,
        images: Option<Vec<Value>>,
    ) {
        if let Some(journal) = self.journal() {
            journal.set_draft(id, chat, draft, images);
        }
    }

    /// The fork put {prompt} into the session as the draft of this client,
    /// without images, so the field shows it without their markers, and that
    /// is saved. The images that are pasted here stay.
    /// Another chat than {chat} may have come to the front meanwhile.
    pub(super) fn show_rewound(&mut self, chat: Chat, prompt: String) {
        self.drafts
            .went_back(chat, prompt.clone(), MakimaId::generate());
        let prompt = without_markers(&prompt, usize::MAX);
        if chat != self.loaded_chat {
            let text = self.change_parked(chat, |input| {
                let Submission { text, images } = input.typed();
                input.replace(Submission {
                    text: prompt.clone(),
                    images,
                });
                text
            });
            return self.tell_made_way(&text, &prompt);
        }
        let Submission { text, images } = self.input_box.typed();
        self.tell_made_way(&text, &prompt);
        self.show_typed(Submission {
            text: prompt,
            images,
        });
    }

    fn tell_made_way(&mut self, text: &str, prompt: &str) {
        if !text.trim().is_empty() && text != prompt {
            self.notify(Notice::info(format!("{MADE_WAY}:\n{text}")));
        }
    }

    /// For when the tab goes. Everything that did not reach the worker becomes
    /// the draft, with its images. Hands out what the user has to know: a message that may have
    /// arrived or not is no draft, or it would be sent twice.
    pub(crate) fn leave_input(&mut self) -> Vec<String> {
        if !self.is_shown() {
            return Vec::new();
        }
        self.take_late_answers();
        self.follow_lines();
        self.follow_past_loop();
        let _ = self.poll_image_paste();
        self.attach_parked_images();
        let departed = self.drafts.departed();
        let unsent = departed
            .iter()
            .filter(|sent| sent.whereabouts == Whereabouts::Here);
        let unsent = unsent.map(|sent| sent.text.as_str());
        let unsent = unsent.collect::<Vec<_>>().join("\n");
        let mut told: Vec<String> = self.take_back_sent().into_iter().map(maybe_sent).collect();
        if self.reads_images() {
            told.push(IMAGE_NOT_KEPT.to_owned());
        }
        if !self.phase.has_draft() {
            // The draft that a session was given away with is kept.
            let typed = self.input_box.typed();
            if self.phase != Phase::Giving || self.is_unsaved(self.loaded_chat, &typed) {
                told.extend(self.typed_after(NOT_KEPT));
            }
            // What a rewind puts there takes the place of a draft that was kept.
            let goes = |chat, typed: &Submission| {
                self.phase.is_rewinding() || self.is_unsaved(chat, typed)
            };
            told.extend(self.parked_after(NOT_KEPT, goes));
            return told;
        }
        self.keep_draft_with(self.loaded_chat, true);
        for chat in self.parked_inputs.keys().copied().collect::<Vec<_>>() {
            self.keep_draft_of(chat);
        }
        // Another client may have written one meanwhile.
        self.hear_saved();
        let session = self.saved();
        let is_replaced = |chat| self.drafts.is_replaced(chat, draft_in(session, chat));
        told.extend(self.parked_after(REPLACED, |chat, _| is_replaced(chat)));
        if is_replaced(self.loaded_chat) {
            told.extend(self.typed_after(REPLACED));
        } else if !unsent.is_empty() {
            told.push(format!("{KEPT_AS_DRAFT}:\n{unsent}"));
        }
        told
    }

    /// What was typed while the session went to the daemon is no draft of it. Nobody may be there to
    /// read it when the terminal is gone, so the history keeps it.
    pub(crate) fn remember_what_no_session_has(&mut self) {
        let typed = self.input_box.typed();
        let is_lost = self.phase == Phase::Giving && self.is_unsaved(self.loaded_chat, &typed);
        if is_lost && !typed.text.trim().is_empty() {
            self.input_box.record_and_discard(typed.text);
        }
    }

    /// What [`Self::leave_input`] left to the worker as the draft, once the worker turns out not to
    /// have saved it.
    pub(crate) fn draft_not_kept(&self) -> Vec<String> {
        if !self.phase.has_draft() {
            return Vec::new();
        }
        let mut told = self.parked_after(NOT_KEPT, |chat, _| self.drafts.is_own(chat));
        told.extend(self.typed_after(NOT_KEPT));
        told
    }

    fn typed_after(&self, fate: &str) -> Option<String> {
        let Submission { text, images } = self.input_box.typed();
        let images = with_images(images.len());
        (!self.input_box.is_empty()).then(|| format!("{fate}{images}:\n{text}"))
    }

    /// As [`Self::typed_after`], for {which} of the chats that are not in front.
    fn parked_after(&self, fate: &str, which: impl Fn(Chat, &Submission) -> bool) -> Vec<String> {
        let told = self.parked_inputs.iter().filter_map(|(chat, parked)| {
            let typed = parked.typed();
            if typed.is_empty() || !which(*chat, &typed) {
                return None;
            }
            let (name, images) = (self.name_of(*chat), with_images(typed.images.len()));
            Some(format!(
                "{fate}, in the chat {name}{images}:\n{}",
                typed.text
            ))
        });
        told.collect()
    }

    /// Whether the user changed the input of {chat} into {typed}, by clearing it too, and the session
    /// was not seen to have that.
    fn is_unsaved(&self, chat: Chat, typed: &Submission) -> bool {
        self.drafts.is_unsaved(chat, &typed.text, &typed.images)
    }

    /// Goes on with what was typed in {old}, whose tab this session has now,
    /// unless it has a draft of its own. {old} keeps it too, as its draft: it
    /// was typed there. Only what a lost worker leaves behind can go nowhere
    /// else. The same session has its draft already, and only a change that did
    /// not get there is newer. Clearing was not meant for a draft that nobody
    /// saw here.
    pub(crate) fn take_over_input(&mut self, old: &mut Self) {
        self.input_box.take_image_names(&old.input_box);
        let is_over = old.phase.is_over();
        if is_over {
            old.take_late_answers();
            for sent in old.take_back_sent() {
                self.notify(Notice::warn(maybe_sent(sent)));
            }
        }
        let is_same_session = self.state.id == old.state.id;
        if is_same_session {
            self.take_over_parked(old);
        }
        if !is_same_session && !self.input_box.is_empty() {
            return;
        }
        self.image_paste_rx.append(&mut old.image_paste_rx);
        let typed = old.input_box.typed();
        let is_cleared = typed.is_empty();
        let has_seen = || self.saved().draft(None) == old.saved().draft(None);
        let goes_along = match is_same_session {
            true => old.is_unsaved(old.loaded_chat, &typed) && (!is_cleared || has_seen()),
            false => !is_cleared,
        };
        let is_own = old.drafts.is_own(old.loaded_chat);
        if typed != self.input_box.typed() {
            if goes_along {
                self.show_typed(typed);
                if !is_cleared {
                    self.notify(Notice::info(DRAFT_CARRIED));
                }
            } else if is_own && let Some(told) = old.typed_after(REPLACED) {
                self.notify(Notice::warn(told));
            }
        }
        if is_over {
            old.input_box.discard();
        }
    }

    /// The main chat comes to the front, as it is in this tab too. The other
    /// chats keep what was typed in them, and say it again if it did not
    /// arrive.
    fn take_over_parked(&mut self, old: &mut Self) {
        if old.loaded_chat.is_some() {
            old.swap_input(None);
        }
        self.parked_inputs.extend(old.parked_inputs.drain());
        self.drafts.go_on_from(&mut old.drafts);
        for chat in self.parked_inputs.keys().copied().collect::<Vec<_>>() {
            self.keep_draft_of(chat);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::mem;

    use makima_agent::journal::Draft;
    use makima_domain::id::AgentId;
    use makima_protocol::acp::SESSION_PROMPT;
    use makima_protocol::method::REFERENCES_EXPAND;
    use makima_providers::ImageMediaType;
    use test_case::test_case;

    use crate::components::input::Pasted;
    use crate::text_buffer::markers::{with_all_markers, without_markers_beyond};

    const MARKER_HEAD: &str = "[Image";

    use super::super::outbox::test_support::FarEnd;
    use super::super::phase::Rewind;
    use super::super::saved::saved_in;
    use super::super::tests::test_app;
    use super::*;

    const TRANSCRIPT: &str = "typed by another client";

    /// Two clients show the same thread, and one of them types.
    #[test]
    fn a_client_that_types_nothing_leaves_the_draft_of_another_alone() {
        let mut app = test_app();
        app.persist_input();
        let journal = app.journal().unwrap();
        let other = MakimaId::generate();
        journal.set_draft(other, None, Some(TRANSCRIPT.into()), None);
        app.follow_saved();
        app.persist_input();
        assert!(app.leave_input().is_empty());
        let kept = journal.projection();
        assert_eq!(kept.draft(None).map(|draft| draft.text()), Some(TRANSCRIPT));

        app.input_box.set_input("mine".into());
        app.persist_input();
        // As if that got lost on the way.
        journal.set_draft(other, None, None, None);
        app.persist_input();
        assert!(journal.projection().draft(None).is_none());
        app.doubt_draft();
        app.persist_input();
        let kept = journal.projection();
        assert_eq!(kept.draft(None).map(|draft| draft.text()), Some("mine"));

        // The other one goes on writing, and then the connection breaks.
        app.follow_saved();
        journal.set_draft(other, None, Some("newer".into()), None);
        app.doubt_draft();
        app.persist_input();
        let kept = journal.projection();
        assert_eq!(kept.draft(None).map(|draft| draft.text()), Some("newer"));
    }

    fn screenshot(data: &str) -> ImageSource {
        ImageSource::new(ImageMediaType::Png, data.into())
    }

    /// Two clients show the same thread, and both write.
    #[test]
    fn a_draft_never_has_the_image_of_another_client() {
        let mut app = test_app();
        let journal = app.journal().unwrap();
        let other = MakimaId::generate();
        let theirs = vec![json!(screenshot("dGhlaXJz"))];
        let mine = screenshot("bWluZQ==");
        let kept = |text: &str| {
            let snapshot = journal.projection();
            let draft = snapshot.draft(None).unwrap();
            assert_eq!(draft.text(), text);
            draft.images().to_vec()
        };
        journal.set_draft(other, None, Some("caption".into()), Some(theirs.clone()));
        app.input_box.set_input("unrelated".into());
        app.persist_input();
        assert!(
            kept("unrelated").is_empty(),
            "it was sent with the next one"
        );
        assert!(app.leave_input().is_empty());
        assert!(kept("unrelated").is_empty());

        // Neither loses its own when they take turns, which are not sent again.
        app.input_box.attach_image(mine.clone());
        assert!(app.leave_input().is_empty());
        journal.set_draft(other, None, Some("caption 2".into()), Some(theirs.clone()));
        app.input_box.set_input("mine".into());
        app.persist_input();
        assert_eq!(kept("mine [Image 1]"), [json!(mine)]);
        journal.set_draft(other, None, Some("caption 3".into()), None);
        assert_eq!(kept("caption 3"), theirs);

        // And what this client found is not what it writes over later.
        let mut late = test_app();
        let journal = late.journal().unwrap();
        journal.set_draft(other, None, Some("found".into()), Some(vec![json!(mine)]));
        late.follow_saved();
        late.restore_draft();
        journal.set_draft(other, None, Some("caption".into()), Some(theirs));
        late.input_box.set_input("found, and changed".into());
        late.persist_input();
        let snapshot = journal.projection();
        assert_eq!(snapshot.draft(None).unwrap().images(), [json!(mine)]);
    }

    #[test]
    fn a_draft_keeps_the_names_of_its_images() {
        const NAME: &str = "shot.png";
        let mut app = test_app();
        let image = screenshot("c2hvdA==");
        app.input_box.name_image(&image, NAME.into());
        app.input_box.attach_image(image);
        app.persist_input();
        let kept = app.journal().unwrap().projection();
        let images = kept.draft(None).unwrap().images().to_vec();

        let mut reopened = test_app();
        let journal = reopened.journal().unwrap();
        journal.set_draft(MakimaId::generate(), None, None, Some(images));
        reopened.follow_saved();
        reopened.restore_draft();
        assert_eq!(reopened.input_box.image_name(0).as_deref(), Some(NAME));
    }

    #[test]
    fn the_images_of_a_draft_of_an_older_makima_are_unnamed() {
        const OLD_IMAGE: &str = r#"{"type":"base64","media_type":"image/png","data":"c2hvdA=="}"#;
        const UNNAMED: &str = "image.png";
        let mut app = test_app();
        let journal = app.journal().unwrap();
        let images = vec![serde_json::from_str(OLD_IMAGE).unwrap()];
        journal.set_draft(MakimaId::generate(), None, None, Some(images));
        app.follow_saved();
        app.restore_draft();
        assert_eq!(app.input_box.pending_images(), [screenshot("c2hvdA==")]);
        assert_eq!(app.input_box.image_name(0).as_deref(), Some(UNNAMED));
    }

    /// Another client wrote since, and this one missed events.
    #[test]
    fn a_redraw_leaves_what_is_typed_and_writes_nothing() {
        let mut app = test_app();
        let journal = app.journal().unwrap();
        app.input_box.set_input("mine".into());
        app.input_box.attach_image(screenshot("bWluZQ=="));
        app.persist_input();
        app.follow_saved();
        journal.set_draft(MakimaId::generate(), None, Some(TRANSCRIPT.into()), None);
        app.redraw_session();
        app.persist_input();
        assert_eq!(app.input_box.buffer.value(), "[Image 1] mine");
        assert_eq!(app.input_box.pending_images().len(), 1);
        let kept = journal.projection();
        assert_eq!(kept.draft(None).map(|draft| draft.text()), Some(TRANSCRIPT));
    }

    /// It opened and is not on screen, and what was to take its tab did not come.
    #[test]
    fn a_draft_that_was_never_shown_outlives_a_replacement_that_failed() {
        let mut app = test_app();
        let journal = app.journal().unwrap();
        journal.set_draft(MakimaId::generate(), None, Some(TRANSCRIPT.into()), None);
        app.hold_draft();
        app.phase.replace();
        app.persist_input();
        app.phase.end_replacement();
        app.persist_input();
        assert!(app.leave_input().is_empty());
        assert_eq!(app.phase, Phase::Live);
        let kept = journal.projection();
        assert_eq!(kept.draft(None).map(|draft| draft.text()), Some(TRANSCRIPT));

        app.restore_resumed_session();
        assert_eq!(app.input_box.buffer.value(), TRANSCRIPT);
    }

    #[test_case(Rewind::Looks; "nothing is taken back yet")]
    #[test_case(Rewind::Commits; "the draft makes way")]
    fn leaving_during_a_rewind_loses_nothing(stage: Rewind) {
        let mut app = test_app();
        app.input_box.set_input("mine".into());
        app.input_box.attach_image(screenshot("bWluZQ=="));
        app.phase.rewind(stage);
        let told = app.leave_input().join("\n");
        let kept = app.journal().unwrap().projection();
        let told_if_unsaved = app.draft_not_kept();
        match stage {
            Rewind::Looks => {
                assert_eq!(told, "");
                assert!(told_if_unsaved.join("\n").contains("mine"));
                let kept = kept.draft(None).unwrap();
                assert_eq!((kept.text(), kept.images().len()), ("[Image 1] mine", 1));
            }
            Rewind::Commits => {
                assert!(told.contains("mine") && told.contains("images: 1"));
                assert!(told_if_unsaved.is_empty(), "it was told already");
                assert!(kept.draft(None).is_none());
            }
        }
    }

    #[test]
    fn an_image_that_was_sent_leaves_the_draft_also_when_another_is_pasted() {
        let mut app = test_app();
        app.input_box.attach_image(screenshot("c2VudA=="));
        app.keep_draft_with(None, true);
        app.input_box.take_pending_images();
        app.input_box.attach_image(screenshot("bmV4dA=="));
        app.input_box.set_input("next".into());
        app.persist_input();
        let kept = app.journal().unwrap().projection();
        let images = kept.draft(None).unwrap().images();
        assert_eq!(images, [json!(screenshot("bmV4dA=="))]);
    }

    /// Its images do not come back, so neither do their markers, and the draft
    /// without them is saved.
    #[test]
    fn a_rewound_prompt_comes_back_without_markers() {
        const PROMPT: &str = "went back to this";
        let mut app = test_app();
        app.finish_root_rewind(format!("{PROMPT} [Image 1]"));
        assert_eq!(app.input_box.buffer.value(), PROMPT);
        app.persist_input();
        let kept = app.journal().unwrap().projection();
        assert_eq!(kept.draft(None).map(|draft| draft.text()), Some(PROMPT));
    }

    #[test]
    fn what_was_typed_before_a_rewind_is_shown_and_its_image_stays() {
        const PROMPT: &str = "went back to this";
        let mut app = test_app();
        app.input_box.set_input("mine".into());
        app.input_box.attach_image(screenshot("bWluZQ=="));
        app.finish_root_rewind(PROMPT.into());
        assert_eq!(app.input_box.buffer.value(), format!("{PROMPT} [Image 1]"));
        assert_eq!(app.input_box.pending_images().len(), 1);
        assert!(app.last_notice().unwrap().contains("mine"));
    }

    #[test]
    fn who_leaves_hears_that_another_client_wrote_over_the_draft() {
        let mut app = test_app();
        app.input_box.set_input("mine".into());
        app.persist_input();
        app.follow_saved();
        let journal = app.journal().unwrap();
        journal.set_draft(MakimaId::generate(), None, Some(TRANSCRIPT.into()), None);
        let told = app.leave_input().join("\n");
        assert!(told.contains(REPLACED) && told.contains("mine"), "{told}");
        let kept = journal.projection();
        assert_eq!(kept.draft(None).map(|draft| draft.text()), Some(TRANSCRIPT));
    }

    /// The next session in the tab gets it all, also an image still being read.
    #[test_case(Phase::Live, true; "typed in the session before")]
    #[test_case(Phase::WorkerLost { restarts: true }, false; "typed after the worker was lost")]
    fn what_is_typed_goes_along_into_the_next_session(phase: Phase, stays: bool) {
        const SAVED: &str = "saved before";
        const TYPED: &str = "saved before, and more";
        const NAME: &str = "mine.png";
        let (mut old, mut next) = (test_app(), test_app());
        if !stays {
            next.state.id = old.state.id;
            next.input_box.set_input(SAVED.into());
        }
        old.input_box.set_input(TYPED.into());
        old.input_box
            .name_image(&screenshot("bWluZQ=="), NAME.into());
        old.input_box.attach_image(screenshot("bWluZQ=="));
        let (read, reading) = flume::bounded(1);
        old.image_paste_rx.push(reading.into());
        old.phase = phase;

        next.take_over_input(&mut old);

        assert_eq!(next.last_notice(), Some(DRAFT_CARRIED));
        read.send(Ok(screenshot("bGF0ZQ==").into())).unwrap();
        let _ = next.poll_image_paste();
        let both = format!("[Image 1] {TYPED} [Image 2]");
        assert_eq!(next.input_box.buffer.value(), both);
        assert_eq!(next.input_box.pending_images().len(), 2);
        assert_eq!(next.input_box.image_name(0).as_deref(), Some(NAME));
        assert!(old.leave_input().is_empty());
        let kept = old.journal().unwrap().projection();
        let images = kept.draft(None).map(|draft| draft.images().len());
        assert_eq!(images, stays.then_some(1));
    }

    /// The session of {old} in another worker, which found {draft} in it.
    fn restart(old: &mut App, draft: &str) -> App {
        let mut next = test_app();
        let journal = next.journal().unwrap();
        journal.set_draft(MakimaId::generate(), None, Some(draft.into()), None);
        next.restore_resumed_session();
        next.state.id = old.state.id;
        old.phase = Phase::WorkerLost { restarts: true };
        next.take_over_input(old);
        next.persist_input();
        next
    }

    const FOUND: &str = "found on coming";

    #[test_case("", FOUND => String::new(); "cleared")]
    #[test_case("", TRANSCRIPT => TRANSCRIPT; "cleared, and another client wrote")]
    #[test_case(FOUND, TRANSCRIPT => TRANSCRIPT; "unchanged, and another client wrote")]
    #[test_case("mine", TRANSCRIPT => "mine"; "changed, and another client wrote")]
    fn only_a_change_goes_along_into_the_same_session(typed: &str, restored: &str) -> String {
        let mut old = test_app();
        let journal = old.journal().unwrap();
        journal.set_draft(MakimaId::generate(), None, Some(FOUND.into()), None);
        old.restore_resumed_session();
        old.input_box.set_input(typed.into());
        // This client never hears that it arrived.
        old.persist_input();

        let next = restart(&mut old, restored);

        let kept = next.journal().unwrap().projection();
        let shown = next.input_box.buffer.value();
        assert_eq!(kept.draft(None).map_or("", Draft::text), shown);
        shown
    }

    #[test]
    fn a_saved_draft_that_another_client_replaced_is_shown_after_a_restart() {
        let mut old = test_app();
        old.input_box.set_input("mine".into());
        old.persist_input();
        old.follow_saved();

        let next = restart(&mut old, TRANSCRIPT);

        assert_eq!(next.input_box.buffer.value(), TRANSCRIPT);
        let told = next.last_notice().unwrap();
        assert!(told.contains(REPLACED) && told.contains("mine"), "{told}");
    }

    #[test]
    fn a_session_with_a_draft_of_its_own_keeps_it() {
        let (mut old, mut next) = (test_app(), test_app());
        next.input_box.set_input(TRANSCRIPT.into());
        old.input_box.set_input("mine".into());
        old.phase.replace();
        next.take_over_input(&mut old);
        assert_eq!(next.input_box.buffer.value(), TRANSCRIPT);
        assert!(old.leave_input().is_empty());
        let kept = old.journal().unwrap().projection();
        assert_eq!(kept.draft(None).map(|draft| draft.text()), Some("mine"));
    }

    /// The worker is lost, or the tab goes while it is stuck.
    #[test_case(Phase::WorkerLost { restarts: false }; "the worker is lost")]
    #[test_case(Phase::Live; "the worker is stuck")]
    fn who_leaves_hears_of_every_chat(phase: Phase) {
        let mut app = test_app();
        let child = Some(AgentId::generate());
        app.persist_input();
        app.phase = phase;
        app.input_box.set_input("for the main chat".into());
        app.swap_input(child);
        app.input_box.set_input("for the child".into());
        let mut told = app.leave_input();
        told.extend(app.draft_not_kept());
        let told = told.join("\n");
        assert!(told.contains("for the main chat"), "{told}");
        assert!(told.contains("for the child"), "{told}");
        assert!(told.contains("in the chat Main"), "{told}");
    }

    #[test]
    fn an_image_that_was_read_behind_another_chat_is_kept() {
        let mut app = test_app();
        app.persist_input();
        let (read, reading) = flume::bounded(1);
        let (unread, never) = flume::bounded(1);
        app.image_paste_rx.extend([reading.into(), never.into()]);
        app.swap_input(Some(AgentId::generate()));
        read.send(Ok(screenshot("bWluZQ==").into())).unwrap();
        assert!(app.reads_images(), "leaving waits for the other one");
        assert!(app.leave_input().contains(&IMAGE_NOT_KEPT.to_owned()));
        drop(unread);
        let kept = app.journal().unwrap().projection();
        let images = kept.draft(None).map(|draft| draft.images().to_vec());
        assert_eq!(images, Some(vec![json!(screenshot("bWluZQ=="))]));
    }

    #[test]
    fn a_rewind_behind_another_chat_tells_what_made_way() {
        const PROMPT: &str = "went back to this";
        let mut app = test_app();
        app.input_box.set_input("mine".into());
        app.persist_input();
        app.swap_input(Some(AgentId::generate()));
        app.finish_root_rewind(PROMPT.into());
        assert!(app.input_box.is_empty());
        assert!(app.last_notice().unwrap().contains("mine"));
        app.swap_input(None);
        assert_eq!(app.input_box.buffer.value(), PROMPT);
    }

    #[test]
    fn a_draft_of_another_chat_keeps_its_image_in_the_next_worker() {
        let (mut old, mut next) = (test_app(), test_app());
        let child = Some(AgentId::generate());
        old.persist_input();
        old.swap_input(child);
        old.input_box.attach_image(screenshot("bWluZQ=="));
        old.swap_input(None);
        old.follow_saved();
        next.persist_input();
        next.state.id = old.state.id;
        old.phase = Phase::WorkerLost { restarts: true };
        next.take_over_input(&mut old);

        next.swap_input(child);
        next.input_box.set_input("a caption".into());
        next.persist_input();

        let kept = next.journal().unwrap().projection();
        let kept = kept.draft(child).unwrap();
        assert_eq!(
            (kept.text(), kept.images().len()),
            ("a caption [Image 1]", 1)
        );
    }

    const REFUSED: &str = "refused";

    type Step = (&'static str, fn(&mut User));

    const STEPS: &[Step] = &[
        ("writes", User::write),
        ("writes", User::write),
        ("pastes an image", User::paste_image),
        ("the image is read", User::finish_image),
        ("the image is read", User::finish_image),
        ("sends", User::send),
        ("sends", User::send),
        ("is answered", User::answer),
        ("is answered", User::answer),
        ("another client writes", User::other_writes),
        ("the connection breaks or is back", User::connect),
        ("rewinds", User::rewind),
        ("rewinds", User::rewind),
        ("leaves and comes back", User::leave_and_come_back),
        ("is killed and begins again", User::die),
        ("clears the input", User::clear),
        ("the worker is replaced", User::replace_worker),
        ("the worker is replaced", User::replace_worker),
        ("looks at another chat", User::switch_chat),
        ("looks at another chat", User::switch_chat),
        ("edits a queued message", User::edit_queued),
        ("the queue answers", User::answer_queued),
        ("an agent drops a message", User::drop_message),
    ];

    /// Plugins replace it before the message goes out.
    const REFERENCE: &str = "@skill:one";

    #[derive(Clone)]
    struct Waiting {
        request: i64,
        agent: AgentId,
        sent: Submission,
        is_delivered: bool,
    }

    /// One user of a session into which another client writes too, over a
    /// connection that breaks. No text and no image is given twice.
    struct User {
        seed: u64,
        random: fastrand::Rng,
        app: App,
        worker: FarEnd,
        texts: Vec<String>,
        images: Vec<String>,
        /// Texts and images that must not come back.
        cleared: Vec<String>,
        given: usize,
        /// What the agents have, with the request that brought it unless that was forgotten.
        sent: Vec<(Option<i64>, Submission)>,
        waiting: Vec<Waiting>,
        /// Queued messages on their way back into the input.
        taken: Vec<(i64, Submission)>,
        entries: u64,
        child: Option<AgentId>,
        /// The chat that is taken back.
        rewound: Option<AgentId>,
        reading: Vec<(flume::Sender<Result<Pasted, String>>, String)>,
        /// On earlier visits, and on leaving.
        shown: String,
        is_cut: bool,
        other: MakimaId,
        network: MakimaId,
        did: Vec<&'static str>,
    }

    fn both([main, child]: [Submission; 2]) -> Submission {
        Submission {
            text: format!("{} {}", main.text, child.text),
            images: [main.images, child.images].concat(),
        }
    }

    /// The words of {text}, but for the `[Image N]` of its images.
    fn words(text: &str) -> impl Iterator<Item = String> {
        let is_marker = |word: &str| {
            word == MARKER_HEAD
                || word
                    .strip_suffix(']')
                    .is_some_and(|n| n.parse::<usize>().is_ok())
        };
        text.split_whitespace()
            .filter(move |word| !is_marker(word))
            .map(str::to_owned)
    }

    fn names<'a>(
        images: impl IntoIterator<Item = &'a ImageSource>,
    ) -> impl Iterator<Item = String> {
        images.into_iter().map(|image| image.data.to_string())
    }

    impl User {
        fn new(seed: u64) -> Self {
            let mut app = test_app();
            Self {
                seed,
                random: fastrand::Rng::with_seed(seed),
                worker: app.far_end(),
                app,
                texts: Vec::new(),
                images: Vec::new(),
                cleared: Vec::new(),
                given: 0,
                sent: Vec::new(),
                waiting: Vec::new(),
                taken: Vec::new(),
                entries: 0,
                child: Some(AgentId::generate()),
                rewound: None,
                reading: Vec::new(),
                shown: String::new(),
                is_cut: false,
                other: MakimaId::generate(),
                network: MakimaId::generate(),
                did: Vec::new(),
            }
        }

        fn name(&mut self, kind: &str) -> String {
            self.given += 1;
            format!("{kind}{}", self.given)
        }

        fn draft(&self, chat: Option<AgentId>) -> Submission {
            let kept = self.app.journal().unwrap().projection();
            found_draft((&saved_in(&kept)).into(), chat).0
        }

        /// Of the main chat and the child.
        fn drafts(&self) -> [Submission; 2] {
            [None, self.child].map(|chat| self.draft(chat))
        }

        /// Everything in an input box, also of a chat that was not opened yet.
        fn held(&self) -> Submission {
            let typed = [None, self.child].map(|chat| {
                if chat == self.app.loaded_chat {
                    return self.app.input_box.typed();
                }
                self.app
                    .parked_inputs
                    .get(&chat)
                    .map_or_else(|| found_draft(self.app.saved(), chat).0, ParkedInput::typed)
            });
            both(typed)
        }

        fn write_as(&self, client: MakimaId, chat: Option<AgentId>, draft: &Submission) {
            let images = draft.images.iter().map(|image| json!(image)).collect();
            let journal = self.app.journal().unwrap();
            journal.set_draft(client, chat, Some(draft.text.clone()), Some(images));
        }

        fn write_both(&self, client: impl Fn() -> MakimaId, drafts: &[Submission; 2]) {
            for (chat, draft) in [None, self.child].into_iter().zip(drafts) {
                self.write_as(client(), chat, draft);
            }
        }

        fn switch_chat(&mut self) {
            let chat = match self.app.loaded_chat {
                None => self.child,
                Some(_) => None,
            };
            self.with_app(|app| app.swap_input(chat));
        }

        /// Another client goes on, or this one begins anew. Nobody answers it for what was before.
        fn goes_on_as(&mut self, app: App) -> App {
            self.waiting.clear();
            self.taken.clear();
            for (request, _) in &mut self.sent {
                *request = None;
            }
            let old = mem::replace(&mut self.app, app);
            self.worker = self.app.far_end();
            old
        }

        fn some_sent(&mut self) -> Option<(Option<i64>, Submission)> {
            let index = self.random.usize(..self.sent.len().max(1));
            (index < self.sent.len()).then(|| self.sent.remove(index))
        }

        fn edit_queued(&mut self) {
            if self.is_cut || self.app.phase.is_rewinding() || !self.app.input_box.is_empty() {
                return;
            }
            let Some((request, sent)) = self.some_sent() else {
                return;
            };
            // Only the worker knows its images.
            if !sent.images.is_empty() {
                return self.sent.push((request, sent));
            }
            self.entries += 1;
            let (entry, agent) = (self.entries, self.app.agent_in(self.app.loaded_chat));
            self.worker.queues(agent, entry, &sent.text);
            let id = json!({ "submission": entry }).to_string();
            self.with_app(|app| {
                app.hear_lines();
                app.take_out(agent, &id, true);
            });
            let request = self.worker.asked_to_give_back().unwrap();
            self.taken.push((request, sent));
        }

        fn answer_queued(&mut self) {
            if self.is_cut || self.app.phase == Phase::Rewinding(Rewind::Commits) {
                return;
            }
            let index = self.random.usize(..self.taken.len().max(1));
            if index < self.taken.len() {
                let (request, sent) = self.taken.remove(index);
                self.worker.gives_back(request, Some(&sent));
                self.frame();
            }
        }

        fn drop_message(&mut self) {
            if self.is_cut || self.app.phase == Phase::Rewinding(Rewind::Commits) {
                return;
            }
            match self.some_sent() {
                Some((Some(request), _)) => {
                    self.worker.drops(request);
                    self.frame();
                }
                Some(kept) => self.sent.push(kept),
                None => {}
            }
        }

        /// Without a connection, what the app writes gets lost.
        fn with_app(&mut self, act: impl FnOnce(&mut App)) {
            let before = self.drafts();
            act(&mut self.app);
            if self.is_cut {
                self.write_both(|| self.network, &before);
            }
        }

        fn frame(&mut self) {
            self.with_app(|app| {
                app.hear_lines();
                let _ = app.poll_image_paste();
                app.persist_input();
            });
            self.reading.retain(|(read, _)| !read.is_disconnected());
            if !self.is_cut {
                self.app.follow_saved();
            }
        }

        fn write(&mut self) {
            if !self.app.phase.is_rewinding() {
                let text = self.name("text");
                let _ = self.app.input_box.handle_paste(&format!(" {text} "));
                self.texts.push(text);
            }
        }

        fn paste_image(&mut self) {
            if !self.app.phase.is_rewinding() {
                let image = self.name("image");
                let (read, reading) = flume::bounded(1);
                self.app.image_paste_rx.push(reading.into());
                self.images.push(image.clone());
                self.reading.push((read, image));
            }
        }

        fn finish_image(&mut self) {
            if let Some((read, image)) = self.random.choice(&self.reading) {
                let _ = read.try_send(Ok(screenshot(image).into()));
            }
        }

        fn send(&mut self) {
            let Submission { text, images } = self.app.input_box.typed();
            let sent = Submission {
                text: text.trim().to_owned(),
                images,
            };
            let reads_images = !self.app.image_paste_rx.is_empty();
            if self.app.phase.is_rewinding() || reads_images || sent.is_empty() {
                return;
            }
            if self.is_cut {
                return;
            }
            let agent = self.app.agent_in(self.app.loaded_chat);
            let is_unsent = |waiting: &Waiting| !waiting.is_delivered && waiting.agent == agent;
            // What waits for plugins holds back what is sent behind it.
            let waits_behind = self.waiting.iter().any(is_unsent);
            let is_delivered = self.random.bool() && !waits_behind;
            let typed = sent.clone();
            let mut sent = sent;
            if !is_delivered {
                sent.text = format!("{REFERENCE} {}", sent.text);
            }
            let is_delivered = is_delivered && !sent.text.contains(REFERENCE);
            let on_its_way = sent.clone();
            self.with_app(move |app| {
                app.send(agent, on_its_way, true).unwrap();
                app.accept_submission(&typed);
            });
            let method = match is_delivered {
                true => SESSION_PROMPT,
                false => REFERENCES_EXPAND,
            };
            let request = self.worker.asked(method).unwrap();
            self.waiting.push(Waiting {
                request,
                agent,
                sent,
                is_delivered,
            });
        }

        fn answer(&mut self) {
            if self.is_cut || self.app.phase == Phase::Rewinding(Rewind::Commits) {
                return;
            }
            let index = self.random.usize(..self.waiting.len().max(1));
            if index >= self.waiting.len() {
                return;
            }
            let waiting = self.waiting.remove(index);
            let request = waiting.request;
            if self.random.u8(..3) == 0 {
                self.worker.refuses(request, REFUSED);
                return self.frame();
            }
            if waiting.is_delivered {
                self.worker.admits(request, waiting.agent);
                self.sent.push((Some(request), waiting.sent));
                return self.frame();
            }
            self.worker
                .answers(request, &json!({ "text": waiting.sent.text }));
            self.frame();
            self.waiting.push(Waiting {
                request: self.worker.asked(SESSION_PROMPT).unwrap(),
                is_delivered: true,
                ..waiting
            });
        }

        /// The app saw by then what it wrote itself, if that arrived.
        fn other_writes(&mut self) {
            self.frame();
            let text = self.name("other");
            let images = vec![screenshot(&self.name("their-image"))];
            self.write_as(self.other, None, &Submission { text, images });
        }

        /// Not between an answer and the draft that follows from it: nobody can
        /// tell the session then.
        fn connect(&mut self) {
            self.frame();
            self.is_cut = !self.is_cut;
            if self.is_cut {
                // None of it had arrived. The draft of this moment is the first that gets lost.
                self.worker.breaks();
                self.waiting.clear();
                self.taken.clear();
                for (request, _) in &mut self.sent {
                    *request = None;
                }
                self.frame();
            } else {
                self.app.doubt_draft();
                self.app.redraw_session();
                self.frame();
            }
        }

        fn rewind(&mut self) {
            match self.app.phase {
                _ if self.is_cut => {}
                Phase::Rewinding(Rewind::Commits) => {
                    self.app.phase.end_rewind();
                    if let Some(prompt) = self.fork() {
                        match self.rewound {
                            None => self.app.finish_root_rewind(prompt),
                            Some(child) => self.app.finish_child_rewind(child, prompt),
                        }
                    }
                }
                Phase::Rewinding(Rewind::Looks) if self.random.bool() => {
                    self.app.phase.end_rewind();
                }
                Phase::Rewinding(Rewind::Looks) => self.app.phase.rewind(Rewind::Commits),
                _ => {
                    self.rewound = self.app.loaded_chat;
                    self.app.phase.rewind(Rewind::Looks);
                }
            }
        }

        /// As the worker does it, unless that fails.
        fn fork(&mut self) -> Option<String> {
            let prompt = self.random.bool().then(|| self.name("prompt"))?;
            self.texts.push(prompt.clone());
            let draft = Submission {
                text: prompt.clone(),
                images: Vec::new(),
            };
            self.write_as(MakimaId::generate(), self.rewound, &draft);
            Some(prompt)
        }

        fn clear(&mut self) {
            if !self.app.phase.is_rewinding() {
                let Submission { text, images } = self.app.input_box.typed();
                self.cleared.extend(words(&text).chain(names(&images)));
                self.app.input_box.clear();
            }
        }

        /// While the connection is broken, so that the app does not hear of
        /// what became of the draft.
        fn replace_worker(&mut self) {
            if !self.is_cut || self.app.phase.is_rewinding() {
                return;
            }
            let found = self.drafts();
            let mut next = test_app();
            next.hold_draft();
            let mut old = self.goes_on_as(next);
            self.write_both(MakimaId::generate, &found);
            self.app.restore_resumed_session();
            self.app.state.id = old.state.id;
            old.phase = Phase::WorkerLost { restarts: true };
            self.app.take_over_input(&mut old);
            self.remember_notices(&old);
            self.is_cut = false;
            self.go_on_with(&self.held());
        }

        fn remember_notices(&mut self, app: &App) {
            for notice in app.notices() {
                self.shown += &notice.text;
                self.shown += "\n";
            }
        }

        /// {found} is the user's from here on, whose ever it was.
        fn go_on_with(&mut self, found: &Submission) {
            for text in words(&found.text) {
                if text != REFERENCE && !self.texts.contains(&text) {
                    self.texts.push(text);
                }
            }
            for image in names(&found.images) {
                if !self.images.contains(&image) {
                    self.images.push(image);
                }
            }
            self.write();
            self.frame();
        }

        /// Whoever comes back finds the draft, whose ever it is, and goes on
        /// with it.
        fn leave_and_come_back(&mut self) {
            let before = self.drafts();
            let mut told = self.app.leave_input();
            if self.is_cut {
                self.write_both(|| self.network, &before);
                told.extend(self.app.draft_not_kept());
            }
            let told = told.join("\n");
            self.reading.retain(|(read, _)| !read.is_disconnected());
            for (_, unread) in mem::take(&mut self.reading) {
                assert!(told.contains(IMAGE_NOT_KEPT), "{}", self.story());
                self.images.retain(|image| *image != unread);
            }
            self.shown += &told;
            self.shown += "\n";
            self.waiting.clear();
            self.taken.clear();
            if self.app.phase == Phase::Rewinding(Rewind::Commits) {
                self.fork();
            }
            let drafts = self.drafts();
            let found = both(drafts.clone());
            // Who leaves without a connection cannot clear the draft.
            let is_found = |cleared: &String| {
                words(&found.text)
                    .chain(names(&found.images))
                    .any(|name| name == *cleared)
            };
            self.cleared.retain(|cleared| !is_found(cleared));
            self.check(&found);

            let old = self.goes_on_as(test_app());
            self.remember_notices(&old);
            self.find(&drafts);
        }

        /// Nobody told anything, and the worker goes on with what it has.
        fn die(&mut self) {
            self.frame();
            if self.is_cut || self.app.phase.is_rewinding() {
                return;
            }
            self.taken.clear();
            let waiting = mem::take(&mut self.waiting).into_iter();
            let (delivered, unsent): (Vec<_>, Vec<_>) =
                waiting.partition(|waiting| waiting.is_delivered);
            let delivered = delivered.into_iter().map(|waiting| (None, waiting.sent));
            self.sent.extend(delivered);
            for (_, unread) in mem::take(&mut self.reading) {
                self.images.retain(|image| *image != unread);
            }
            let drafts = self.drafts();
            // Pictures in the field wait until the chat is left.
            let kept = drafts.iter().flat_map(|draft| names(&draft.images));
            let kept: Vec<String> = kept.collect();
            let held = self.held().images;
            let lost = names(&held).filter(|image| !kept.contains(image));
            let lost: Vec<String> = lost.collect();
            self.images.retain(|image| !lost.contains(image));
            // Another client may have written over the draft, which nobody hears any more.
            let is_mine = |text: String| text == REFERENCE || self.texts.contains(&text);
            if !words(&drafts[0].text).all(is_mine) {
                let unsent = unsent.into_iter().map(|waiting| waiting.sent);
                for Submission { text, images } in unsent.chain([self.held()]) {
                    self.shown += &format!("{text}{}\n", with_images(images.len()));
                }
            }
            self.check(&both(drafts.clone()));
            let old = self.goes_on_as(test_app());
            self.remember_notices(&old);
            self.find(&drafts);
        }

        /// Whoever begins again finds these.
        fn find(&mut self, drafts: &[Submission; 2]) {
            self.app.hold_draft();
            self.write_both(MakimaId::generate, drafts);
            self.app.restore_resumed_session();
            let found = &drafts[0];
            let count = found.images.len();
            let marked = with_all_markers(without_markers_beyond(&found.text, count), count);
            let typed = self.app.input_box.typed();
            let is_found = typed.text == marked && typed.images == found.images;
            assert!(is_found, "{}", self.story());
            self.is_cut = false;
            self.other = MakimaId::generate();
            self.go_on_with(&both(drafts.clone()));
        }

        fn story(&self) -> String {
            format!("user {}: {:?}", self.seed, self.did)
        }

        /// {held} is what the user finds here, or on coming back.
        fn check(&self, held: &Submission) {
            let story = self.story();
            let notices = self.app.notices().iter().map(|notice| &*notice.text);
            let shown = notices.fold(self.shown.clone(), |shown, notice| shown + notice + "\n");
            let sent = self.sent.iter().map(|(_, sent)| sent);
            let waiting = self.waiting.iter().map(|waiting| &waiting.sent);
            let waiting = waiting.chain(self.taken.iter().map(|(_, sent)| sent));
            let kept: Vec<&Submission> = sent.chain(waiting).chain([held]).collect();
            for name in words(&held.text).chain(names(&held.images)) {
                let is_back = self.cleared.contains(&name);
                assert!(!is_back, "{name} was cleared and is back. {story}");
            }

            let texts: Vec<String> = kept.iter().flat_map(|kept| words(&kept.text)).collect();
            for text in &self.texts {
                let count = texts.iter().filter(|kept| *kept == text).count();
                assert!(count < 2, "{text} is there {count} times. {story}");
                let is_shown = words(&shown).any(|shown| shown == *text);
                let is_known = count == 1 || is_shown || self.cleared.contains(text);
                assert!(is_known, "{text} is lost. {story}");
            }
            let images: Vec<String> = kept.iter().flat_map(|kept| names(&kept.images)).collect();
            let mut gone = 0;
            for image in &self.images {
                let count = images.iter().filter(|kept| *kept == image).count();
                assert!(count < 2, "{image} is there {count} times. {story}");
                let is_read = self.reading.iter().all(|(_, reading)| reading != image);
                let is_cleared = self.cleared.contains(image);
                gone += usize::from(count == 0 && is_read && !is_cleared);
            }
            // Images are shown by their number.
            let counts = shown.split("with images: ").skip(1);
            let counts = counts.filter_map(|rest| rest.split(')').next()?.parse::<usize>().ok());
            assert!(gone <= counts.sum(), "{gone} images are lost. {story}");

            let draft = self.draft(None);
            let texts = words(&draft.text).filter(|text| text != REFERENCE);
            let texts = texts.map(|text| self.texts.contains(&text));
            let images = names(&draft.images).map(|image| self.images.contains(&image));
            let mine: Vec<bool> = texts.chain(images).collect();
            let is_of_one = mine.iter().all(|one| *one == mine[0]);
            assert!(is_of_one, "a draft of two clients: {}. {story}", draft.text);
        }

        fn act(&mut self) {
            let (name, step) = STEPS[self.random.usize(..STEPS.len())];
            self.did.push(name);
            step(self);
            // Some things happen before the next frame.
            if self.random.u8(..4) > 0 {
                self.frame();
                self.check(&self.held());
            }
        }
    }

    /// Everything that the user gave is sent, on its way, in the input box or
    /// the draft, and only once; or else it was shown.
    #[test]
    fn nothing_that_the_user_gave_is_lost_or_there_twice() {
        const USERS: u64 = 40;
        const STEPS_EACH: usize = 80;
        for seed in 0..USERS {
            let mut user = User::new(seed);
            for _ in 0..STEPS_EACH {
                user.act();
            }
        }
    }
}
