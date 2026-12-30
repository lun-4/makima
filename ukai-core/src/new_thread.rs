//! The form for a new thread.
//!
//! ```text
//! Closed -- Open --> Writing -- Start --> Routing --> Starting --> Go to the thread
//!                       ^                                |
//!                       |                                v
//!                       +---- No ---------------- Asking (copy, or which source) -- yes --> Starting
//! ```
//!
//! - Every choice asks the daemon where a message would go (`RouteMessage`). Only the answer to the
//!   newest question counts.
//! - A whole mention in the text (`ukai_protocol::mentions`) is routed at once and leaves the text.
//! - What a copy takes is asked once for each project. Another machine has other models.
//! - `CONFIRM_CODE` and `PRIMARY_OFFLINE_CODE` become a
//!   [`StartQuestion`](crate::view::StartQuestion), or a reason if there is no copy to choose. The
//!   answer starts exactly what was asked about.
//! - The text is a draft, which outlives the form and the app.
//! - A form that is closed while its thread starts opens nothing, and a failure is a notice.
//! - A thread that failed to start may be there all the same, if only the answer got lost. The same
//!   one again goes with the same id, and the machine starts it once. Another text is another thread.
//! - A thread that was just started may not be in the list yet: who follows it waits 2 s for that.

use std::{collections::BTreeMap, mem};

use ukai_protocol::{CONFIRM_CODE, Message, NewThread as Wanted, PRIMARY_OFFLINE_CODE, mentions};

use makima_client::{Call, Candidate, Failure, Raw, Time, Writing};

use crate::{
    action::{NewThreadAction, SourceAnswer},
    known::Known,
    part::{Part, Turn, read},
    questions::{Asker, Topic},
    stored::Drafts,
    values::{AskId, StreamId},
    view::{
        Choice, MachineChoice, Model, NewThread, Place, Placement, ProjectCopy, StartQuestion, View,
    },
    wire::{
        CopyInfo, CopyPlan, LIST_MODELS, ModelInfo, ModelsOf, PLAN_COPY, PlanOf, ROUTE, Route,
        RouteOf, START, StartOf, Started, WILL_COPY,
    },
};

const MARK: char = '@';
const QUOTE: char = '"';
/// After these, a name in quotes may have blanks in it.
const QUOTED: [&str; 2] = ["project:\"", "node:\""];
const WRITTEN_SINCE: &str =
    "What you wrote while the thread started is not in it. It is there for the next one.";
const NOT_UNDERSTOOD: &str = "the daemon answered something that this version does not know";

#[derive(Default)]
enum Step {
    #[default]
    Writing,
    /// The answer about the whole message starts it.
    Routing,
    Asking {
        thread: Wanted,
        question: StartQuestion,
    },
    Starting {
        thread: Wanted,
        ask: AskId,
    },
}

#[derive(Default)]
pub(crate) struct Form {
    is_open: bool,
    writing: Writing,
    project: Option<String>,
    /// Only if the user named it.
    machine: Option<String>,
    model: Option<String>,
    route: Option<Route>,
    routing: Option<AskId>,
    /// What the newest question about the way was asked with.
    routed_text: String,
    /// What copying a project takes, or why that is not known.
    plans: BTreeMap<String, Result<CopyPlan, String>>,
    /// The project that is being measured.
    measuring: Option<(AskId, String)>,
    models: Option<Vec<Model>>,
    listing: Option<AskId>,
    problem: Option<String>,
    step: Step,
    /// What was in the field when the user pressed the button.
    started_text: String,
    /// To be on screen next.
    started: Option<String>,
    shown: Option<NewThread>,
}

impl Form {
    pub(crate) fn act(&mut self, turn: &mut Turn<'_>, action: NewThreadAction) {
        let is_writing = matches!(self.step, Step::Writing);
        match action {
            NewThreadAction::Open { project } => self.open(turn, project),
            NewThreadAction::Close => self.close(),
            _ if !self.is_open => {}
            NewThreadAction::Write(written) => {
                if self.writing.write(written) {
                    self.typed(turn);
                }
            }
            NewThreadAction::Take { choice } => {
                if self.writing.take(choice) {
                    self.typed(turn);
                }
            }
            NewThreadAction::Models { refresh } => self.list_models(turn, refresh),
            NewThreadAction::Answer(answer) => self.decide(turn, answer),
            _ if !is_writing => {}
            NewThreadAction::Model { model } => self.model = model,
            NewThreadAction::Project { project } => {
                self.project = project;
                self.ask_way(turn, String::new());
            }
            NewThreadAction::Machine { machine } => {
                self.machine = machine;
                self.ask_way(turn, String::new());
            }
            NewThreadAction::Start => {
                let text = self.writing.field().text.trim();
                if !text.is_empty() {
                    let text = text.to_owned();
                    self.started_text.clone_from(&self.writing.field().text);
                    self.step = Step::Routing;
                    self.ask_way(turn, text);
                }
            }
        }
    }

    fn open(&mut self, turn: &mut Turn<'_>, project: Option<String>) {
        if matches!(self.step, Step::Starting { .. }) {
            self.is_open = true;
            // More may have been written for it elsewhere.
            let text = turn.known.drafts.get(Drafts::NEW_THREAD);
            if *text != self.writing.field().text {
                self.writing.change(text.to_owned(), text.len());
            }
            return;
        }
        let mut writing = mem::take(&mut self.writing);
        let text = turn.known.drafts.get(Drafts::NEW_THREAD).to_owned();
        let caret = text.len();
        // A new screen has nothing in its field yet, so this is a new revision in any case.
        writing.change(text, caret);
        *self = Self {
            is_open: true,
            writing,
            project,
            shown: self.shown.take(),
            ..Self::default()
        };
        self.ask_way(turn, String::new());
    }

    fn close(&mut self) {
        self.is_open = false;
        self.routing = None;
        self.measuring = None;
        if !matches!(self.step, Step::Starting { .. }) {
            self.step = Step::Writing;
        }
    }

    fn keep_draft(&self, known: &mut Known) {
        let text = &self.writing.field().text;
        let is_starting = matches!(self.step, Step::Routing | Step::Starting { .. });
        if !is_starting && known.drafts.get(Drafts::NEW_THREAD) != text {
            known.stored.starting = None;
        }
        known.drafts.set(Drafts::NEW_THREAD, text);
    }

    fn typed(&mut self, turn: &mut Turn<'_>) {
        self.keep_draft(turn.known);
        if let Some((from, candidates)) = self.candidates(turn.known) {
            self.writing.offer(from, candidates);
        }
        self.follow_mentions(turn);
    }

    /// Asks where a message goes with what is chosen so far, and with the mentions in `text`.
    fn ask_way(&mut self, turn: &mut Turn<'_>, text: String) {
        self.problem = None;
        self.routed_text.clone_from(&text);
        let message = &Message {
            text,
            project: self.project.clone(),
            machine: self.machine.clone(),
            machine_chosen: self.machine.is_some(),
        };
        let call = Call::new(ROUTE, &RouteOf { message });
        let asker = Asker::NewThread(Topic::Way);
        self.routing = Some(turn.out.ask(asker, call));
    }

    /// The mentions that are whole, then the text without them and its caret in bytes. The word at
    /// the caret may still be typed.
    fn mentions(&self) -> (String, String, usize) {
        let text = &self.writing.field().text;
        let caret = self.writing.caret();
        let before = text[..caret].trim_end_matches(|letter: char| !letter.is_whitespace());
        let rest = &text[before.len()..];
        let taken = mentions::take(before);
        let project = taken.project.as_deref().map(mentions::project);
        let node = taken.node.as_deref().map(mentions::node);
        let named: Vec<String> = project.into_iter().chain(node).collect();
        let caret = caret - before.len() + taken.text.len();
        (named.join(" "), taken.text + rest, caret)
    }

    /// The same ones are not asked about twice: the answer is on its way, or there is a problem.
    fn follow_mentions(&mut self, turn: &mut Turn<'_>) {
        let (named, ..) = self.mentions();
        let is_new = !named.is_empty() && named != self.routed_text;
        if is_new && matches!(self.step, Step::Writing) {
            self.ask_way(turn, named);
        }
    }

    fn routed(&mut self, turn: &mut Turn<'_>, route: Route) {
        let before = self.route.as_ref().map(|route| &route.machine);
        if before != Some(&route.machine) {
            self.model = None;
            self.models = None;
            self.listing = None;
        }
        self.project.clone_from(&route.project);
        self.machine = route.is_machine_chosen.then(|| route.machine.clone());
        if matches!(self.step, Step::Routing) {
            let mut thread = Wanted {
                machine: Some(route.machine.clone()),
                project: route.project.clone(),
                model: self.model.clone(),
                prompt: Some(route.text.clone()).filter(|text| !text.trim().is_empty()),
                ..Wanted::default()
            };
            self.route = Some(route);
            let id = id_of_same(turn.known.stored.starting.as_ref(), &thread);
            thread.id = Some(id.unwrap_or_else(|| turn.known.fresh_id(turn.now)));
            return self.start(turn, thread);
        }
        self.route = Some(route);
        let (named, text, caret) = self.mentions();
        // More may have been typed until the answer came.
        if !named.is_empty() && named == self.routed_text {
            self.writing.change(text, caret);
            self.keep_draft(turn.known);
        }
        self.measure(turn);
        self.follow_mentions(turn);
    }

    /// Asks what a copy takes, which is the same for each machine.
    fn measure(&mut self, turn: &mut Turn<'_>) {
        let Some(route) = &self.route else { return };
        let Some(project) = &route.project else {
            return;
        };
        let is_known = matches!(self.plans.get(project), Some(Ok(_)));
        let is_asked = self.measuring.as_ref().is_some_and(|(_, it)| it == project);
        let targets = route.machines.iter().filter(|it| it.place == WILL_COPY);
        let target = targets.max_by_key(|it| it.machine == route.machine);
        if let Some(target) = target.filter(|_| !is_known && !is_asked) {
            let of = PlanOf {
                project,
                to: &target.machine,
                from: None,
            };
            let asker = Asker::NewThread(Topic::Copy);
            let ask = turn.out.ask(asker, Call::new(PLAN_COPY, &of));
            self.measuring = Some((ask, project.clone()));
        }
    }

    fn list_models(&mut self, turn: &mut Turn<'_>, refresh: bool) {
        if let Some(route) = &self.route
            && (refresh || self.models.is_none())
        {
            let of = ModelsOf {
                machine: Some(&route.machine),
                refresh,
            };
            let asker = Asker::NewThread(Topic::Models);
            // The same ones may come again, and the screen has to say that it waits.
            self.models = None;
            self.listing = Some(turn.out.ask(asker, Call::new(LIST_MODELS, &of)));
        }
    }

    fn start(&mut self, turn: &mut Turn<'_>, thread: Wanted) {
        self.problem = None;
        let call = Call::new(START, &StartOf { thread: &thread });
        let ask = turn.out.ask(Asker::NewThread(Topic::Start), call);
        turn.known.stored.starting = Some(thread.clone());
        self.step = Step::Starting { thread, ask };
    }

    fn decide(&mut self, turn: &mut Turn<'_>, answer: SourceAnswer) {
        let Step::Asking { thread, question } = &mut self.step else {
            return;
        };
        match (answer, question) {
            (SourceAnswer::No, _) => {
                self.step = Step::Writing;
                return;
            }
            (SourceAnswer::Copy, StartQuestion::Copy { .. }) => thread.confirmed = true,
            (SourceAnswer::From { machine }, StartQuestion::ChooseSource { copies, .. })
                if copies.iter().any(|copy| copy.machine == machine) =>
            {
                thread.from = Some(machine);
            }
            _ => return,
        }
        let thread = mem::take(thread);
        self.start(turn, thread);
    }

    fn started(&mut self, turn: &mut Turn<'_>, thread: Wanted, answer: &Result<Raw, Failure>) {
        let failure = match answer {
            Ok(answer) => match read::<Started>(turn.out, START, answer) {
                Some(Started { thread }) => {
                    turn.known.stored.starting = None;
                    // What was written since is not in the thread.
                    let text = &self.writing.field().text;
                    let since = text.strip_prefix(&self.started_text).unwrap_or(text);
                    let since = since.trim_start().to_owned();
                    if !since.is_empty() {
                        turn.out.notice(WRITTEN_SINCE.to_owned(), false);
                    }
                    let caret = since.len();
                    self.writing.change(since, caret);
                    self.keep_draft(turn.known);
                    self.started = self.is_open.then_some(thread);
                    self.close();
                    return;
                }
                None => &Failure::here(NOT_UNDERSTOOD),
            },
            Err(failure) => failure,
        };
        let reason = failure.message.clone();
        if !self.is_open {
            return turn.out.notice(reason, true);
        }
        let data = failure.data.as_ref();
        let question = match failure.code {
            CONFIRM_CODE => {
                let plan = data.and_then(|data| read::<CopyPlan>(turn.out, START, data));
                plan.map(|plan| StartQuestion::Copy {
                    from: plan.from,
                    files: plan.files,
                    bytes: plan.bytes,
                    warnings: plan.warnings,
                    question: plan.confirm,
                })
            }
            PRIMARY_OFFLINE_CODE => {
                let copies = data.and_then(|data| read::<Vec<CopyInfo>>(turn.out, START, data));
                let copies = copies.unwrap_or_default().into_iter();
                let copies: Vec<ProjectCopy> = copies.map(ProjectCopy::from).collect();
                self.problem = Some(reason.clone());
                (!copies.is_empty()).then_some(StartQuestion::ChooseSource {
                    reason: reason.clone(),
                    copies,
                })
            }
            _ => None,
        };
        match question {
            Some(question) => self.step = Step::Asking { thread, question },
            None => self.problem = Some(reason),
        }
    }

    /// What the word at the caret may become, and where that begins.
    fn candidates(&self, known: &Known) -> Option<(usize, Vec<Candidate>)> {
        let before = &self.writing.field().text[..self.writing.caret()];
        let mut marks = before.rmatch_indices(MARK).map(|(at, _)| at);
        let from = marks.find(|at| {
            let typed = &before[at + MARK.len_utf8()..];
            let mut quoted = QUOTED.iter().filter_map(|begin| typed.strip_prefix(begin));
            let is_quoted = quoted.any(|name| !name.contains(QUOTE));
            let starts_word = before[..*at].chars().next_back();
            starts_word.is_none_or(char::is_whitespace)
                && (is_quoted || !typed.contains(char::is_whitespace))
        })?;
        let wanted = before[from..].replace(QUOTE, "").to_lowercase();
        let projects = known.projects.iter().map(|project| {
            let namesakes = known.projects.iter().filter(|it| it.name == project.name);
            let machine = known.machine_name(&project.machine);
            let machine = machine.unwrap_or(&project.machine);
            let detail = format!("{machine}:{}", project.path);
            let is_clear = namesakes.count() == 1;
            candidate(
                mentions::project,
                &project.id,
                &project.name,
                is_clear,
                detail,
            )
        });
        let machines = known.nodes.iter().filter(|node| !node.is_client);
        let machines = machines.map(|node| {
            let namesakes = known.nodes.iter().filter(|it| it.name == node.name);
            let detail = if node.is_online { "" } else { "offline" };
            let is_clear = namesakes.count() == 1;
            candidate(
                mentions::node,
                &node.id,
                &node.name,
                is_clear,
                detail.to_owned(),
            )
        });
        let found = projects.chain(machines).filter(|candidate| {
            let label = candidate.shown.label.replace(QUOTE, "");
            label.to_lowercase().contains(&wanted)
        });
        Some((from, found.collect()))
    }

    /// Whether a thread is on its way, also after the form was closed.
    pub(crate) fn is_starting(&self) -> bool {
        matches!(self.step, Step::Routing | Step::Starting { .. })
    }

    fn view(&self) -> NewThread {
        let route = self.route.as_ref();
        let plan = route.and_then(|route| self.plans.get(route.project.as_ref()?));
        let bytes = plan.and_then(|plan| Some(plan.as_ref().ok()?.bytes));
        let machines = route.iter().flat_map(|route| &route.machines);
        let machines = machines.map(|choice| MachineChoice {
            machine: choice.machine.clone(),
            name: choice.name.clone(),
            placement: choice.placement(bytes),
        });
        let machines: Vec<MachineChoice> = machines.collect();
        let machine = route.map(|route| route.machine.clone());
        let needs_copy = machines.iter().any(|choice| {
            let is_chosen = machine.as_ref() == Some(&choice.machine);
            is_chosen && matches!(choice.placement, Placement::WillCopy { .. })
        });
        let mut warnings: Vec<String> = route
            .and_then(|it| it.warning.clone())
            .into_iter()
            .collect();
        match plan.filter(|_| needs_copy) {
            Some(Ok(plan)) => warnings.extend(plan.warnings.iter().cloned()),
            Some(Err(reason)) => {
                warnings.push(format!("The size of the copy is not known: {reason}"));
            }
            None => {}
        }
        NewThread {
            field: self.writing.field().clone(),
            choices: self.writing.choices(),
            project: self.project.clone(),
            machine,
            is_machine_chosen: self.machine.is_some(),
            machines,
            model: self.model.clone(),
            models: self.models.clone(),
            warnings,
            problem: self.problem.clone(),
            is_starting: self.is_starting(),
            question: match &self.step {
                Step::Asking { question, .. } => Some(question.clone()),
                _ => None,
            },
        }
    }
}

/// If it was `tried` before. What the user said about its copy then does not count.
fn id_of_same(tried: Option<&Wanted>, thread: &Wanted) -> Option<String> {
    let mut tried = tried?.clone();
    let id = tried.id.take();
    tried.from = None;
    tried.confirmed = false;
    id.filter(|_| tried == *thread)
}

/// A name that another one has too, or that cannot be quoted, says nothing.
fn candidate(
    mention: fn(&str) -> String,
    id: &str,
    name: &str,
    is_clear: bool,
    detail: String,
) -> Candidate {
    let is_clear = is_clear && !name.contains(QUOTE);
    let written = mention(if is_clear { name } else { id });
    let label = if is_clear {
        written.clone()
    } else {
        format!("{} ({id})", mention(name))
    };
    Candidate {
        shown: Choice { label, detail },
        insert: written + " ",
    }
}

impl Part for Form {
    fn moved(&mut self, turn: &mut Turn<'_>) {
        let is_writing = self.is_open && matches!(self.step, Step::Writing);
        if is_writing && self.route.is_none() && turn.known.way.is_ok() {
            self.ask_way(turn, String::new());
        }
    }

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
        let Asker::NewThread(topic) = asker else {
            return false;
        };
        let reason = |failure: &Failure| failure.message.clone();
        match topic {
            Topic::Way if self.routing.take_if(|it| *it == ask).is_some() => {
                let route = answer.as_ref().map_err(reason).and_then(|answer| {
                    read(turn.out, ROUTE, answer).ok_or_else(|| NOT_UNDERSTOOD.to_owned())
                });
                match route {
                    Ok(route) => self.routed(turn, route),
                    Err(reason) => {
                        self.problem = Some(reason);
                        self.step = Step::Writing;
                    }
                }
            }
            Topic::Copy => {
                if let Some((_, project)) = self.measuring.take_if(|(it, _)| *it == ask) {
                    let plan = answer.as_ref().map_err(reason).and_then(|answer| {
                        read(turn.out, PLAN_COPY, answer).ok_or_else(|| NOT_UNDERSTOOD.to_owned())
                    });
                    self.plans.insert(project, plan);
                }
            }
            Topic::Models if self.listing.take_if(|it| *it == ask).is_some() => match answer {
                Ok(models) => {
                    let models = read::<Vec<ModelInfo>>(turn.out, LIST_MODELS, models);
                    let models = models.unwrap_or_default().into_iter();
                    self.models = Some(models.map(Model::from).collect());
                }
                Err(failure) => self.problem = Some(reason(failure)),
            },
            Topic::Start => match mem::take(&mut self.step) {
                Step::Starting { thread, ask: it } if it == ask => {
                    self.started(turn, thread, answer);
                }
                step => self.step = step,
            },
            Topic::Way | Topic::Models => {}
        }
        true
    }

    fn forgot(&mut self, _turn: &mut Turn<'_>) {
        *self = Self {
            shown: self.shown.take(),
            ..Self::default()
        };
    }

    fn deadline(&self) -> Option<Time> {
        None
    }

    fn late(&mut self, _turn: &mut Turn<'_>) {}

    fn show(&mut self, _known: &Known, views: &mut Vec<View>) {
        let view = self.is_open.then(|| self.view());
        // The screen is ahead with what the user typed, so that alone is nothing new.
        if let (Some(view), Some(shown)) = (&view, &mut self.shown)
            && view.field.revision == shown.field.revision
        {
            shown.field.clone_from(&view.field);
        }
        if view != self.shown {
            views.push(View::NewThread(view.clone()));
            self.shown = view;
        }
        let place = self.started.take().map(|thread| Place::Thread { thread });
        views.extend(place.map(View::Go));
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};
    use test_case::test_case;
    use ukai_protocol::FAILED_CODE;

    use super::*;
    use crate::{
        Action, Written, effect::Via, out::Out, questions::desk::Desk, replay::Replay,
        stored::Stored,
    };

    const REASON: &str = "desk is offline";
    const APP: &str = "my app";
    const BYTES: u64 = 16;
    const WARNING: &str = "it has a file that git ignores";
    const THREAD: &str = "a thread";

    struct Shown {
        forms: Vec<Option<NewThread>>,
        notices: Vec<String>,
        places: Vec<Place>,
    }

    fn shown(desk: &mut Desk) -> Shown {
        let mut shown = Shown {
            forms: Vec::new(),
            notices: Vec::new(),
            places: Vec::new(),
        };
        for view in desk.views() {
            match view {
                View::NewThread(form) => shown.forms.push(form),
                View::Notice(notice) => shown.notices.push(notice.text),
                View::Go(place) => shown.places.push(place),
                _ => {}
            }
        }
        shown
    }

    fn form(desk: &mut Desk) -> NewThread {
        shown(desk).forms.pop().flatten().expect("it has changed")
    }

    fn act(desk: &mut Desk, act: NewThreadAction) {
        desk.act(Action::NewThread(act));
    }

    fn write_at(desk: &mut Desk, revision: u32, text: &str, caret: usize) {
        act(
            desk,
            NewThreadAction::Write(Written {
                revision,
                text: text.to_owned(),
                caret: u32::try_from(caret).unwrap(),
            }),
        );
    }

    fn write(desk: &mut Desk, revision: u32, text: &str) {
        write_at(desk, revision, text, text.chars().count());
    }

    fn route(text: &str, project: Option<&str>, machine: &str) -> Value {
        json!({
            "text": text,
            "project": project,
            "machine": machine,
            "machine_chosen": true,
            "warning": null,
            "machines": [
                { "machine": "desk", "name": "desk", "place": "primary" },
                { "machine": "laptop", "name": "laptop", "place": "will_copy" },
            ],
        })
    }

    fn plan() -> Value {
        json!({ "from": "desk", "path": "/", "files": 1, "bytes": BYTES, "warnings": [WARNING] })
    }

    /// It is open, and knows where a message without mentions goes.
    fn opened() -> Desk {
        let mut desk = Desk::new(&["desk", "laptop"], &["app", APP]);
        act(&mut desk, NewThreadAction::Open { project: None });
        desk.answer(ROUTE, &route("", None, "desk"));
        desk.views();
        desk
    }

    /// The first text that the core has not changed has this revision.
    const OPENED: u32 = 1;

    fn asked_text(desk: &Desk) -> Option<&str> {
        let asked = desk.asked(ROUTE);
        assert!(asked.len() <= 1, "only the newest counts: {asked:?}");
        asked.first()?["message"]["text"].as_str()
    }

    #[test_case("@project:app", 12, None ; "still_typed")]
    #[test_case("@project:app ", 13, Some("@project:app") ; "whole")]
    #[test_case("@project:a fix it", 10, None ; "typed_before_something")]
    #[test_case("@project:\"my app\" @node:desk é ", 31, Some("@project:\"my app\" @node:desk") ; "two")]
    #[test_case("fix it ", 7, None ; "none")]
    fn whole_mentions_are_routed(text: &str, caret: usize, expected: Option<&str>) {
        let mut desk = opened();
        write_at(&mut desk, OPENED, text, caret);
        assert_eq!(asked_text(&desk), expected);
    }

    #[test]
    fn a_mention_leaves_the_text_once_it_is_routed() {
        let mut desk = opened();
        write(&mut desk, OPENED, "é @node:desk ");
        write(&mut desk, OPENED, "é @node:desk fix");
        assert_eq!(asked_text(&desk), Some("@node:desk"));
        desk.answer(ROUTE, &route("", None, "desk"));
        let field = form(&mut desk).field;
        assert_eq!((field.text.as_str(), field.caret), ("é fix", 5));
        assert_eq!(field.revision, OPENED + 1);
        assert_eq!(asked_text(&desk), None);
    }

    #[test]
    fn a_mention_that_goes_nowhere_stays_and_is_asked_about_once() {
        let mut desk = opened();
        write(&mut desk, OPENED, "@project:no ");
        desk.fail(ROUTE, FAILED_CODE, REASON, &Value::Null);
        assert_eq!(form(&mut desk).problem.as_deref(), Some(REASON));
        write(&mut desk, OPENED, "@project:no f");
        assert_eq!(asked_text(&desk), None);
        write(&mut desk, OPENED, "@project:now f");
        assert_eq!(asked_text(&desk), Some("@project:now"));
    }

    #[test]
    fn a_choice_is_a_mention() {
        let mut desk = opened();
        write(&mut desk, OPENED, "fix @project:\"my a");
        let choices = form(&mut desk).choices;
        let labels: Vec<&str> = choices.iter().map(|it| it.label.as_str()).collect();
        assert_eq!(labels, ["@project:\"my app\""]);
        assert_eq!(choices[0].detail, "desk:/");
        act(&mut desk, NewThreadAction::Take { choice: 0 });
        assert_eq!(asked_text(&desk), Some("@project:\"my app\""));
        desk.answer(ROUTE, &route("", Some(APP), "desk"));
        let form = form(&mut desk);
        assert_eq!(form.field.text, "fix ");
        assert_eq!(form.project.as_deref(), Some(APP));
    }

    #[test]
    fn a_name_that_two_have_is_written_as_an_id() {
        let named = |is_clear| candidate(mentions::node, "1f", "desk", is_clear, String::new());
        assert_eq!(named(true).insert, "@node:desk ");
        assert_eq!(named(false).insert, "@node:1f ");
        assert_eq!(named(false).shown.label, "@node:desk (1f)");
    }

    #[test]
    fn typing_alone_shows_nothing() {
        let mut desk = opened();
        write(&mut desk, OPENED, "fix it");
        assert!(shown(&mut desk).forms.is_empty());
    }

    #[test]
    fn another_machine_has_other_models() {
        let mut desk = opened();
        act(&mut desk, NewThreadAction::Models { refresh: false });
        assert_eq!(desk.asked(LIST_MODELS)[0]["machine"], "desk");
        let model = json!({ "id": "a/b", "provider": "a" });
        desk.answer(LIST_MODELS, &json!([model]));
        let model = Some("a/b".to_owned());
        act(&mut desk, NewThreadAction::Model { model });
        let chosen = form(&mut desk);
        assert_eq!(chosen.model.as_deref(), Some("a/b"));
        assert_eq!(chosen.models.map(|models| models.len()), Some(1));
        let machine = Some("laptop".to_owned());
        act(&mut desk, NewThreadAction::Machine { machine });
        desk.answer(ROUTE, &route("", None, "laptop"));
        let moved = form(&mut desk);
        assert_eq!((moved.model, moved.models), (None, None));
    }

    #[test]
    fn a_copy_is_measured_once_for_each_project() {
        let mut desk = opened();
        let choose = |desk: &mut Desk, project: &str, machine: &str| {
            let chosen = Some(project.to_owned());
            act(desk, NewThreadAction::Project { project: chosen });
            desk.answer(ROUTE, &route("", Some(project), machine));
        };
        choose(&mut desk, "app", "desk");
        desk.answer(PLAN_COPY, &plan());
        let on_primary = form(&mut desk);
        let bytes = Some(BYTES);
        let placement = Placement::WillCopy { bytes };
        assert_eq!(on_primary.machines[1].placement, placement);
        assert!(on_primary.warnings.is_empty());
        choose(&mut desk, APP, "laptop");
        desk.fail(PLAN_COPY, FAILED_CODE, REASON, &Value::Null);
        assert!(form(&mut desk).warnings[0].ends_with(REASON));
        choose(&mut desk, "app", "laptop");
        assert!(desk.asked(PLAN_COPY).is_empty());
        assert_eq!(form(&mut desk).warnings, [WARNING]);
        choose(&mut desk, APP, "laptop");
        assert_eq!(desk.asked(PLAN_COPY).len(), 1);
    }

    /// The thread is on its way.
    fn starting() -> Desk {
        let mut desk = opened();
        write(&mut desk, OPENED, " fix it ");
        act(&mut desk, NewThreadAction::Start);
        assert_eq!(asked_text(&desk), Some("fix it"));
        desk.answer(ROUTE, &route("fix it", None, "desk"));
        assert!(form(&mut desk).is_starting);
        desk
    }

    #[test_case(true ; "that_is_open")]
    #[test_case(false ; "that_was_closed")]
    fn a_thread_that_starts_empties_a_form(is_open: bool) {
        let mut desk = starting();
        if !is_open {
            act(&mut desk, NewThreadAction::Close);
        }
        desk.answer(START, &json!({ "machine": "desk", "thread": THREAD }));
        let after = shown(&mut desk);
        assert_eq!(after.forms, [None]);
        let thread = THREAD.to_owned();
        let place = is_open.then_some(Place::Thread { thread });
        assert_eq!(after.places, Vec::from_iter(place));
        act(&mut desk, NewThreadAction::Open { project: None });
        assert_eq!(form(&mut desk).field.text, "");
    }

    /// The id that the thread is started with, after the user pressed the button.
    fn started_id(desk: &mut Desk, text: &str, machine: &str) -> Value {
        act(desk, NewThreadAction::Start);
        desk.answer(ROUTE, &route(text, None, machine));
        desk.asked(START)[0]["thread"]["id"].clone()
    }

    #[test_case(|_| {}, "desk", true ; "as_it_was")]
    #[test_case(|desk| { act(desk, NewThreadAction::Close); act(desk, NewThreadAction::Open { project: None }); }, "desk", true ; "in_a_new_form")]
    #[test_case(|desk| { desk.wait(1_000); desk.restart(); act(desk, NewThreadAction::Open { project: None }); }, "desk", true ; "after_a_restart")]
    #[test_case(|_| {}, "laptop", false ; "on_another_machine")]
    #[test_case(|desk| { let revision = form(desk).field.revision; write(desk, revision, "x"); write(desk, revision, " fix it "); }, "desk", false ; "written_anew")]
    fn a_thread_whose_answer_got_lost_starts_again_with_its_id(
        meanwhile: fn(&mut Desk),
        machine: &str,
        is_same: bool,
    ) {
        let mut desk = starting();
        let first = desk.asked(START)[0]["thread"]["id"].clone();
        assert!(first.is_string());
        desk.fail(START, FAILED_CODE, REASON, &Value::Null);
        desk.wait(1);
        meanwhile(&mut desk);
        let second = started_id(&mut desk, "fix it", machine);
        assert_eq!(second == first, is_same);
    }

    #[test_case(" fix it  and test it", "and test it" ; "behind_it")]
    #[test_case("something else", "something else" ; "in_its_place")]
    fn what_is_written_while_a_thread_starts_is_kept(text: &str, expected: &str) {
        let mut desk = starting();
        write(&mut desk, OPENED, text);
        desk.answer(START, &json!({ "machine": "desk", "thread": THREAD }));
        desk.wait(1);
        let told = shown(&mut desk).notices;
        act(&mut desk, NewThreadAction::Open { project: None });
        desk.wait(1);
        assert_eq!(form(&mut desk).field.text, expected);
        assert_eq!(told, [WRITTEN_SINCE]);
    }

    #[test]
    fn a_thread_after_one_that_started_is_another_one() {
        let mut desk = starting();
        let first = desk.asked(START)[0]["thread"]["id"].clone();
        desk.answer(START, &json!({ "machine": "desk", "thread": THREAD }));
        desk.wait(1);
        act(&mut desk, NewThreadAction::Open { project: None });
        let revision = form(&mut desk).field.revision;
        write(&mut desk, revision, "fix it");
        assert_ne!(started_id(&mut desk, "fix it", "desk"), first);
    }

    #[test]
    fn a_closed_form_tells_why_nothing_started_and_keeps_the_text() {
        let mut desk = starting();
        act(&mut desk, NewThreadAction::Close);
        desk.fail(START, FAILED_CODE, REASON, &Value::Null);
        assert_eq!(shown(&mut desk).notices, [REASON]);
        act(&mut desk, NewThreadAction::Open { project: None });
        let field = form(&mut desk).field;
        assert_eq!(field.text, " fix it ");
        assert_ne!(field.revision, OPENED);
    }

    #[test]
    fn the_text_outlives_the_app() {
        let reopened = |desk: &mut Desk| {
            desk.restart();
            act(desk, NewThreadAction::Open { project: None });
            form(desk).field
        };
        let mut desk = opened();
        write(&mut desk, OPENED, "half");
        write(&mut desk, OPENED, "half a thought");
        desk.wait(1_000);
        let field = reopened(&mut desk);
        assert_eq!(field.text, "half a thought");

        // The app may be killed any time once it is in the background.
        write(&mut desk, field.revision, "a whole");
        write(&mut desk, field.revision, "a whole thought");
        desk.sleep();
        let field = reopened(&mut desk);
        assert_eq!(field.text, "a whole thought");

        act(&mut desk, NewThreadAction::Start);
        desk.answer(ROUTE, &route("a whole thought", None, "desk"));
        desk.answer(START, &json!({ "machine": "desk", "thread": THREAD }));
        desk.wait(1_000);
        assert_eq!(reopened(&mut desk).text, "");
    }

    #[test]
    fn a_forgotten_device_has_no_draft() {
        let mut desk = opened();
        write(&mut desk, OPENED, "half a thought");
        desk.act(Action::Forget);
        desk.restart();
        act(&mut desk, NewThreadAction::Open { project: None });
        assert_eq!(form(&mut desk).field.text, "");
    }

    #[test]
    fn closing_the_form_before_the_way_is_known_starts_nothing() {
        let mut desk = opened();
        write(&mut desk, OPENED, "fix it");
        act(&mut desk, NewThreadAction::Start);
        act(&mut desk, NewThreadAction::Close);
        desk.answer(ROUTE, &route("fix it", None, "desk"));
        assert!(desk.asked(START).is_empty());
    }

    #[test]
    fn only_an_answer_to_the_question_starts_the_copy() {
        let mut desk = starting();
        let mut told = plan();
        told["confirm"] = REASON.into();
        desk.fail(START, CONFIRM_CODE, REASON, &told);
        let asked = form(&mut desk);
        assert!(matches!(
            asked.question,
            Some(StartQuestion::Copy { bytes: BYTES, .. })
        ));
        let machine = "desk".to_owned();
        let from = NewThreadAction::Answer(SourceAnswer::From { machine });
        act(&mut desk, from);
        act(&mut desk, NewThreadAction::Start);
        assert!(desk.asked(START).is_empty() && asked_text(&desk).is_none());
        act(&mut desk, NewThreadAction::Answer(SourceAnswer::No));
        assert_eq!(form(&mut desk).question, None);
        act(&mut desk, NewThreadAction::Answer(SourceAnswer::Copy));
        assert!(desk.asked(START).is_empty());
    }

    #[test]
    fn a_form_without_a_link_asks_once_there_is_one() {
        let mut known = Known::new(&Replay::start(""), Stored::default());
        let (mut form, mut out) = (Form::default(), Out::default());
        let now = Time::default();
        let mut turn = Turn {
            now,
            known: &mut known,
            out: &mut out,
        };
        form.act(&mut turn, NewThreadAction::Open { project: None });
        turn.out.take_asked();
        form.moved(&mut turn);
        assert!(turn.out.take_asked().is_empty());
        turn.known.way = Ok(Via::Daemon);
        form.moved(&mut turn);
        assert_eq!(turn.out.take_asked().len(), 1);
    }
}
