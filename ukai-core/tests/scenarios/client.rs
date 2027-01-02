//! A shell around the core: it carries out the effects in a [`World`], and does what the user of a
//! scenario does.

use std::{
    collections::{BTreeMap, VecDeque},
    fmt::Debug,
};

use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, from_str, from_value, json, to_string};
use ukai_core::{
    Action, ComposeAction, DialogAction, Effect, Input, Key, LinkId, NewThreadAction,
    PermissionChoice, QuestionId, Raw, SessionAction, SourceAnswer, Start, StreamId, Time, Via,
    Written,
    replay::Replay,
    view::{Answers, MOMENT},
};

use crate::{
    Played, Tested,
    seen::{Seen, SeenThread},
    text,
    world::{Dial, Link, World},
};

const SLOT: &str = "ukai.core";
const DEVICE: &str = "phone";
const NODE: &str = "ea4a6c63e29c520abef5507b132ec5f9954776aebebe7b92421eea691446d22c";
/// More steps than any scenario takes without a new one from outside.
const MOST_WAITS: usize = 10;
const MOST_INPUTS: usize = 1_000;
const MOST_HISTORY: usize = 100;
const KEY_BYTES: usize = 32;
const HEX: u32 = 16;
/// No scenario asks for what came of it.
const NOBODYS: QuestionId = QuestionId(0);

struct Image {
    id: u32,
    data: String,
}

pub struct Client {
    pub world: World,
    pub seen: Seen,
    replay: Replay<Tested>,
    start: Start,
    inputs: VecDeque<Input>,
    wake_at: Option<Time>,
    fresh_keys: u8,
    images: BTreeMap<String, Image>,
    last_image: u32,
    /// What was read out of a text that may have a ticket in it.
    code: Option<Value>,
    is_told: bool,
}

impl Client {
    pub fn new(scenario: &Value, welcome: Value, is_told: bool) -> Self {
        let mut start = Replay::start("");
        start.is_served = scenario["over"] != "net";
        start.screen.has_milestones = scenario["milestones"] == true;
        if let Some(stored) = scenario.get("stored") {
            start.stored.insert(SLOT.to_owned(), slot(stored));
        }
        Self {
            world: World {
                welcome,
                ..World::default()
            },
            seen: Seen::default(),
            replay: Replay::of(start.clone()),
            start,
            inputs: VecDeque::from([Input::Awake]),
            wake_at: None,
            fresh_keys: 0,
            images: BTreeMap::new(),
            last_image: 0,
            code: None,
            is_told,
        }
    }

    pub fn look(&self) -> Value {
        let mut seen = self.seen.look();
        if let Some(code) = &self.code {
            seen["code"] = code.clone();
        }
        seen
    }

    /// Until nothing follows any more from what happened.
    pub fn settle(&mut self) -> Played {
        for _ in 0..MOST_INPUTS {
            let Some(input) = self.inputs.pop_front() else {
                return Ok(());
            };
            let effects = self.replay.give(through_json(&input));
            if self.is_told {
                println!("{input:?}");
            }
            for effect in effects {
                if self.is_told {
                    println!("  {effect:?}");
                }
                self.carry_out(match effect {
                    // Its bytes are not in the JSON.
                    Effect::Write { .. } => effect,
                    effect => through_json(&effect),
                });
            }
        }
        Err("the core never rests".to_owned())
    }

    fn carry_out(&mut self, effect: Effect) {
        match effect {
            Effect::Join { key, .. } => {
                self.world.keys.insert(key.0);
                let node = NODE.to_owned();
                self.inputs.push_back(Input::Joined { node });
            }
            Effect::Leave => {
                let world = &mut self.world;
                let links = world.links.iter().map(|link| link.id);
                let links = links.chain(world.dials.iter().map(|dial| dial.link));
                for link in links.collect::<Vec<LinkId>>() {
                    world.end_link(link);
                }
            }
            Effect::Dial { link, node, places } => {
                self.world.dials.push(Dial { link, node, places });
            }
            Effect::HangUp { link } => self.world.end_link(link),
            Effect::Open { stream, via } => self.open(stream, via),
            Effect::Write { stream, bytes } => {
                let answers = self.world.hear(stream, &bytes);
                if !answers.is_empty() {
                    self.says(stream, &answers);
                }
            }
            Effect::Close { stream } => self.end(stream),
            Effect::Save { save, slot, text } => {
                match text {
                    Some(text) => self.start.stored.insert(slot, text),
                    None => self.start.stored.remove(&slot),
                };
                let problem = None;
                self.inputs.push_back(Input::Saved { save, problem });
            }
            Effect::Show(views) => {
                if let Some(thread) = self.seen.show(views) {
                    self.open_thread(&thread);
                }
                self.inputs.push_back(Input::Drawn);
            }
            Effect::WakeAt(at) => self.wake_at = at,
            Effect::Answer { .. } | Effect::Log(_) => {}
        }
    }

    fn open(&mut self, stream: StreamId, via: Via) {
        let link = match via {
            Via::Daemon => None,
            Via::Link(link) => Some(link),
        };
        let is_up = |link| self.world.links.iter().any(|up| up.id == link);
        if link.is_some_and(|link| !is_up(link)) {
            return;
        }
        self.world.open(stream, link);
        if let Some(reason) = self.world.gone.clone().filter(|_| link.is_none()) {
            self.cut(stream, &reason);
        }
    }

    fn end(&mut self, stream: StreamId) {
        let mut streams = self.world.streams.iter_mut();
        if let Some(stream) = streams.find(|it| it.id == stream) {
            stream.is_over = true;
        }
    }

    pub fn cut(&mut self, stream: StreamId, reason: &str) {
        self.end(stream);
        let reason = Some(reason.to_owned());
        self.inputs.push_back(Input::Closed { stream, reason });
    }

    /// The daemon is gone, or whatever a link goes to.
    pub fn cut_all(&mut self, reason: &str) {
        for link in std::mem::take(&mut self.world.links) {
            self.world.end_link(link.id);
            self.inputs.push_back(Input::LinkLost {
                link: link.id,
                reason: Some(reason.to_owned()),
            });
        }
        let open = self.world.streams.iter().filter(|stream| !stream.is_over);
        for stream in open.map(|stream| stream.id).collect::<Vec<_>>() {
            self.cut(stream, reason);
        }
        self.world.gone = Some(reason.to_owned());
    }

    /// All `lines` come in one chunk.
    pub fn says(&mut self, stream: StreamId, lines: &[String]) {
        let bytes = (lines.join("\n") + "\n").into_bytes();
        self.inputs.push_back(Input::Received { stream, bytes });
    }

    /// `up` is the name of the stream on which nodes greet each other.
    pub fn answer_dial(&mut self, node: &str, up: Option<&str>, fails: &str) -> Played {
        let at = self.world.dials.iter().position(|dial| dial.node == node);
        let at = at.ok_or_else(|| format!("{node} is not dialed"))?;
        let link = self.world.dials.remove(at).link;
        self.inputs.push_back(match up {
            Some(name) => {
                self.world.links.push(Link {
                    id: link,
                    first_stream: Some(name.to_owned()),
                });
                Input::LinkUp { link }
            }
            None => Input::LinkLost {
                link,
                reason: Some(fails.to_owned()),
            },
        });
        Ok(())
    }

    pub fn wait(&mut self, ms: u64) -> Played {
        let end = self.replay.now().0 + ms;
        for _ in 0..MOST_INPUTS {
            let Some(at) = self.wake_at.take_if(|at| at.0 <= end) else {
                self.replay.wait(end - self.replay.now().0);
                return Ok(());
            };
            self.replay.wait(at.0.saturating_sub(self.replay.now().0));
            self.inputs.push_back(Input::Tick);
            self.settle()?;
        }
        Err("the core wakes up all the time".to_owned())
    }

    pub fn read_image(&mut self, name: &str, is_read: bool) -> Played {
        let image = self.images.get(name);
        let image = image.ok_or_else(|| format!("{name} was not attached"))?;
        let (id, data) = (image.id, image.data.clone());
        self.compose(if is_read {
            ComposeAction::Attached { id, data }
        } else {
            let reason = "gone".to_owned();
            ComposeAction::Unreadable { id, reason }
        })
    }

    /// Another client of this device, such as a second tab, writes a slot or deletes it.
    pub fn store(&mut self, slot: &str, text: Option<String>) {
        let slot = slot.to_owned();
        match &text {
            Some(text) => self.start.stored.insert(slot.clone(), text.clone()),
            None => self.start.stored.remove(&slot),
        };
        self.inputs.push_back(Input::Stored { slot, text });
    }

    pub fn has_stored(&self, slot: &str) -> bool {
        self.start.stored.contains_key(slot)
    }

    /// What was sent before, the oldest first.
    pub fn history(&mut self) -> Played<Value> {
        let mut found: Vec<String> = Vec::new();
        let recall = |client: &mut Self, is_older| {
            client.compose(ComposeAction::Recall { is_older })?;
            client.settle()?;
            let thread = client.seen.thread.as_ref();
            Ok::<_, String>(thread.map(|thread| thread.typed.revision))
        };
        let mut revision = self.seen.thread.as_ref().map(|it| it.typed.revision);
        for _ in 0..MOST_HISTORY {
            let next = recall(self, true)?;
            if next == revision {
                break;
            }
            revision = next;
            let thread = self.seen.thread.as_ref();
            found.extend(thread.map(|thread| thread.typed.text.clone()));
        }
        for _ in &found {
            recall(self, false)?;
        }
        found.reverse();
        Ok(json!(found))
    }

    fn give(&mut self, action: Action) -> Played {
        self.inputs.push_back(Input::Act(action));
        Ok(())
    }

    fn form(&mut self, act: NewThreadAction) -> Played {
        self.give(Action::NewThread(act))
    }

    fn in_thread(&mut self, act: SessionAction) -> Played {
        let thread = self.seen.thread.as_ref().ok_or("no thread is open")?;
        let thread = thread.id.clone();
        self.give(Action::Thread { thread, act })
    }

    pub fn look_at(&mut self, call: &str) -> Played {
        self.in_thread(SessionAction::Look {
            call: call.to_owned(),
            is_seen: true,
        })
    }

    fn compose(&mut self, act: ComposeAction) -> Played {
        self.in_thread(SessionAction::Compose(act))
    }

    fn in_dialog(&mut self, act: DialogAction) -> Played {
        let thread = self.seen.thread.as_ref();
        let dialog = thread.and_then(|thread| thread.dialog.as_ref());
        let id = dialog.ok_or("no dialog is open")?.id;
        self.in_thread(SessionAction::Dialog { id, act })
    }

    fn choose(&mut self, label: &str) -> Played {
        let option = self.option(label)?;
        self.in_dialog(DialogAction::Choose { option })
    }

    fn option(&self, label: &str) -> Played<u32> {
        let thread = self.seen.thread.as_ref();
        let dialog = thread.and_then(|thread| thread.dialog.as_ref());
        let mut options = dialog.iter().flat_map(|dialog| &dialog.options);
        let option = options.position(|option| option.label == label);
        let option = option.ok_or_else(|| format!("{label} is not offered"))?;
        u32::try_from(option).map_err(|error| error.to_string())
    }

    fn open_thread(&mut self, thread: &str) {
        self.leave_thread();
        self.seen.thread = Some(SeenThread::new(thread));
        let thread = thread.to_owned();
        self.inputs.push_back(Input::Act(Action::Open { thread }));
    }

    fn leave_thread(&mut self) {
        if let Some(SeenThread { id: thread, .. }) = self.seen.thread.take() {
            self.inputs.push_back(Input::Act(Action::Leave { thread }));
        }
    }

    fn write(&mut self, text: &str) -> Played {
        let thread = self.seen.thread.as_mut().ok_or("no thread is open")?;
        text.clone_into(&mut thread.typed.text);
        let written = written(thread.typed.revision, text);
        self.compose(ComposeAction::Write(written))
    }

    /// What the user of a scenario does.
    pub fn act(&mut self, step: &Value) -> Played {
        let thread = || step["thread"].as_str().unwrap_or_default().to_owned();
        match text(&step["user"]) {
            "open" => {
                self.open_thread(&thread());
                Ok(())
            }
            "leave" => {
                self.leave_thread();
                Ok(())
            }
            "awake" => {
                self.inputs.push_back(Input::Awake);
                Ok(())
            }
            "asleep" => {
                self.inputs.push_back(Input::Asleep);
                Ok(())
            }
            "touch" => self.touch(step),
            "save_late" => self.in_thread(SessionAction::SaveLate {
                question: NOBODYS,
                editor: step["editor"].as_u64().unwrap_or_default(),
                text: text(&step["text"]).to_owned(),
            }),
            "restart" => {
                if let Some(address) = step.get("address") {
                    text(address).clone_into(&mut self.start.text);
                }
                self.restart();
                Ok(())
            }
            "forget" => self.give(Action::Forget),
            "read_code" => {
                let problem = self.replay.ticket_problem(text(&step["text"]));
                self.code = Some(match problem {
                    None => json!({ "ok": true }),
                    Some(problem) => json!({ "ok": false, "problem": problem }),
                });
                Ok(())
            }
            "enroll" => {
                self.code = None;
                self.fresh_keys += 1;
                self.give(Action::Enroll {
                    ticket: text(&step["code"]).to_owned(),
                    name: text(&step["name"]).to_owned(),
                    key: Key([self.fresh_keys; KEY_BYTES]),
                })
            }
            "stop_thread" => self.ask_about("_ukai/threads/stop", &thread()),
            "delete_thread" => self.ask_about("_ukai/threads/delete", &thread()),
            "type" => self.write(text(&step["text"])),
            "send" => {
                if let Some(text) = step["text"].as_str() {
                    self.write(text)?;
                }
                self.compose(ComposeAction::Send)
            }
            "attach" => self.attach(&step["image"]),
            "stop" => self.in_thread(SessionAction::Stop),
            "escape" => self.in_thread(SessionAction::Escape),
            "put_off" => self.in_thread(SessionAction::PutOff),
            "take_up" => self.in_thread(SessionAction::TakeUp),
            "cover" => self.in_thread(SessionAction::Cover { is_covered: true }),
            "uncover" => self.in_thread(SessionAction::Cover { is_covered: false }),
            "edit_queued" => {
                let id = step["entry"].to_string();
                self.in_thread(SessionAction::EditQueued { id })
            }
            "delete_queued" => {
                let id = step["entry"].to_string();
                self.in_thread(SessionAction::DeleteQueued { id })
            }
            "agent" => {
                let agent = step["agent"].as_str().map(str::to_owned);
                self.in_thread(SessionAction::Agent { agent })
            }
            "tasks" => {
                let are_shown = step["are_shown"] != false;
                self.in_thread(SessionAction::Tasks { are_shown })
            }
            "look" => self.look_at(text(&step["call"])),
            "answer" => self.answer(step),
            "rewind" => self.in_thread(SessionAction::Rewind),
            "choose" => self.choose(text(&step["option"])),
            "history" => self.in_thread(SessionAction::History),
            "remove" => {
                let option = self.option(text(&step["option"]))?;
                self.in_dialog(DialogAction::Remove { option })
            }
            "close_dialog" => self.in_dialog(DialogAction::Close),
            "write_new" => {
                let named = |key: &str| step[key].as_str().map(str::to_owned);
                let project = named("project");
                self.form(NewThreadAction::Open { project })?;
                self.settle()?;
                if let Some(machine) = named("machine") {
                    let machine = Some(machine);
                    self.form(NewThreadAction::Machine { machine })?;
                    self.settle()?;
                }
                let typed = &mut self.seen.new_text;
                text(&step["text"]).clone_into(&mut typed.text);
                let written = written(typed.revision, &typed.text);
                self.form(NewThreadAction::Write(written))
            }
            "start" => self.form(NewThreadAction::Start),
            "agree" => self.form(NewThreadAction::Answer(SourceAnswer::Copy)),
            "copy_from" => {
                let machine = text(&step["machine"]).to_owned();
                self.form(NewThreadAction::Answer(SourceAnswer::From { machine }))
            }
            other => Err(format!("no user can {other}")),
        }
    }

    /// Something that a plugin shows. Of what there is only one, it needs no `id`.
    fn touch(&mut self, step: &Value) -> Played {
        self.in_thread(SessionAction::Surface {
            name: text(&step["surface"]).to_owned(),
            id: step["id"].as_u64().unwrap_or_default(),
            event: raw(step["event"].clone()),
        })
    }

    fn ask_about(&mut self, method: &str, thread: &str) -> Played {
        let known = self.seen.threads.iter().find(|known| known.id == thread);
        let known = known.ok_or_else(|| format!("{thread} is not in the list"))?;
        let params = json!({ "machine": known.machine, "thread": thread });
        self.give(Action::Ask {
            question: None,
            method: method.to_owned(),
            params: raw(params),
        })
    }

    fn attach(&mut self, image: &Value) -> Played {
        self.last_image += 1;
        let id = self.last_image;
        let (name, data) = (text(&image["name"]), text(&image["data"]));
        self.compose(ComposeAction::Attach {
            id,
            name: name.to_owned(),
            media_type: text(&image["type"]).to_owned(),
            bytes: data.len() as u64,
        })?;
        let data = data.to_owned();
        self.images.insert(name.to_owned(), Image { id, data });
        if image["waits"] == true {
            Ok(())
        } else {
            self.read_image(name, true)
        }
    }

    fn wait_for_answers(&mut self) -> Played {
        for _ in 0..MOST_WAITS {
            let thread = self.seen.thread.as_ref();
            if thread.is_none_or(|thread| thread.answers == Answers::Taken) {
                return Ok(());
            }
            self.wait(MOMENT.as_millis() as u64)?;
        }
        Err("no answer is ever taken".to_owned())
    }

    /// Always to the oldest ask, and unless it says `at_once`, when that takes an answer.
    fn answer(&mut self, step: &Value) -> Played {
        if step["at_once"] != true {
            self.wait_for_answers()?;
        }
        let thread = self.seen.thread.as_ref();
        let ask = thread.and_then(SeenThread::first_ask);
        let ask = ask.ok_or("nothing is asked")?.to_owned();
        let act = if let Some(choice) = step.get("permission") {
            let choice = match step["guidance"].as_str() {
                Some(guidance) => PermissionChoice::DenyWithGuidance {
                    guidance: guidance.to_owned(),
                },
                None => from_value(choice.clone()).map_err(|error| error.to_string())?,
            };
            SessionAction::Permit { ask, choice }
        } else if let Some(answers) = step.get("answers") {
            let answers = from_value(answers.clone()).map_err(|error| error.to_string())?;
            let feedback = step
                .get("feedback")
                .and_then(Value::as_str)
                .map(str::to_owned);
            SessionAction::Answer {
                ask,
                answers,
                feedback,
            }
        } else {
            SessionAction::Done { ask }
        };
        self.in_thread(act)
    }

    /// The client is killed and comes back with what it had stored.
    fn restart(&mut self) {
        self.assert_same_again();
        let now = self.replay.now();
        self.world.end_all();
        self.replay = Replay::of(self.start.clone());
        self.replay.wait(now.0 - self.replay.now().0);
        self.seen = Seen::default();
        self.images.clear();
        self.code = None;
        self.wake_at = None;
        self.inputs = VecDeque::from([Input::Awake]);
    }

    /// The same inputs give the same effects.
    pub fn assert_same_again(&self) {
        self.replay.assert_same_again();
    }
}

/// As between every shell and the core, which is a file of its own.
fn through_json<T: Serialize + DeserializeOwned + PartialEq + Debug>(value: &T) -> T {
    let read = from_str(&to_string(value).expect("it can be written")).expect("it can be read");
    assert_eq!(*value, read);
    read
}

fn written(revision: u32, text: &str) -> Written {
    Written {
        revision,
        text: text.to_owned(),
        caret: u32::try_from(text.chars().count()).unwrap_or(u32::MAX),
    }
}

fn raw(value: Value) -> Raw {
    from_value(value).expect("any JSON will do")
}

/// What an enrolled device kept, as the core stores it.
fn slot(stored: &Value) -> String {
    let key = text(&stored["key"]).as_bytes().chunks(2).map(|pair| {
        let digits = pair.iter().map(|digit| char::from(*digit));
        digits.fold(0, |byte, digit| byte * HEX + digit.to_digit(HEX).unwrap())
    });
    let device = json!({
        "key": key.collect::<Vec<_>>(),
        "name": DEVICE,
        "relay": stored["relay"],
        "first": stored["first"],
        "machines": stored["machines"],
        "directory": {},
    });
    json!({ DEVICE: device }).to_string()
}
