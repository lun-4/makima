//! Plays `scenarios/` against the core, and in ukai-web against its `.wasm`.
//! `.agents/makima-plans/120-ukai-core-behaviour.md` says what each step means. `not_yet.txt` has
//! the scenarios that the core fails, and one that passes has to leave it.
//!
//! `SCENARIO=send cargo nextest run -p ukai-core --test scenarios --no-capture` plays those with
//! `send` in their name, listed or not, and prints what happens.

#[path = "scenarios/client.rs"]
mod client;
#[path = "scenarios/seen.rs"]
mod seen;
#[path = "scenarios/world.rs"]
mod world;

use std::{collections::BTreeMap, env, fs, path::Path};

use serde_json::{Value, json};

use self::client::Client;

const FOLDER: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../ukai-core/scenarios");
const NOT_YET: &str = include_str!("scenarios/not_yet.txt");
const ONLY: &str = "SCENARIO";
const WELCOME: &str = "parts/welcome.json";
const HAS: &str = "has";

type Played<T = ()> = Result<T, String>;
// What they are played to. Each of the two crates has its own.
include!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/scenarios/tested.rs"
));

fn read(name: &str) -> Value {
    let text = fs::read_to_string(Path::new(FOLDER).join(name));
    let text = text.unwrap_or_else(|error| panic!("{name}: {error}"));
    serde_json::from_str(&text).unwrap_or_else(|error| panic!("{name}: {error}"))
}

fn list(value: &Value) -> &[Value] {
    value.as_array().map_or(&[], Vec::as_slice)
}

fn text(value: &Value) -> &str {
    value.as_str().unwrap_or_default()
}

/// The steps with all that they include.
fn flat(steps: &Value) -> Vec<Value> {
    let steps = list(steps).iter();
    let steps = steps.flat_map(|step| match step.get("include") {
        Some(file) => flat(&read(text(file))),
        None => vec![step.clone()],
    });
    steps.collect()
}

/// Where `value` is not what `wanted` says. A field that `wanted` does not name may be anything.
fn differences(wanted: &Value, value: Option<&Value>, at: &str) -> Vec<String> {
    let no = || {
        let value = value.map_or_else(|| "absent".to_owned(), Value::to_string);
        vec![format!("{at} is {value} and not {wanted}")]
    };
    match (wanted, value) {
        (Value::Array(wanted), Some(Value::Array(values))) if wanted.len() == values.len() => {
            let pairs = wanted.iter().zip(values).enumerate();
            let wrong = pairs.flat_map(|(index, (wanted, value))| {
                differences(wanted, Some(value), &format!("{at}[{index}]"))
            });
            wrong.collect()
        }
        (Value::Object(fields), Some(Value::String(value))) if fields.contains_key(HAS) => {
            if value.contains(text(&fields[HAS])) {
                Vec::new()
            } else {
                no()
            }
        }
        (Value::Object(wanted), Some(Value::Object(values))) if !wanted.contains_key(HAS) => {
            let wrong = wanted.iter().flat_map(|(key, wanted)| {
                differences(wanted, values.get(key), &format!("{at}.{key}"))
            });
            wrong.collect()
        }
        _ if Some(wanted) == value => Vec::new(),
        _ => no(),
    }
}

fn fits(wanted: &Value, value: &Value) -> bool {
    differences(wanted, Some(value), "it").is_empty()
}

fn field_at<'a>(value: &'a Value, path: &str) -> Option<&'a Value> {
    path.split('.').try_fold(value, |at, key| at.get(key))
}

fn ensure(is_right: bool, problem: impl FnOnce() -> String) -> Played {
    if is_right { Ok(()) } else { Err(problem()) }
}

/// Puts the ids of requests that the client made in place of `{"$id": name}`.
fn with_ids(message: &Value, asked: &BTreeMap<String, Value>) -> Value {
    match message {
        Value::Object(fields) => {
            let name = fields.get("$id").and_then(Value::as_str);
            if let Some(id) = name.and_then(|name| asked.get(name)) {
                return id.clone();
            }
            let fields = fields.iter();
            fields
                .map(|(key, value)| (key.clone(), with_ids(value, asked)))
                .collect()
        }
        Value::Array(items) => items.iter().map(|item| with_ids(item, asked)).collect(),
        other => other.clone(),
    }
}

struct Player {
    client: Client,
    /// The ids of requests that the scenario gave a name.
    asked: BTreeMap<String, Value>,
}

impl Player {
    fn play(&mut self, step: &Value) -> Played {
        let Some(fields) = step.as_object() else {
            return Err("a step is an object".to_owned());
        };
        let world = &mut self.client.world;
        let dialed = || world.dials.iter().map(|dial| dial.node.as_str());
        if fields.contains_key("user") {
            self.client.act(step)?;
        } else if let Some(wanted) = fields.get("see") {
            self.see(wanted)?;
        } else if let Some(path) = fields.get("see_no") {
            let seen = self.client.look();
            let there = field_at(&seen, text(path)).filter(|value| !value.is_null());
            ensure(there.is_none(), || format!("{path} is there: {there:?}"))?;
        } else if fields.contains_key("on") {
            self.on(step)?;
        } else if let Some(ms) = fields.get("wait").and_then(Value::as_u64) {
            self.client.wait(ms)?;
        } else if let Some(image) = fields.get("image") {
            self.client.read_image(text(image), step["is"] == "read")?;
        } else if let Some(slot) = fields.get("stored") {
            let is = &step["is"];
            self.client
                .store(text(slot), (!is.is_null()).then(|| is.to_string()));
        } else if let Some(slot) = fields.get("slot_is_empty") {
            let is_there = self.client.has_stored(text(slot));
            ensure(!is_there, || format!("{slot} is not empty"))?;
        } else if let Some(state) = fields.get("daemon") {
            if state == "gone" {
                self.client.cut_all(step["why"].as_str().unwrap_or("gone"));
            } else {
                world.gone = None;
            }
        } else if let Some(hello) = fields.get("hello") {
            world.welcome = hello.clone();
        } else if let Some(node) = fields.get("dial") {
            let dial = world.dials.iter().find(|dial| dial.node == text(node));
            let dial = dial.ok_or_else(|| format!("{node} is not dialed"))?;
            if let Some(relay) = fields.get("relay") {
                let found = json!(dial.relay());
                ensure(found == *relay, || format!("the relay is {found}"))?;
            }
        } else if let Some(node) = fields.get("only_dial") {
            let dialed: Vec<&str> = dialed().collect();
            ensure(dialed == [text(node)], || format!("dialed: {dialed:?}"))?;
        } else if fields.contains_key("no_dial") {
            let dialed: Vec<&str> = dialed().collect();
            ensure(dialed.is_empty(), || format!("dialed: {dialed:?}"))?;
        } else if let Some(node) = fields.get("link") {
            let up = fields.get("up").map(text);
            self.client
                .answer_dial(text(node), up, text(&step["fails"]))?;
        } else if let Some(count) = fields.get("keys") {
            let keys = world.keys.len();
            ensure(json!(keys) == *count, || format!("it had {keys} keys"))?;
        } else {
            return Err("nobody knows this step".to_owned());
        }
        self.client.settle()
    }

    fn see(&mut self, wanted: &Value) -> Played {
        // An item has only some lines of a call. Whoever wants its text looks at it.
        let items = field_at(wanted, "thread.items").map_or(&[][..], list);
        for item in items.iter().filter(|item| item.get("text").is_some()) {
            self.client.look_at(text(&item["call"]))?;
        }
        self.client.settle()?;
        let mut seen = self.client.look();
        if field_at(wanted, "thread.history").is_some() {
            seen["thread"]["history"] = self.client.history()?;
        }
        if wanted.get("notices").is_some() {
            seen["notices"] = self.client.seen.take_notices();
        }
        let wrong = differences(wanted, Some(&seen), "it");
        ensure(wrong.is_empty(), || wrong.join(", "))
    }

    fn on(&mut self, step: &Value) -> Played {
        let name = text(&step["on"]);
        let world = &mut self.client.world;
        if let Some(wanted) = step.get("expect") {
            let without = list(&step["without"]);
            let is_it = |sent: &Value| {
                fits(wanted, sent)
                    && without
                        .iter()
                        .all(|path| field_at(sent, text(path)).is_none())
            };
            let Some(sent) = world.expect(name, is_it) else {
                let sent = told(&world.all_sent());
                return Err(format!("{name} gets no {wanted}, only {sent}"));
            };
            if let Some(asked) = step.get("as") {
                self.asked
                    .insert(text(asked).to_owned(), sent["id"].clone());
            }
            return Ok(());
        }
        if let Some(unwanted) = step.get("never") {
            let sent = world.all_sent().into_iter();
            let found: Vec<&Value> = sent.filter(|sent| fits(unwanted, sent)).collect();
            return ensure(found.is_empty(), || format!("{name} gets {}", told(&found)));
        }
        if step.get("skip").is_some() {
            world.skip(name);
            return Ok(());
        }
        if let Some(whenever) = step.get("whenever") {
            world.always.push((whenever.clone(), answer(step)));
            return Ok(());
        }
        if let Some(wanted) = step.get("expect_one") {
            let sent = world.sent_on(name);
            let is_there = |wanted: &&Value| sent.iter().any(|sent| fits(wanted, sent));
            let found = list(wanted).iter().filter(is_there).count();
            return ensure(found == 1, || format!("{name} gets {}", told(&sent)));
        }
        let stream = world.last_named(name);
        let stream = stream.ok_or_else(|| format!("nothing happened on {name} yet"))?;
        if let Some(is_closed) = step.get("closed") {
            let is_over = stream.is_over;
            return ensure(is_closed == is_over, || format!("{name} closed: {is_over}"));
        }
        let id = stream.id;
        if let Some(reason) = step.get("cut") {
            self.client.cut(id, text(reason));
        } else if let Some(said) = step.get("say") {
            let said = with_ids(said, &self.asked);
            let lines: Vec<String> = match said {
                Value::Array(said) => said.iter().map(Value::to_string).collect(),
                said => vec![said.to_string()],
            };
            self.client.says(id, &lines);
        } else if let Some(line) = step.get("raw") {
            let then = step.get("then").map(Value::to_string);
            let lines = [text(line).to_owned()].into_iter().chain(then);
            self.client.says(id, &lines.collect::<Vec<_>>());
        } else if let Some(asked) = step.get("answer") {
            let about = self.asked.get(text(asked));
            let about = about.ok_or_else(|| format!("nobody asked {asked}"))?;
            let line = world::answered(about, &answer(step));
            self.client.says(id, &[line]);
        } else {
            return Err("nobody knows this step".to_owned());
        }
        Ok(())
    }
}

/// The `result` or the `error` of a step.
fn answer(step: &Value) -> Value {
    match step.get("error") {
        Some(error) => json!({ "error": error }),
        None => json!({ "result": step["result"] }),
    }
}

fn short(message: &Value) -> String {
    const SHOWN_CHARS: usize = 200;
    message.to_string().chars().take(SHOWN_CHARS).collect()
}

fn told(messages: &[&Value]) -> String {
    let messages: Vec<String> = messages.iter().map(|message| short(message)).collect();
    messages.join(", ")
}

fn play(name: &str, is_told: bool) -> Played {
    let scenario = read(name);
    let mut player = Player {
        client: Client::new(&scenario, read(WELCOME), is_told),
        asked: BTreeMap::new(),
    };
    player.client.settle()?;
    for (index, step) in flat(&scenario["steps"]).iter().enumerate() {
        let shown = short(step);
        if is_told {
            println!("-- {shown}");
        }
        let played = player.play(step);
        played.map_err(|problem| format!("step {}, {shown}: {problem}", index + 1))?;
    }
    player.client.assert_same_again();
    Ok(())
}

fn scenarios() -> Vec<String> {
    let files = fs::read_dir(FOLDER).unwrap();
    let names = files.map(|file| file.unwrap().file_name().into_string().unwrap());
    let mut names: Vec<String> = names.filter(|name| name.ends_with(".json")).collect();
    names.sort();
    names
}

#[test]
fn the_core_does_what_the_scenarios_say() {
    let only = env::var(ONLY).ok();
    let not_yet = NOT_YET.lines().filter(|line| !line.starts_with('#'));
    let mut not_yet: Vec<&str> = not_yet.filter(|line| !line.is_empty()).collect();
    let mut wrong = Vec::new();
    for name in scenarios() {
        if only.as_ref().is_some_and(|only| !name.contains(only)) {
            continue;
        }
        if read(&name)["milestones"] == true && !HAS_MILESTONES {
            println!("{name} is for a client with milestones");
            continue;
        }
        println!("{name}");
        let at = not_yet.iter().position(|listed| *listed == name);
        let is_listed = at.map(|at| not_yet.swap_remove(at)).is_some();
        match play(&name, only.is_some()) {
            Err(problem) if is_listed && only.is_none() => println!("  not yet: {problem}"),
            Err(problem) => wrong.push(format!("{name}: {problem}")),
            Ok(()) if is_listed => {
                wrong.push(format!("{name} passes now, so take it out of not_yet.txt"));
            }
            Ok(()) => {}
        }
    }
    if only.is_none() {
        let unknown = not_yet.iter();
        wrong.extend(unknown.map(|name| format!("{name} is listed once more than it exists")));
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}
