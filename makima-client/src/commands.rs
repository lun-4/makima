//! Slash commands, and candidates for commands, their arguments and files.
//!
//! A text that begins with `/` goes to the worker as a command, known or not, and never to the
//! model. An error about a name that is not in the list is a refusal, and the text is back in the
//! field. Any other error is of a command that ran, and only a notice. The worker takes the first
//! slash off a text that begins with `//`, and prompts with the rest.
//!
//! What is before the caret decides what is offered. Names of commands are known here. The worker
//! says what an argument may be, and which files there are: it walks the folder of the agent, answer
//! by answer, and a new `@` walks again since the agent makes files all the time. Plugins offer
//! references behind an `@` too, such as `@skill:review`, and are asked with each new one.

use std::mem;

use makima_protocol::{
    files::{FilesCancel, FilesCompleteParams, FilesListParams},
    method::{
        COMMANDS_COMPLETE, COMMANDS_COMPLETE_EVENT, FILES_CANCEL, FILES_COMPLETE, FILES_LIST,
        REFERENCES_LIST,
    },
    reference::InputSurface,
};
use serde::Serialize;

use crate::{
    connection::Call,
    field::{Candidate, Writing},
    values::Raw,
    view::Choice,
    wire::{
        CommandInfo, CompleteOf, Completion, CompletionItem, PathCompletion, Reference, References,
        Scoped, Walked,
    },
};

/// `makima_commands::spec::NEW_COMMAND_NAME`, and its other name.
const BEGIN_ANEW: [&str; 2] = ["/new", "/clear"];
const SLASH: char = '/';
/// How a message begins that has a slash there and is no command.
const ESCAPED: &str = "//";
/// Begins the path of a file.
pub(crate) const MARK: char = '@';
pub(crate) const BLANK: char = ' ';
const ESCAPE: char = '\\';
const QUOTES: [char; 2] = ['"', '\''];
const MOST_CHOICES: usize = 50;
const FILES_PER_ANSWER: usize = 2_000;
const MOST_FILES: usize = 20_000;
/// A path that begins so is not looked for in the folder of the agent.
const OUTSIDE: [&str; 4] = ["/", "~", "./", "../"];
/// What the worker takes for the end of a sentence and not of a path, besides quotes.
const SENTENCE_ENDS: &str = ",.!?)]}，．。！？）］｝＂＇";

/// Where the user writes to.
pub(crate) struct Place<'a> {
    pub(crate) session: &'a str,
    pub(crate) agent: Option<&'a str>,
    pub(crate) cwd: &'a str,
    pub(crate) mode: &'a str,
    /// All that the agent may use, as the worker lists them.
    pub(crate) models: Vec<ModelOf<'a>>,
}

#[derive(Serialize)]
pub(crate) struct ModelOf<'a> {
    pub(crate) provider: &'a str,
    pub(crate) id: &'a str,
}

#[derive(Serialize)]
struct ReferencesFor<'a> {
    mode: &'a str,
    models: &'a [ModelOf<'a>],
    surface: InputSurface,
}

#[derive(Serialize)]
struct Told<'a> {
    session_id: &'a str,
    completion: u64,
    event: Preview<'a>,
}

#[derive(Serialize)]
struct Preview<'a> {
    #[serde(rename = "type")]
    kind: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    item: Option<&'a Raw>,
}

/// What an answer of the worker is about.
#[derive(Clone, Copy)]
pub(crate) enum Search {
    /// The next part of a walk.
    Walk(u64),
    /// Paths for a question.
    Paths(u64),
    /// What plugins offer.
    References,
}

/// Something for the worker. Without a search nobody waits for an answer.
pub(crate) type Wish = (Option<Search>, Call);

struct Walk {
    id: u64,
    dir: String,
}

#[derive(Default)]
pub(crate) struct Commands {
    list: Vec<CommandInfo>,
    /// What was before the caret when candidates were looked for last.
    typed: String,
    question: u64,
    /// The worker has one completion for as long as the user writes the arguments of a command.
    completion: u64,
    /// What it offers for the text, as it said it.
    offered: Vec<Raw>,
    /// The command shows what one of them would do.
    is_previewed: bool,
    /// The path that is being typed, while the files of the folder are offered for it.
    wanted: Option<String>,
    walk: Option<Walk>,
    last_walk: u64,
    files: Vec<String>,
    references: Vec<Reference>,
    /// Of the screen, which only itself can use them.
    themes: Vec<String>,
}

impl Commands {
    pub(crate) fn new(themes: Vec<String>) -> Self {
        Self {
            themes,
            ..Self::default()
        }
    }

    /// `COMMANDS_LIST`.
    pub(crate) fn listed(&mut self, list: Vec<CommandInfo>) {
        self.list = list;
    }

    pub(crate) fn is_command(text: &str) -> bool {
        text.starts_with(SLASH) && !text.starts_with(ESCAPED)
    }

    /// Whether `text` calls a command that may put a new session on screen. What it does is up to the worker, as a
    /// plugin may have one of the same name.
    pub(crate) fn may_begin_anew(text: &str) -> bool {
        let name = text.split(char::is_whitespace).next();
        name.is_some_and(|name| BEGIN_ANEW.contains(&name))
    }

    /// Whether the command that `text` calls is in the list.
    pub(crate) fn knows(&self, text: &str) -> bool {
        let name = text.split(char::is_whitespace).next();
        name.is_some_and(|name| self.find(name).is_some())
    }

    /// `name` has its slash.
    fn find(&self, name: &str) -> Option<&CommandInfo> {
        self.list.iter().find(|info| info.name == name)
    }

    /// Offers what may be meant by what is typed now. Without a link the wishes are for nobody.
    pub(crate) fn look(
        &mut self,
        writing: &mut Writing,
        place: &Place<'_>,
        is_linked: bool,
    ) -> Vec<Wish> {
        let typed = writing.before().to_owned();
        self.typed.clone_from(&typed);
        self.question += 1;
        self.wanted = None;
        self.offered.clear();
        if typed.starts_with(SLASH) {
            let Some((name, rest)) = typed.split_once(char::is_whitespace) else {
                self.offer_names(writing, &typed);
                return Vec::new();
            };
            let info = self.find(name);
            if info.is_some_and(|info| info.completed_here.is_some()) {
                self.offer_themes(writing, rest);
                return Vec::new();
            }
            if is_linked && info.is_some() {
                return vec![(None, self.complete(place, name, rest))];
            }
        }
        let Some((_, path)) = file_in(&typed).filter(|_| is_linked) else {
            return Vec::new();
        };
        if OUTSIDE.iter().any(|begin| path.starts_with(begin)) {
            let params = FilesCompleteParams {
                dir: place.cwd.to_owned(),
                query: path,
            };
            let search = Search::Paths(self.question);
            return vec![(Some(search), Call::new(FILES_COMPLETE, &params))];
        }
        let is_walked = self.walk.as_ref().is_some_and(|walk| walk.dir == place.cwd);
        let is_new = path.is_empty() || !is_walked;
        self.wanted = Some(path);
        self.offer_files(writing);
        if !is_new {
            return Vec::new();
        }
        let params = ReferencesFor {
            mode: place.mode,
            models: &place.models,
            surface: InputSurface::Prompt,
        };
        let references = Call::new(REFERENCES_LIST, &params);
        vec![
            self.begin_walk(place.cwd),
            (Some(Search::References), references),
        ]
    }

    /// The answer about what plugins offer.
    pub(crate) fn referenced(&mut self, writing: &mut Writing, found: Option<References>) {
        if let Some(References { items }) = found {
            self.references = items;
            self.offer_files(writing);
        }
    }

    fn complete(&self, place: &Place<'_>, name: &str, rest: &str) -> Call {
        let argument = last_word(rest);
        let params = CompleteOf {
            session_id: place.session,
            completion: self.completion,
            question: self.question,
            agent: place.agent,
            name,
            arguments: rest,
            argument,
            index: rest.matches(BLANK).count(),
            range: rest.len() - argument.len()..rest.len(),
            mode: place.mode,
        };
        Call::new(COMMANDS_COMPLETE, &params)
    }

    fn begin_walk(&mut self, dir: &str) -> Wish {
        self.last_walk += 1;
        self.walk = Some(Walk {
            id: self.last_walk,
            dir: dir.to_owned(),
        });
        self.files.clear();
        walk_on(self.last_walk, dir)
    }

    /// The answer about a part of a walk. Nobody reads on in one that is not the newest.
    pub(crate) fn walked(
        &mut self,
        writing: &mut Writing,
        walk: u64,
        found: Option<Walked>,
    ) -> Option<Wish> {
        let is_newest = self.walk.as_ref().is_some_and(|it| it.id == walk);
        let Some(Walked { paths, is_done }) = found else {
            // The next `@` tries it again.
            self.walk.take_if(|_| is_newest);
            return None;
        };
        if is_newest {
            self.files.extend(paths);
            self.offer_files(writing);
        }
        if is_done {
            return None;
        }
        if !is_newest || self.files.len() >= MOST_FILES {
            return Some((None, Call::new(FILES_CANCEL, &FilesCancel { walk })));
        }
        self.walk.as_ref().map(|it| walk_on(walk, &it.dir))
    }

    /// Paths outside of the folder.
    pub(crate) fn pointed(&self, writing: &mut Writing, question: u64, found: PathCompletion) {
        if question != self.question {
            return;
        }
        let candidates = found.candidates.into_iter().map(|found| {
            let is_open = found.is_folder && !found.path.ends_with(SLASH);
            file(&format!("{}{}", found.path, if is_open { "/" } else { "" }))
        });
        self.offer_file(writing, candidates.take(MOST_CHOICES).collect());
    }

    /// The user looks at one of the candidates, or takes it.
    pub(crate) fn highlight(&mut self, session: &str, choice: u32, is_taken: bool) -> Option<Call> {
        let item = self.offered.get(choice as usize)?.clone();
        self.is_previewed = !is_taken;
        let kind = if is_taken { "accept" } else { "highlight" };
        let call = self.tell(session, kind, Some(&item));
        self.completion += u64::from(is_taken);
        Some(call)
    }

    /// The command takes back what it showed, if the user chose nothing.
    pub(crate) fn leave(&mut self, session: &str) -> Option<Call> {
        if !mem::take(&mut self.is_previewed) {
            return None;
        }
        let call = self.tell(session, "cancel", None);
        self.completion += 1;
        Some(call)
    }

    fn tell(&self, session: &str, kind: &str, item: Option<&Raw>) -> Call {
        let params = Told {
            session_id: session,
            completion: self.completion,
            event: Preview { kind, item },
        };
        Call::new(COMMANDS_COMPLETE_EVENT, &params)
    }

    /// `COMMANDS_COMPLETE_UPDATE`.
    pub(crate) fn completed(&mut self, writing: &mut Writing, completion: Completion) {
        if completion.question != self.question {
            return;
        }
        let word = last_word(&self.typed);
        let mut items = narrowed(&completion.items, word);
        let option = option_in(word).filter(|_| items.is_empty());
        if let Some(option) = option {
            items = narrowed(&completion.items, option);
        }
        self.offered = items.iter().map(|item| item.raw.clone()).collect();
        let from = self.typed.len() - option.unwrap_or(word).len();
        let candidates = items.iter().map(|Scoped { known: item, .. }| Candidate {
            shown: Choice {
                label: item.label.clone(),
                detail: item.description.clone().unwrap_or_default(),
            },
            insert: match option {
                Some(_) => item.insertion.clone(),
                None => closed(item.insertion.clone(), item.goes_on),
            },
        });
        self.offer(writing, from, candidates.collect());
    }

    /// The link is gone, and every walk with it.
    pub(crate) fn lost(&mut self) {
        self.walk = None;
    }

    fn offer_names(&self, writing: &mut Writing, typed: &str) {
        let names = self.list.iter().map(|info| info.name.as_str());
        let query = typed.trim_start_matches(SLASH);
        let found = ranked(names, query).into_iter();
        let candidates = found.map(|name| Candidate {
            shown: Choice {
                label: name.to_owned(),
                detail: self
                    .find(name)
                    .map(|info| info.description.clone())
                    .unwrap_or_default(),
            },
            insert: closed(name.to_owned(), false),
        });
        self.offer(writing, 0, candidates.collect());
    }

    /// Together with what plugins offer.
    fn offer_files(&self, writing: &mut Writing) {
        let Some(wanted) = &self.wanted else {
            return;
        };
        let reference = |name: &str| self.references.iter().find(|it| it.label == name);
        let files = self.files.iter().map(String::as_str);
        let references = self.references.iter().map(|it| it.label.as_str());
        let found = ranked(files.chain(references), wanted).into_iter();
        let candidates = found.map(|name| match reference(name) {
            Some(Reference {
                label,
                insertion,
                description,
            }) => Candidate {
                shown: Choice {
                    label: label.clone(),
                    detail: description.clone().unwrap_or_default(),
                },
                insert: closed(insertion.clone(), false),
            },
            None => file(name),
        });
        self.offer_file(writing, candidates.collect());
    }

    fn offer_themes(&self, writing: &mut Writing, typed: &str) {
        let themes = self.themes.iter().map(String::as_str);
        let found = ranked(themes, typed).into_iter();
        let candidates = found.map(|name| Candidate {
            shown: Choice {
                label: name.to_owned(),
                detail: String::new(),
            },
            insert: name.to_owned(),
        });
        self.offer(
            writing,
            self.typed.len() - typed.len(),
            candidates.collect(),
        );
    }

    fn offer_file(&self, writing: &mut Writing, candidates: Vec<Candidate>) {
        if let Some((from, _)) = file_in(&self.typed) {
            self.offer(writing, from, candidates);
        }
    }

    /// Only for the text that they were looked for.
    fn offer(&self, writing: &mut Writing, from: usize, candidates: Vec<Candidate>) {
        if writing.before() == self.typed {
            writing.offer(from, candidates);
        }
    }
}

fn walk_on(walk: u64, dir: &str) -> Wish {
    let params = FilesListParams {
        walk,
        dir: dir.to_owned(),
        limit: FILES_PER_ANSWER,
    };
    (Some(Search::Walk(walk)), Call::new(FILES_LIST, &params))
}

fn last_word(text: &str) -> &str {
    text.rsplit(BLANK).next().unwrap_or_default()
}

/// What is typed of an option in `model{option,option`.
fn option_in(word: &str) -> Option<&str> {
    let (_, options) = word.rsplit_once('{')?;
    (!options.contains('}')).then(|| options.rsplit(',').next().unwrap_or_default())
}

/// Some sources say all that there is, and leave it to the client to find in it. Before anything is
/// typed, their order counts.
fn narrowed<'a>(
    items: &'a [Scoped<CompletionItem>],
    word: &str,
) -> Vec<&'a Scoped<CompletionItem>> {
    let wanted = word.to_lowercase();
    let found = items
        .iter()
        .filter_map(|item| Some((distance(&item.known.label, &wanted)?, item)));
    let mut found: Vec<_> = found.collect();
    if !wanted.is_empty() {
        found.sort_by_key(|(distance, _)| *distance);
    }
    let closest = found.into_iter().take(MOST_CHOICES);
    closest.map(|(_, item)| item).collect()
}

/// With a blank behind it, unless more of it is to come.
fn closed(mut insert: String, goes_on: bool) -> String {
    if !goes_on && !insert.ends_with(BLANK) {
        insert.push(BLANK);
    }
    insert
}

fn file(path: &str) -> Candidate {
    let is_folder = path.ends_with(SLASH);
    Candidate {
        shown: Choice {
            label: path.to_owned(),
            detail: String::new(),
        },
        insert: closed(mention(path, is_folder), is_folder),
    }
}

/// Where the `@` is that begins the last word of `before`, and the path behind it. A quote that is
/// still open keeps blanks in it.
fn file_in(before: &str) -> Option<(usize, String)> {
    let marks = before.match_indices(MARK);
    let mut found = marks.filter_map(|(at, mark)| {
        let starts_word = before[..at].chars().next_back();
        let path = path_in(&before[at + mark.len()..])?;
        starts_word
            .is_none_or(char::is_whitespace)
            .then_some((at, path))
    });
    found.next()
}

/// The path in all of `typed`, if it is one that still goes on.
fn path_in(typed: &str) -> Option<String> {
    let Some(quote) = typed.chars().next().filter(|it| QUOTES.contains(it)) else {
        let is_word = !typed.contains(char::is_whitespace);
        return is_word.then(|| typed.to_owned());
    };
    let mut path = String::new();
    let mut letters = typed.chars().skip(1);
    while let Some(letter) = letters.next() {
        match letter {
            ESCAPE => {
                let escaped = letters.next().filter(|it| *it != '\n')?;
                if escaped != quote && escaped != ESCAPE {
                    path.push(ESCAPE);
                }
                path.push(escaped);
            }
            '\n' => return None,
            _ if letter == quote => return None,
            _ => path.push(letter),
        }
    }
    Some(path)
}

/// Names a file as the TUI does. The quote of a folder stays open for what is in it.
fn mention(path: &str, is_folder: bool) -> String {
    let ends_sentence = |letter: char| SENTENCE_ENDS.contains(letter) || QUOTES.contains(&letter);
    if !path.contains(char::is_whitespace) && !path.ends_with(ends_sentence) {
        return format!("{MARK}{path}");
    }
    let [double, single] = QUOTES;
    let is_single = path.contains(double) && !path.contains(single);
    let quote = if is_single { single } else { double };
    let mut mention = format!("{MARK}{quote}");
    for letter in path.chars() {
        if letter == quote || letter == ESCAPE {
            mention.push(ESCAPE);
        }
        mention.push(letter);
    }
    if !is_folder {
        mention.push(quote);
    }
    mention
}

/// The names that have the letters of `query` in this order, the closest first.
fn ranked<'a>(names: impl Iterator<Item = &'a str>, query: &str) -> Vec<&'a str> {
    let wanted = query.to_lowercase();
    let found = names.filter_map(|name| Some((distance(name, &wanted)?, name)));
    let mut found: Vec<_> = found.collect();
    found.sort_by_key(|(distance, _)| *distance);
    let closest = found.into_iter().take(MOST_CHOICES);
    closest.map(|(_, name)| name).collect()
}

/// Whether the last part of the name begins with it, has it, or the whole name has it. Then how many
/// letters are between those that are wanted, and how long the name is.
fn distance(name: &str, wanted: &str) -> Option<(u8, usize, usize)> {
    let name = name.to_lowercase();
    let mut letters = name.chars();
    let mut gaps = 0;
    for letter in wanted.chars() {
        gaps += letters.position(|it| it == letter)?;
    }
    let part = name.strip_suffix(SLASH).unwrap_or(&name);
    let part = &name[part.rfind(SLASH).map_or(0, |at| at + SLASH.len_utf8())..];
    let place = if part.starts_with(wanted) {
        0
    } else if part.contains(wanted) {
        1
    } else if name.contains(wanted) {
        2
    } else {
        3
    };
    Some((place, gaps, name.len()))
}

/// What the agent gets of a message that is no command.
pub(crate) fn unescaped(text: &str) -> &str {
    text.strip_prefix(ESCAPED).map_or(text, |_| &text[1..])
}

#[cfg(test)]
mod tests {
    use makima_json::from_str;
    use serde_json::{Value, json};
    use test_case::test_case;

    use makima_domain::ModelId;
    use makima_protocol::reference::ReferenceListParams;

    use super::*;
    use crate::action::Written;

    const PLACE: Place<'_> = Place {
        session: "session",
        agent: None,
        cwd: "/home",
        mode: "build",
        models: Vec::new(),
    };

    fn commands() -> Commands {
        let list = json!([
            { "name": "/rename", "description": "Another name" },
            { "name": "/compact", "description": "" },
        ]);
        let mut commands = Commands::default();
        commands.listed(from_str(&list.to_string()).unwrap());
        commands
    }

    #[test_case("/usr", true, "/usr"; "a command")]
    #[test_case("//usr/bin is full", false, "/usr/bin is full"; "escaped")]
    #[test_case("a //comment", false, "a //comment"; "not in front")]
    fn two_slashes_in_front_are_no_command(typed: &str, is_command: bool, read: &str) {
        assert_eq!(Commands::is_command(typed), is_command);
        assert_eq!(unescaped(typed), read);
    }

    fn typed(text: &str) -> Writing {
        let mut writing = Writing::default();
        let caret = u32::MAX;
        let text = text.to_owned();
        writing.write(Written {
            revision: 0,
            text,
            caret,
        });
        writing
    }

    fn labels(writing: &Writing) -> Vec<String> {
        writing.choices().into_iter().map(|it| it.label).collect()
    }

    fn walked(paths: &[&str], is_done: bool) -> Option<Walked> {
        let paths = paths.iter().map(|path| (*path).to_owned()).collect();
        Some(Walked { paths, is_done })
    }

    #[test_case("/rename x", true ; "in_the_list")]
    #[test_case("/renam", false ; "a_typo")]
    #[test_case("/ rename", false ; "with_a_blank")]
    #[test_case("//rename", false ; "that_is_a_message")]
    fn a_command_is_known(text: &str, expected: bool) {
        assert_eq!(commands().knows(text), expected);
    }

    #[test]
    fn a_name_is_offered_and_then_its_arguments_are_asked_for() {
        let mut commands = commands();
        let mut writing = typed("/nam");
        assert!(commands.look(&mut writing, &PLACE, true).is_empty());
        assert_eq!(labels(&writing), ["/rename"]);
        assert!(writing.take(0));
        assert_eq!(writing.field().text, "/rename ");

        let mut writing = typed("/rename é b");
        let wishes = commands.look(&mut writing, &PLACE, true);
        let expected = CompleteOf {
            session_id: PLACE.session,
            completion: 0,
            question: 2,
            agent: None,
            name: "/rename",
            arguments: "é b",
            argument: "b",
            index: 1,
            range: 3..4,
            mode: PLACE.mode,
        };
        assert_eq!(wishes[0].1, Call::new(COMMANDS_COMPLETE, &expected));
        let answer = |question: u64| {
            let items = json!([{ "label": "blue", "insertion": "blue" }]);
            let answer: Value = json!({ "question": question, "items": items });
            from_str(&answer.to_string()).unwrap()
        };
        commands.completed(&mut writing, answer(1));
        assert!(labels(&writing).is_empty());
        commands.completed(&mut writing, answer(2));
        let told = |kind: &str, item: Option<Value>| {
            let mut event = json!({ "type": kind });
            if let Some(item) = item {
                event["item"] = item;
            }
            let params = json!({ "session_id": PLACE.session, "completion": 0, "event": event });
            Some(Call::new(COMMANDS_COMPLETE_EVENT, &params))
        };
        // The keys of `params` are in the order of the letters, and those of the call are not.
        let is_told = |call: Option<Call>, expected: Option<Call>| {
            let read = |call: Option<Call>| {
                let text = format!("{{{}}}", call.unwrap().text());
                serde_json::from_str::<Value>(&text).unwrap()
            };
            assert_eq!(read(call), read(expected));
        };
        let blue = json!({ "label": "blue", "insertion": "blue" });
        let highlighted = commands.highlight(PLACE.session, 0, false);
        is_told(highlighted, told("highlight", Some(blue)));
        is_told(commands.leave(PLACE.session), told("cancel", None));
        assert_eq!(commands.leave(PLACE.session), None);
        assert!(writing.take(0));
        assert_eq!(writing.field().text, "/rename é blue ");
    }

    /// The worker says all that there is, and the client finds in it.
    #[test_case("/rename be", &["beta"], "/rename beta " ; "a_word")]
    #[test_case("/rename ", &["zeta", "beta"], "/rename zeta " ; "nothing_yet_in_the_order_of_the_worker")]
    #[test_case("/rename mock/beta{ze", &["zeta"], "/rename mock/beta{zeta" ; "in_a_brace")]
    #[test_case("/rename beta{zeta,", &["zeta", "beta"], "/rename beta{zeta,zeta" ; "after_another_one_in_a_brace")]
    #[test_case("/rename x", &[], "/rename x" ; "nothing_like_it")]
    fn arguments_are_found_by_what_is_typed(text: &str, expected: &[&str], taken: &str) {
        let mut commands = commands();
        let mut writing = typed(text);
        commands.look(&mut writing, &PLACE, true);
        let others = (0..MOST_CHOICES).map(|number| format!("{number}"));
        let names = ["zeta".to_owned()].into_iter().chain(others);
        let names = names.chain(["beta".to_owned()]);
        let items = names.map(|name| json!({ "label": name, "insertion": name }));
        let answer = json!({ "question": 1, "items": items.collect::<Vec<_>>() });
        commands.completed(&mut writing, from_str(&answer.to_string()).unwrap());
        let labels = labels(&writing);
        let found = labels.iter().filter(|label| label.ends_with("eta"));
        let found: Vec<&String> = found.collect();
        let is_all = text.ends_with([' ', ',']);
        assert_eq!(found, expected[..if is_all { 1 } else { expected.len() }]);
        assert!(is_all || labels.len() == expected.len());
        writing.take(0);
        assert_eq!(writing.field().text, taken);
    }

    #[test]
    fn files_are_offered_while_they_are_found() {
        let mut commands = commands();
        let mut writing = typed("see @ma");
        let wishes = commands.look(&mut writing, &PLACE, true);
        assert!(matches!(
            wishes[..],
            [(Some(Search::Walk(1)), _), (Some(Search::References), _)]
        ));
        let paths = ["src/", "a/Makefile"];
        let next = commands.walked(&mut writing, 1, walked(&paths, false));
        assert!(matches!(next, Some((Some(Search::Walk(1)), _))));
        assert_eq!(labels(&writing), ["a/Makefile"]);
        let more = walked(&["main.rs"], true);
        assert!(commands.walked(&mut writing, 1, more).is_none());
        assert_eq!(labels(&writing), ["main.rs", "a/Makefile"]);
        assert!(writing.take(0));
        assert_eq!(writing.field().text, "see @main.rs ");
        // What still comes is not for the text that is there now.
        commands.walked(&mut writing, 1, walked(&["mad"], true));
        assert!(labels(&writing).is_empty());
    }

    #[test]
    fn references_are_asked_for_the_prompt() {
        let models = [ModelOf {
            provider: "zai",
            id: "glm-5",
        }];
        let asked = ReferencesFor {
            mode: PLACE.mode,
            models: &models,
            surface: InputSurface::Prompt,
        };
        let expected = ReferenceListParams {
            mode: PLACE.mode.to_owned(),
            models: vec![ModelId::new("zai", "glm-5")],
            surface: InputSurface::Prompt,
        };
        assert_eq!(
            serde_json::to_value(asked).unwrap(),
            serde_json::to_value(expected).unwrap()
        );
    }

    #[test]
    fn what_plugins_offer_is_between_the_files() {
        let mut commands = commands();
        let mut writing = typed("@skill:re");
        commands.look(&mut writing, &PLACE, true);
        let review = json!({ "label": "skill:review", "kind": "skill", "insertion": "@skill:review",
            "description": "Reads a change" });
        let items = json!({ "items": [review] }).to_string();
        commands.referenced(&mut writing, from_str(&items).ok());
        commands.walked(&mut writing, 1, walked(&["src/main.rs"], true));
        assert_eq!(labels(&writing), ["skill:review"]);
        assert!(writing.take(0));
        assert_eq!(writing.field().text, "@skill:review ");
    }

    #[test]
    fn a_new_walk_ends_the_one_before() {
        let mut commands = commands();
        commands.look(&mut typed("@"), &PLACE, true);
        let mut writing = typed("@");
        commands.look(&mut writing, &PLACE, true);
        let cancel = commands.walked(&mut writing, 1, walked(&["old"], false));
        let expected = Call::new(FILES_CANCEL, &FilesCancel { walk: 1 });
        assert!(matches!(cancel, Some((None, call)) if call == expected));
        assert!(labels(&writing).is_empty());
    }

    #[test]
    fn without_a_link_only_names_are_offered() {
        let mut commands = commands();
        for text in ["/rename x", "@a", "@/etc"] {
            let wishes = commands.look(&mut typed(text), &PLACE, false);
            assert!(wishes.is_empty(), "{text}");
        }
    }

    #[test_case("see @src/ma", Some((4, "src/ma")) ; "a_word")]
    #[test_case("me@home", None ; "within_a_word")]
    #[test_case("@a b", None ; "that_is_over")]
    #[test_case("@\"my fi", Some((0, "my fi")) ; "in_quotes")]
    #[test_case("@\"my file\"", None ; "with_the_quote_closed")]
    #[test_case(r#"@"a\"b\n"#, Some((0, r#"a"b\n"#)) ; "with_escapes")]
    #[test_case("@a @b", Some((3, "b")) ; "the_last_one")]
    fn a_file_is_found(before: &str, expected: Option<(usize, &str)>) {
        let expected = expected.map(|(at, path)| (at, path.to_owned()));
        assert_eq!(file_in(before), expected);
    }

    #[test_case("src/main.rs", "@src/main.rs" ; "as_it_is")]
    #[test_case("my file", "@\"my file\"" ; "with_a_blank")]
    #[test_case("my dir/", "@\"my dir/" ; "a_folder_goes_on")]
    #[test_case("what?", "@\"what?\"" ; "with_the_end_of_a_sentence")]
    #[test_case("a \"b\"", "@'a \"b\"'" ; "with_quotes")]
    fn a_file_is_named(path: &str, expected: &str) {
        let is_folder = path.ends_with(SLASH);
        assert_eq!(mention(path, is_folder), expected);
        if is_folder {
            assert_eq!(file_in(expected), Some((0, path.to_owned())));
        }
    }

    #[test]
    fn the_closest_name_comes_first() {
        let names = ["mxaxixn", "domain/x", "src/domain", "src/main.rs", "other"];
        let expected = ["src/main.rs", "src/domain", "domain/x", "mxaxixn"];
        assert_eq!(ranked(names.into_iter(), "Main"), expected);
    }
}
