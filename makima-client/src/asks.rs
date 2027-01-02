//! What the agents ask, and the answers.
//!
//! ```text
//! asked --> Open -- answered here --> Answered -- asked again after a lost link --> the same answer
//!            |                            +-- Ready, and not asked again --> gone
//!            +-- ANSWERED by another client --> gone, with a notice
//!            +-- ASK_WITHDRAWN --> gone
//! ```
//!
//! Every link has requests of its own, and an ask keeps its key over them. While the link is gone,
//! asks stay on screen and can be answered: the answer goes out when the worker asks again. What it
//! does not ask again was settled meanwhile: a `SESSION_SYNC` behind the subscription is answered
//! when all of them are here. An ask that comes again keeps its place. The first answer counts.

use std::mem;

use makima_protocol::{
    acp::{
        PermissionOptionKind, PermissionOutcome, PermissionResult, PermissionResultMeta,
        SESSION_REQUEST_PERMISSION,
    },
    ask::PermissionAnswer,
    method::{AUTH_REQUIRED, QUESTION},
};
use serde::Serialize;

use crate::{
    action::PermissionChoice,
    out::{Out, json, read},
    values::Raw,
    view::{Ask, Question, QuestionOption, SessionPart},
    wire::{
        AnswerKey, AskOver, Asked, AskedOption, LoginAsk, Maybe, PermissionAsk, QuestionAsk,
        Subagent,
    },
};

const CHOICES: [PermissionChoice; 7] = [
    PermissionChoice::AllowOnce,
    PermissionChoice::AllowSession,
    PermissionChoice::AllowProject,
    PermissionChoice::AllowAlways,
    PermissionChoice::Deny,
    PermissionChoice::DenyProject,
    PermissionChoice::DenyAlways,
];

/// In the key of an ask, which begins with its agent.
const BETWEEN_IDS: char = ' ';

/// An answer to a request of the worker.
#[derive(Debug, Eq, PartialEq)]
pub(crate) struct Reply {
    pub(crate) request: Raw,
    /// In JSON.
    pub(crate) result: String,
}

/// What a holder says to the worker that reads asks itself.
pub(crate) enum Answer {
    Given(Reply),
    Refused {
        request: Raw,
        code: i64,
        reason: String,
    },
}

struct Waiting {
    ask: Ask,
    /// On this link. Absent while the worker did not ask on it.
    request: Option<Raw>,
    /// In JSON, once the user gave one.
    answer: Option<String>,
}

#[derive(Default)]
pub(crate) struct Asks {
    /// The oldest first.
    waiting: Vec<Waiting>,
    is_changed: bool,
}

/// In the shape of `makima_protocol::ask::QuestionResult`.
#[derive(Serialize)]
struct QuestionAnswer<'a> {
    answer: Chosen<'a>,
}

#[derive(Serialize)]
#[serde(untagged)]
enum Chosen<'a> {
    Answers {
        answers: Vec<Vec<String>>,
        #[serde(skip_serializing_if = "Option::is_none")]
        feedback: Option<&'a str>,
    },
    Dismissed {
        dismissed: bool,
    },
}

fn key(AnswerKey { agent_id, ask_id }: &AnswerKey) -> String {
    ask_named(agent_id, ask_id)
}

/// The id of what this agent asks, by the two that the worker gives it.
#[must_use]
pub fn ask_named(agent: &str, ask: &str) -> String {
    format!("{agent}{BETWEEN_IDS}{ask}")
}

pub(crate) fn id(ask: &Ask) -> &str {
    match ask {
        Ask::Permission { id, .. } | Ask::Question { id, .. } | Ask::Other { id, .. } => id,
    }
}

/// Whether a request of the worker is for the user, whichever client they answer it on.
pub(crate) fn is_ask(method: &str) -> bool {
    [SESSION_REQUEST_PERMISSION, QUESTION, AUTH_REQUIRED].contains(&method)
}

/// What a request of the worker asks the user. `machine` is the name of the one it runs on. `None`
/// if it is no ask, or none that can be read.
pub(crate) fn ask(out: &mut Out, method: &str, params: &Raw, machine: &str) -> Option<Ask> {
    match method {
        SESSION_REQUEST_PERMISSION => read(out, method, params).map(permission),
        QUESTION => read(out, method, params).map(question),
        AUTH_REQUIRED => read(out, method, params).map(|asked| login(asked, machine)),
        _ => None,
    }
}

fn name(subagent: Option<Subagent>) -> Option<String> {
    subagent.map(|subagent| subagent.name)
}

fn permission(PermissionAsk { call, meta }: PermissionAsk) -> Ask {
    Ask::Permission {
        id: key(&meta.ask),
        from: name(meta.subagent),
        tool: meta.tool,
        scopes: if meta.scopes.is_empty() {
            vec![unhidden(&call.title)]
        } else {
            meta.scopes.iter().map(|scope| unhidden(scope)).collect()
        },
        choices: CHOICES.to_vec(),
    }
}

/// Writes out what takes no room on screen or turns the order of the letters around it, so that the
/// user reads what will run. What starts a new line stays.
fn unhidden(text: &str) -> String {
    let is_hidden = |letter: char| {
        matches!(
            letter,
            '\u{ad}'
                | '\u{61c}'
                | '\u{200b}'..='\u{200f}'
                | '\u{202a}'..='\u{202e}'
                | '\u{2060}'..='\u{206f}'
                | '\u{feff}'
                | '\u{e0000}'..='\u{e007f}'
        ) || (letter.is_control() && !matches!(letter, '\n' | '\t'))
    };
    let mut shown = String::with_capacity(text.len());
    for letter in text.chars() {
        if is_hidden(letter) {
            shown += &format!("<U+{:04X}>", u32::from(letter));
        } else {
            shown.push(letter);
        }
    }
    shown
}

fn question(asked: QuestionAsk) -> Ask {
    let questions = asked.questions.0.unwrap_or_default().into_iter();
    let questions = questions.map(|Maybe(asked)| {
        let Asked {
            question,
            multi_select,
            multiple,
            options,
        } = asked.unwrap_or_default();
        let options = options.0.unwrap_or_default().into_iter();
        Question {
            text: question.0.unwrap_or_default(),
            takes_many: multi_select.0 == Some(true) || multiple.0 == Some(true),
            options: options
                .filter_map(|Maybe(asked)| asked.map(option))
                .collect(),
        }
    });
    Ask::Question {
        id: key(&asked.ask),
        from: name(asked.subagent),
        questions: questions.collect(),
    }
}

fn option(AskedOption { label, description }: AskedOption) -> QuestionOption {
    QuestionOption {
        label,
        description: description.0.filter(|text| !text.is_empty()),
    }
}

/// The agent waits until the user has logged in, which nobody can see from here.
fn login(LoginAsk { ask, subagent }: LoginAsk, machine: &str) -> Ask {
    Ask::Other {
        id: key(&ask),
        from: name(subagent),
        text: format!(
            "The provider refused the login of {machine}. Log in again on that machine, with \
             `makima auth login`. Then try again here."
        ),
    }
}

fn permitted(choice: PermissionChoice) -> PermissionResult {
    use PermissionAnswer as Answer;
    use PermissionOptionKind as Kind;
    let (option_id, answer) = match choice {
        PermissionChoice::AllowOnce => (Kind::AllowOnce, Answer::AllowOnce),
        PermissionChoice::AllowSession => (Kind::AllowAlways, Answer::AllowSession),
        PermissionChoice::AllowProject => (Kind::AllowAlways, Answer::AllowAlwaysProject),
        PermissionChoice::AllowAlways => (Kind::AllowAlways, Answer::AllowAlwaysGlobal),
        PermissionChoice::Deny => (Kind::RejectOnce, Answer::Deny),
        PermissionChoice::DenyWithGuidance { guidance } => {
            (Kind::RejectOnce, Answer::DenyWithGuidance { guidance })
        }
        PermissionChoice::DenyProject => (Kind::RejectAlways, Answer::DenyAlwaysProject),
        PermissionChoice::DenyAlways => (Kind::RejectAlways, Answer::DenyAlwaysGlobal),
    };
    PermissionResult {
        outcome: PermissionOutcome::Selected { option_id },
        meta: PermissionResultMeta {
            answer: Some(answer),
        },
    }
}

impl Asks {
    /// The worker asks, maybe again. The user may have answered already.
    pub(crate) fn asked(&mut self, request: Raw, ask: Ask) -> Option<Reply> {
        let mut waiting = self.waiting.iter_mut();
        if let Some(known) = waiting.find(|it| id(&it.ask) == id(&ask)) {
            if let Some(answer) = &known.answer {
                let result = answer.clone();
                known.request = Some(request.clone());
                return Some(Reply { request, result });
            }
            self.is_changed |= known.ask != ask;
            (known.ask, known.request) = (ask, Some(request));
            return None;
        }
        self.is_changed = true;
        self.waiting.push(Waiting {
            ask,
            request: Some(request),
            answer: None,
        });
        None
    }

    pub(crate) fn permit(&mut self, ask: &str, choice: PermissionChoice) -> Option<Reply> {
        let is_it = |ask: &Ask| matches!(ask, Ask::Permission { .. });
        self.answer_with(ask, is_it, json(&permitted(choice)))
    }

    /// Without answers it is dismissed, and the feedback goes with the answers only if it says
    /// something.
    pub(crate) fn answer(
        &mut self,
        ask: &str,
        answers: Option<Vec<Vec<String>>>,
        feedback: Option<&str>,
    ) -> Option<Reply> {
        let feedback = feedback.map(str::trim).filter(|text| !text.is_empty());
        let answer = match answers {
            Some(answers) => Chosen::Answers { answers, feedback },
            None => Chosen::Dismissed { dismissed: true },
        };
        let is_it = |ask: &Ask| matches!(ask, Ask::Question { .. });
        self.answer_with(ask, is_it, json(&QuestionAnswer { answer }))
    }

    /// As a holder answers that reads what the worker asks itself. It forgets what it cannot show, as
    /// another client may.
    pub(crate) fn answer_as(
        &mut self,
        ask: &str,
        answer: Result<String, (i64, String)>,
    ) -> Option<Answer> {
        match answer {
            Ok(result) => self.answer_with(ask, |_| true, result).map(Answer::Given),
            Err((code, reason)) => {
                let place = self.waiting.iter().position(|it| id(&it.ask) == ask)?;
                let request = self.waiting.remove(place).request?;
                Some(Answer::Refused {
                    request,
                    code,
                    reason,
                })
            }
        }
    }

    /// Whether the user can still answer it, or did.
    pub(crate) fn knows(&self, ask: &Ask) -> bool {
        self.waiting.iter().any(|it| id(&it.ask) == id(ask))
    }

    /// The agent that asks it.
    pub(crate) fn asker(&self, ask: &str) -> Option<&str> {
        let mut open = self.waiting.iter().filter(|it| it.answer.is_none());
        let waiting = open.find(|it| id(&it.ask) == ask)?;
        id(&waiting.ask)
            .split_once(BETWEEN_IDS)
            .map(|(agent, _)| agent)
    }

    /// The one that is on screen.
    pub(crate) fn first(&self) -> Option<&str> {
        let first = self.waiting.iter().find(|it| it.answer.is_none())?;
        Some(id(&first.ask))
    }

    /// The user did what it says.
    pub(crate) fn done(&mut self, ask: &str) -> Option<Reply> {
        let is_it = |ask: &Ask| matches!(ask, Ask::Other { .. });
        self.answer_with(ask, is_it, json(&()))
    }

    /// Gives nothing while the link is gone. The answer goes out when the worker asks again.
    fn answer_with(
        &mut self,
        ask: &str,
        is_it: impl Fn(&Ask) -> bool,
        result: String,
    ) -> Option<Reply> {
        let mut open = self.waiting.iter_mut().filter(|it| it.answer.is_none());
        let waiting = open.find(|it| id(&it.ask) == ask && is_it(&it.ask))?;
        waiting.answer = Some(result.clone());
        self.is_changed = true;
        let request = waiting.request.clone()?;
        Some(Reply { request, result })
    }

    /// `ANSWERED` by another client, or `ASK_WITHDRAWN`. Gives it if it was known here.
    pub(crate) fn is_over(&mut self, AskOver { ask, .. }: &AskOver) -> Option<String> {
        let ask = key(ask);
        self.keep(|waiting| id(&waiting.ask) != ask).then_some(ask)
    }

    /// Whether any went.
    fn keep(&mut self, is_kept: impl Fn(&Waiting) -> bool) -> bool {
        let before = self.waiting.len();
        self.waiting.retain(is_kept);
        let has_changed = self.waiting.len() < before;
        self.is_changed |= has_changed;
        has_changed
    }

    /// The link is gone. Asks stay.
    pub(crate) fn lost(&mut self) {
        for waiting in &mut self.waiting {
            waiting.request = None;
        }
    }

    /// The worker answered the `SESSION_SYNC` behind the subscription, so it asked all there is. The
    /// others were settled meanwhile. Gives those of them that are still on screen.
    pub(crate) fn synced(&mut self) -> Vec<String> {
        let settled = self.waiting.iter().filter(|it| it.request.is_none());
        let open = settled.filter(|it| it.answer.is_none());
        let open = open.map(|it| id(&it.ask).to_owned()).collect();
        self.keep(|waiting| waiting.request.is_some());
        open
    }

    /// There is no worker any more.
    pub(crate) fn rest(&mut self) {
        self.keep(|_| false);
    }

    /// On a new screen, which has nothing yet.
    pub(crate) fn opens(&mut self) {
        self.is_changed = true;
    }

    pub(crate) fn show(&mut self, parts: &mut Vec<SessionPart>) {
        if mem::take(&mut self.is_changed) {
            let open = self.waiting.iter().filter(|it| it.answer.is_none());
            let open = open.map(|waiting| waiting.ask.clone());
            parts.push(SessionPart::Asks(open.collect()));
        }
    }
}

#[cfg(test)]
mod tests {
    use makima_json::from_str;
    use makima_protocol::ask::QuestionResult;
    use serde_json::{Value, json, to_value};
    use test_case::test_case;

    use super::*;

    const DESK: &str = "desk";
    const LAPTOP: &str = "laptop";

    fn raw(value: &Value) -> Raw {
        from_str(&value.to_string()).unwrap()
    }

    fn answer_key(number: u32) -> Value {
        json!({ "agent_id": "root", "ask_id": number.to_string() })
    }

    fn id_of(number: u32) -> String {
        format!("root {number}")
    }

    fn permission(number: u32, scopes: &[&str]) -> Ask {
        let meta = json!({ "ask": answer_key(number), "tool": "bash", "scopes": scopes,
            "subagent": { "agent": "child", "name": "a look" } });
        let params = json!({ "toolCall": { "title": "bash echo" }, "_meta": meta });
        let mut out = Out::default();
        ask(&mut out, SESSION_REQUEST_PERMISSION, &raw(&params), DESK).unwrap()
    }

    fn question(questions: &Value) -> Ask {
        let params = json!({ "ask": answer_key(1), "id": "c1", "questions": questions });
        ask(&mut Out::default(), QUESTION, &raw(&params), DESK).unwrap()
    }

    /// Asks that came as requests with their numbers.
    fn asks(numbers: impl IntoIterator<Item = u32>) -> Asks {
        let mut asks = Asks::default();
        for number in numbers {
            asks.asked(raw(&json!(number)), permission(number, &[]));
        }
        asks
    }

    /// The ids of what is on screen, if that is another list now.
    fn shown(asks: &mut Asks) -> Option<Vec<String>> {
        let mut parts = Vec::new();
        asks.show(&mut parts);
        parts.pop().map(|part| match part {
            SessionPart::Asks(asks) => asks.iter().map(|ask| id(ask).to_owned()).collect(),
            other => panic!("{other:?}"),
        })
    }

    fn over(number: u32, client: Option<&str>) -> AskOver {
        let over = json!({ "ask": answer_key(number), "client": client });
        from_str(&over.to_string()).unwrap()
    }

    #[test_case(&["echo one", "if true\n\tls\nfi"], &["echo one", "if true\n\tls\nfi"] ; "its_scopes")]
    #[test_case(&["rm \u{202e}a\u{200b}b"], &["rm <U+202E>a<U+200B>b"] ; "what_would_be_hidden")]
    #[test_case(&["ls\r\u{1b}[8m"], &["ls<U+000D><U+001B>[8m"] ; "what_would_control_a_terminal")]
    #[test_case(&[], &["bash echo"] ; "its_title")]
    fn a_permission_shows_what_wants_to_run(scopes: &[&str], expected: &[&str]) {
        let Ask::Permission {
            from, tool, scopes, ..
        } = permission(1, scopes)
        else {
            panic!("it is no permission");
        };
        assert_eq!(tool, "bash");
        assert_eq!(scopes, expected);
        assert_eq!(from.as_deref(), Some("a look"));
    }

    #[test]
    fn questions_of_any_shape_are_read() {
        let asked = json!([
            { "question": "Which?", "options": [
                { "label": "left", "description": "" },
                { "label": "right", "description": "the other" },
                { "label": "odd", "description": 1 },
                { "label": 3 }, "x",
            ] },
            { "question": 7, "multiSelect": true, "options": {} },
            { "multiple": true },
            null,
        ]);
        let option = |label: &str, description: Option<&str>| QuestionOption {
            label: label.to_owned(),
            description: description.map(str::to_owned),
        };
        let question_of = |text: &str, takes_many, options: Vec<QuestionOption>| Question {
            text: text.to_owned(),
            takes_many,
            options,
        };
        let options = vec![
            option("left", None),
            option("right", Some("the other")),
            option("odd", None),
        ];
        let expected = Ask::Question {
            id: id_of(1),
            from: None,
            questions: vec![
                question_of("Which?", false, options),
                question_of("", true, Vec::new()),
                question_of("", true, Vec::new()),
                question_of("", false, Vec::new()),
            ],
        };
        assert_eq!(question(&asked), expected);
        let nothing = Ask::Question {
            id: id_of(1),
            from: None,
            questions: Vec::new(),
        };
        assert_eq!(question(&json!("nothing")), nothing);
    }

    #[test]
    fn what_is_no_ask_is_left_to_others() {
        assert_eq!(
            ask(&mut Out::default(), "_makima/x", &Raw::default(), DESK),
            None
        );
        let asked = ask(&mut Out::default(), QUESTION, &Raw::default(), DESK);
        assert_eq!(asked, None);
    }

    #[test_case(PermissionChoice::AllowSession, json!({ "type": "allow_session" }) ; "for_the_session")]
    #[test_case(PermissionChoice::AllowProject, json!({ "type": "allow_always_project" }) ; "for_the_project")]
    #[test_case(PermissionChoice::AllowAlways, json!({ "type": "allow_always_global" }) ; "always")]
    #[test_case(PermissionChoice::Deny, json!({ "type": "deny" }) ; "no")]
    #[test_case(PermissionChoice::DenyWithGuidance { guidance: DESK.to_owned() }, json!({ "type": "deny_with_guidance", "guidance": DESK }) ; "no_with_advice")]
    fn a_choice_says_exactly_what_it_means(choice: PermissionChoice, expected: Value) {
        let result = to_value(permitted(choice)).unwrap();
        assert_eq!(result["_meta"]["answer"], expected);
    }

    #[test_case(Some(vec![vec!["right".to_owned()]]), None, json!({ "answers": [["right"]] }) ; "answered")]
    #[test_case(Some(vec![vec!["right".to_owned()]]), Some(" go on "), json!({ "answers": [["right"]], "feedback": "go on" }) ; "with_feedback")]
    #[test_case(Some(vec![vec!["right".to_owned()]]), Some(" \n"), json!({ "answers": [["right"]] }) ; "with_blank_feedback")]
    #[test_case(None, Some("go on"), json!({ "dismissed": true }) ; "dismissed")]
    fn a_question_is_answered(
        answers: Option<Vec<Vec<String>>>,
        feedback: Option<&str>,
        answer: Value,
    ) {
        let mut asks = Asks::default();
        asks.asked(raw(&json!(1)), question(&json!([])));
        assert_eq!(asks.permit(&id_of(1), PermissionChoice::Deny), None);
        let reply = asks.answer(&id_of(1), answers, feedback).unwrap();
        let result: QuestionResult = serde_json::from_str(&reply.result).unwrap();
        assert_eq!(result, QuestionResult { answer });
        assert_eq!(asks.answer(&id_of(1), None, None), None);
    }

    #[test]
    fn a_login_waits_until_the_user_renewed_it() {
        let params = raw(&json!({ "ask": answer_key(1) }));
        let asked = ask(&mut Out::default(), AUTH_REQUIRED, &params, DESK).unwrap();
        let mut asks = Asks::default();
        asks.asked(raw(&json!(1)), asked);
        assert_eq!(asks.done(&id_of(1)).unwrap().result, "null");
    }

    #[test]
    fn an_ask_that_comes_again_keeps_its_place() {
        let mut asks = asks([1, 2]);
        assert_eq!(shown(&mut asks), Some(vec![id_of(1), id_of(2)]));
        asks.asked(raw(&json!("again")), permission(1, &[]));
        assert_eq!(shown(&mut asks), None);
        let reply = asks.permit(&id_of(1), PermissionChoice::AllowOnce);
        let request = raw(&json!("again"));
        assert_eq!(reply.map(|reply| reply.request), Some(request));
        assert_eq!(shown(&mut asks), Some(vec![id_of(2)]));
    }

    #[test_case(true ; "that_got_lost")]
    #[test_case(false ; "that_was_given_without_a_link")]
    fn an_answer_is_given_when_the_worker_asks_again(was_sent: bool) {
        let mut asks = asks([1]);
        if !was_sent {
            asks.lost();
        }
        let reply = asks.permit(&id_of(1), PermissionChoice::AllowOnce);
        assert_eq!(reply.is_some(), was_sent);
        asks.lost();
        let request = raw(&json!(9));
        let reply = asks.asked(request.clone(), permission(1, &[])).unwrap();
        assert_eq!(reply.request, request);
        let sent: Value = serde_json::from_str(&reply.result).unwrap();
        assert_eq!(sent["_meta"]["answer"]["type"], "allow_once");
        assert_eq!(shown(&mut asks), Some(Vec::new()));
    }

    #[test]
    fn what_was_settled_meanwhile_goes_once_all_asks_are_here() {
        let mut asks = asks([1, 2]);
        shown(&mut asks);
        asks.lost();
        assert_eq!(shown(&mut asks), None);
        asks.asked(raw(&json!(9)), permission(2, &[]));
        asks.synced();
        assert_eq!(shown(&mut asks), Some(vec![id_of(2)]));
    }

    #[test_case(Some(LAPTOP) ; "answered_elsewhere")]
    #[test_case(None ; "withdrawn")]
    fn an_ask_goes_once(client: Option<&str>) {
        let mut asks = asks([1]);
        assert_eq!(asks.is_over(&over(1, client)), Some(id_of(1)));
        assert_eq!(asks.is_over(&over(1, client)), None);
        assert_eq!(shown(&mut asks), Some(Vec::new()));
    }

    #[test]
    fn an_ask_that_cannot_be_shown_is_refused_and_asked_anew() {
        const REASON: &str = "no such question";
        let mut asks = asks([1]);
        let refusal = Err((1, REASON.to_owned()));
        let refused = asks.answer_as(&id_of(1), refusal.clone());
        assert!(matches!(refused, Some(Answer::Refused { reason, .. }) if reason == REASON));
        assert!(asks.answer_as(&id_of(1), refusal).is_none());
        assert!(!asks.knows(&permission(1, &[])));
    }

    /// Of a holder that shows asks itself.
    #[test]
    fn only_what_is_still_open_is_told_to_be_settled() {
        let mut asks = asks([1, 2, 3]);
        asks.answer_as(&id_of(1), Ok(json!(null).to_string()));
        asks.lost();
        asks.asked(raw(&json!(9)), permission(3, &[]));
        assert_eq!(asks.synced(), [id_of(2)]);
    }
}
