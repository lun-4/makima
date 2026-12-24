//! What an agent asks, and the answers in the shape that it reads.

use makima_protocol::{
    acp::{
        PermissionOptionKind, PermissionOutcome, PermissionParams, PermissionResult,
        PermissionResultMeta,
    },
    ask::{AnswerKey, AuthRequiredParams, PermissionAnswer, QuestionParams, QuestionResult},
    event::Subagent,
};
use serde_json::{Value, json};

use crate::api::{Ask, PermissionChoice, Question, QuestionOption};

const CHOICES: [PermissionChoice; 5] = [
    PermissionChoice::AllowOnce,
    PermissionChoice::AllowThread,
    PermissionChoice::AllowProject,
    PermissionChoice::AllowAlways,
    PermissionChoice::Deny,
];

pub(crate) fn id_of(ask: &AnswerKey) -> String {
    format!("{} {}", ask.agent_id, ask.ask_id)
}

impl Ask {
    pub(crate) fn id(&self) -> &str {
        match self {
            Self::Permission { id, .. } | Self::Question { id, .. } | Self::Other { id, .. } => id,
        }
    }
}

fn name(subagent: Option<Box<Subagent>>) -> Option<String> {
    subagent.map(|subagent| subagent.name)
}

pub(crate) fn permission(params: PermissionParams) -> Ask {
    let meta = params.meta;
    Ask::Permission {
        id: id_of(&meta.ask),
        from: name(meta.subagent),
        tool: meta.tool,
        scope: if meta.scopes.is_empty() {
            params.tool_call.title
        } else {
            meta.scopes.join("\n")
        },
        choices: CHOICES.to_vec(),
    }
}

pub(crate) fn question(params: QuestionParams) -> Ask {
    Ask::Question {
        id: id_of(&params.ask),
        from: name(params.subagent),
        questions: questions(&params.questions),
    }
}

/// The agent waits until the user has logged in, which nobody can see from here.
pub(crate) fn login(params: AuthRequiredParams, machine: &str) -> Ask {
    Ask::Other {
        id: id_of(&params.ask),
        from: name(params.subagent),
        text: format!(
            "The provider refused the login of {machine}. Log in again on that machine, with \
             `makima auth login`. Then try again here."
        ),
    }
}

/// A plugin may have written them, so nothing about their shape is sure.
fn questions(asked: &Value) -> Vec<Question> {
    let text = |value: &Value| value.as_str().unwrap_or_default().to_owned();
    let list = |value: &Value| value.as_array().cloned().unwrap_or_default();
    let option = |option: Value| {
        Some(QuestionOption {
            label: option["label"].as_str()?.to_owned(),
            description: Some(text(&option["description"])).filter(|text| !text.is_empty()),
        })
    };
    let question = |question: Value| Question {
        text: text(&question["question"]),
        many: question["multiSelect"] == true || question["multiple"] == true,
        options: list(&question["options"])
            .into_iter()
            .filter_map(option)
            .collect(),
    };
    list(asked).into_iter().map(question).collect()
}

pub(crate) fn permitted(choice: PermissionChoice) -> PermissionResult {
    let (option_id, answer) = match choice {
        PermissionChoice::AllowOnce => {
            (PermissionOptionKind::AllowOnce, PermissionAnswer::AllowOnce)
        }
        PermissionChoice::AllowThread => (
            PermissionOptionKind::AllowAlways,
            PermissionAnswer::AllowSession,
        ),
        PermissionChoice::AllowProject => (
            PermissionOptionKind::AllowAlways,
            PermissionAnswer::AllowAlwaysProject,
        ),
        PermissionChoice::AllowAlways => (
            PermissionOptionKind::AllowAlways,
            PermissionAnswer::AllowAlwaysGlobal,
        ),
        PermissionChoice::Deny => (PermissionOptionKind::RejectOnce, PermissionAnswer::Deny),
        PermissionChoice::DenyWithGuidance { guidance } => (
            PermissionOptionKind::RejectOnce,
            PermissionAnswer::DenyWithGuidance { guidance },
        ),
    };
    PermissionResult {
        outcome: PermissionOutcome::Selected { option_id },
        meta: PermissionResultMeta {
            answer: Some(answer),
        },
    }
}

pub(crate) fn answered(answers: Option<Vec<Vec<String>>>) -> QuestionResult {
    QuestionResult {
        answer: match answers {
            Some(answers) => json!({ "answers": answers }),
            None => json!({ "dismissed": true }),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn questions_of_any_shape_are_read() {
        let asked = json!([
            { "question": "Which?", "options": [
                { "label": "left", "description": "" },
                { "label": "right", "description": "the other" },
                { "label": 3 }, "x",
            ] },
            { "question": 7, "multiSelect": true },
            null,
        ]);
        let read = questions(&asked);
        let option = |label: &str, description: Option<&str>| QuestionOption {
            label: label.to_owned(),
            description: description.map(str::to_owned),
        };
        assert_eq!(
            read[0].options,
            [option("left", None), option("right", Some("the other"))]
        );
        assert_eq!((read[0].text.as_str(), read[0].many), ("Which?", false));
        assert_eq!((read[1].text.as_str(), read[1].many), ("", true));
        assert_eq!(read.len(), 3);
        assert!(questions(&json!("nothing")).is_empty());
    }
}
