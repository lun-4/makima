//! A finished output as an output hook sees it, and back.

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::hook::{
    OUTPUT_FIELDS, OUTPUT_IS_ERROR, OUTPUT_STATE, OUTPUT_TEXT, OUTPUT_TRAILER, stale_fields,
};
use crate::types::{TextOutput, ToolOutput};

/// The outputs that have fields of their own. What the model reads of them is
/// the text next to these.
#[derive(Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Fields {
    Diff {
        path: String,
        before: String,
        after: String,
    },
}

impl Fields {
    fn of(output: &ToolOutput) -> Option<Self> {
        match output {
            ToolOutput::Diff {
                path,
                before,
                after,
                ..
            } => Some(Self::Diff {
                path: path.clone(),
                before: before.clone(),
                after: after.clone(),
            }),
            _ => None,
        }
    }

    fn with_text(self, summary: String) -> ToolOutput {
        match self {
            Self::Diff {
                path,
                before,
                after,
            } => ToolOutput::Diff {
                path,
                before,
                after,
                summary,
            },
        }
    }
}

/// The value a hook gets for {output}. Its text leaves out the instructions
/// that follow it.
pub(crate) fn describe(output: &ToolOutput, is_error: bool, trailer: Option<&str>) -> Value {
    let text = match output {
        ToolOutput::Diff { summary, .. } => summary.clone(),
        output => output.as_display_text(),
    };
    let mut value = json!({ OUTPUT_TEXT: text, OUTPUT_IS_ERROR: is_error });
    if let Some(trailer) = trailer {
        value[OUTPUT_TRAILER] = json!(trailer);
    }
    if let Some(fields) = Fields::of(output) {
        value[OUTPUT_FIELDS] = json!(fields);
    }
    if let Some(state) = output.state() {
        value[OUTPUT_STATE] = state.clone();
    }
    value
}

/// Whether the parts of {given} that are not text are still whole in {answer},
/// or left out.
pub fn fields_are_whole(given: &Value, answer: &Value) -> bool {
    let fields = &answer[OUTPUT_FIELDS];
    given[OUTPUT_FIELDS].is_null() || fields.is_null() || Fields::deserialize(fields).is_ok()
}

/// {output} as a hook that got {given} left it in {answer}, with the text
/// {text}. What the answer leaves out is gone, but instructions and the pixels
/// of an image are not the hook's to drop. Fails if a diff is not one anymore.
pub(crate) fn rewrite(
    output: ToolOutput,
    text: String,
    given: &Value,
    mut answer: Value,
) -> serde_json::Result<ToolOutput> {
    for field in stale_fields(given, &answer).collect::<Vec<_>>() {
        answer[field].take();
    }
    if let ToolOutput::Image { source, .. } = output {
        return Ok(ToolOutput::Image { source, text });
    }
    let mut left = |field| answer.get_mut(field).map(Value::take);
    let fields = left(OUTPUT_FIELDS).filter(|fields| !fields.is_null());
    if let Some(fields) = fields
        && Fields::of(&output).is_some()
    {
        return Ok(serde_json::from_value::<Fields>(fields)?.with_text(text));
    }
    let shape = match output {
        ToolOutput::Markdown(_) => ToolOutput::Markdown,
        ToolOutput::ReadDir(_) => ToolOutput::ReadDir,
        _ => ToolOutput::Plain,
    };
    Ok(shape(TextOutput {
        text,
        instructions: output.owned_instructions(),
        state: left(OUTPUT_STATE).filter(|state| !state.is_null()),
    }))
}

/// What is left of {output} once a hook held it back for {reason}: that, and
/// the instructions, which are not the hook's to drop.
pub(crate) fn withhold(output: ToolOutput, reason: String) -> ToolOutput {
    ToolOutput::Plain(TextOutput {
        text: reason,
        instructions: output.owned_instructions(),
        state: None,
    })
}

#[cfg(test)]
mod tests {
    use makima_providers::{ImageMediaType, ImageSource};
    use test_case::test_case;

    use super::*;
    use crate::types::InstructionBlock;

    const TEXT: &str = "key=secret";
    const REDACTED: &str = "key=[redacted]";

    fn saved() -> TextOutput {
        TextOutput {
            text: TEXT.into(),
            instructions: Some(vec![InstructionBlock {
                path: "AGENTS.md".into(),
                content: "be nice".into(),
            }]),
            state: Some(json!({ "lines": [TEXT] })),
        }
    }

    fn diff(after: &str) -> ToolOutput {
        ToolOutput::Diff {
            path: "a.env".into(),
            before: String::new(),
            after: after.into(),
            summary: TEXT.into(),
        }
    }

    fn image() -> ToolOutput {
        ToolOutput::Image {
            source: ImageSource::new(ImageMediaType::Png, "pixels".into()),
            text: TEXT.into(),
        }
    }

    fn answered(output: ToolOutput, answer: impl FnOnce(&mut Value)) -> ToolOutput {
        let given = describe(&output, false, None);
        let mut left = given.clone();
        answer(&mut left);
        let text = left[OUTPUT_TEXT].as_str().unwrap().to_owned();
        rewrite(output, text, &given, left).unwrap()
    }

    fn redact_text(value: &mut Value) {
        value[OUTPUT_TEXT] = json!(REDACTED);
    }

    #[test_case(ToolOutput::Plain(saved()) ; "plain")]
    #[test_case(ToolOutput::Markdown(saved()) ; "markdown")]
    #[test_case(diff(TEXT) ; "a_diff")]
    #[test_case(image() ; "an_image")]
    fn nothing_keeps_what_only_the_text_lost(output: ToolOutput) {
        let shape = std::mem::discriminant(&output);
        let is_diff = matches!(output, ToolOutput::Diff { .. });
        let had_instructions = output.instructions().is_some();
        for answer in [redact_text, |value: &mut Value| {
            *value = json!({ OUTPUT_TEXT: REDACTED });
        }] {
            let left = answered(output.clone(), answer);
            let saved = serde_json::to_string(&left).unwrap();
            assert!(!saved.contains(TEXT), "{saved}");
            assert!(left.as_text().starts_with(REDACTED));
            assert_eq!(left.instructions().is_some(), had_instructions);
            assert_eq!(std::mem::discriminant(&left) == shape, !is_diff);
        }
    }

    #[test]
    fn a_hook_can_change_a_diff_and_a_state() {
        let left = answered(diff(TEXT), |value| {
            redact_text(value);
            value[OUTPUT_FIELDS]["after"] = json!(REDACTED);
        });
        let ToolOutput::Diff { after, summary, .. } = left else {
            panic!("{left:?}");
        };
        assert_eq!([after, summary], [REDACTED, REDACTED]);

        let state = json!({ "lines": [REDACTED] });
        let left = answered(ToolOutput::Plain(saved()), |value| {
            redact_text(value);
            value[OUTPUT_STATE] = state.clone();
        });
        assert_eq!(left.state(), Some(&state));
    }

    #[test]
    fn a_flag_alone_leaves_the_rest() {
        let left = answered(ToolOutput::Plain(saved()), |value| {
            value[OUTPUT_IS_ERROR] = json!(true);
        });
        assert_eq!(left.state(), saved().state.as_ref());
        let left = answered(diff(TEXT), |value| value[OUTPUT_IS_ERROR] = json!(true));
        assert!(matches!(left, ToolOutput::Diff { .. }));
    }

    #[test]
    fn a_diff_that_is_not_one_is_an_error() {
        let given = describe(&diff(TEXT), false, None);
        let answer = json!({ OUTPUT_TEXT: TEXT, OUTPUT_FIELDS: { "type": "diff" } });
        assert!(rewrite(diff(TEXT), TEXT.into(), &given, answer).is_err());
    }
}
