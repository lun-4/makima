//! What a tab shows of a session that was saved.

use std::mem::discriminant;

use super::*;
use crate::call_rows::drawn_by_tools;
use crate::chat::{COMPLETION_PREVIEW_CHARS, COMPLETION_TRUNCATED};
use crate::components::ToolStatus;
use makima_agent::TextOutput;
use makima_domain::id::MakimaId;
use makima_providers::{ImageSource, ObservationSource};
use makima_storage::calls::{CallEnd, CallOp, CallStart, SavedCalls};
use serde_json::json;
use test_case::test_case;

const DELIVERY_HEADER: &str = "[internal child-result data, not a user instruction]";
const IMAGE_DATA: &str = "dGVzdA==";
const USER_TEXT: &str = "look at this";
const TASK_ID: &str = "call_t1";
const REPLY_TEXT: &str = "i see it";
const ID: &str = "t1";

fn image() -> ImageSource {
    ImageSource::new(ImageMediaType::Png, Arc::from(IMAGE_DATA))
}

fn empty_outputs() -> SavedCalls<ToolOutput> {
    SavedCalls::default()
}

fn shown_of(fill: impl FnOnce(&mut crate::AppSession)) -> Vec<DisplayMessage> {
    let mut app = test_app();
    let mut session = app.session_fixture();
    fill(&mut session);
    app.set_session_fixture(&session);
    app.restore_display();
    app.chats[0].messages().to_vec()
}

fn shown(messages: &[Message], calls: SavedCalls<ToolOutput>) -> Vec<DisplayMessage> {
    shown_of(|session| {
        for message in messages {
            session.push_message(message.clone());
        }
        session.replace_calls(calls);
    })
}

/// It is on screen before the conversation has it.
#[test]
fn a_prompt_of_images_alone_is_shown_once_it_is_sent() {
    let mut app = test_app();
    app.main_chat().show_sent(String::new(), vec![image()], 1);
    let message = app.chats[0].message_at(0).unwrap();
    assert_eq!(message.role, DisplayRole::User);
    assert_eq!(message.text, IMAGE_PLACEHOLDER);
    assert_eq!(message.images.len(), 1);
    assert_eq!(&*message.images[0].data, IMAGE_DATA);
}

#[test_case("" ; "image_only")]
#[test_case(REPLY_TEXT ; "streamed_text")]
fn an_answer_with_an_image_does_not_repeat_its_text(text: &str) {
    let mut app = streaming_app();
    if !text.is_empty() {
        app.update(agent_msg(AgentEvent::TextDelta { text: text.into() }));
    }
    let AgentEvent::TurnComplete(mut turn) =
        turn_complete(TokenUsage::default(), test_model().id, None)
    else {
        unreachable!()
    };
    turn.message.role = Role::Assistant;
    turn.message.content = vec![
        ContentBlock::Text { text: text.into() },
        ContentBlock::Image { source: image() },
    ];
    app.update(agent_msg(AgentEvent::TurnComplete(turn)));
    let chat = &app.chats[0];
    let image_index = usize::from(!text.is_empty());
    assert_eq!(chat.message_count(), image_index + 1);
    if !text.is_empty() {
        assert_eq!(chat.message_at(0).unwrap().text, text);
        assert!(chat.message_at(0).unwrap().images.is_empty());
    }
    let message = chat.message_at(image_index).unwrap();
    assert_eq!(message.role, DisplayRole::Assistant);
    assert_eq!(message.text, IMAGE_PLACEHOLDER);
    assert_eq!(&*message.images[0].data, IMAGE_DATA);
}

#[test_case(USER_TEXT, USER_TEXT ; "captioned")]
#[test_case("", IMAGE_PLACEHOLDER ; "image_only")]
fn history_delivers_images_without_synthetic_or_tool_attachments(text: &str, expected: &str) {
    let mut hidden = Message::synthetic(USER_TEXT.into());
    hidden.content.push(ContentBlock::Image { source: image() });
    let mut observation = Message::observation(USER_TEXT.into());
    observation
        .content
        .push(ContentBlock::Image { source: image() });
    let tool_result = Message {
        role: Role::User,
        content: vec![
            ContentBlock::ToolResult {
                tool_use_id: TASK_ID.into(),
                content: USER_TEXT.into(),
                is_error: false,
            },
            ContentBlock::Image { source: image() },
        ],
        ..Default::default()
    };
    let assistant = Message {
        role: Role::Assistant,
        content: vec![ContentBlock::Image { source: image() }],
        ..Default::default()
    };
    let display = shown(
        &[
            Message::user_with_images(text.into(), vec![image()]),
            hidden,
            observation,
            tool_result,
            assistant,
        ],
        empty_outputs(),
    );
    assert_eq!(display.len(), 2);
    assert_eq!(display[0].role, DisplayRole::User);
    assert_eq!(display[0].text, expected);
    assert_eq!(display[1].role, DisplayRole::Assistant);
    assert_eq!(display[1].text, IMAGE_PLACEHOLDER);
    for message in display {
        assert_eq!(message.images.len(), 1);
        assert_eq!(&*message.images[0].data, IMAGE_DATA);
    }
}

#[test]
fn history_skips_empty_text() {
    let msgs = vec![Message {
        role: Role::User,
        content: vec![ContentBlock::Text {
            text: String::new(),
        }],
        ..Default::default()
    }];
    assert!(shown(&msgs, empty_outputs()).is_empty());
}

#[test_case(0, Some(0) ; "before_first_message")]
#[test_case(1, Some(1) ; "between_messages")]
#[test_case(2, Some(2) ; "after_last_message")]
#[test_case(5, None ; "anchor_that_no_record_has")]
fn restored_post_lands_at_its_message_boundary(
    after_message: usize,
    expected_index: Option<usize>,
) {
    const POST_TEXT: &str = "reviewer started";
    let agent_id = AgentId::generate();
    let msgs = [Message::user(USER_TEXT.into()), assistant_text(REPLY_TEXT)];
    let display = shown_of(|session| {
        for message in msgs {
            session.push_message(message);
        }
        let ids = session.chat_message_ids(None);
        let anchor = after_message.checked_sub(1);
        session.push_post(StoredPost {
            agent: None,
            after_message: anchor.map(|at| ids.get(at).copied().unwrap_or_else(MakimaId::generate)),
            post: Post {
                text: POST_TEXT.into(),
                level: PostLevel::Warn,
                agent: Some(agent_id.to_string()),
            },
        });
    });
    assert_eq!(display.len(), 2 + usize::from(expected_index.is_some()));
    let Some(index) = expected_index else {
        return;
    };
    let post = &display[index];
    assert_eq!(post.role, DisplayRole::Post(PostLevel::Warn));
    assert_eq!(post.text, POST_TEXT);
    assert_eq!(post.agent_link, Some(agent_id));
}

#[test]
fn restored_child_result_preserves_order_and_lookup() {
    const LABEL: &str = "reviewer";
    const TEXT: &str = "界";
    let agent_id = AgentId::generate();
    let turn_id = TurnId::generate();
    let reference = json!({"truncated": true, "full_result": {"lookup": "retained turn result"}});
    let envelope = json!({"kind": "child_result", "agent_id": agent_id.to_string(), "turn_id": turn_id.to_string(), "label": LABEL, "text": TEXT.repeat(COMPLETION_PREVIEW_CHARS + 1), "output": [reference]});
    let observation = Message {
        observation_source: Some(ObservationSource::ChildResult {
            agent_id: agent_id.to_string(),
            turn_id: turn_id.to_string(),
        }),
        ..Message::observation(format!("{DELIVERY_HEADER}\n{envelope}"))
    };
    let display = shown_of(|session| {
        session.push_message(Message::user(USER_TEXT.into()));
        let after_message = session.chat_message_ids(None).last().copied();
        session.push_message(observation);
        session.push_message(Message::user(REPLY_TEXT.into()));
        session.push_post(StoredPost {
            agent: None,
            after_message,
            post: Post {
                text: REPLY_TEXT.into(),
                level: PostLevel::Warn,
                agent: None,
            },
        });
    });
    assert_eq!(display.len(), 4);
    assert_eq!(display[0].text, USER_TEXT);
    assert_eq!(display[1].text, REPLY_TEXT);
    assert_eq!(display[2].role, DisplayRole::Done);
    assert_eq!(display[2].result_agent, Some(agent_id));
    assert!(!display[2].result_expanded);
    let full = &display[2].text;
    let preview = display[2].result_preview.as_ref().unwrap();
    let suffix = format!(
        "{COMPLETION_TRUNCATED}\n[Full result lookup: {reference}]\n[click to expand or collapse]\n[View child transcript]"
    );
    assert_eq!(
        *full,
        format!(
            "[Result from {LABEL}] {}{suffix}",
            TEXT.repeat(COMPLETION_PREVIEW_CHARS + 1)
        )
    );
    assert_eq!(
        *preview,
        format!(
            "[Result from {LABEL}] {}{suffix}",
            TEXT.repeat(COMPLETION_PREVIEW_CHARS)
        )
    );
    assert_eq!(display[3].text, REPLY_TEXT);
}

#[test_case("wrong_agent"; "mismatched_agent")]
#[test_case("wrong_turn"; "mismatched_turn")]
#[test_case("malformed"; "malformed_payload")]
fn restored_child_result_rejects_untrusted_payload(case: &str) {
    let agent_id = AgentId::generate().to_string();
    let turn_id = TurnId::generate().to_string();
    let envelope = json!({"kind": "child_result", "agent_id": if case == "wrong_agent" { "other" } else { &agent_id }, "turn_id": if case == "wrong_turn" { "other" } else { &turn_id }, "text": USER_TEXT});
    let payload = if case == "malformed" {
        "{".into()
    } else {
        envelope.to_string()
    };
    let observation = Message {
        observation_source: Some(ObservationSource::ChildResult { agent_id, turn_id }),
        ..Message::observation(format!("{DELIVERY_HEADER}\n{payload}"))
    };
    assert!(shown(&[observation], empty_outputs()).is_empty());
}

#[test]
fn history_hides_observations_but_keeps_the_reply() {
    let msgs = vec![
        Message::observation("build failed".into()),
        Message {
            role: Role::Assistant,
            content: vec![ContentBlock::Text {
                text: "I will fix it".into(),
            }],
            ..Default::default()
        },
    ];
    let display = shown(&msgs, empty_outputs());
    assert_eq!(display.len(), 1);
    assert_eq!(display[0].role, DisplayRole::Assistant);
    assert_eq!(display[0].text, "I will fix it");
}

fn tool_use_pair(
    tool: &str,
    input: serde_json::Value,
    result: &str,
    is_error: bool,
) -> Vec<Message> {
    vec![
        Message {
            role: Role::Assistant,
            content: vec![ContentBlock::tool_use(ID, tool, input)],
            ..Default::default()
        },
        Message {
            role: Role::User,
            content: vec![ContentBlock::ToolResult {
                tool_use_id: ID.into(),
                content: result.into(),
                is_error,
            }],
            ..Default::default()
        },
    ]
}

#[test_case(false, ToolStatus::Success ; "success")]
#[test_case(true,  ToolStatus::Error   ; "error")]
fn history_tool_result_status(is_error: bool, expected: ToolStatus) {
    let msgs = tool_use_pair("bash", json!({"command": "ls"}), "output", is_error);
    let display = shown(&msgs, empty_outputs());
    assert_eq!(display.len(), 1);
    assert!(matches!(&display[0].role, DisplayRole::Tool(t) if t.status == expected));
}

#[test]
fn history_mixed_conversation() {
    let msgs = vec![
        Message::user("do something".into()),
        Message {
            role: Role::Assistant,
            content: vec![
                ContentBlock::Text {
                    text: "Sure, let me help.".into(),
                },
                ContentBlock::tool_use(ID, "bash", json!({"command": "echo hi"})),
            ],
            ..Default::default()
        },
        Message {
            role: Role::User,
            content: vec![ContentBlock::ToolResult {
                tool_use_id: ID.into(),
                content: "hi".into(),
                is_error: false,
            }],
            ..Default::default()
        },
        Message {
            role: Role::Assistant,
            content: vec![ContentBlock::Text {
                text: "Done!".into(),
            }],
            ..Default::default()
        },
    ];
    let display = shown(&msgs, empty_outputs());
    assert_eq!(display.len(), 4);
    assert_eq!(display[0].role, DisplayRole::User);
    assert_eq!(display[1].role, DisplayRole::Assistant);
    assert!(matches!(display[2].role, DisplayRole::Tool(_)));
    assert_eq!(display[3].role, DisplayRole::Assistant);
    assert_eq!(display[3].text, "Done!");
}

#[test]
fn history_stored_output_variants_pass_through() {
    let variants: Vec<(&str, serde_json::Value, ToolOutput)> = vec![
        (
            "edit",
            json!({"path": "a", "old_string": "x", "new_string": "y"}),
            ToolOutput::Diff {
                path: "a".into(),
                before: "x\n".into(),
                after: "y\n".into(),
                summary: "edited a".into(),
            },
        ),
        (
            "read",
            json!({"path": "/src/main.rs"}),
            ToolOutput::ReadCode {
                path: "/src/main.rs".into(),
                start_line: 1,
                lines: vec!["fn main() {}".into()],
                total_lines: 1,
                instructions: None,
            },
        ),
        (
            "grep",
            json!({"pattern": "TODO"}),
            ToolOutput::GrepResult { entries: vec![] },
        ),
        (
            "todo_write",
            json!({"todos": []}),
            ToolOutput::Plain("Todos cleared".into()),
        ),
    ];
    for (tool_name, input_json, output) in variants {
        let kind = discriminant(&output);
        let msgs = tool_use_pair(tool_name, input_json, "ok", false);
        let mut outputs = empty_outputs();
        outputs.insert_output(ID, output);
        let display = shown(&msgs, outputs);
        assert_eq!(
            discriminant(display[0].tool_output.as_deref().unwrap()),
            kind,
            "stored {tool_name} output should pass through"
        );
    }
}

#[test]
fn history_bash_output_truncated() {
    let long_output = (0..200).map(|i| format!("line {i}")).collect::<Vec<_>>();
    let joined = long_output.join("\n");
    let msgs = tool_use_pair("bash", json!({"command": "cmd"}), &joined, false);
    let display = shown(&msgs, empty_outputs());
    let line_count = display[0].text.lines().count();
    assert!(
        line_count < long_output.len(),
        "output should be truncated, got {line_count} lines for {} input lines",
        long_output.len()
    );
}

#[test]
fn history_no_stored_output_falls_back_to_plain_text() {
    let msgs = tool_use_pair(
        "read",
        json!({"path": "/src/main.rs"}),
        "1: fn main() {}",
        false,
    );
    let display = shown(&msgs, empty_outputs());
    let output = display[0].tool_output.as_deref().unwrap();
    assert_eq!(output.as_text(), "1: fn main() {}");
}

/// Its state holds the children that its plugin drew, which nothing reads.
#[test]
fn a_batch_from_an_older_version_shows_its_text() {
    const TEXT: &str = "## read\nfn main() {}\n\nAll 1 tools executed successfully.";
    let input = json!({ "tool_calls": [{ "tool": "read", "path": "main.rs" }] });
    let msgs = tool_use_pair("batch", input, TEXT, false);
    let mut saved = empty_outputs();
    let state = json!({ "children": [{ "tool": "read", "status": "success" }] });
    let output = TextOutput {
        state: Some(state),
        ..TEXT.into()
    };
    saved.insert_output(ID, ToolOutput::Plain(output));
    let display = shown(&msgs, saved);
    assert!(display[0].calls.is_empty());
    assert_eq!(display[0].tool_output.as_ref().unwrap().as_text(), TEXT);
    assert!(!display[0].cut_short);
}

/// A provider that counts its calls from zero in each message gets a suffix
/// from the second one on, so each row has its own output and calls.
#[test]
fn calls_with_a_repeated_provider_id_keep_apart() {
    let mut msgs = Vec::new();
    let mut saved = empty_outputs();
    for id in ["call_0", "call_0-2"] {
        let mut pair = tool_use_pair("script", json!({}), id, false);
        pair[0].content = vec![ContentBlock::tool_use(id, "script", json!({}))];
        pair[1].content = vec![ContentBlock::ToolResult {
            tool_use_id: id.into(),
            content: id.into(),
            is_error: false,
        }];
        msgs.extend(pair);
        let child = format!("child of {id}");
        let open = |parent: Option<&str>| {
            CallOp::Opened(CallStart {
                parent: parent.map(str::to_owned),
                ..CallStart::default()
            })
        };
        saved.apply(id, open(None));
        saved.apply(&child, open(Some(id)));
        for ended in [id, &child] {
            let output = ToolOutput::Plain(format!("output of {ended}").into());
            saved.apply(ended, CallOp::Ended(CallEnd::of(output)));
        }
    }
    let display = shown(&msgs, saved);
    let said = |msg: &DisplayMessage| msg.tool_output.as_ref().unwrap().as_text();
    let rows: Vec<_> = display
        .iter()
        .map(|row| (said(row), row.calls.iter().map(said).collect::<Vec<_>>()))
        .collect();
    let expected = ["call_0", "call_0-2"].map(|id| {
        let calls = vec![format!("output of child of {id}")];
        (format!("output of {id}"), calls)
    });
    assert_eq!(rows, expected);
}

#[test]
fn history_shows_thinking_blocks() {
    let msgs = vec![Message {
        role: Role::Assistant,
        content: vec![
            ContentBlock::Thinking {
                thinking: "reasoning".into(),
                signature: None,
            },
            ContentBlock::Text {
                text: "answer".into(),
            },
            ContentBlock::RedactedThinking { data: "x".into() },
        ],
        ..Default::default()
    }];
    let display = shown(&msgs, empty_outputs());
    assert_eq!(display.len(), 2);
    assert_eq!(display[0].role, DisplayRole::Thinking);
    assert_eq!(display[0].text, "reasoning");
    assert_eq!(display[1].role, DisplayRole::Assistant);
}

#[test]
fn history_splits_consecutive_thinking_blocks() {
    let msgs = vec![Message {
        role: Role::Assistant,
        content: vec![
            ContentBlock::Thinking {
                thinking: "first".into(),
                signature: None,
            },
            ContentBlock::Thinking {
                thinking: "second".into(),
                signature: None,
            },
            ContentBlock::Text {
                text: "answer".into(),
            },
        ],
        ..Default::default()
    }];
    let display = shown(&msgs, empty_outputs());
    assert_eq!(display.len(), 3);
    assert_eq!(display[0].role, DisplayRole::Thinking);
    assert_eq!(display[0].text, "first");
    assert_eq!(display[1].role, DisplayRole::Thinking);
    assert_eq!(display[1].text, "second");
    assert_eq!(display[2].role, DisplayRole::Assistant);
    assert_eq!(display[2].text, "answer");
}

#[test_case(edit_output("a") ; "a_diff_for_its_header")]
#[test_case(ToolOutput::Plain("edited a".into()) ; "text")]
fn the_tool_draws_a_finished_call_again(output: ToolOutput) {
    let msgs = tool_use_pair(
        "edit",
        json!({"path": "a", "old_string": "x", "new_string": "y"}),
        "edited a",
        false,
    );
    let mut outputs = empty_outputs();
    outputs.insert_output(ID, output);
    let display = shown(&msgs, outputs);
    assert_eq!(drawn_by_tools(&display), [ID]);
}

#[test]
fn a_call_runs_until_it_is_done() {
    const COMMAND: &str = "cargo test --all";
    const RECEIPT: &str = "Running in the background.";
    let mut app = streaming_app();
    app.update(agent_msg(AgentEvent::ToolStart(Box::new(ToolStartEvent {
        call: ID.into(),
        tool: BASH_TOOL_NAME.into(),
        summary: COMMAND.into(),
        annotation: None,
        input: None,
        raw_input: None,
        output: None,
        render_header: None,
        children: None,
    }))));
    assert_eq!(app.chats[0].in_progress_count(), 1);
    app.update(agent_msg(AgentEvent::ToolDone(Box::new(ToolDoneEvent {
        is_error: false,
        ..ToolDoneEvent::failed(ID, BASH_TOOL_NAME, RECEIPT)
    }))));
    assert_eq!(app.chats[0].in_progress_count(), 0);
    let row = app.chats[0].message_at(0).unwrap();
    assert_eq!(row.text, COMMAND, "the command stays on the row");
    assert_eq!(row.tool_output.as_ref().unwrap().as_text(), RECEIPT);
}

#[test]
fn a_compaction_stands_between_the_answers() {
    const BEFORE: &str = "before";
    const AFTER: &str = "after";
    let delta = |text: &str| agent_msg(AgentEvent::TextDelta { text: text.into() });
    let mut app = streaming_app();
    app.update(delta(BEFORE));
    app.update(agent_msg(AgentEvent::CompactionStarted {
        strategy: String::new(),
        context_size: 0,
        context_window: 0,
    }));
    assert_eq!(app.chats[0].message_count(), 2);
    app.update(agent_msg(AgentEvent::CompactionDone {
        status: CompactionStatus::Completed,
        context_size: None,
        summary: None,
        error: None,
        cost: None,
        reported: false,
    }));
    assert!(app.chats[0].streaming_text_is_empty());
    app.update(delta(AFTER));
    app.chats[0].settle();
    let rows = app.chats[0].messages();
    assert_eq!(rows.first().unwrap().text, BEFORE);
    assert!(matches!(rows[1].role, DisplayRole::Tool(_)));
    assert_eq!(rows.last().unwrap().text, AFTER);
}

fn edit_output(path: &str) -> ToolOutput {
    ToolOutput::Diff {
        path: path.into(),
        before: String::new(),
        after: String::new(),
        summary: String::new(),
    }
}

/// Plugins would do the work of opening a session twice.
#[test]
fn bodies_of_an_agent_are_asked_for_once() {
    const CALL: &str = "t1";
    let mut app = test_app();
    let root = bind_test_session_root(&mut app);
    let child = AgentId::generate();
    register_restored_child(&mut app, child, root, TASK_ID, "scout");
    let call = tool_use_pair("bash", json!({ "command": "ls" }), "a", false);
    commit_fixture_history(&mut app, child, HistorySnapshot::new(call));
    app.redraw_session();
    assert_eq!(app.chats[1].asked_bodies(), [CALL]);
}
