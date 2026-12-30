use serde_json::json;
use test_case::test_case;

use super::*;

#[test]
fn reserved_shell_survives_parent_done_until_shell_done() {
    let mut app = streaming_app_with_history();
    let agent = app.chats[0].agent_id.unwrap();
    let (far, id) = start_shell(&mut app, agent, "true");

    app.update(done_event());
    assert!(app.running_shells().contains(&id));
    assert_eq!(app.chats[0].in_progress_count(), 1);
    end_shell(&mut app, &far, &id, "");
    assert_eq!(app.chats[0].in_progress_count(), 0);
    assert!(!app.running_shells().contains(&id));
}

#[test]
fn agent_error_preserves_shell_and_child_tools() {
    let mut app = streaming_app_with_history();
    let agent = app.chats[0].agent_id.unwrap();
    let (far, shell_id) = start_shell(&mut app, agent, "true");
    app.update(agent_msg(AgentEvent::ToolStart(Box::new(ToolStartEvent {
        call: "agent-tool".into(),
        tool: "read".into(),
        summary: "reading".into(),
        annotation: None,
        input: None,
        raw_input: None,
        output: None,
        render_header: None,
        children: None,
    }))));
    app.update(subagent_msg(
        AgentEvent::ToolStart(Box::new(ToolStartEvent {
            call: "child-tool".into(),
            tool: "read".into(),
            summary: "reading".into(),
            annotation: None,
            input: None,
            raw_input: None,
            output: None,
            render_header: None,
            children: None,
        })),
        "task1",
        Some("research"),
    ));

    app.update(agent_msg(AgentEvent::ControlError {
        message: "provider overloaded".into(),
    }));

    assert_eq!(app.chats[0].in_progress_count(), 1);
    assert_eq!(app.chats[1].in_progress_count(), 1);
    assert!(!app.chats[1].is_finished());

    end_shell(&mut app, &far, &shell_id, "");
    assert_eq!(app.chats[0].in_progress_count(), 0);
    assert!(!app.running_shells().contains(&shell_id));
}

#[test]
fn parent_done_preserves_shell_and_same_id_child_tool() {
    let mut app = streaming_app_with_history();
    let agent = app.chats[0].agent_id.unwrap();
    let (_far, id) = start_shell(&mut app, agent, "true");
    app.update(subagent_msg(
        AgentEvent::ToolStart(Box::new(ToolStartEvent {
            call: id.clone().into(),
            tool: "read".into(),
            summary: "reading".into(),
            annotation: None,
            input: None,
            raw_input: None,
            output: None,
            render_header: None,
            children: None,
        })),
        "task1",
        Some("research"),
    ));

    app.update(done_event());

    assert_eq!(app.chats[0].in_progress_count(), 1);
    assert_eq!(app.chats[1].in_progress_count(), 1);
    assert!(!app.chats[1].is_finished());
}

/// It can go to the background like any other call, from the first moment on.
#[test]
fn a_command_that_begins_a_session_says_when_and_how_to_leave_it() {
    let mut app = test_app();
    let agent = app.agent_in(None);
    assert!(app.chats[0].messages().is_empty());
    let (_far, _) = start_shell(&mut app, agent, "sleep 9");
    let row = app.chats[0].messages().last().unwrap();
    assert!(row.timestamp.is_some());
    let shown = rendered_rows(&mut app, 80, 24).concat();
    assert!(shown.contains(kb::BACKGROUND.label), "{shown}");
}

/// Its item has a few lines of it only.
#[test_case(false ; "that_went_well")]
#[test_case(true ; "that_failed")]
fn all_that_a_command_said_is_there(fails: bool) {
    const LINES: usize = 60;
    const MIDDLE: &str = "line 33";
    const FOLDED: &str = "click to expand";
    let output: Vec<String> = (1..=LINES).map(|line| format!("line {line}")).collect();
    let output = output.join("\n");
    let mut app = streaming_app_with_history();
    let agent = app.chats[0].agent_id.unwrap();
    let (far, id) = start_shell(&mut app, agent, "seq");
    let row = |app: &App| app.chats[0].messages().last().unwrap().clone();

    far.tells_of_shell(&id, &json!({ "type": "output", "content": output }));
    app.hear_lines();
    assert_eq!(row(&app).live_output.as_deref(), Some(&*output));

    end_shell_with(&mut app, &far, &id, &output, fails);
    assert_eq!(row(&app).tool_output.unwrap().as_text(), output);
    let texts = app.chats[0].panel_mut().search_texts();
    assert!(texts.last().unwrap().1.contains(MIDDLE));

    render_app(&mut app, 80, 200);
    let area = app.screen.pointer.conversation_area();
    assert!(!rendered_rows(&mut app, 80, 200).concat().contains(MIDDLE));
    let rows = rendered_rows(&mut app, 80, 200);
    let y = rows.iter().rposition(|row| row.contains(FOLDED)).unwrap();
    let y = u16::try_from(y).unwrap();
    app.chats[0].handle_click(y, area);
    assert!(rendered_rows(&mut app, 80, 200).concat().contains(MIDDLE));

    // Another row comes in front of it.
    app.chats[0].show_implementation("plan".into(), "path".into(), "! seq".into());
    assert_eq!(row(&app).tool_output.unwrap().as_text(), output);
}
