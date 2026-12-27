use super::*;

#[test]
fn reserved_shell_survives_parent_done_until_shell_done() {
    let mut app = streaming_app_with_history();
    let agent = app.chats[0].agent_id.unwrap();
    let (far, id) = start_shell(&mut app, agent, "true");

    app.update(done_event());
    assert!(app.shell.active_ids().contains(&id));
    assert_eq!(app.chats[0].in_progress_count(), 1);
    end_shell(&mut app, &far, &id, "");
    assert_eq!(app.chats[0].in_progress_count(), 0);
    assert!(!app.shell.active_ids().contains(&id));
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
    assert!(!app.shell.active_ids().contains(&shell_id));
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
