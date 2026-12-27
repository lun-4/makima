use super::*;

#[test]
fn reserved_shell_survives_parent_done_until_shell_done() {
    let mut app = streaming_app_with_history();
    let id = SHELL_ID.to_owned();
    app.shell.begins(id.clone(), app.chats[0].agent_id.unwrap());

    app.update(done_event());
    assert!(app.shell.active_ids().contains(&id));

    app.handle_shell_event(crate::app::shell::ShellEvent::Start {
        id: id.clone(),
        command: "true".into(),
    });
    assert_eq!(app.chats[0].in_progress_count(), 1);
    app.handle_shell_event(crate::app::shell::ShellEvent::Done {
        id: id.clone(),
        output: String::new(),
        is_error: false,
    });
    assert_eq!(app.chats[0].in_progress_count(), 0);
    assert!(!app.shell.active_ids().contains(&id));
}

#[test]
fn agent_error_preserves_shell_and_child_tools() {
    let mut app = streaming_app_with_history();
    let shell_id = SHELL_ID.to_owned();
    app.shell
        .begins(shell_id.clone(), app.chats[0].agent_id.unwrap());
    app.handle_shell_event(crate::app::shell::ShellEvent::Start {
        id: shell_id.clone(),
        command: "true".into(),
    });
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

    app.handle_shell_event(crate::app::shell::ShellEvent::Done {
        id: shell_id.clone(),
        output: String::new(),
        is_error: false,
    });
    assert_eq!(app.chats[0].in_progress_count(), 0);
    assert!(!app.shell.active_ids().contains(&shell_id));
}

#[test]
fn parent_done_preserves_shell_and_same_id_child_tool() {
    let mut app = streaming_app_with_history();
    let id = SHELL_ID.to_owned();
    app.shell.begins(id.clone(), app.chats[0].agent_id.unwrap());
    app.handle_shell_event(crate::app::shell::ShellEvent::Start {
        id: id.clone(),
        command: "true".into(),
    });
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
