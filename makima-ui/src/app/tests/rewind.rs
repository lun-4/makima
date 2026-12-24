use super::*;

#[test]
fn double_esc_cancels_flushes_and_fails_tools() {
    let mut app = streaming_app();
    app.update(agent_msg(AgentEvent::TextDelta {
        text: "partial".into(),
    }));
    app.update(agent_msg(AgentEvent::ToolStart(Box::new(ToolStartEvent {
        id: "t1".into(),
        tool: "bash".into(),
        summary: "running".into(),
        annotation: None,
        input: None,
        raw_input: None,
        output: None,
        render_header: None,
    }))));

    let actions = app.update(Msg::Key(key(KeyCode::Esc)));
    assert!(actions.is_empty());

    app.last_esc = Some(Instant::now());
    let actions = app.update(Msg::Key(key(KeyCode::Esc)));
    assert!(matches!(&actions[0], Action::CancelAgent));
    assert_eq!(app.status, Status::Idle);
    assert_eq!(app.chats[0].in_progress_count(), 0);
}

#[test]
fn double_esc_idle_without_runtime_reports_unavailable() {
    let mut app = test_app();
    app.last_esc = Some(Instant::now());
    let actions = app.update(Msg::Key(key(KeyCode::Esc)));
    assert!(actions.is_empty());
    assert!(!app.rewind_picker.is_open());
    assert!(!app.rewind_pending);
}

#[test]
fn rewind_entries_list_the_newest_prompt_first_and_planning_last() {
    const OLDEST: &str = "oldest prompt";
    const CUT: &str = "cut prompt";
    const NEWEST: &str = "newest prompt";
    let prompt = |text: &str, cut_off: bool| RewindTarget {
        id: RewindTargetId::Message(MakimaId::generate()),
        prompt: Some(Message::user(text.into())),
        cut_off,
    };
    let targets = [
        prompt(OLDEST, false),
        prompt(CUT, true),
        prompt(NEWEST, false),
        RewindTarget {
            id: RewindTargetId::PlanningSession,
            prompt: None,
            cut_off: false,
        },
    ];
    let order: Vec<_> = rewind_entries(&targets)
        .into_iter()
        .map(|entry| (entry.index, entry.label, entry.planning))
        .collect();
    assert_eq!(
        order,
        [
            (2, NEWEST.to_owned(), false),
            (1, CUT.to_owned(), false),
            (0, OLDEST.to_owned(), false),
            (3, PLANNING_LABEL.to_owned(), true),
        ]
    );
}

#[test]
fn a_prompt_of_only_images_is_not_the_planning_session() {
    let image = ImageSource::new(ImageMediaType::Png, "AAAA".into());
    let target = RewindTarget {
        id: RewindTargetId::Message(MakimaId::generate()),
        prompt: Some(Message::user_with_images(String::new(), vec![image])),
        cut_off: false,
    };
    let entries = rewind_entries(&[target]);
    assert_eq!(entries[0].label, IMAGE_PLACEHOLDER);
    assert!(!entries[0].planning);
}

#[test]
fn rewind_picker_groups_targets_warns_and_routes_selection() {
    let mut app = test_app();
    app.input_box.set_input("keep draft".into());
    app.rewind_picker.open(
        vec![
            RewindEntry {
                index: 0,
                label: "Current prompt".into(),
                section: "Current context".into(),
                planning: false,
            },
            RewindEntry {
                index: 1,
                label: "Cut prompt".into(),
                section: "Rewound".into(),
                planning: false,
            },
            RewindEntry {
                index: 2,
                label: "Back to planning session".into(),
                section: "Planning".into(),
                planning: true,
            },
        ],
        REWIND_WARNING,
    );
    assert_eq!(
        app.rewind_picker.item(1).unwrap().section(),
        Some("Rewound")
    );
    assert_eq!(
        app.rewind_picker.item(2).unwrap().detail(),
        Some(PLANNING_WARNING)
    );
    let actions = app.dispatch_click(
        ClickTarget::PickerRow {
            picker: PickerId::Rewind,
            index: 2,
        },
        Position::default(),
    );
    assert!(matches!(actions.as_slice(), [Action::CommitRewind(2)]));
    assert!(app.rewind_pending);
    assert_eq!(app.input_box.buffer.value(), "keep draft");
}

#[test]
fn committed_rewind_rebuilds_only_root_context_and_restores_input() {
    const FIRST: &str = "first prompt";
    const CUT: &str = "cut prompt";
    const NOTE: &str = "Files stay changed; tasks keep running.";
    let mut app = test_app();
    let mut session = app.session_fixture();
    session.push_message(Message::user(FIRST.into()));
    session.push_message(Message::user(CUT.into()));
    let target = session.chat_message_ids(None)[0];
    session.fork(Some(target), NOTE.into()).unwrap();
    app.set_session_fixture(&session);
    app.main_chat().push_user_message(CUT);
    app.chats.push(Chat::new(
        "Child".into(),
        app.ui_config.clone(),
        app.lua_event_handle.clone(),
        Arc::clone(&app.theme_provider),
    ));
    app.chats[1].push_user_message("child work");
    app.finish_root_rewind(CUT.into());
    assert_eq!(app.input_box.buffer.value(), CUT);
    assert_eq!(app.chats[1].last_message_text(), "child work");
    assert_eq!(app.chats[0].message_count(), 3);
    assert_eq!(app.chats[0].message_at(0).unwrap().text, FIRST);
    assert_eq!(app.chats[0].message_at(1).unwrap().role, DisplayRole::Done);
    assert_eq!(app.chats[0].last_message_text(), NOTE);
}

#[test]
fn cancelling_rewind_picker_keeps_the_draft_and_chat() {
    let mut app = test_app();
    app.input_box.set_input("keep draft".into());
    app.main_chat().push_user_message("keep chat");
    app.rewind_picker.open(
        vec![RewindEntry {
            index: 0,
            label: "prompt".into(),
            section: "Current context".into(),
            planning: false,
        }],
        "Rewind",
    );
    assert!(app.update(Msg::Key(key(KeyCode::Esc))).is_empty());
    assert!(!app.rewind_picker.is_open());
    assert!(app.rewind_guard.is_none());
    assert_eq!(app.input_box.buffer.value(), "keep draft");
    assert_eq!(app.chats[0].last_message_text(), "keep chat");
}
