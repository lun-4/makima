use super::*;

#[test]
fn confirmed_btw_preserves_pending_images() {
    let mut app = test_app();
    app.input_box.attach_image(ImageSource::new(
        ImageMediaType::Webp,
        Arc::from(TEST_IMAGE_DATA),
    ));

    let actions = type_and_submit(&mut app, "/btw describe this");

    assert!(matches!(
        actions.as_slice(),
        [Action::Btw(question, images)]
            if question == "describe this"
                && matches!(images.as_slice(), [image]
                    if image.media_type == ImageMediaType::Webp
                        && image.data.as_ref() == TEST_IMAGE_DATA)
    ));
    assert!(app.input_box.is_empty());
}

#[test]
fn btw_empty_is_rejected_by_registry() {
    let mut app = test_app();
    let actions = app.execute_command(
        ParsedCommand {
            name: "/btw".into(),
            args: String::new(),
        },
        0,
    );
    assert!(actions.is_empty());
    assert_eq!(
        app.status_bar.flash_text().unwrap(),
        "invalid typed arguments for /btw: raw arguments are required"
    );
}

#[test]
fn btw_with_question_returns_action() {
    let mut app = test_app();
    let actions = app.execute_command(
        ParsedCommand {
            name: "/btw".into(),
            args: "what is rust?".into(),
        },
        0,
    );
    assert!(
        matches!(&actions[..], [Action::Btw(q, images)] if q == "what is rust?" && images.is_empty())
    );
}

#[test]
fn btw_modal_key_routing_and_animation() {
    let mut app = test_app();
    let (tx, rx) = flume::bounded(1);
    app.btw_modal.open("test", rx);

    // A pending stream is data, drained by `poll`. Only the typewriter
    // revealing the answer moves on its own.
    assert!(app.btw_modal.is_streaming());
    assert_eq!(app.btw_modal.cadence(), Cadence::IDLE);
    tx.send(BtwEvent::TextDelta("hi".into())).unwrap();
    assert_eq!(app.btw_modal.poll(), Dirty::YES);
    assert_eq!(app.btw_modal.cadence(), Cadence::SMOOTH);

    let actions = app.update(Msg::Key(key(KeyCode::Char('x'))));
    assert!(actions.is_empty());
    assert!(app.btw_modal.is_open());
    assert_eq!(app.input_box.buffer.value(), "");

    let actions = app.update(Msg::Key(key(KeyCode::Esc)));
    assert!(actions.is_empty());
    assert!(!app.btw_modal.is_open());
    assert_eq!(app.btw_modal.cadence(), Cadence::IDLE);
}
