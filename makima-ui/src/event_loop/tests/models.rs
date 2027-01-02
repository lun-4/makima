use super::bars::load_builtins;
use super::*;
use crate::components::input::Submission;
use crate::components::{Action, TEST_MODEL_PROVIDER, key};
use crate::model_id;
use makima_providers::test_util::offline_registry;
use makima_providers::{ModelInfo, PreparedProvider};
use makima_storage::model::push_recent;
use test_case::test_case;

const LAST_RUN: &str = "gpt-5.4";
const SWITCHED: &str = "gpt-5.5";
const CLOSEST: &str = "gpt-5";
const MODEL_MENTION: &str = "model:";
/// Offers the models after `@model:`.
const MODEL_PLUGIN: &str = "model";

#[test]
fn login_refresh_reprepares_the_originating_session() {
    const FOCUSED: &str = "anthropic/claude-sonnet-4-6";
    const BACKGROUND: &str = "anthropic/claude-opus-4-6";
    const PROVIDER: &str = "anthropic";

    with_event_loop(|event_loop| {
        for model in [FOCUSED, BACKGROUND] {
            let runtime = event_loop
                .ctx
                .spawn_runtime_with_provider(
                    AppSession::new(model_id(model), &event_loop.ctx.workspace_cwd),
                    Some(PreparedProvider {
                        model: Model::from_id(model_id(model)),
                        provider: Arc::new(StubProvider),
                    }),
                )
                .unwrap();
            event_loop.push_runtime(runtime);
        }
        let (prepared_tx, prepared_rx) = flume::unbounded();
        set_preparer(
            &event_loop.ctx,
            sync_preparer(move |requested| {
                prepared_tx.send(requested.id.clone()).unwrap();
                Ok(PreparedProvider {
                    model: requested.clone(),
                    provider: Arc::new(StubProvider),
                })
            }),
        );
        event_loop.set_focused(1);
        event_loop.dispatch(
            2,
            vec![Action::RefreshProvider {
                slug: PROVIDER.into(),
            }],
        );
        assert_eq!(
            prepared_rx.recv_timeout(RUNTIME_SHUTDOWN_TIMEOUT).unwrap(),
            model_id(BACKGROUND)
        );
    });
}

#[test]
fn startup_draws_and_quits_while_saved_model_is_preparing() {
    let (started_tx, started) = flume::bounded(1);
    let (release, gate) = flume::bounded::<()>(1);
    let (finished_tx, finished) = flume::bounded(1);
    let (keys, input) = flume::unbounded();
    let worker = std::thread::spawn(move || {
        let mut harness = RuntimeHarness::new();
        let mut session = harness.session();
        session.model = model_id(PREPARED_MODEL);
        session.push_message(Message::user(STARTUP_PROMPT.into()));
        let ctx = harness.ctx.take().unwrap();
        session.save(&ctx.storage).unwrap();
        set_preparer(
            &ctx,
            Arc::new(move |model| {
                let gate = gate.clone();
                let started = started_tx.clone();
                Box::pin(async move {
                    if model == model_id(PREPARED_MODEL) {
                        started.send(()).unwrap();
                        let _ = gate.recv_async().await;
                    }
                    Ok(PreparedProvider {
                        model: Model::from_id(model),
                        provider: Arc::new(StubProvider),
                    })
                })
            }),
        );
        let mut terminal = test_tty();
        let event_loop = EventLoop::new_with(
            &mut terminal,
            Start {
                start_worker: start_same_worker(&ctx),
                elsewhere: None,
                tabs: vec![OpenSession::Stored { id: session.id }],
                ctx,
                greeting: no_greeting(),
                focused: 0,
                reloads: false,
                warnings: Vec::new(),
                exit_on_done: false,
                stop: StopRequest::default(),
                session_picker: false,
            },
            || InputReader::from_receiver(input),
        )
        .unwrap();
        assert_eq!(
            event_loop.sessions[0].app.root_config().model.id,
            model_id(PREPARED_MODEL)
        );
        let report = event_loop.run(None).unwrap();
        finished_tx
            .send((report.exit, terminal.get_frame().count()))
            .unwrap();
    });
    let preparing = started.recv_timeout(PUMP_TIMEOUT);
    let _ = keys.send(Event::Key(KeyEvent::new(
        KeyCode::Char('c'),
        KeyModifiers::CONTROL,
    )));
    let result = finished.recv_timeout(PUMP_TIMEOUT);
    drop(release);
    drop(keys);
    worker.join().unwrap();
    preparing.unwrap();
    let (exit, frames) = result.unwrap();
    assert_eq!(exit, ExitRequest::Success);
    assert!(frames > 0);
}

#[test]
fn gated_tab_open_prepare_keeps_loop_running_then_opens_tab() {
    with_event_loop(|event_loop| {
        let (prepare, started, release) = gated_preparer(Arc::new(StubProvider));
        set_preparer(&event_loop.ctx, prepare);
        assert_ne!(
            event_loop.ctx.model_slot.load().model.id,
            model_id(PREPARED_MODEL)
        );
        let mut stored = AppSession::new(model_id(PREPARED_MODEL), &event_loop.ctx.workspace_cwd);
        stored.push_message(Message::user(STARTUP_PROMPT.into()));
        stored.save(&event_loop.ctx.storage).unwrap();
        event_loop.sessions[0]
            .app
            .input_box
            .set_input(STARTUP_PROMPT.into());

        let (reply_tx, reply_rx) = flume::bounded(1);
        event_loop.handle_session_request(
            event_loop.focused,
            SessionRequest::Focus {
                id: stored.id.to_string(),
            },
            reply_tx,
        );
        pump_until(event_loop, |_| !started.is_empty());
        started.recv().unwrap();
        let _ = event_loop.tick();
        assert!(reply_rx.is_empty());
        assert!(event_loop.position(stored.id).is_none());

        release.send(()).unwrap();
        pump_until(event_loop, |_| !reply_rx.is_empty());
        assert_eq!(reply_rx.try_recv().unwrap().unwrap(), json!(true));
        let index = event_loop.position(stored.id).unwrap();
        assert_eq!(event_loop.focused, index);
        assert_eq!(event_loop.sessions.len(), 2);
        assert_eq!(
            event_loop.sessions[index].model_slot.load().model.id,
            model_id(PREPARED_MODEL)
        );
    });
}

#[test]
fn replacement_with_unavailable_saved_model_uses_startup() {
    const INVALID_MODEL: &str = "unsupported-provider/test-model";

    with_event_loop(|event_loop| {
        let startup = event_loop.ctx.model_slot.load().model.id.clone();
        let mut session = AppSession::new(model_id(INVALID_MODEL), &event_loop.ctx.workspace_cwd);
        session.push_message(Message::user(STARTUP_PROMPT.into()));
        session.save(&event_loop.ctx.storage).unwrap();
        let (reply_tx, reply_rx) = flume::bounded(1);
        event_loop.open_at(
            RuntimeTarget {
                place: Place::NewTab,
                reply: Some(reply_tx),
            },
            stored(session.id),
        );
        pump_until(event_loop, |_| !reply_rx.is_empty());

        assert!(reply_rx.try_recv().unwrap().is_ok());
        let runtime = &event_loop.sessions[event_loop.position(session.id).unwrap()];
        assert_eq!(runtime.config().unwrap().model.id, startup);
        assert!(
            runtime
                .app
                .notices()
                .iter()
                .any(|notice| notice.text.contains(INVALID_MODEL))
        );
    });
}

#[test]
fn saved_provider_preparation_failure_uses_startup_without_retrying() {
    const PREPARE_FAILURE: &str = "test provider unavailable";
    with_event_loop(|event_loop| {
        let startup = event_loop.ctx.model_slot.load().model.id.clone();
        let (attempt_tx, attempts) = flume::unbounded();
        set_preparer(
            &event_loop.ctx,
            Arc::new(move |model| {
                attempt_tx.send(model).unwrap();
                Box::pin(async { Err(ConfigChangeError::from(PREPARE_FAILURE)) })
            }),
        );
        let mut session = AppSession::new(model_id(PREPARED_MODEL), &event_loop.ctx.workspace_cwd);
        session.push_message(Message::user(STARTUP_PROMPT.into()));
        session.save(&event_loop.ctx.storage).unwrap();
        let (reply_tx, reply_rx) = flume::bounded(1);
        event_loop.open_at(
            RuntimeTarget {
                place: Place::NewTab,
                reply: Some(reply_tx),
            },
            stored(session.id),
        );
        pump_until(event_loop, |_| !reply_rx.is_empty());

        assert!(reply_rx.try_recv().unwrap().is_ok());
        let runtime = &event_loop.sessions[event_loop.position(session.id).unwrap()];
        assert_eq!(runtime.config().unwrap().model.id, startup);
        assert!(runtime.app.notices().iter().any(|notice| {
            notice.text.contains(PREPARED_MODEL) && notice.text.contains(PREPARE_FAILURE)
        }));
        assert_eq!(attempts.try_recv().unwrap(), model_id(PREPARED_MODEL));
        assert!(attempts.is_empty());
    });
}

fn popup_begins_with(event_loop: &EventLoop<'_>, model: &ModelId) -> bool {
    let palette = &event_loop.sessions[0].app.command_palette;
    let rows = palette.argument_match_items();
    rows.first()
        .is_some_and(|row| *row.insertion == *model.to_string())
}

/// The rows of the open popup.
fn popup_rows(event_loop: &EventLoop<'_>) -> Vec<String> {
    let palette = &event_loop.sessions[0].app.command_palette;
    let rows = palette.argument_match_items();
    rows.iter().map(|row| row.insertion.to_string()).collect()
}

/// Runs {test} with the `/model ` popup open. {test} gets the model used last,
/// which is the first row, one to switch to, and one that a filter matches
/// closer than both.
fn with_model_popup(test: impl FnOnce(&mut EventLoop<'_>, &ModelId, &ModelId, &ModelId)) {
    // In catalog order the stored model comes last, so only the store puts it
    // first.
    let models = [SWITCHED, CLOSEST, LAST_RUN].map(|id| ModelId::new(TEST_MODEL_PROVIDER, id));
    let [switched, closest, last_run] = &models;
    let infos = models
        .iter()
        .map(|model| ModelInfo::id_only(model.id.to_string()))
        .collect();
    let providers = Arc::new(offline_registry(vec![(TEST_MODEL_PROVIDER, infos)]));
    with_event_loop_runtime_providers(
        &providers,
        |harness| {
            load_builtins(harness, &[MODEL_PLUGIN]);
            push_recent(&harness.ctx().storage, last_run).unwrap();
            smol::block_on(harness.ctx().catalog.refresh_recents());
            harness.runtime(harness.session())
        },
        |event_loop| {
            for character in "/model ".chars() {
                event_loop.handle_input(Event::Key(key(KeyCode::Char(character))));
            }
            pump_until(event_loop, |event_loop| {
                popup_begins_with(event_loop, last_run)
            });
            test(event_loop, last_run, switched, closest);
        },
    );
}

/// After a switch, `/model` lists the model first, also while the popup is
/// open, and a closer match still comes first once a filter is typed.
#[test]
fn a_switched_model_comes_first_until_a_closer_match_is_typed() {
    with_model_popup(|event_loop, last_run, switched, closest| {
        event_loop.handle_action(0, Action::ChangeModel(switched.clone()));
        pump_until(event_loop, |event_loop| {
            popup_begins_with(event_loop, switched)
        });
        assert_eq!(
            event_loop.sessions[0].app.models.ids().first(),
            Some(switched)
        );

        for character in CLOSEST.chars() {
            event_loop.handle_input(Event::Key(key(KeyCode::Char(character))));
        }

        let filtered = [closest, switched, last_run].map(ModelId::to_string);
        pump_until(event_loop, |event_loop| popup_rows(event_loop) == filtered);
    });
}

/// The rows of the open `@` popup.
fn mention_rows(event_loop: &EventLoop<'_>) -> Vec<String> {
    let completion = &event_loop.sessions[0].app.file_completion;
    let rows = completion.match_items();
    rows.iter().map(|row| row.label.to_string()).collect()
}

fn type_text(event_loop: &mut EventLoop<'_>, text: &str) {
    for character in text.chars() {
        event_loop.handle_input(Event::Key(key(KeyCode::Char(character))));
    }
}

/// After a switch, `@model:` lists the model first, and a closer match still
/// comes first once a filter is typed.
#[test]
fn a_switched_model_leads_the_model_mentions() {
    with_model_popup(|event_loop, last_run, switched, closest| {
        event_loop.handle_action(0, Action::ChangeModel(switched.clone()));
        pump_until(event_loop, |event_loop| {
            popup_begins_with(event_loop, switched)
        });
        event_loop.handle_input(Event::Key(key(KeyCode::Esc)));
        event_loop.sessions[0]
            .app
            .input_box
            .replace(Submission::empty());
        let mention = |model: &ModelId| format!("{MODEL_MENTION}{model}");

        type_text(event_loop, &format!("@{MODEL_MENTION}"));
        pump_until(event_loop, |event_loop| {
            mention_rows(event_loop).first() == Some(&mention(switched))
        });
        type_text(event_loop, CLOSEST);

        let filtered = [closest, switched, last_run].map(mention);
        pump_until(event_loop, |event_loop| {
            mention_rows(event_loop) == filtered
        });
    });
}

#[test_case(|event_loop, _| event_loop.sessions[0].app.command_palette.refresh_model_arguments() ; "model_discovery")]
#[test_case(|event_loop, model| event_loop.ctx.catalog.record(model) ; "recent_models")]
fn refresh_between_keys_keeps_the_chosen_model(refresh: fn(&mut EventLoop<'_>, &ModelId)) {
    with_model_popup(|event_loop, _, switched, unused| {
        for code in [KeyCode::Down, KeyCode::Enter] {
            event_loop.handle_input(Event::Key(key(code)));
            refresh(event_loop, unused);
            pump_until(event_loop, |event_loop| {
                let palette = &event_loop.sessions[0].app.command_palette;
                !palette.is_active() || palette.has_argument_selectable()
            });
        }
        event_loop.handle_input(Event::Key(key(KeyCode::Enter)));

        assert_eq!(event_loop.sessions[0].app.input_box.buffer.value(), "");
        pump_until(event_loop, |event_loop| {
            event_loop.sessions[0].config().unwrap().model.id == *switched
        });
    });
}
