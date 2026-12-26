//! What a session that somebody leaves does not wait for.

use std::iter;
use std::sync::atomic::{AtomicBool, Ordering};

use makima_agent::{AgentInput, SubmitOptions};
use makima_protocol::session::{OpenParams, OpenReason, OpenSession};
use makima_providers::{ContentBlock, Role, StopReason, TokenUsage};
use serde_json::json;
use test_case::test_case;

use super::super::close::drain_tool_lifecycles;
use super::*;
use crate::test_support::poll_until;

const PROMPT: &str = "go";
const PARK: &str = "park";
const PARKED: &str = r#"
    makima.api.register_tool({
        name = "park",
        description = "park",
        schema = { type = "object", properties = {} },
        handler = function() makima.async.await(1, function() end) end,
    })
    makima.api.set_slot("tool.park.output", function(prev, out, ctx)
        makima.async.await(1, function() end)
        return prev(out, ctx)
    end)
"#;

/// Calls [`PARK`] once, and then never answers.
#[derive(Default)]
struct CallsOnce(AtomicBool);

impl Provider for CallsOnce {
    fn stream_message<'a>(
        &'a self,
        _model: &'a Model,
        _messages: &'a [Message],
        _system: &'a str,
        _tools: &'a Value,
        _event_tx: &'a flume::Sender<ProviderEvent>,
        _opts: ModelSettings,
        _session_id: Option<&'a makima_domain::id::SessionRef>,
        _invocation: &'a Invocation,
        _delivery: RequestDelivery,
    ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
        Box::pin(async {
            if self.0.swap(true, Ordering::Relaxed) {
                std::future::pending::<()>().await;
            }
            Ok(StreamResponse {
                message: Message {
                    role: Role::Assistant,
                    content: vec![ContentBlock::tool_use("t1", PARK, json!({}))],
                    ..Default::default()
                },
                usage: TokenUsage::default(),
                stop_reason: Some(StopReason::ToolUse),
            })
        })
    }
}

/// After Esc the output hook of a call may go on for a while. Who leaves the
/// session does not wait for it, nor for the Lua thread that it can hold.
#[test_case(|fixture, id| {
    let opened = fixture.host.open(OpenParams {
        session: OpenSession::New { model: None, id: None },
        reason: OpenReason::Reset,
        in_place_of: Some(id),
        beside: None,
        previous: None,
    });
    block_on_bounded(opened).unwrap();
}; "new_session")]
#[test_case(|fixture, id| {
    let session = fixture.live(id, |runtime| Arc::clone(&runtime.session));
    drain_tool_lifecycles(iter::once(&*session));
}; "close_or_quit")]
fn leaving_the_session_ends_an_output_hook(leave: fn(&Fixture, MakimaId)) {
    let fixture = Fixture::with(|ctx| ctx.permissions.set_yolo(true));
    fixture.plugins.load_source("hangs", PARKED).unwrap();
    let startup = PreparedProvider {
        provider: Arc::<CallsOnce>::default(),
        ..prepared(ModelId::new(PROVIDER, STARTUP_MODEL), 1)
    };
    let opened = fixture
        .host
        .open_seed_for_test(fixture.blank(), Some(startup));
    let id = opened.unwrap().session_id;
    fixture.host.activate(&id.to_string());
    let (manager, root) = fixture.live(id, |runtime| runtime.manager_and_root());
    let agent = manager.reference(root);
    let input = AgentInput::new(PROMPT.into(), Vec::new());
    agent.admit(input, SubmitOptions::default()).unwrap();
    let (_, call) = poll_until("the call", || manager.running_calls().pop());
    manager.local_cancel(root, 0).unwrap();
    assert!(call.cancel().is_cancelled());
    assert!(!call.output_hooks().is_cancelled());

    leave(&fixture, id);

    assert!(call.output_hooks().is_cancelled());
}
