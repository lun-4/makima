//! Results of calls that subagents move to the background.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use crate::support::{self, RestartHost, TestSession};
use makima_agent::agent::RESTART_TOOL_INTERRUPTION;
use makima_agent::manager::AgentResidency;
use makima_agent::session::coordinator::SessionCoordinatorHandle;
use makima_agent::test_util::poll_until;
use makima_agent::{AgentEvent, AgentId, Answers, ToolDoneEvent};
use makima_domain::id::SessionRef;
use makima_lua::test_support::{HANG_GUARD, InMemoryFs, bounded_at, run_command};
use makima_providers::{
    AgentError, ContentBlock, Invocation, Message, Model, ModelSettings, ProviderEvent,
    RequestDelivery, StreamResponse,
    provider::{BoxFuture, Provider},
};
use makima_storage::StateDir;
use serde_json::{Value, json};
use test_case::test_case;

const PLUGIN: &str = "background";
const TASK_PLUGIN: &str = "task";
const TASK_SOURCE: &str = include_str!("../../../plugins/task/init.lua");
const TASK_STOP: &str = "task_stop";
const DELEGATE: &str = "delegate";
const MESSAGE: &str = "message";
const DRIVER: &str = "driver";
const CHILD: &str = "worker";
const GRANDCHILD: &str = "helper";
const COMMAND: &str = "/background";
const TOOL: &str = "gated";
const OUTPUT: &str = "output the subagent waits for";
const PREFIX: &str = "[background]";
const CALL: &str = "call_moved";
const OTHER_CALL: &str = "call_other";
const REPLY: &str = "noted";
/// `start NAME` runs a child on one prompt, `send NAME` prompts it again and
/// `close NAME` closes it. A call of `gated` runs until `release GATE` opens
/// its gate. `delegate` runs another agent on a prompt, and `message` prompts
/// any descendant.
const SOURCE: &str = r#"
local function spawn(ctx)
    local tools = {}
    for _, name in ipairs({ "gated", "delegate", "message", "task_stop" }) do
        table.insert(tools, { name = name, description = name,
            input_schema = { type = "object", properties = {} } })
    end
    return assert(makima.agent.spawn(ctx, {
        inherit_provider = true, mcp = false, auto_deliver = false, tools = tools,
    }))
end
makima.api.register_tool({
    name = "delegate", description = "delegate",
    schema = { type = "object", properties = { prompt = { type = "string" } } },
    handler = function(input, ctx)
        assert(spawn(ctx):send(ctx, input.prompt, { when = "idle" }))
        return "delegated"
    end,
})
makima.api.register_tool({
    name = "message", description = "message",
    schema = { type = "object", properties = { agent = { type = "string" } } },
    handler = function(input, ctx)
        local agent = assert(makima.agent.get(ctx, input.agent))
        assert(agent:send(ctx, "what happened?", { when = "join" }))
        return "sent"
    end,
})
local gates, held = {}, {}
for _, name in ipairs({ "first", "second" }) do
    gates[name] = makima.async.semaphore(1)
end
makima.api.register_tool({
    name = "gated", description = "gated",
    schema = { type = "object", properties = {
        gate = { type = "string" }, background = { type = "boolean" },
    } },
    handler = function(input, ctx)
        if input.background then assert(ctx:background()) end
        gates[input.gate]:acquire():release()
        return "output the subagent waits for"
    end,
})
makima.api.register_command({
    name = "/background", tui_only = false,
    arguments = { raw = true, required = true },
    handler = function(opts, ctx)
        local action, name = opts.args:match("^(%S+) (%S+)$")
        local path = __DIR__ .. "/" .. name
        if action == "release" then
            held[name]:release()
        elseif action == "close" then
            local child = assert(makima.agent.get(ctx, assert(makima.fs.read(path))))
            assert(child:close(ctx))
        elseif action == "send" then
            local child = assert(makima.agent.get(ctx, assert(makima.fs.read(path))))
            local ticket = assert(child:send(ctx, name, { when = "idle" }))
            assert(assert(ticket:wait(ctx)).status == "completed")
        else
            for gate, semaphore in pairs(gates) do
                held[gate] = held[gate] or semaphore:acquire()
            end
            local child = spawn(ctx)
            assert(makima.fs.write(path, child:id()))
            local ticket = assert(child:send(ctx, name, { when = "idle" }))
            assert(assert(ticket:wait(ctx)).status == "completed")
        end
    end,
})
"#;

/// Answers a request with the next reply for its first prompt, and with text
/// when there is none.
struct Scripted {
    replies: Mutex<VecDeque<(&'static str, StreamResponse)>>,
    requests: flume::Sender<(AgentId, Vec<Message>)>,
}

impl Provider for Scripted {
    fn stream_message<'a>(
        &'a self,
        _: &'a Model,
        messages: &'a [Message],
        _: &'a str,
        _: &'a Value,
        _: &'a flume::Sender<ProviderEvent>,
        _: ModelSettings,
        _: Option<&'a SessionRef>,
        invocation: &'a Invocation,
        _: RequestDelivery,
    ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
        Box::pin(async move {
            let agent = invocation.agent_id.as_ref().unwrap().parse().unwrap();
            self.requests.send((agent, messages.to_vec())).unwrap();
            let prompt = messages.iter().find_map(Message::user_text).unwrap();
            let mut replies = self.replies.lock().unwrap();
            let next = replies.iter().position(|(key, _)| prompt.contains(key));
            let reply = next.and_then(|index| replies.remove(index));
            Ok(reply.map_or_else(|| support::canned_reply(REPLY), |(_, reply)| reply))
        })
    }
}

struct Session {
    host: RestartHost,
    provider: Arc<Scripted>,
    requests: flume::Receiver<(AgentId, Vec<Message>)>,
    directory: tempfile::TempDir,
}

fn tool_call(id: &str, name: &str, input: Value) -> StreamResponse {
    let mut reply = support::canned_tool_use(name, input);
    for block in &mut reply.message.content {
        if let ContentBlock::ToolUse { id: call, .. } = block {
            *call = id.into();
        }
    }
    reply
}

fn moved_call() -> StreamResponse {
    tool_call(CALL, TOOL, json!({ "gate": "first", "background": true }))
}

impl Session {
    /// Plays {replies} in order, whichever agent asks.
    fn open(replies: Vec<StreamResponse>) -> Self {
        Self::scripted(replies.into_iter().map(|reply| ("", reply)).collect())
    }

    fn scripted(replies: VecDeque<(&'static str, StreamResponse)>) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path();
        let mut session = TestSession::new(support::default_model().id, path.to_str().unwrap());
        session.save(&StateDir::from_path(path.into())).unwrap();
        let fs = Arc::new(InMemoryFs::new());
        let source = SOURCE.replace("__DIR__", &json!(path).to_string());
        for (plugin, source) in [(TASK_PLUGIN, TASK_SOURCE), (PLUGIN, &source)] {
            let file = path.join("plugins").join(format!("{plugin}.lua"));
            fs.seed(&file, source.as_bytes().to_vec());
        }
        let (requests_tx, requests) = flume::unbounded();
        let provider = Arc::new(Scripted {
            replies: Mutex::new(replies),
            requests: requests_tx,
        });
        let host = RestartHost::open_with_provider(
            path,
            session.id,
            fs,
            vec![TASK_PLUGIN.into(), PLUGIN.into()],
            provider.clone(),
        );
        Self {
            host,
            provider,
            requests,
            directory,
        }
    }

    fn command(&self, action: &str) -> flume::Receiver<Result<(), String>> {
        run_command(
            &self.host.host.command_registry(),
            &format!("{COMMAND} {action}"),
            0,
            Some(self.host.root.clone()),
        )
    }

    async fn run(&self, action: &str) {
        let finished = self.command(action);
        let result = bounded_at(action, finished.recv_async()).await.unwrap();
        assert_eq!(result, Ok(()));
    }

    fn child(&self, name: &str) -> AgentId {
        let path = self.directory.path().join(name);
        let files = self.host.fs.files();
        let (_, id) = files.iter().find(|(file, _)| *file == path).unwrap();
        std::str::from_utf8(id).unwrap().parse().unwrap()
    }

    /// The next request that carries the result of a background call.
    async fn next_delivery(&self) -> (AgentId, Vec<String>) {
        bounded_at("request with a background result", async {
            loop {
                let (agent, messages) = self.requests.recv_async().await.unwrap();
                let results = results(&messages);
                if !results.is_empty() {
                    return (agent, results);
                }
            }
        })
        .await
    }

    /// The end of a background call, seen after its result went to its owner.
    async fn background_done(&self) -> Box<ToolDoneEvent> {
        bounded_at("end of the background call", async {
            loop {
                let envelope = self.host.events.recv_async().await.unwrap();
                if let AgentEvent::ToolDone(done) = envelope.event
                    && done.answers == Answers::Background
                {
                    return done;
                }
            }
        })
        .await
    }

    /// Nothing is left to run, and nothing reached the root. Its turns never
    /// end in this fixture, so one that started would still be there.
    async fn assert_settled_without_the_root(&self) {
        bounded_at("settled graph", self.host.manager.wait_settled()).await;
        let root = self.host.root.target.actor().unwrap();
        assert!(root.latest_ticket().is_none());
        let coordinator = SessionCoordinatorHandle::resolve(self.host.session.id).unwrap();
        assert!(coordinator.mailbox().unwrap().drain().is_empty());
    }
}

fn results(messages: &[Message]) -> Vec<String> {
    messages
        .iter()
        .filter(|message| message.is_observation())
        .filter_map(Message::user_text)
        .filter(|text| text.starts_with(PREFIX))
        .map(str::to_owned)
        .collect()
}

fn header(status: &str) -> String {
    format!("{PREFIX} {TOOL} {status} (call {CALL}, {TOOL}):\n")
}

#[test]
fn a_result_wakes_the_idle_subagent_that_made_the_call() {
    smol::block_on(async {
        let session = Session::open(vec![moved_call()]);
        session.run("start owner").await;
        session.run("release first").await;

        let (agent, results) = session.next_delivery().await;
        assert_eq!(agent, session.child("owner"));
        assert_eq!(results, [header("finished") + OUTPUT]);
        session.assert_settled_without_the_root().await;
        assert!(session.requests.is_empty());
    });
}

#[test]
fn a_result_joins_the_turn_of_the_busy_subagent_that_made_the_call() {
    smol::block_on(async {
        let busy = tool_call(OTHER_CALL, TOOL, json!({ "gate": "second" }));
        let session = Session::open(vec![moved_call(), busy]);
        let turn = session.command("start owner");
        // The second request follows the receipt, and its reply keeps the
        // subagent busy.
        for _ in 0..2 {
            let request = session.requests.recv_async();
            bounded_at("request of the busy turn", request)
                .await
                .unwrap();
        }
        session.run("release first").await;
        assert_eq!(session.background_done().await.call.id, CALL);
        assert!(turn.is_empty());
        session.run("release second").await;

        let (agent, results) = session.next_delivery().await;
        assert_eq!(agent, session.child("owner"));
        assert_eq!(results, [header("finished") + OUTPUT]);
        let finished = bounded_at("busy turn", turn.recv_async()).await.unwrap();
        assert_eq!(finished, Ok(()));
        session.assert_settled_without_the_root().await;
        assert!(session.requests.is_empty());
    });
}

#[test_case(true; "owner")]
#[test_case(false; "another_agent")]
fn task_stop_ends_a_call_and_its_owner_gets_the_result(own: bool) {
    smol::block_on(async {
        let stop = tool_call(OTHER_CALL, TASK_STOP, json!({ "task_id": CALL }));
        let replies = if own {
            vec![moved_call(), stop]
        } else {
            vec![moved_call(), support::canned_reply(REPLY), stop]
        };
        let session = Session::open(replies);
        session.run("start owner").await;
        if !own {
            session.run("start other").await;
        }

        let (agent, results) = session.next_delivery().await;
        assert_eq!(agent, session.child("owner"));
        let [result] = &results[..] else {
            panic!("{results:?}");
        };
        assert!(result.starts_with(&header("failed")), "{result}");
        session.assert_settled_without_the_root().await;
    });
}

/// Opening a session runs nobody. A message wakes the dormant agent that made
/// the call, however deep it is, and only then it learns about the call. The
/// provider gives both calls the same id, so one gets another. Neither ends by itself, so a suspend that waits for
/// them would not return.
#[test_case(false; "crash")]
#[test_case(true; "suspend")]
fn after_a_restart_an_ancestors_message_tells_a_subagent_about_its_call(suspend: bool) {
    let gated = |gate| tool_call(CALL, TOOL, json!({ "gate": gate, "background": true }));
    let delegate = |prompt| tool_call(OTHER_CALL, DELEGATE, json!({ "prompt": prompt }));
    let session = Session::scripted(VecDeque::from([
        (DRIVER, delegate(CHILD)),
        (CHILD, delegate(GRANDCHILD)),
        (CHILD, gated("first")),
        (GRANDCHILD, gated("second")),
    ]));
    let manager = &session.host.manager;
    smol::block_on(async {
        session.run("start driver").await;
        bounded_at("settled graph", manager.wait_settled()).await;
    });
    let holders = manager.journal().snapshot().fold().unwrap().agents;
    let holder = |depth| {
        holders
            .values()
            .find(|agent| agent.depth == depth)
            .unwrap()
            .id
    };
    let holders = [holder(2), holder(3)];

    let path = session.directory.path();
    let host = if suspend {
        let suspended = manager.suspend(HANG_GUARD);
        let report = smol::block_on(bounded_at("suspend", suspended));
        assert!(report.timed_out.is_empty(), "{report:?}");
        let view = manager.journal().snapshot().fold().unwrap();
        assert_eq!(view.interrupted_calls(), holders.len());
        session.host.restart_host(path)
    } else {
        session.host.crash_restart_host(path)
    };
    let session = Session { host, ..session };
    let manager = &session.host.manager;
    smol::block_on(async {
        while session.requests.try_recv().is_ok() {}
        session.assert_settled_without_the_root().await;
        for holder in holders {
            assert!(!manager.is_live(holder));
        }
        assert!(session.requests.is_empty());

        let mut told = Vec::new();
        for holder in holders {
            let input = json!({ "agent": holder });
            let replies = &session.provider.replies;
            replies
                .lock()
                .unwrap()
                .push_back((DRIVER, tool_call(OTHER_CALL, MESSAGE, input)));
            session.run("send driver").await;
            let (agent, results) = session.next_delivery().await;
            assert_eq!(agent, holder);
            told.extend(results);
            session.assert_settled_without_the_root().await;
            while session.requests.try_recv().is_ok() {}
        }
        told.sort();
        let interrupted = header("was interrupted") + RESTART_TOOL_INTERRUPTION;
        let renamed = interrupted.replace(CALL, &format!("{CALL}-2"));
        assert_eq!(told, [interrupted, renamed]);
    });
}

/// Reloading the plugin that spawned an agent stops the agent but not the
/// session.
#[test]
fn an_agent_whose_plugin_stopped_it_during_a_call_can_run_again() {
    let session = Session::open(vec![moved_call()]);
    let manager = &session.host.manager;
    smol::block_on(session.run("start owner"));
    let owner = session.child("owner");
    let incarnation = manager.incarnation(owner).unwrap();
    manager.detach_incarnation(&incarnation).unwrap();
    let dormant = || {
        let node = manager.node(owner).unwrap();
        (node.residency == AgentResidency::Dormant).then_some(())
    };
    smol::block_on(poll_until(HANG_GUARD, dormant)).unwrap();

    smol::block_on(async {
        session.run("send owner").await;
        let (agent, results) = session.next_delivery().await;
        assert_eq!(agent, owner);
        assert_eq!(
            results,
            [header("was interrupted") + RESTART_TOOL_INTERRUPTION]
        );
    });
}

#[test]
fn closing_a_subagent_cancels_its_call_and_tells_nobody() {
    smol::block_on(async {
        let session = Session::open(vec![moved_call()]);
        session.run("start owner").await;
        while session.requests.try_recv().is_ok() {}

        session.run("close owner").await;
        let done = session.background_done().await;
        assert_eq!(done.call.id, CALL);
        assert!(done.is_error, "nothing opened the gate of the call");
        session.assert_settled_without_the_root().await;
        assert!(session.requests.is_empty());
    });
}
