use makima_config::PluginsConfig;

use super::*;
use crate::support::BUNDLE;

const PROMPT: &str = "change the file";
const WRITE_TOOL: &str = "write";
const PASS_TIME_TOOL: &str = "pass_time";
const CHECK_COMMAND: &str = "echo 'broken in main.rs' >&2; exit 3";
const CHECK_OUTPUT: &str = "failed with exit code 3:\\nbroken in main.rs";
const PASS_TIME_LUA: &str = r#"
    makima.api.register_tool({
        name = "pass_time", description = "Passes time",
        schema = { type = "object", properties = { step = { type = "integer" } } },
        handler = function() makima.async.sleep(50) return "ok" end,
    })
"#;

/// The edit is answered without its check, and the check's failure reaches the
/// turn while it goes on.
#[test]
fn a_failed_check_joins_the_turn_that_made_the_edit() {
    smol::block_on(async {
        let dir = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR")).unwrap();
        let registry = Arc::new(ToolRegistry::new());
        let mut host = PluginHost::new(BUNDLE, registry.clone()).unwrap();
        let mut plugins = PluginsConfig {
            enabled: true,
            names: vec!["checks".into(), WRITE_TOOL.into()],
            ..Default::default()
        };
        let options = json!({ "command": CHECK_COMMAND });
        plugins
            .opts
            .insert("checks".into(), options.as_object().unwrap().clone());
        host.load_builtins(&plugins).unwrap();
        host.load_source(PASS_TIME_TOOL, PASS_TIME_LUA).unwrap();
        let (requests_tx, requests) = flume::unbounded();
        let (mut context, events, _cancel) =
            support::ctx_with_provider(Arc::new(ScriptedProvider {
                requests: requests_tx,
            }));
        context.registry = registry;
        let config = support::effective_config(&context)
            .with_context(AgentContextSnapshot::new(context.cwd.clone()));
        let manager = AgentManagerHandle::new(AgentLimits::default()).unwrap();
        let root = manager
            .create_root_with_config(Some(config), Vec::new(), None, |_| {
                Ok::<_, String>(
                    Box::new(AttachmentBackend(context.clone())) as Box<dyn ActorBackend>
                )
            })
            .await
            .unwrap();
        support::install_root(&host, root.clone(), context);
        let (handle, listener) = (host.event_handle(), root.clone());
        let _forwarded = smol::spawn(async move {
            while let Ok(envelope) = events.recv_async().await {
                makima_lua::agent_autocmd::dispatch(&handle, &listener, &envelope);
            }
        });
        let turn = root
            .actor()
            .unwrap()
            .submit(
                AgentInput::new(PROMPT.into(), Vec::new()),
                None,
                String::new(),
                SubmitWhen::Join.into(),
            )
            .unwrap();
        let next = async || bounded_at("request", requests.recv_async()).await.unwrap();

        let edit = json!({ "path": dir.path().join("main.rs"), "content": "broken" });
        next()
            .await
            .reply
            .send(support::canned_tool_use(WRITE_TOOL, edit))
            .unwrap();
        bounded_at("failed check", async {
            // The same call again and again would count as a loop.
            for step in 0.. {
                let request = next().await;
                let told = request.mentions(CHECK_OUTPUT);
                let reply = if told {
                    support::canned_reply(FINAL_REPLY)
                } else {
                    support::canned_tool_use(PASS_TIME_TOOL, json!({ "step": step }))
                };
                request.reply.send(reply).unwrap();
                if told {
                    return;
                }
            }
        })
        .await;
        let outcome = bounded_at("turn", turn.wait()).await;
        assert!(matches!(outcome, TurnOutcome::Completed { .. }));
    });
}
