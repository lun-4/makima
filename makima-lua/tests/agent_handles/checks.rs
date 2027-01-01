use makima_config::PluginsConfig;

use super::*;
use crate::support::BUNDLE;

const PROMPT: &str = "change the file";
const WRITE_TOOL: &str = "write";
const AWAIT_EXIT_TOOL: &str = "await_exit";
const EDITED_FILE: &str = "main.rs";
const EDITED_TEXT: &str = "broken in main.rs";
const CHECK_COMMAND: &str = "cat main.rs >&2; exit 3";
const CHECK_OUTPUT: &str = "failed with exit code 3:\\nbroken in main.rs";
const AWAIT_EXIT_LUA: &str = r#"
    local exited, resume = false, nil
    makima.api.create_autocmd("CheckDone", {
        callback = function()
            exited = true
            if resume then resume() end
        end,
    })
    makima.api.register_tool({
        name = "await_exit", description = "Returns once the check exited",
        schema = { type = "object", properties = {} },
        handler = function()
            if not exited then
                makima.async.await(1, function(done) resume = done end)
            end
            return "ok"
        end,
    })
"#;

/// The edit is answered without its check, and the check's failure reaches the
/// turn with the first request after the check exited. The check runs in the
/// agent's directory, which is not the one of the process, as in ACP.
#[test]
fn a_failed_check_joins_the_turn_that_made_the_edit() {
    smol::block_on(async {
        let dir = tempfile::tempdir().unwrap();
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
        host.load_source(AWAIT_EXIT_TOOL, AWAIT_EXIT_LUA).unwrap();
        let (requests_tx, requests) = flume::unbounded();
        let (mut context, events, _cancel) =
            support::ctx_with_provider(Arc::new(ScriptedProvider {
                requests: requests_tx,
            }));
        context.registry = registry;
        context.cwd = dir.path().to_path_buf();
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

        let edit = json!({ "path": dir.path().join(EDITED_FILE), "content": EDITED_TEXT });
        next()
            .await
            .reply
            .send(support::canned_tool_use(WRITE_TOOL, edit))
            .unwrap();
        next()
            .await
            .reply
            .send(support::canned_tool_use(AWAIT_EXIT_TOOL, json!({})))
            .unwrap();
        let after_exit = next().await;
        assert!(after_exit.mentions(CHECK_OUTPUT));
        after_exit
            .reply
            .send(support::canned_reply(FINAL_REPLY))
            .unwrap();
        let outcome = bounded_at("turn", turn.wait()).await;
        assert!(matches!(outcome, TurnOutcome::Completed { .. }));
    });
}
