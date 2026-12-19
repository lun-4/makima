use std::path::Path;
use std::sync::Arc;

use makima_lua::UiAction;
use makima_lua::test_support::{InMemoryFs, bounded, run_command};
use makima_providers::{Effort, ThinkingConfig};
use makima_storage::StateDir;
use makima_storage::defaults::{DefaultsStore, SavedDefaults};
use makima_storage::model::read_model;
use makima_storage::sessions::read_prefs;
use test_case::test_case;

use crate::support::{self, CannedProvider, RestartHost, TestSession};

const THINKING_PLUGIN: &str = "thinking";
const THINKING_SOURCE: &str = include_str!("../../../plugins/thinking/init.lua");
const PROBE_PLUGIN: &str = "defaults_probe";
const PROBE_SOURCE: &str = r#"
makima.api.register_command({
    name = "/defaults_probe",
    description = "set the thinking level of the root or of a child",
    tui_only = false,
    arguments = { { name = "how", type = "string" } },
    handler = function(opts, ctx)
        local target = assert(makima.agent.get(ctx, assert(makima.agent.root(ctx))))
        if opts.values.how == "child" then
            target = assert(makima.agent.spawn(ctx, { silent = true, tools = {} }))
        end
        assert(target:set_model(ctx, { thinking = "high" }, { save_default = opts.values.how ~= "plain" }))
    end,
})
"#;
const THINKING_HIGH: &str = "/thinking high";
const SAVING_FLASH: &str = "Thinking: high (saving default…)";
const SAVED_FLASH: &str = "Thinking: high (default for new sessions)";

fn saving_host(state_dir: &Path) -> RestartHost {
    let state = StateDir::from_path(state_dir.into());
    let mut session = TestSession::new(support::default_model().id, state_dir.to_str().unwrap());
    session.save(&state).unwrap();
    let fs = Arc::new(InMemoryFs::new());
    for (name, source) in [
        (THINKING_PLUGIN, THINKING_SOURCE),
        (PROBE_PLUGIN, PROBE_SOURCE),
    ] {
        fs.seed(
            &state_dir.join("plugins").join(format!("{name}.lua")),
            source.as_bytes().to_vec(),
        );
    }
    let host = RestartHost::open_with_provider(
        state_dir,
        session.id,
        fs,
        vec![THINKING_PLUGIN.into(), PROBE_PLUGIN.into()],
        Arc::new(CannedProvider::new(Vec::new())),
    );
    host.save_defaults_in(state_dir);
    host
}

fn run(host: &RestartHost, command: &str) {
    let finished = run_command(
        &host.host.command_registry(),
        command,
        0,
        Some(host.root.clone()),
    );
    assert_eq!(
        smol::block_on(bounded(finished.recv_async())).unwrap(),
        Ok(())
    );
}

#[test]
fn first_thinking_choice_also_saves_the_running_model() {
    let dir = tempfile::tempdir().unwrap();
    let host = saving_host(dir.path());
    let flashes = host.host.ui_action_rx();
    run(&host, THINKING_HIGH);
    let state = StateDir::from_path(dir.path().into());
    assert_eq!(read_model(&state), Some(support::default_model().id));
    assert_eq!(
        read_prefs(&state)
            .default_thinking
            .map(ThinkingConfig::from),
        Some(ThinkingConfig::Effort(Effort::High))
    );
    let shown: Vec<String> = flashes
        .try_iter()
        .filter_map(|action| match action {
            UiAction::Notice { text: message, .. } => Some(message),
            _ => None,
        })
        .collect();
    assert_eq!(shown, [SAVING_FLASH, SAVED_FLASH]);
}

#[test_case("plain" ; "plain_set_model")]
#[test_case("child" ; "subagent_set_model")]
fn set_model_saves_nothing_without_a_root_choice(how: &str) {
    let dir = tempfile::tempdir().unwrap();
    let host = saving_host(dir.path());
    run(&host, &format!("/defaults_probe {how}"));
    let state = StateDir::from_path(dir.path().into());
    assert_eq!(
        DefaultsStore::shared(&state).current(),
        SavedDefaults::default()
    );
    assert_eq!(read_model(&state), None);
    assert_eq!(read_prefs(&state).default_thinking, None);
}
