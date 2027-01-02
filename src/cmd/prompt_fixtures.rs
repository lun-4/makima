//! The prompts that agents get, assembled from the bundled plugins, against
//! fixtures taken before the prompt texts left Rust.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use makima_agent::AgentMode;
use makima_agent::agent::{InstructionSource, Instructions, build_system_prompt};
use makima_agent::template::{IDENTITY_NAME_VAR, Vars};
use makima_config::DEFAULT_BUILTINS;
use makima_domain::ModelId;
use makima_lua::EventHandle;
use makima_lua::test_support::{InMemoryFs, PluginHostGuard, spawn_host_with_fs_for_tests};
use makima_providers::Model;
use test_case::test_case;

use crate::BUNDLE;

const FIXTURES: &str = "src/cmd/prompt_fixtures";
const CWD: &str = "/work/project";
const PLATFORM: &str = "linux";
const DATE: &str = "2027-01-02";
const PLAN_PATH: &str = "/work/project/.makima/plan.md";
const CUSTOM_NAME: &str = "Ada";
const INSTRUCTIONS_PATH: &str = "/work/project/AGENTS.md";
const INSTRUCTIONS_LABEL: &str = "Project instructions (/work/project/AGENTS.md)";
const INSTRUCTIONS_CONTENT: &str = "Run the tests before you report.\n";
const MODEL_PROVIDER: &str = "anthropic";
const MODEL_ID: &str = "claude-fixture-1";
const RESEARCH: &str = "research";
const GENERAL: &str = "general";
const USER_HINTS: &str = r#"
makima.api.register_prompt_hint({ slot = "tool_usage", content = "- USER tool hint" })
makima.api.register_prompt_hint({ slot = "tool_usage", name = "dynamic", prompt = "research", content = function() return "- USER research hint" end })
makima.api.register_prompt_hint({ slot = "conventions", content = "- USER convention", prompt = { "system", "general" } })
makima.api.register_prompt_hint({ slot = "efficient_tools", content = "user_tool" })
makima.api.register_prompt_hint({ slot = "after_instructions", content = "USER after the instructions" })
makima.api.set_prompt({ slot = "tone", content = "- USER tone", prompt = "system" })
"#;

#[derive(Clone, Copy)]
enum Variant {
    Bare,
    Full,
}

#[derive(Clone, Copy)]
enum Prompt {
    SystemBuild,
    SystemPlan,
    SystemWithModel,
    Research,
    General,
}

fn host(variant: Variant) -> (EventHandle, PluginHostGuard) {
    let user = match variant {
        Variant::Bare => None,
        Variant::Full => Some(USER_HINTS),
    };
    spawn_host_with_fs_for_tests(BUNDLE, DEFAULT_BUILTINS, Arc::new(InMemoryFs::new()), user)
}

fn vars(variant: Variant) -> Vars {
    let vars = Vars::new()
        .set("{cwd}", CWD)
        .set("{platform}", PLATFORM)
        .set("{date}", DATE);
    match variant {
        Variant::Bare => vars.with_custom(IDENTITY_NAME_VAR, "makima"),
        Variant::Full => vars.with_custom(IDENTITY_NAME_VAR, CUSTOM_NAME),
    }
}

fn instructions(variant: Variant) -> String {
    match variant {
        Variant::Bare => String::new(),
        Variant::Full => {
            Instructions::from_sources(vec![InstructionSource {
                path: PathBuf::from(INSTRUCTIONS_PATH),
                label: INSTRUCTIONS_LABEL.into(),
                content: INSTRUCTIONS_CONTENT.into(),
            }])
            .text
        }
    }
}

fn assembled(prompt: Prompt, variant: Variant) -> String {
    let (handle, _guard) = host(variant);
    let slots = handle.collect_prompt_slots();
    let modes = handle.mode_registry();
    let vars = vars(variant);
    let instructions = instructions(variant);
    let system = |mode: &AgentMode| build_system_prompt(&vars, &modes, mode, &instructions, &slots);
    let subagent = |name| {
        let assembled = slots.assemble(name, &instructions, &vars).unwrap();
        vars.apply(&assembled).into_owned()
    };
    match prompt {
        Prompt::SystemBuild => system(&AgentMode::Build),
        Prompt::SystemPlan => system(&AgentMode::Plan(PathBuf::from(PLAN_PATH))),
        Prompt::SystemWithModel => {
            let model = Model::from_id(ModelId::new(MODEL_PROVIDER, MODEL_ID));
            let identity = slots.model_identity(&model).unwrap();
            format!("{}\n\n{identity}", system(&AgentMode::Build))
        }
        Prompt::Research => subagent(RESEARCH),
        Prompt::General => subagent(GENERAL),
    }
}

#[test_case(Prompt::SystemBuild, Variant::Bare, "system_build_bare.txt" ; "system_build_bare")]
#[test_case(Prompt::SystemBuild, Variant::Full, "system_build_full.txt" ; "system_build_full")]
#[test_case(Prompt::SystemPlan, Variant::Bare, "system_plan_bare.txt" ; "system_plan_bare")]
#[test_case(Prompt::SystemPlan, Variant::Full, "system_plan_full.txt" ; "system_plan_full")]
#[test_case(Prompt::SystemWithModel, Variant::Bare, "system_model_bare.txt" ; "system_model_bare")]
#[test_case(Prompt::Research, Variant::Bare, "research_bare.txt" ; "research_bare")]
#[test_case(Prompt::Research, Variant::Full, "research_full.txt" ; "research_full")]
#[test_case(Prompt::General, Variant::Bare, "general_bare.txt" ; "general_bare")]
#[test_case(Prompt::General, Variant::Full, "general_full.txt" ; "general_full")]
fn assembled_prompt_matches_fixture(prompt: Prompt, variant: Variant, fixture: &str) {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join(FIXTURES)
        .join(fixture);
    let expected = fs::read_to_string(&path).unwrap();
    assert_eq!(assembled(prompt, variant), expected, "{fixture}");
}
