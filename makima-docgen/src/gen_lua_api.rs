use makima_lua::docs_render;

use crate::BUNDLE;

const FRONTMATTER: &str = r#"+++
title = "Lua API"
weight = 10
[extra]
group = "Reference"
+++

"#;

pub fn generate() -> String {
    format!("{FRONTMATTER}{}", docs_render::site_page(BUNDLE))
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_case::test_case;

    const SECTION_SEPARATOR: &str = "\n---\n";
    const MODULE_HEADING_PREFIX: &str = "\n## ";

    fn normalized(text: &str) -> String {
        text.split_whitespace().collect::<Vec<_>>().join(" ")
    }

    #[test_case("makima.api.register_command()", "makima.api.register_command({spec})"; "register_command")]
    #[test_case("makima.keymap.set()", "makima.keymap.set({mode}, {lhs}, {rhs}, {opts?})"; "keymap_set")]
    #[test_case("makima.api.run_command()", "makima.api.run_command({ctx?}, {cmdline})"; "run_command")]
    #[test_case("makima.agent.spawn()", "makima.agent.spawn({ctx}, {opts})"; "agent_spawn")]
    #[test_case("Agent:status()", "Agent:status({ctx})"; "agent_status")]
    #[test_case("Agent:config()", "Agent:config({ctx})"; "agent_config")]
    #[test_case("Agent:available_models()", "Agent:available_models({ctx})"; "agent_available_models")]
    #[test_case("Agent:transcript()", "Agent:transcript({ctx}, {opts})"; "agent_transcript")]
    #[test_case("Agent:send()", "Agent:send({ctx}, {message}, {opts})"; "agent_send")]
    #[test_case("Agent:on_turn_start()", "Agent:on_turn_start({ctx}, {handler})"; "agent_on_turn_start")]
    #[test_case("Agent:on_turn_end()", "Agent:on_turn_end({ctx}, {handler})"; "agent_on_turn_end")]
    #[test_case("Agent:on_idle()", "Agent:on_idle({ctx}, {handler})"; "agent_on_idle")]
    #[test_case("Agent:on_config_change()", "Agent:on_config_change({ctx}, {handler})"; "agent_on_config_change")]
    #[test_case("Agent:on_close()", "Agent:on_close({ctx}, {handler})"; "agent_on_close")]
    #[test_case("LuaCtx:agent()", "LuaCtx:agent()"; "context_agent")]
    #[test_case("LuaCtx:model()", "LuaCtx:model()"; "context_model")]
    fn generated_docs_render_agent_api_sections(heading: &str, signature: &str) {
        let page = generate();
        let start = page
            .find(&format!("### `{heading}`"))
            .expect("API section must be rendered");
        let end = page[start..]
            .find(SECTION_SEPARATOR)
            .map(|offset| start + offset)
            .expect("API section must have a separator");
        assert!(
            page[start..end].contains(&format!("```lua\n{signature}\n```")),
            "{heading} section must render its signature {signature:?}"
        );
    }

    #[test_case("makima.agent.AgentTurn"; "agent_turn")]
    #[test_case("makima.agent.AgentSubscription"; "agent_subscription")]
    fn generated_docs_render_agent_class_description(name: &str) {
        let module = makima_lua::docs::api_docs()
            .into_iter()
            .find(|module| module.name == name)
            .expect("class metadata must be registered");
        let page = generate();
        let start = page
            .find(&format!("{MODULE_HEADING_PREFIX}{name} "))
            .expect("class section must be rendered");
        let end = page[start + MODULE_HEADING_PREFIX.len()..]
            .find(MODULE_HEADING_PREFIX)
            .map_or(page.len(), |offset| {
                start + MODULE_HEADING_PREFIX.len() + offset
            });
        assert!(
            normalized(&page[start..end]).contains(&normalized(module.desc)),
            "{name} section must render the class description"
        );
    }
}
