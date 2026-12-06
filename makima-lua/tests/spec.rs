use std::sync::Arc;

use makima_agent::tools::ToolRegistry;
use makima_lua::PluginHost;
use test_case::test_case;

#[test_case("compaction", include_str!("../../plugins/compaction/tests/spec.lua") ; "compaction_plugin_spec")]
#[test_case("edit", include_str!("../../plugins/edit/tests/spec.lua") ; "edit_plugin_spec")]
#[test_case("bash", include_str!("../../plugins/bash/tests/spec.lua") ; "bash_plugin_spec")]
#[test_case("goal", include_str!("../../plugins/goal/tests/spec.lua") ; "goal_plugin_spec")]
#[test_case("index", include_str!("../../plugins/index/tests/spec.lua") ; "index_plugin_spec")]
#[test_case("lib", include_str!("../../plugins/lib/tests/spec.lua") ; "lib_spec")]
#[test_case("list", include_str!("../../plugins/list/tests/spec.lua") ; "list_plugin_spec")]
#[test_case("memory", include_str!("../../plugins/memory/tests/spec.lua") ; "memory_plugin_spec")]
#[test_case("mode_plan_override", include_str!("../../plugins/mode_plan_override/init.lua") ; "mode_plan_override_loads")]
#[test_case("options", include_str!("../../plugins/options/tests/spec.lua") ; "options_plugin_spec")]
#[test_case("providers_anthropic", include_str!("../../plugins/providers/tests/anthropic.lua") ; "providers_anthropic_spec")]
#[test_case("providers_anthropic_provider", include_str!("../../plugins/providers/tests/anthropic_provider.lua") ; "providers_anthropic_provider_spec")]
#[test_case("providers_bedrock", include_str!("../../plugins/providers/tests/bedrock.lua") ; "providers_bedrock_spec")]
#[test_case("providers_bedrock_eventstream", include_str!("../../plugins/providers/tests/bedrock_eventstream.lua") ; "providers_bedrock_eventstream_spec")]
#[test_case("providers_aperture", include_str!("../../plugins/providers/tests/aperture.lua") ; "providers_aperture_spec")]
#[test_case("providers_catalog", include_str!("../../plugins/providers/tests/catalog.lua") ; "providers_catalog_spec")]
#[test_case("providers_chat_completions", include_str!("../../plugins/providers/tests/chat_completions.lua") ; "providers_chat_completions_spec")]
#[test_case("providers_claude_agent", include_str!("../../plugins/providers/tests/claude_agent.lua") ; "providers_claude_agent_spec")]
#[test_case("providers_clock", include_str!("../../plugins/providers/tests/clock.lua") ; "providers_clock_spec")]
#[test_case("providers_codec", include_str!("../../plugins/providers/tests/codec.lua") ; "providers_codec_spec")]
#[test_case("providers_copilot", include_str!("../../plugins/providers/tests/copilot.lua") ; "providers_copilot_spec")]
#[test_case("providers_custom", include_str!("../../plugins/providers/tests/custom.lua") ; "providers_custom_spec")]
#[test_case("providers_deepseek", include_str!("../../plugins/providers/tests/deepseek.lua") ; "providers_deepseek_spec")]
#[test_case("providers_gemini", include_str!("../../plugins/providers/tests/gemini.lua") ; "providers_gemini_spec")]
#[test_case("providers_google", include_str!("../../plugins/providers/tests/google.lua") ; "providers_google_spec")]
#[test_case("providers_http", include_str!("../../plugins/providers/tests/http.lua") ; "providers_http_spec")]
#[test_case("providers_llama_cpp", include_str!("../../plugins/providers/tests/llama_cpp.lua") ; "providers_llama_cpp_spec")]
#[test_case("providers_local_server", include_str!("../../plugins/providers/tests/local_server.lua") ; "providers_local_server_spec")]
#[test_case("providers_mistral", include_str!("../../plugins/providers/tests/mistral.lua") ; "providers_mistral_spec")]
#[test_case("providers_ollama", include_str!("../../plugins/providers/tests/ollama.lua") ; "providers_ollama_spec")]
#[test_case("providers_opencode", include_str!("../../plugins/providers/tests/opencode.lua") ; "providers_opencode_spec")]
#[test_case("providers_openai", include_str!("../../plugins/providers/tests/openai.lua") ; "providers_openai_spec")]
#[test_case("providers_openai_compat", include_str!("../../plugins/providers/tests/openai_compat.lua") ; "providers_openai_compat_spec")]
#[test_case("providers_openrouter", include_str!("../../plugins/providers/tests/openrouter.lua") ; "providers_openrouter_spec")]
#[test_case("providers_regolo", include_str!("../../plugins/providers/tests/regolo.lua") ; "providers_regolo_spec")]
#[test_case("providers_requesty", include_str!("../../plugins/providers/tests/requesty.lua") ; "providers_requesty_spec")]
#[test_case("providers_responses", include_str!("../../plugins/providers/tests/responses.lua") ; "providers_responses_spec")]
#[test_case("providers_sigv4", include_str!("../../plugins/providers/tests/sigv4.lua") ; "providers_sigv4_spec")]
#[test_case("providers_sse", include_str!("../../plugins/providers/tests/sse.lua") ; "providers_sse_spec")]
#[test_case("providers_synthetic", include_str!("../../plugins/providers/tests/synthetic.lua") ; "providers_synthetic_spec")]
#[test_case("providers_tensorx", include_str!("../../plugins/providers/tests/tensorx.lua") ; "providers_tensorx_spec")]
#[test_case("providers_thinking", include_str!("../../plugins/providers/tests/thinking.lua") ; "providers_thinking_spec")]
#[test_case("providers_vertex", include_str!("../../plugins/providers/tests/vertex.lua") ; "providers_vertex_spec")]
#[test_case("providers_zai", include_str!("../../plugins/providers/tests/zai.lua") ; "providers_zai_spec")]
#[test_case("question", include_str!("../../plugins/question/tests/spec.lua") ; "question_plugin_spec")]
#[test_case("read", include_str!("../../plugins/read/tests/spec.lua") ; "read_plugin_spec")]
#[test_case("sessions", include_str!("../../plugins/sessions/tests/spec.lua") ; "sessions_plugin_spec")]
#[test_case("thinking", include_str!("../../plugins/thinking/tests/spec.lua") ; "thinking_plugin_spec")]
#[test_case("skill", include_str!("../../plugins/skill/tests/spec.lua") ; "skill_plugin_spec")]
#[test_case("task", include_str!("../../plugins/task/tests/spec.lua") ; "task_plugin_spec")]
#[test_case("task_list", include_str!("../../plugins/task/tests/list.lua") ; "task_list_plugin_spec")]
#[test_case("usage", include_str!("../../plugins/usage/tests/spec.lua") ; "usage_plugin_spec")]
#[test_case("view_image", include_str!("../../plugins/view_image/tests/spec.lua") ; "view_image_plugin_spec")]
#[test_case("webfetch", include_str!("../../plugins/webfetch/tests/spec.lua") ; "webfetch_plugin_spec")]
#[test_case("websearch", include_str!("../../plugins/websearch/tests/spec.lua") ; "websearch_plugin_spec")]
#[test_case("write", include_str!("../../plugins/write/tests/spec.lua") ; "write_plugin_spec")]
fn plugin_spec(name: &str, spec: &str) {
    let reg = Arc::new(ToolRegistry::new());
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let source = match name {
        "compaction" => Some(include_str!("../../plugins/compaction/init.lua")),
        "goal" => Some(include_str!("../../plugins/goal/init.lua")),
        "sessions" => Some(include_str!("../../plugins/sessions/init.lua")),
        "thinking" => Some(include_str!("../../plugins/thinking/init.lua")),
        "task" | "task_list" => Some(include_str!("../../plugins/task/init.lua")),
        _ => None,
    };
    let spec = source.map_or_else(
        || spec.to_owned(),
        |source| format!("local function load_plugin()\n{source}\nend\n{spec}"),
    );
    let spec = if name == "goal" {
        let reducer = include_str!("../../plugins/goal/goal_reducer.lua");
        format!(
            "local function make_reducer()\n{reducer}\nend\nlocal reducer = make_reducer()\nlocal function require(name) assert(name == 'goal_reducer'); return reducer end\n{spec}"
        )
    } else {
        spec
    };
    host.load_source(&format!("{name}_spec"), &spec)
        .unwrap_or_else(|e| panic!("{name} spec failed:\n{e}"));
}
