use super::*;
use crate::api::prompt::BLANK_TEMPLATE_NAME;
use makima_agent::prompt::NO_DEFAULT_TEMPLATE_AFTER_FAILED_LOAD;
use test_case::test_case;

const OWNER: &str = "reviewer_plugin";
const OTHER: &str = "other_plugin";
const HINTS: &str = "reviewer_hints";
const REVIEWER: &str = "reviewer";
const HINT: &str = "Run the linter first.";
const INSTRUCTIONS: &str = "Project instructions.";
const FIRST_TEXT: &str = "First reviewer.";
const SECOND_TEXT: &str = "Second reviewer.";
const LOAD_ERROR: &str = "broken prompt plugin";
const TAKEN_ERR: &str = "is already registered by plugin";
const SECOND_DEFAULT_ERR: &str = "the default prompt template is already";
const UNKNOWN_TEXT_ERR: &str = "unknown prompt text";
const NO_MARKER_ERR: &str = "marker in the text";
const INSTRUCTIONS_SLOT_ERR: &str = "is where the project instructions go";
const REVIEWER_TEMPLATE: &str = r#"
    makima.api.register_prompt_template({
        name = "reviewer",
        text = "You review code.\n{{checks}}\n{{instructions}}",
        slots = { { name = "checks", kind = "many" } },
    })
"#;
const REVIEWER_HINT: &str = r#"
    makima.api.register_prompt_hint({ slot = "checks", prompt = "reviewer", content = "Run the linter first." })
"#;
const FAILING_LOAD: &str = r#"error("broken prompt plugin")"#;

fn reviewer_prompt() -> String {
    format!("You review code.\n{HINT}\n{INSTRUCTIONS}")
}

fn template_of(text: &str, default: bool) -> String {
    format!(
        r#"makima.api.register_prompt_template({{ name = {REVIEWER:?}, text = {text:?}, default = {default} }})"#
    )
}

fn assembled(host: &PluginHost, template: &str) -> Option<String> {
    host.event_handle()
        .collect_prompt_slots()
        .assemble(template, INSTRUCTIONS, &Vars::new())
}

#[test]
fn a_template_of_a_user_plugin_takes_the_hints_of_its_slots() {
    let host = prompt_host();
    host.load_source(OWNER, REVIEWER_TEMPLATE).unwrap();
    host.load_source(HINTS, REVIEWER_HINT).unwrap();

    let slots = host.event_handle().collect_prompt_slots();
    assert_eq!(
        slots.assemble(REVIEWER, INSTRUCTIONS, &Vars::new()),
        Some(reviewer_prompt())
    );
    assert_eq!(&*slots.template(REVIEWER).unwrap().plugin, OWNER);
    assert_eq!(slots.default_template(), Some(SYSTEM));
}

#[test]
fn a_hint_registered_before_its_template_lands_in_it() {
    let host = prompt_host();
    host.load_source(HINTS, REVIEWER_HINT).unwrap();
    assert_eq!(assembled(&host, REVIEWER), None);

    host.load_source(OWNER, REVIEWER_TEMPLATE).unwrap();
    assert_eq!(assembled(&host, REVIEWER), Some(reviewer_prompt()));
}

#[test]
fn a_default_of_a_user_plugin_replaces_the_bundled_one_until_it_unloads() {
    let host = prompt_host();
    host.load_source(OWNER, &template_of(FIRST_TEXT, true))
        .unwrap();

    let slots = host.event_handle().collect_prompt_slots();
    assert_eq!(slots.default_template(), Some(REVIEWER));
    assert_eq!(slots.assemble_default("", &Vars::new()), FIRST_TEXT);

    host.unload(OWNER).unwrap();
    let slots = host.event_handle().collect_prompt_slots();
    assert_eq!(slots.default_template(), Some(SYSTEM));
}

#[test]
fn a_template_is_replaced_on_reload_and_removed_on_unload() {
    let host = prompt_host();
    host.load_source(OWNER, &template_of(FIRST_TEXT, false))
        .unwrap();
    assert_eq!(assembled(&host, REVIEWER).as_deref(), Some(FIRST_TEXT));

    host.load_source(OWNER, &template_of(SECOND_TEXT, false))
        .unwrap();
    assert_eq!(assembled(&host, REVIEWER).as_deref(), Some(SECOND_TEXT));

    let failing = format!("{}\n{FAILING_LOAD}", template_of(FIRST_TEXT, false));
    assert!(host.load_source(OWNER, &failing).is_err());
    assert_eq!(assembled(&host, REVIEWER).as_deref(), Some(SECOND_TEXT));

    host.load_source(OWNER, "return true").unwrap();
    assert_eq!(assembled(&host, REVIEWER), None);

    host.load_source(OWNER, &template_of(FIRST_TEXT, false))
        .unwrap();
    host.unload(OWNER).unwrap();
    assert_eq!(assembled(&host, REVIEWER), None);
    assert!(assembled(&host, SYSTEM).is_some());
}

#[test_case("", r#"makima.api.register_prompt_template({ name = "system", text = "mine" })"#, TAKEN_ERR ; "template_of_another_plugin")]
#[test_case("", r#"makima.api.register_prompt_template({ name = "mine", text = "a" })
    makima.api.register_prompt_template({ name = "mine", text = "b" })"#, TAKEN_ERR ; "template_twice_in_one_plugin")]
#[test_case("", r#"makima.api.register_prompt_text({ name = "environment", text = "mine" })"#, TAKEN_ERR ; "text_of_another_plugin")]
#[test_case(r#"makima.api.register_prompt_template({ name = "first", text = "a", default = true })"#,
    r#"makima.api.register_prompt_template({ name = "second", text = "b", default = true })"#, SECOND_DEFAULT_ERR ; "second_user_default")]
#[test_case("", r#"makima.api.register_prompt_template({ name = "first", text = "a", default = true })
    makima.api.register_prompt_template({ name = "second", text = "b", default = true })"#, SECOND_DEFAULT_ERR ; "two_defaults_in_one_plugin")]
#[test_case("", r#"makima.api.register_prompt_text({ name = "greeting", text = "hi" })"#, UNKNOWN_TEXT_ERR ; "unknown_text")]
#[test_case("", r#"makima.api.register_prompt_template({ name = "mine", text = "no marker", slots = { { name = "checks" } } })"#, NO_MARKER_ERR ; "slot_without_marker")]
#[test_case("", r#"makima.api.register_prompt_template({ name = "mine", text = "{{instructions}}", slots = { { name = "instructions" } } })"#, INSTRUCTIONS_SLOT_ERR ; "instructions_slot")]
#[test_case("", r#"makima.api.register_prompt_template({ name = " ", text = "a" })"#, BLANK_TEMPLATE_NAME ; "blank_name")]
fn a_conflicting_prompt_registration_fails_and_keeps_what_was_there(
    setup: &str,
    source: &str,
    expected: &str,
) {
    let host = prompt_host();
    host.load_source(OTHER, setup).unwrap();
    let before = host.event_handle().collect_prompt_slots();

    let err = host.load_source(OWNER, source).unwrap_err().to_string();
    assert!(err.contains(expected), "{err}");

    let after = host.event_handle().collect_prompt_slots();
    assert_eq!(&*after.template(SYSTEM).unwrap().plugin, PROMPTS_PLUGIN);
    assert_eq!(after.default_template(), before.default_template());
    assert!(after.templates().all(|(_, entry)| *entry.plugin != *OWNER));
}

#[test]
fn a_failed_load_is_named_while_no_default_template_is_registered() {
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    assert_eq!(
        host.event_handle()
            .collect_prompt_slots()
            .missing_default_template(),
        None
    );

    assert!(host.load_source(PROMPTS_PLUGIN, FAILING_LOAD).is_err());
    let missing = host
        .event_handle()
        .collect_prompt_slots()
        .missing_default_template()
        .unwrap();
    assert!(
        missing.contains(NO_DEFAULT_TEMPLATE_AFTER_FAILED_LOAD),
        "{missing}"
    );
    assert!(missing.contains(PROMPTS_PLUGIN), "{missing}");
    assert!(missing.contains(LOAD_ERROR), "{missing}");

    let source = BUNDLE.file(PROMPTS_PLUGIN, PLUGIN_INIT).unwrap();
    host.load_source(PROMPTS_PLUGIN, source).unwrap();
    let slots = host.event_handle().collect_prompt_slots();
    assert_eq!(slots.missing_default_template(), None);
    assert_eq!(slots.default_template(), Some(SYSTEM));
}

#[test]
fn a_later_load_of_the_same_plugin_forgets_its_failure() {
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    assert!(host.load_source(OTHER, FAILING_LOAD).is_err());
    let missing = host
        .event_handle()
        .collect_prompt_slots()
        .missing_default_template()
        .unwrap();
    assert!(missing.contains(OTHER), "{missing}");

    host.load_source(OTHER, "return true").unwrap();
    assert_eq!(
        host.event_handle()
            .collect_prompt_slots()
            .missing_default_template(),
        None
    );
}

#[test]
fn a_failed_load_beside_a_default_template_stops_nothing() {
    let host = prompt_host();
    assert!(host.load_source(OTHER, FAILING_LOAD).is_err());
    assert_eq!(
        host.event_handle()
            .collect_prompt_slots()
            .missing_default_template(),
        None
    );
}
