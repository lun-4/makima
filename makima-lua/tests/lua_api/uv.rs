use crate::support::BUNDLE;
use std::env;
use std::sync::Arc;

use makima_agent::tools::ToolRegistry;
use makima_lua::{PluginHost, PluginPermissions};
use test_case::test_case;

fn setup() -> PluginHost {
    let reg = Arc::new(ToolRegistry::new());
    PluginHost::new(BUNDLE, reg).unwrap()
}

#[test_case("CARGO_MANIFEST_DIR", true ; "existing_var")]
#[test_case("MAKIMA_TEST_VAR_DOES_NOT_EXIST_12345", false ; "missing_var_is_nil")]
fn os_getenv_reads_the_environment(name: &str, exists: bool) {
    let host = setup();
    let value = env::var(name).ok();
    assert_eq!(value.is_some(), exists);
    let expected = value.map_or("nil".to_owned(), |value| format!("{value:?}"));
    host.load_source(
        "getenv",
        &format!(
            r#"
        local value = makima.uv.os_getenv({name:?})
        assert(value == {expected}, "got: " .. tostring(value))
        "#
        ),
    )
    .unwrap();
}

#[test]
fn os_getenv_denied_without_env_permission() {
    let host = setup();
    host.load_source_with_permissions(
        "getenv_denied",
        r#"
        local ok, err = pcall(function()
            return makima.uv.os_getenv("HOME")
        end)
        assert(not ok, "should fail without env permission")
        assert(
            tostring(err):find("permission denied"),
            "should mention permission denied, got: " .. tostring(err)
        )
        "#,
        PluginPermissions::denied(),
    )
    .unwrap();
}
