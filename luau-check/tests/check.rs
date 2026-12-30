use std::{collections::HashMap, panic::catch_unwind};

use luau_check::{CheckError, Definitions, Diagnostic, DiagnosticKind, ModuleResolver, check};
use mlua::Lua;
use test_case::test_case;

/// The release `vendor/luau` was taken from.
const VENDORED_LUAU: &str = "Luau 0.709";
const TYPE_INSTANTIATION_FLAG: &str = "LuauExplicitTypeInstantiationSyntax";
const RESOLVER_PANIC: &str = "the resolver panicked";

/// #347-style contracts: `witness` never exists at runtime and only carries `T`.
const CONTRACTS: &str = r#"
export type Contract<T> = { name: string, read witness: (T) -> T }
local contracts = {}
function contracts.contract<T>(name: string): Contract<T>
    return { name = name } :: any
end
function contracts.use<T>(contract: Contract<T>): T
    return (contract :: any).service
end
return contracts
"#;
const CLOCK: &str = r#"
local contracts = require("contracts")
export type Clock = { now: (self: Clock) -> number }
return contracts.contract<<Clock>>("clock")
"#;
const UNTYPED_CLOCK: &str = r#"return require("contracts").contract("clock")"#;

struct Modules(HashMap<&'static str, &'static str>);

impl ModuleResolver for Modules {
    fn resolve(&self, _requirer: &str, path: &str) -> Option<String> {
        self.0.contains_key(path).then(|| path.to_owned())
    }

    fn source(&self, module: &str) -> Option<String> {
        self.0.get(module).map(|source| (*source).to_owned())
    }
}

fn check_main(modules: &[(&'static str, &'static str)]) -> Vec<Diagnostic> {
    check(&["main"], &[], &Modules(modules.iter().copied().collect())).expect("the check runs")
}

fn position(diagnostic: &Diagnostic) -> (&str, u32, u32) {
    (&diagnostic.module, diagnostic.line, diagnostic.column)
}

#[test]
fn type_error_is_reported_at_its_position() {
    let found = check_main(&[("main", "local a = 1\nlocal b: string = a\nreturn b")]);
    let [error] = &found[..] else {
        panic!("{found:?}")
    };
    assert_eq!(position(error), ("main", 2, 19));
    assert_eq!((error.end_line, error.end_column), (2, 20));
    assert_eq!(error.kind, DiagnosticKind::Type);
    assert!(error.message.contains("string"), "{error}");
}

#[test]
fn syntax_error_is_told_apart() {
    let found = check_main(&[("main", "local = 1")]);
    assert_eq!(found[0].kind, DiagnosticKind::Syntax, "{found:?}");
    assert_eq!(position(&found[0]), ("main", 1, 7));
}

#[test]
fn clean_strict_module_passes() {
    let source = "--!strict\nlocal function add(a: number, b: number): number return a + b end\nreturn add(1, 2)";
    assert_eq!(check_main(&[("main", source)]), []);
}

#[test]
fn unannotated_modules_are_checked_strictly() {
    let found = check_main(&[("main", "local t = { a = 1 }\nreturn t.b")]);
    assert_eq!(found.len(), 1, "{found:?}");
}

#[test]
fn error_across_a_require_is_found() {
    let found = check_main(&[
        ("numbers", "return { one = 1 }"),
        (
            "main",
            "local numbers = require('numbers')\nlocal s: string = numbers.one\nreturn s",
        ),
    ]);
    assert_eq!(found.len(), 1, "{found:?}");
    assert_eq!(position(&found[0]), ("main", 2, 19));
}

#[test]
fn unresolved_require_is_an_error() {
    let found = check_main(&[("main", "return require('nowhere')")]);
    assert_eq!(found.len(), 1, "{found:?}");
}

#[test]
fn shared_dependency_is_reported_once() {
    let modules = Modules(HashMap::from([
        ("broken", "local n: number = 'x'\nreturn n"),
        ("a", "return require('broken')"),
        ("b", "return require('broken')"),
    ]));
    let found = check(&["a", "b"], &[], &modules).expect("the check runs");
    assert_eq!(found.len(), 1, "{found:?}");
    assert_eq!(found[0].module, "broken");
}

#[test_case(CLOCK, &[3] ; "wrong_method_on_an_instantiated_contract")]
#[test_case(UNTYPED_CLOCK, &[2, 3] ; "any_method_on_an_uninstantiated_contract")]
fn contract_types_its_service(clock: &'static str, error_lines: &[u32]) {
    let found = check_main(&[
        ("contracts", CONTRACTS),
        ("clock", clock),
        (
            "main",
            "local clock = require('contracts').use(require('clock'))\nlocal t: number = clock:now()\nclock:later()\nreturn t",
        ),
    ]);
    assert!(
        found.iter().all(|error| error.module == "main"),
        "{found:?}"
    );
    let lines: Vec<_> = found.iter().map(|error| error.line).collect();
    assert_eq!(lines, error_lines, "{found:?}");
}

#[test]
fn later_definitions_use_earlier_ones() {
    let definitions = [
        Definitions {
            name: "types",
            source: "export type Notice = { text: string }",
        },
        Definitions {
            name: "host",
            source: "declare host: { notify: (notice: Notice) -> () }",
        },
    ];
    let modules = Modules(HashMap::from([(
        "main",
        "host.notify({ text = 'hi' })\nhost.notify({ text = 1 })\nreturn nil",
    )]));
    let found = check(&["main"], &definitions, &modules).expect("the check runs");
    assert_eq!(found.len(), 1, "{found:?}");
    assert_eq!(found[0].line, 2);
}

#[test]
fn broken_definitions_fail_with_their_diagnostics() {
    let definitions = [Definitions {
        name: "host",
        source: "declare host: {",
    }];
    let modules = Modules(HashMap::from([("main", "return nil")]));
    match check(&["main"], &definitions, &modules) {
        Err(CheckError::Definitions { name, diagnostics }) => {
            assert_eq!(name, "host");
            assert_eq!(diagnostics[0].module, "host");
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn missing_root_is_an_error() {
    let result = check(&["main"], &[], &Modules(HashMap::new()));
    assert!(matches!(result, Err(CheckError::MissingModule(name)) if name == "main"));
}

#[test]
fn resolver_panic_reaches_the_caller() {
    struct Panics;
    impl ModuleResolver for Panics {
        fn resolve(&self, _: &str, _: &str) -> Option<String> {
            None
        }
        fn source(&self, _: &str) -> Option<String> {
            panic!("{RESOLVER_PANIC}")
        }
    }
    let panic = catch_unwind(|| check(&["main"], &[], &Panics)).expect_err("the panic propagates");
    assert_eq!(
        panic.downcast_ref::<String>().map(String::as_str),
        Some(RESOLVER_PANIC)
    );
}

#[test]
fn vm_and_checker_share_a_process() {
    const PROGRAM: &str = "local function id<T>(x: T): T return x end\nreturn id<<number>>(41) + 1";

    let lua = Lua::new();
    let version: String = lua.globals().get("_VERSION").expect("a version");
    assert_eq!(version, VENDORED_LUAU, "vendor/luau must match luau0-src");

    Lua::set_fflag(TYPE_INSTANTIATION_FLAG, true).expect("Luau knows the flag");
    assert_eq!(check_main(&[("main", PROGRAM)]), []);
    assert_eq!(lua.load(PROGRAM).eval::<i64>().expect("it runs"), 42);
    assert_eq!(
        check_main(&[("main", "local s: string = 1\nreturn s")]).len(),
        1
    );
}
