use super::*;
use crate::spec::{MALFORMED_MODEL_OPTIONS, MIXED_QUOTED_MODEL_SYNTAX, MODEL_OPTION_KEY_VALUE};
use makima_domain::{MODEL_FAST_KEY, MODEL_THINKING_KEY, ModelSelectionError, parse_thinking};
use test_case::test_case;

const UNKNOWN_OPTION_KEY: &str = "unknown";

#[test_case("openai/gpt-5{thinking=high,fast=false}"; "embedded")]
#[test_case("openai/gpt-5{thinking=high, fast=false}"; "embedded_spaced")]
#[test_case("openai/gpt-5 thinking=high fast=false"; "trailing")]
#[test_case("\"openai/gpt-5\" thinking=high fast=false"; "quoted_spec_trailing_options")]
#[test_case("'openai/gpt-5' thinking=high fast=false"; "single_quoted_spec_trailing_options")]
#[test_case("\"openai/\"'gpt-5' thinking=high fast=false"; "concatenated_quoted_spec_trailing_options")]
#[test_case("openai/\"gpt-5\" thinking=high fast=false"; "partially_quoted_spec_trailing_options")]
fn model_selection_braces_and_trailing_options_agree(input: &str) {
    assert_eq!(
        parse_model_selection(input).unwrap(),
        ModelQuery {
            model: Some(ModelName::Id(makima_domain::ModelId::new(
                "openai", "gpt-5"
            ))),
            settings: makima_domain::ModelSettingsPatch {
                thinking: Some(makima_domain::ThinkingConfig::Effort(
                    makima_domain::Effort::High
                )),
                fast: Some(false),
            },
        }
    );
}

#[test_case("\"openai/gpt-5\"{thinking=high}", MIXED_QUOTED_MODEL_SYNTAX.into(); "quoted_spec_with_options")]
#[test_case("openai/\"gpt-5\"{thinking=high}", MIXED_QUOTED_MODEL_SYNTAX.into(); "partially_quoted_spec")]
#[test_case("\\a/b{thinking=high fast=true}", MIXED_QUOTED_MODEL_SYNTAX.into(); "escaped_spec_with_split_options")]
#[test_case("openai/gpt-5{fast=true} fast=false", duplicate(MODEL_FAST_KEY); "duplicate_fast")]
#[test_case("openai/gpt-5{thinking=high} thinking=off", duplicate(MODEL_THINKING_KEY); "duplicate_thinking")]
#[test_case("fast=true fast=false", duplicate(MODEL_FAST_KEY); "duplicate_options_only")]
#[test_case("thinking=off thinking=high", duplicate(MODEL_THINKING_KEY); "duplicate_thinking_only")]
#[test_case("unknown=true", unknown_option(); "unknown_options_only")]
#[test_case("fast=maybe", ModelSelectionError::InvalidFast.to_string(); "invalid_bool")]
#[test_case("thinking=unknown", parse_thinking("unknown").unwrap_err().to_string(); "invalid_thinking")]
#[test_case("openai/gpt-5{unknown=true}", unknown_option(); "unknown")]
#[test_case("openai/gpt-5{fast=true", MALFORMED_MODEL_OPTIONS.into(); "unclosed")]
#[test_case("openai/gpt-5{}", MALFORMED_MODEL_OPTIONS.into(); "empty")]
#[test_case("openai/gpt-5{fast=true,}", MALFORMED_MODEL_OPTIONS.into(); "trailing_comma")]
#[test_case("openai/gpt-5{fast=true}{thinking=high}", MALFORMED_MODEL_OPTIONS.into(); "multiple_blocks")]
#[test_case("openai/gpt-5{fast}", MODEL_OPTION_KEY_VALUE.into(); "missing_option_value")]
fn model_selection_rejects_duplicate_and_malformed_options(input: &str, expected: String) {
    assert_eq!(
        parse_model_selection(input).unwrap_err(),
        CommandError::Producer(Arc::from(expected))
    );
}

fn duplicate(key: &str) -> String {
    ModelSelectionError::Duplicate(key.into()).to_string()
}

fn unknown_option() -> String {
    ModelSelectionError::Unknown(UNKNOWN_OPTION_KEY.into()).to_string()
}

#[test_case("\"openai/gpt-5{thinking=high}\"", "openai/gpt-5{thinking=high}"; "quoted_options_literal")]
#[test_case("\"fast=true\"", "fast=true"; "quoted_option_literal")]
#[test_case("\"openai/\"'gpt-5'", "openai/gpt-5"; "concatenated_quotes")]
#[test_case("'openai/gpt-5'", "openai/gpt-5"; "single_quoted_spec")]
#[test_case("\"openai/gpt-5\"", "openai/gpt-5"; "double_quoted_spec")]
fn fully_quoted_model_token_preserves_literal(input: &str, expected: &str) {
    let selection = parse_model_selection(input).unwrap();
    assert_eq!(selection.model, Some(ModelName::parse(expected).unwrap()));
    assert!(selection.settings.is_empty());
}

#[test_case("opus", serde_json::json!({"query": "opus"}); "query")]
#[test_case("openai/gpt-5 fast=true", serde_json::json!({"provider": "openai", "id": "gpt-5", "fast": true}); "exact")]
fn model_query_serializes_flat(input: &str, expected: serde_json::Value) {
    let query = parse_model_selection(input).unwrap();
    assert_eq!(serde_json::to_value(query).unwrap(), expected);
}

#[test]
fn builtin_argument_descriptors_carry_completion_metadata() {
    let model = BUILTIN_COMMANDS
        .iter()
        .find(|command| command.id == BuiltinId::Model)
        .unwrap()
        .spec();
    let theme = BUILTIN_COMMANDS
        .iter()
        .find(|command| command.id == BuiltinId::Theme)
        .unwrap()
        .spec();
    assert!(matches!(model.arguments, CommandArguments::Positional(_)));
    assert_eq!(
        model
            .arguments
            .positional()
            .unwrap()
            .first()
            .unwrap()
            .completion,
        CompletionPolicy::Replace
    );
    assert_eq!(
        theme
            .arguments
            .positional()
            .unwrap()
            .first()
            .unwrap()
            .completion,
        CompletionPolicy::Replace
    );

    let btw = BUILTIN_COMMANDS
        .iter()
        .find(|command| command.id == BuiltinId::Btw)
        .unwrap()
        .spec();
    assert_eq!(btw.arguments, CommandArguments::named_raw(true, "question"));
}

fn variadic(mut argument: PositionalArgument) -> PositionalArgument {
    argument.variadic = true;
    argument
}

#[test_case(CommandArguments::Positional(Arc::from([])), None ; "no_arguments")]
#[test_case(CommandArguments::raw(true), None ; "unnamed_raw")]
#[test_case(CommandArguments::named_raw(true, "question"), Some("<question>") ; "required_raw")]
#[test_case(CommandArguments::named_raw(false, "notes"), Some("[notes]") ; "optional_raw")]
#[test_case(
    CommandArguments::Positional(Arc::from([PositionalArgument::optional("model", ArgumentKind::Model)])),
    Some("[model] [thinking=value] [fast=true|false]") ;
    "model_lists_options"
)]
#[test_case(
    CommandArguments::Positional(Arc::from([variadic(PositionalArgument::required("models", ArgumentKind::Model))])),
    Some("<models>...") ;
    "variadic_model"
)]
fn usage_hint_is_derived_from_arguments(arguments: CommandArguments, expected: Option<&str>) {
    assert_eq!(arguments.usage_hint().as_deref(), expected);
}

#[test]
fn typed_usage_hint_fallback_preserves_explicit_hints() {
    let typed = CommandSpec {
        name: Arc::from("/typed"),
        aliases: Arc::from([]),
        arguments: CommandArguments::Positional(Arc::from([
            PositionalArgument::required("source", ArgumentKind::File),
            PositionalArgument::optional("paths", ArgumentKind::Directory),
        ])),
        docs: CommandDocs {
            summary: Arc::from("typed"),
            argument_hint: None,
        },
        required_capabilities: TargetCapabilities::NONE,
    };
    assert_eq!(typed.argument_hint().as_deref(), Some("<source> [paths]"));

    let explicit = CommandSpec {
        docs: CommandDocs {
            argument_hint: Some(Arc::from("<custom>")),
            ..typed.docs.clone()
        },
        ..typed
    };
    assert_eq!(explicit.argument_hint().as_deref(), Some("<custom>"));
    assert_eq!(
        BUILTIN_COMMANDS
            .iter()
            .find(|command| command.id == BuiltinId::Cd)
            .unwrap()
            .spec()
            .argument_hint()
            .as_deref(),
        Some("[path]")
    );
}

fn review_arguments() -> CommandArguments {
    CommandArguments::Positional(Arc::from([
        PositionalArgument::required("source", ArgumentKind::File),
        PositionalArgument::optional("model", ArgumentKind::Model),
        PositionalArgument::optional("notes", ArgumentKind::String),
    ]))
}

#[test_case("", Some("<source> [model] [notes]") ; "nothing_typed")]
#[test_case("src", Some("[model] [notes]") ; "first_in_progress")]
#[test_case("src ", Some("[model] [notes]") ; "first_done")]
#[test_case("src a/x ", Some("[notes]") ; "inner_model_hides_options")]
#[test_case("src a/x done", None ; "all_begun")]
#[test_case("src a/x done extra", None ; "past_the_schema")]
fn pending_hint_covers_what_is_left(input: &str, expected: Option<&str>) {
    assert_eq!(review_arguments().pending_hint(input).as_deref(), expected);
}

#[test_case("", Some("<source> [model] [thinking=value] [fast=true|false]") ; "nothing_typed")]
#[test_case("src a/x ", Some("[thinking=value] [fast=true|false]") ; "model_lacks_options")]
#[test_case("src a/x thinking=high ", Some("[fast=true|false]") ; "model_has_thinking")]
#[test_case("src a/x{fast=true} ", Some("[thinking=value]") ; "brace_option")]
#[test_case("src \"a/fast=x\" ", Some("[thinking=value] [fast=true|false]") ; "quoted_model_id")]
#[test_case("src a/x{fast=true, ", None ; "open_brace")]
#[test_case("src a/x b/y", None ; "multiple_models")]
fn last_model_pending_hint_lists_missing_options(input: &str, expected: Option<&str>) {
    let arguments = CommandArguments::Positional(Arc::from([
        PositionalArgument::required("source", ArgumentKind::File),
        PositionalArgument::optional("model", ArgumentKind::Model),
    ]));
    assert_eq!(arguments.pending_hint(input).as_deref(), expected);
}

#[test_case("", Some("[objective]") ; "empty")]
#[test_case("ship it", None ; "typed")]
fn raw_pending_hint_disappears_once_typed(input: &str, expected: Option<&str>) {
    assert_eq!(
        CommandArguments::named_raw(false, "objective")
            .pending_hint(input)
            .as_deref(),
        expected
    );
}

#[test]
fn variadic_pending_hint_stops_once_begun() {
    let mut paths = PositionalArgument::optional("paths", ArgumentKind::File);
    paths.variadic = true;
    let arguments = CommandArguments::Positional(Arc::from([paths]));
    assert_eq!(arguments.pending_hint("").as_deref(), Some("[paths]..."));
    assert_eq!(arguments.pending_hint("a ").as_deref(), None);
}
