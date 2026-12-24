//! Candidates for model arguments.

use std::sync::Arc;

use arc_swap::ArcSwapOption;
use makima_agent::command::resolve_model;
use makima_commands::{
    ArgumentValue, CancellationToken, CommandCompletion, CommandFuture, CompletionContext,
    CompletionError, CompletionItem, ModelName, ModelQuery,
};
use makima_providers::{ModelCapabilities, ModelId, ModelOption};

use crate::model_capabilities::ModelCapabilityCache;
use crate::orchestration::PinnedCommandTarget;

/// Completes model specs, then `key=value` options the named model supports,
/// or the agent's current model when none is named.
pub struct ModelArgSource {
    models: Arc<ArcSwapOption<Vec<ModelId>>>,
    capabilities: Arc<ModelCapabilityCache>,
    scope: Scope,
}

enum Scope {
    /// Offers every model and option.
    Any,
    /// What the agent may switch to. Without one, that is nothing.
    Agent(Option<Box<PinnedCommandTarget>>),
}

impl ModelArgSource {
    pub fn new(
        models: Arc<ArcSwapOption<Vec<ModelId>>>,
        capabilities: Arc<ModelCapabilityCache>,
    ) -> Self {
        Self {
            models,
            capabilities,
            scope: Scope::Any,
        }
    }

    pub fn for_agent(mut self, agent: Option<PinnedCommandTarget>) -> Self {
        self.scope = Scope::Agent(agent.map(Box::new));
        self
    }
}

impl CommandCompletion for ModelArgSource {
    fn complete(
        &self,
        context: CompletionContext,
        _cancellation: CancellationToken,
    ) -> CommandFuture<Result<Vec<CompletionItem>, CompletionError>> {
        let target = match &self.scope {
            Scope::Any => None,
            Scope::Agent(agent) => agent.clone().filter(|agent| agent.validate().is_ok()),
        };
        let unconstrained = matches!(self.scope, Scope::Any);
        let allowed: Vec<ModelId> = self.models.load_full().map_or_else(Vec::new, |models| {
            models
                .iter()
                .filter(|model| {
                    unconstrained
                        || target
                            .as_ref()
                            .is_some_and(|target| target.template.model_policy.allows(model))
                })
                .cloned()
                .collect()
        });
        let own_argument = context.preceding_arguments.iter().find(|argument| {
            context
                .argument_name
                .as_deref()
                .is_some_and(|name| argument.name.as_ref() == name)
        });
        let lists_models = own_argument.is_some_and(|argument| argument.variadic);
        let current_query: Option<&ModelQuery> = own_argument
            .into_iter()
            .flat_map(|argument| argument.values.iter())
            .rev()
            .find_map(|value| match value {
                ArgumentValue::Model(query) => Some(query),
                _ => None,
            });
        let range = context.argument_range.as_ref();
        let open_brace = context.model_brace;
        let named_text = open_brace
            .and_then(|open| context.arguments[..open].rsplit(char::is_whitespace).next())
            .filter(|argument| !argument.is_empty());
        let named_model = named_text
            .map(|query| ModelName::Query {
                query: Arc::from(query),
            })
            .or_else(|| current_query.and_then(|query| query.model.clone()));
        let mut items: Vec<CompletionItem> = if (named_model.is_some() && !lists_models)
            || open_brace.is_some()
            || context.argument.contains('=')
        {
            Vec::new()
        } else {
            allowed
                .iter()
                .map(|model| {
                    let text: Arc<str> = Arc::from(model.to_string());
                    CompletionItem {
                        label: Arc::clone(&text),
                        insertion: text,
                        description: None,
                    }
                })
                .collect()
        };
        let embedded_options = open_brace.map(|open| {
            let end = context.arguments[open..]
                .find('}')
                .map_or(context.arguments.len(), |end| open + end);
            (open + 1, end)
        });
        let candidates: Vec<ModelOption> = ModelOption::ALL
            .into_iter()
            .filter(|option| {
                let prefix = format!("{}=", option.key());
                let duplicate = embedded_options.map_or_else(
                    || current_query.is_some_and(|query| option.get(&query.settings).is_some()),
                    |(start, end)| {
                        context.arguments[start..end]
                            .split(',')
                            .scan(start, |offset, option| {
                                let option_start = *offset;
                                *offset += option.len() + 1;
                                Some((option_start, option))
                            })
                            .any(|(start, option)| {
                                let start = start + option.len() - option.trim_start().len();
                                range.is_none_or(|range| start != range.start)
                                    && option.trim_start().starts_with(&prefix)
                            })
                    },
                );
                !duplicate
                    && (!context.argument.contains('=') || context.argument.starts_with(&prefix))
            })
            .collect();
        let current = target
            .as_ref()
            .and_then(|target| target.actor().ok()?.effective_config())
            .map(|config| ModelCapabilities::from(&config.model));
        let cache = Arc::clone(&self.capabilities);
        Box::pin(async move {
            let capabilities = match named_model {
                Some(name) => {
                    let model = match name {
                        ModelName::Id(model) => allowed.contains(&model).then_some(model),
                        ModelName::Query { query } => resolve_model(&query, &allowed, &[]).ok(),
                    };
                    match model {
                        Some(model)
                            if target.as_ref().is_none_or(|target| {
                                target.template.model_policy.allows(&model)
                            }) =>
                        {
                            Some(cache.resolve(&model).await)
                        }
                        _ => None,
                    }
                }
                None => current,
            };
            for option in candidates {
                let supported = match capabilities {
                    Some(capabilities) => capabilities.supports(option),
                    None => unconstrained,
                };
                if !supported {
                    continue;
                }
                items.extend(option.presets().iter().map(|value| {
                    let insertion: Arc<str> = Arc::from(format!("{}={value}", option.key()));
                    CompletionItem {
                        label: Arc::clone(&insertion),
                        insertion,
                        description: Some(Arc::from(option.description())),
                    }
                }));
            }
            Ok(items)
        })
    }
}

#[cfg(test)]
mod tests {
    use std::future::{Future, pending};
    use std::pin::Pin;

    use makima_agent::actor::ActorHistory;
    use makima_agent::{
        ActorBackend, AgentInput, AgentManagerHandle, BackendResult, CompactionOutcome,
        TurnContext, WorkKind,
    };
    use makima_commands::{
        ArgumentKind, BUILTIN_COMMANDS, BuiltinId, CommandArguments, CommandBehavior, CommandDocs,
        CommandError, CommandHost, CommandInvocation, CommandOutcome, CommandRegistry, CommandSpec,
        CompletionInput, CompletionKind, CompletionProviders, CompletionResult, CompletionSession,
        HostRequest, HostResponse, PositionalArgument, ProducerPrecedence, Registration,
        TargetCapabilities, TargetHandle,
    };
    use makima_domain::ModelPolicy;
    use makima_providers::{MODEL_FAST_KEY, MODEL_THINKING_KEY};
    use test_case::test_case;

    use super::*;
    use crate::model_capabilities::test_support::{ALL_OPTIONS, THINKING_ONLY, seeded};
    use crate::orchestration::TrustedTarget;

    const THINKING_ONLY_MODEL: &str = "zai/glm-5";

    fn model_id(spec: &str) -> ModelId {
        ModelId::parse(spec).unwrap()
    }

    struct NoBehavior;

    impl CommandBehavior for NoBehavior {
        fn execute(
            &self,
            _invocation: CommandInvocation,
        ) -> CommandFuture<Result<CommandOutcome, CommandError>> {
            Box::pin(async { Ok(CommandOutcome::Completed) })
        }
    }

    impl CommandHost for NoBehavior {
        fn request(
            &self,
            _request: HostRequest,
        ) -> CommandFuture<Result<HostResponse, CommandError>> {
            Box::pin(async { Ok(HostResponse::Completed) })
        }
    }

    fn model_command() -> CommandSpec {
        BUILTIN_COMMANDS
            .iter()
            .find(|definition| definition.id == BuiltinId::Model)
            .unwrap()
            .spec()
    }

    /// Completes the arguments of {spec} with {source}.
    fn session(spec: CommandSpec, source: ModelArgSource) -> CompletionSession {
        let registry = CommandRegistry::new();
        let producer = registry.create_producer(ProducerPrecedence::Application);
        let target: TargetHandle =
            registry.bind_target(TargetCapabilities::ALL, Arc::new(NoBehavior));
        let name = Arc::clone(&spec.name);
        let arguments = spec.arguments.positional().unwrap().len();
        producer
            .replace(vec![Registration {
                spec,
                behavior: Arc::new(NoBehavior),
                argument_completions: vec![None; arguments],
            }])
            .unwrap();
        let command = registry.resolve_for(&target, &name).unwrap();
        let defaults = CompletionProviders::default().with(CompletionKind::Model, Arc::new(source));
        registry
            .open_completion_with_defaults(command, target.id(), defaults, Arc::from(""))
            .unwrap()
    }

    fn command(name: &str, arguments: Vec<PositionalArgument>) -> CommandSpec {
        CommandSpec {
            name: Arc::from(name),
            aliases: Arc::from([]),
            arguments: CommandArguments::Positional(arguments.into()),
            docs: CommandDocs {
                summary: Arc::from("pick a model"),
                argument_hint: None,
            },
            required_capabilities: TargetCapabilities::default(),
        }
    }

    #[test_case("", "", true, true, true ; "empty")]
    #[test_case("openai/gpt-5 ", "", false, true, true ; "spec")]
    #[test_case(r#""openai/gpt-5" "#, "", false, true, true ; "quoted_spec")]
    #[test_case("fast=false ", "", true, true, false ; "fast_selected")]
    #[test_case("thinking=high fast=true ", "", true, false, false ; "options_selected")]
    #[test_case("thinking=", "thinking=", false, true, false ; "thinking_value")]
    #[test_case("fast=", "fast=", false, false, true ; "fast_value")]
    #[test_case("zai/glm-5 ", "", false, true, false ; "named_model_lacks_fast")]
    #[test_case("glm ", "", false, true, false ; "fuzzy_named_model_lacks_fast")]
    fn model_completion_offers_only_remaining_selection_fields(
        input: &str,
        argument: &str,
        model: bool,
        thinking: bool,
        fast: bool,
    ) {
        let source = ModelArgSource::new(
            Arc::new(ArcSwapOption::from(Some(Arc::new(vec![
                model_id("openai/gpt-5"),
                model_id(THINKING_ONLY_MODEL),
            ])))),
            seeded(&[
                ("openai/gpt-5", ALL_OPTIONS),
                (THINKING_ONLY_MODEL, THINKING_ONLY),
            ]),
        );
        let session = session(model_command(), source);
        let CompletionResult::Items(items) = smol::block_on(session.complete(
            Arc::from(input),
            Arc::from(argument),
            0,
            Arc::from("insert"),
        )) else {
            panic!("expected model completions");
        };
        assert_eq!(
            items
                .iter()
                .any(|item| item.item().insertion.as_ref() == "openai/gpt-5"),
            model
        );
        assert_eq!(
            items.iter().any(|item| item
                .item()
                .insertion
                .starts_with(&format!("{MODEL_THINKING_KEY}="))),
            thinking
        );
        assert_eq!(
            items.iter().any(|item| item
                .item()
                .insertion
                .starts_with(&format!("{MODEL_FAST_KEY}="))),
            fast
        );
    }

    struct IdleBackend;

    impl ActorBackend for IdleBackend {
        fn run_turn<'a>(
            &'a mut self,
            _: ActorHistory<'a>,
            _: TurnContext,
            _: AgentInput,
            _: WorkKind,
        ) -> Pin<Box<dyn Future<Output = BackendResult> + Send + 'a>> {
            Box::pin(pending())
        }

        fn run_compact<'a>(
            &'a mut self,
            _: ActorHistory<'a>,
            _: TurnContext,
            _: Option<&'a str>,
        ) -> Pin<Box<dyn Future<Output = BackendResult> + Send + 'a>> {
            Box::pin(async {
                BackendResult::compacted(CompactionOutcome::Completed { context_size: 0 })
            })
        }
    }

    /// Completes for an agent that may not use every model.
    fn agent_source() -> ModelArgSource {
        let manager = AgentManagerHandle::new(Default::default()).unwrap();
        let root =
            smol::block_on(manager.create_root(Vec::new(), None, Box::new(IdleBackend))).unwrap();
        let mut template = makima_agent::tools::cli_tool_ctx(std::env::current_dir().unwrap());
        template.model_policy = Arc::new(
            ModelPolicy::new(&["openai/gpt-5".into(), THINKING_ONLY_MODEL.into()], &[]).unwrap(),
        );
        let agent = PinnedCommandTarget::pin(TrustedTarget {
            target: root,
            template,
        })
        .unwrap();
        ModelArgSource::new(
            Arc::new(ArcSwapOption::from(Some(Arc::new(vec![
                model_id("openai/gpt-5"),
                model_id(THINKING_ONLY_MODEL),
                model_id("disallowed/model"),
            ])))),
            seeded(&[
                ("openai/gpt-5", ALL_OPTIONS),
                (THINKING_ONLY_MODEL, THINKING_ONLY),
            ]),
        )
        .for_agent(Some(agent))
    }

    fn complete_insertions(
        session: &CompletionSession,
        arguments: &str,
        argument: &str,
        index: usize,
    ) -> Vec<String> {
        let CompletionResult::Items(items) = smol::block_on(session.complete(
            Arc::from(arguments),
            Arc::from(argument),
            index,
            Arc::from("insert"),
        )) else {
            panic!("expected completion items");
        };
        let mut insertions: Vec<String> = items
            .iter()
            .map(|item| item.item().insertion.to_string())
            .collect();
        insertions.sort();
        insertions.dedup();
        insertions
    }

    fn pickmodel_session(variadic: bool) -> CompletionSession {
        let mut model = PositionalArgument::optional("model", ArgumentKind::Model);
        model.variadic = variadic;
        session(command("/pickmodel", vec![model]), agent_source())
    }

    #[test]
    fn model_list_offers_next_model_and_current_selection_options() {
        let session = pickmodel_session(true);
        let items = complete_insertions(&session, "openai/gpt-5{fast=true} zai/glm-5 ", "", 0);
        assert!(items.iter().any(|item| item == "openai/gpt-5"), "{items:?}");
        assert!(
            items.iter().any(|item| item.starts_with("thinking=")),
            "{items:?}"
        );
        assert!(
            !items.iter().any(|item| item.starts_with("fast=")),
            "{items:?}"
        );
    }

    #[test]
    fn model_kind_completion_matches_model_builtin() {
        let session_a = session(model_command(), agent_source());
        let session_b = pickmodel_session(false);

        for (arguments, argument) in [
            ("", ""),
            ("openai/gpt-5 ", ""),
            ("zai/glm-5 ", ""),
            ("openai/gpt-5 thinking=", "thinking="),
            ("openai/gpt-5 fast=true ", ""),
        ] {
            let a = complete_insertions(&session_a, arguments, argument, 0);
            let b = complete_insertions(&session_b, arguments, argument, 0);
            assert_eq!(a, b, "builtin vs plugin mismatch for {arguments:?}");
            assert!(
                !b.iter().any(|item| item == "disallowed/model"),
                "policy-filtered spec leaked for {arguments:?}"
            );
        }
        // Named thinking-only model must not offer fast presets.
        let named = complete_insertions(&session_b, "zai/glm-5 ", "", 0);
        assert!(
            !named.iter().any(|item| item.starts_with("fast=")),
            "{named:?}"
        );
        assert!(
            named.iter().any(|item| item.starts_with("thinking=")),
            "{named:?}"
        );
    }

    #[test]
    fn model_kind_completion_scoped_to_active_argument() {
        let pick = command(
            "/pick",
            vec![
                PositionalArgument::required("first", ArgumentKind::String),
                PositionalArgument::required("second", ArgumentKind::String),
                PositionalArgument::required("model", ArgumentKind::Model),
            ],
        );
        let session = session(pick, agent_source());

        // Earlier args contain a brace and a key=value-shaped token; neither may
        // flip the model arg into embedded/options mode or name a model.
        let insertions = complete_insertions(&session, "hello{world thinking=high ", "", 2);
        assert!(
            insertions.iter().any(|item| item == "openai/gpt-5"),
            "specs must complete at index 2 ignoring earlier args: {insertions:?}"
        );
        assert!(
            !insertions.contains(&"disallowed/model".to_string()),
            "{insertions:?}"
        );

        // Brace-embedded completion needs the normalized range inside the
        // braces (the palette supplies it; session.complete passes None).
        let arguments: Arc<str> = Arc::from("a b openai/gpt-5{thi");
        let range = arguments.rfind('{').unwrap() + 1..arguments.len();
        let CompletionResult::Items(items) =
            smol::block_on(session.complete_input(CompletionInput {
                arguments: Arc::clone(&arguments),
                argument: Arc::from("thi"),
                argument_index: 2,
                argument_range: Some(range),
                mode: Arc::from("insert"),
            }))
        else {
            panic!("expected completion items");
        };
        let insertions: Vec<String> = items
            .iter()
            .map(|item| item.item().insertion.to_string())
            .collect();
        assert!(
            insertions.iter().any(|item| item.starts_with("thinking=")),
            "brace options must complete at index 2: {insertions:?}"
        );
    }

    #[test]
    fn without_an_agent_there_is_nothing_to_offer() {
        let session = session(model_command(), agent_source().for_agent(None));
        assert_eq!(
            complete_insertions(&session, "", "", 0),
            Vec::<String>::new()
        );
    }
}
