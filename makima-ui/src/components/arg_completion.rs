use makima_domain::LockExt;
use std::collections::HashMap;
#[cfg(test)]
use std::path::Path;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use crate::components::file_completion::{DIRECTORY_SUFFIX, PathDiscovery};
use crate::theme::{ThemesProvider, apply_theme};
use arc_swap::ArcSwapOption;
use makima_commands::{
    ArgumentValue, CancellationToken, CommandCompletion, CommandFuture, CompletionContext,
    CompletionError, CompletionItem, CompletionItemNavigation, CompletionLifecycleEvent,
    CompletionPublisher, CompletionSessionId, InvocationTargetId, MAX_COMPLETION_CANDIDATES,
    ModelName, ModelQuery,
};

use makima_agent::command::resolve_model;
use makima_lua::orchestration::PinnedCommandTarget;
use makima_providers::{ModelCapabilities, ModelId, ModelOption};

use crate::model_capabilities::ModelCapabilityCache;

const PATH_COMPLETION_BATCH_SIZE: usize = 64;

/// Completes `/model` arguments: model specs, then `key=value` options the
/// named model supports, or the target's current model when none is named.
/// Without targets there is no current model, so every option is offered.
pub(crate) struct ModelArgSource {
    models: Arc<ArcSwapOption<Vec<ModelId>>>,
    capabilities: Arc<ModelCapabilityCache>,
    targets: Option<Arc<Mutex<HashMap<InvocationTargetId, PinnedCommandTarget>>>>,
}

impl ModelArgSource {
    pub(crate) fn new(
        models: Arc<ArcSwapOption<Vec<ModelId>>>,
        capabilities: Arc<ModelCapabilityCache>,
    ) -> Self {
        Self {
            models,
            capabilities,
            targets: None,
        }
    }

    pub(crate) fn with_targets(
        &self,
        targets: Arc<Mutex<HashMap<InvocationTargetId, PinnedCommandTarget>>>,
    ) -> Self {
        Self {
            models: Arc::clone(&self.models),
            capabilities: Arc::clone(&self.capabilities),
            targets: Some(targets),
        }
    }
}

pub(crate) struct PathArgSource {
    discovery: PathDiscovery,
}

impl PathArgSource {
    pub(crate) fn new(home: Option<PathBuf>) -> Self {
        Self {
            discovery: PathDiscovery::new(home),
        }
    }

    #[cfg(test)]
    pub(crate) fn with_discovery(discovery: PathDiscovery) -> Self {
        Self { discovery }
    }

    #[cfg(test)]
    pub(crate) fn typed_items(
        &self,
        cwd: &str,
        value: &str,
        directory_only: bool,
    ) -> std::io::Result<Vec<(String, bool)>> {
        self.discovery
            .typed_candidates(Path::new(cwd), value, directory_only)
    }
}

impl CommandCompletion for PathArgSource {
    fn complete(
        &self,
        context: CompletionContext,
        cancellation: CancellationToken,
    ) -> CommandFuture<Result<Vec<CompletionItem>, CompletionError>> {
        let cwd = PathBuf::from(context.cwd.as_ref());
        let discovery = self.discovery.clone();
        let query = context.argument.to_string();
        let directory_only = matches!(
            context.argument_kind,
            Some(makima_commands::ArgumentKind::Directory)
        );
        Box::pin(async move {
            smol::unblock(move || {
                let mut items = Vec::new();
                discovery
                    .visit_typed_candidates(
                        &cwd,
                        &query,
                        directory_only,
                        &|| cancellation.is_cancelled(),
                        &mut |candidate| {
                            if items.len() == MAX_COMPLETION_CANDIDATES {
                                return false;
                            }
                            items.push(path_completion_item(candidate));
                            true
                        },
                    )
                    .map_err(|_| CompletionError::Unavailable)?;
                Ok(items)
            })
            .await
        })
    }

    fn navigation(
        &self,
        _context: &CompletionContext,
        item: &CompletionItem,
    ) -> CompletionItemNavigation {
        if item.insertion.ends_with(['/', std::path::MAIN_SEPARATOR]) {
            CompletionItemNavigation::Directory
        } else {
            CompletionItemNavigation::Terminal
        }
    }

    fn complete_incremental(
        &self,
        context: CompletionContext,
        cancellation: CancellationToken,
        publisher: CompletionPublisher,
    ) -> CommandFuture<Result<(), CompletionError>> {
        let cwd = PathBuf::from(context.cwd.as_ref());
        let discovery = self.discovery.clone();
        let query = context.argument.to_string();
        let directory_only = matches!(
            context.argument_kind,
            Some(makima_commands::ArgumentKind::Directory)
        );
        Box::pin(async move {
            if cancellation.is_cancelled() {
                return Ok(());
            }
            smol::unblock(move || {
                let mut items = Vec::new();
                discovery
                    .visit_typed_candidates(
                        &cwd,
                        &query,
                        directory_only,
                        &|| cancellation.is_cancelled(),
                        &mut |candidate| {
                            if items.len() == MAX_COMPLETION_CANDIDATES {
                                return false;
                            }
                            items.push(path_completion_item(candidate));
                            if items.len().is_multiple_of(PATH_COMPLETION_BATCH_SIZE) {
                                items.sort_by(|left, right| left.insertion.cmp(&right.insertion));
                                if publisher.publish(items.clone()).is_err() {
                                    return false;
                                }
                            }
                            true
                        },
                    )
                    .map_err(|_| CompletionError::Unavailable)?;
                if !cancellation.is_cancelled() {
                    items.sort_by(|left, right| left.insertion.cmp(&right.insertion));
                    publisher.finish_with(items)?;
                }
                Ok(())
            })
            .await
        })
    }
}

fn path_completion_item((mut insertion, is_directory): (String, bool)) -> CompletionItem {
    if is_directory {
        insertion.push(DIRECTORY_SUFFIX);
    }
    CompletionItem {
        label: Arc::from(insertion.as_str()),
        insertion: Arc::from(insertion),
        description: None,
    }
}

impl CommandCompletion for ModelArgSource {
    fn complete(
        &self,
        context: CompletionContext,
        _cancellation: CancellationToken,
    ) -> CommandFuture<Result<Vec<CompletionItem>, CompletionError>> {
        let target = self.targets.as_ref().and_then(|targets| {
            targets
                .lock_unpoisoned()
                .get(&context.target_id)
                .filter(|target| target.validate().is_ok())
                .cloned()
        });
        let allowed: Vec<ModelId> = self.models.load_full().map_or_else(Vec::new, |models| {
            models
                .iter()
                .filter(|model| {
                    self.targets.is_none()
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
        let preceding_values: Vec<&ArgumentValue> = own_argument
            .into_iter()
            .flat_map(|argument| argument.values.iter())
            .collect();
        let preceding: Vec<&str> = preceding_values
            .iter()
            .filter_map(|value| match value {
                ArgumentValue::String(value) => Some(value.as_ref()),
                _ => None,
            })
            .collect();
        let current_query: Option<&ModelQuery> =
            preceding_values.iter().rev().find_map(|value| match value {
                ArgumentValue::Model(query) => Some(query),
                _ => None,
            });
        let range = context.argument_range.as_ref();
        let open_brace = range.and_then(|range| {
            let token_start = makima_commands::lex_tolerant(&context.arguments[..range.start])
                .ok()
                .and_then(|tokens| {
                    tokens
                        .get(context.argument_index)
                        .map(|token| token.range.start)
                })
                .unwrap_or(range.start);
            context.arguments[token_start..range.start]
                .rfind('{')
                .map(|open| token_start + open)
                .filter(|open| !context.arguments[*open..range.start].contains('}'))
        });
        let named_text = match open_brace {
            Some(open) => {
                let head = &context.arguments[..open];
                head.rsplit(char::is_whitespace)
                    .next()
                    .map(|token| token.trim_matches('"'))
            }
            None => preceding.iter().copied().find(|value| !value.contains('=')),
        }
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
                    || {
                        preceding.iter().any(|value| value.starts_with(&prefix))
                            || current_query
                                .is_some_and(|query| option.get(&query.settings).is_some())
                    },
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
        let unconstrained = self.targets.is_none();
        let cache = Arc::clone(&self.capabilities);
        Box::pin(async move {
            let capabilities = match named_model {
                Some(name) => {
                    let model = match name {
                        ModelName::Id(model) => allowed.contains(&model).then_some(model),
                        ModelName::Query { query } => resolve_model(&query, &allowed).ok(),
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

pub(crate) struct ThemeArgSource {
    provider: Arc<dyn ThemesProvider>,
    previews: Mutex<Vec<ThemePreview>>,
}

struct ThemePreview {
    session: CompletionSessionId,
    target: InvocationTargetId,
    original: String,
    selected: String,
    accepted: bool,
}

impl ThemeArgSource {
    pub(crate) fn new(provider: Arc<dyn ThemesProvider>) -> Self {
        Self {
            provider,
            previews: Mutex::new(Vec::new()),
        }
    }

    pub(crate) fn finish(&self, target: InvocationTargetId, commit: bool) {
        let mut previews = self.previews.lock_unpoisoned();
        let Some(index) = previews
            .iter()
            .rposition(|preview| preview.target == target && preview.accepted)
        else {
            return;
        };
        remove_preview(self.provider.as_ref(), &mut previews, index, commit);
    }
}

fn remove_preview(
    provider: &dyn ThemesProvider,
    previews: &mut Vec<ThemePreview>,
    index: usize,
    commit: bool,
) {
    let was_owner = index + 1 == previews.len();
    let removed = previews.remove(index);
    let restored = if commit {
        removed.selected
    } else {
        removed.original
    };
    if let Some(next) = previews.get_mut(index) {
        next.original = restored.clone();
    }
    if was_owner {
        let theme = previews
            .last()
            .map_or(restored.as_str(), |preview| preview.selected.as_str());
        apply_theme(provider, theme);
    }
}

impl CommandCompletion for ThemeArgSource {
    fn complete(
        &self,
        _context: CompletionContext,
        _cancellation: CancellationToken,
    ) -> CommandFuture<Result<Vec<CompletionItem>, CompletionError>> {
        let items = self
            .provider
            .names()
            .into_iter()
            .map(|name| CompletionItem {
                label: Arc::from(name.as_str()),
                insertion: Arc::from(name),
                description: None,
            })
            .collect();
        Box::pin(async move { Ok(items) })
    }

    fn lifecycle(
        &self,
        context: &CompletionContext,
        event: &CompletionLifecycleEvent,
        _cancellation: &CancellationToken,
    ) -> Result<(), CompletionError> {
        let mut previews = self.previews.lock_unpoisoned();
        match event {
            CompletionLifecycleEvent::Highlight(item) => {
                let index = previews
                    .iter()
                    .position(|preview| preview.session == context.session_id)
                    .unwrap_or_else(|| {
                        previews.push(ThemePreview {
                            session: context.session_id,
                            target: context.target_id,
                            original: self.provider.current_theme_name(),
                            selected: item.insertion.to_string(),
                            accepted: false,
                        });
                        previews.len() - 1
                    });
                previews[index].selected = item.insertion.to_string();
                if index + 1 == previews.len() {
                    apply_theme(self.provider.as_ref(), &item.insertion);
                }
            }
            CompletionLifecycleEvent::Accept(item) => {
                if let Some(preview) = previews
                    .iter_mut()
                    .find(|preview| preview.session == context.session_id)
                {
                    preview.selected = item.insertion.to_string();
                    preview.accepted = true;
                }
            }
            CompletionLifecycleEvent::Cancel => {
                if let Some(index) = previews
                    .iter()
                    .position(|preview| preview.session == context.session_id)
                {
                    remove_preview(self.provider.as_ref(), &mut previews, index, false);
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::path::Path;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex, mpsc};
    use std::thread;

    use makima_agent::actor::ActorHistory;
    use makima_agent::{
        ActorBackend, AgentInput, AgentManagerHandle, BackendResult, CompactionOutcome,
        TurnContext, WorkKind,
    };
    use makima_commands::{
        ArgumentKind, CommandArguments, CommandBehavior, CommandDocs, CommandError, CommandFuture,
        CommandInvocation, CommandOutcome, CommandRegistry, CommandSpec, CompletionInput,
        CompletionKind, CompletionProviders, CompletionResult, CompletionSnapshotSink,
        HostResponse, PositionalArgument, ProducerPrecedence, Registration, TargetCapabilities,
    };
    use makima_lua::orchestration::{PinnedCommandTarget, TrustedTarget};
    use makima_providers::{MODEL_FAST_KEY, MODEL_THINKING_KEY};
    use std::future::Future;
    use std::pin::Pin;

    use crate::model_capabilities::test_support::{ALL_OPTIONS, THINKING_ONLY, seeded};
    use crate::model_id;

    const THINKING_ONLY_MODEL: &str = "zai/glm-5";
    use test_case::test_case;

    use crate::components::file_completion::{FileCandidate, FileResolver, PathDiscovery};
    use crate::theme::InMemoryThemesProvider;

    use super::*;

    struct NoBehavior;

    impl CommandBehavior for NoBehavior {
        fn execute(
            &self,
            _invocation: CommandInvocation,
        ) -> CommandFuture<Result<CommandOutcome, CommandError>> {
            Box::pin(async { Ok(CommandOutcome::Completed) })
        }
    }

    impl makima_commands::CommandHost for NoBehavior {
        fn request(
            &self,
            _request: makima_commands::HostRequest,
        ) -> CommandFuture<Result<HostResponse, CommandError>> {
            Box::pin(async { Ok(HostResponse::Completed) })
        }
    }

    fn theme_fixture() -> (Arc<ThemeArgSource>, CommandRegistry) {
        let provider = Arc::new(InMemoryThemesProvider::bundled());
        let source = Arc::new(ThemeArgSource::new(provider));
        let registry = CommandRegistry::new();
        let producer = registry.create_producer(ProducerPrecedence::Application);
        producer
            .replace(vec![Registration {
                spec: CommandSpec {
                    name: Arc::from("/theme"),
                    aliases: Vec::new().into(),
                    arguments: CommandArguments::Positional(Arc::from([
                        makima_commands::PositionalArgument::optional(
                            "theme",
                            makima_commands::ArgumentKind::String,
                        )
                        .with_completion(makima_commands::CompletionPolicy::Replace),
                    ])),
                    docs: CommandDocs {
                        summary: Arc::from("test"),
                        argument_hint: None,
                    },
                    required_capabilities: TargetCapabilities::default(),
                },
                behavior: Arc::new(NoBehavior),
                argument_completions: vec![Some(source.clone())],
            }])
            .unwrap();
        (source, registry)
    }

    fn accepted_preview(
        registry: &CommandRegistry,
        _source: &ThemeArgSource,
        theme: &str,
    ) -> InvocationTargetId {
        let target = registry.bind_target(TargetCapabilities::default(), Arc::new(NoBehavior));
        let command = registry.resolve_for(&target, "/theme").unwrap();
        let session = registry.open_completion(command, target.id()).unwrap();

        let result =
            smol::block_on(session.complete(Arc::from(""), Arc::from(""), 0, Arc::from("insert")));
        let CompletionResult::Items(candidates) = result else {
            panic!("expected completion items");
        };
        let candidate = candidates
            .iter()
            .find(|candidate| candidate.item().insertion.as_ref() == theme)
            .unwrap_or_else(|| panic!("{theme} not in completion items"));
        session.highlight(candidate).unwrap();
        session.accept(candidate.clone()).unwrap();
        target.id()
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
        let registry = CommandRegistry::new();
        let producer = registry.create_producer(ProducerPrecedence::Application);
        let definition = makima_commands::BUILTIN_COMMANDS
            .iter()
            .find(|definition| definition.id == makima_commands::BuiltinId::Model)
            .unwrap();
        producer
            .replace(vec![Registration {
                spec: definition.spec(),
                behavior: Arc::new(NoBehavior),
                argument_completions: vec![Some(Arc::new(ModelArgSource::new(
                    Arc::new(ArcSwapOption::from(Some(Arc::new(vec![
                        model_id("openai/gpt-5"),
                        model_id(THINKING_ONLY_MODEL),
                    ])))),
                    seeded(
                        &[
                            ("openai/gpt-5", ALL_OPTIONS),
                            (THINKING_ONLY_MODEL, THINKING_ONLY),
                        ],
                        &[],
                    ),
                )))],
            }])
            .unwrap();
        let target = registry.bind_target(TargetCapabilities::ALL, Arc::new(NoBehavior));
        let command = registry.resolve_for(&target, "/model").unwrap();
        let session = registry.open_completion(command, target.id()).unwrap();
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
            Box::pin(std::future::pending())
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

    fn model_source_with_pinned_target(
        registry: &CommandRegistry,
        target_id: InvocationTargetId,
    ) -> Arc<ModelArgSource> {
        let manager = AgentManagerHandle::new(Default::default()).unwrap();
        let root =
            smol::block_on(manager.create_root(Vec::new(), None, Box::new(IdleBackend))).unwrap();
        let mut template = makima_agent::tools::cli_tool_ctx(std::env::current_dir().unwrap());
        template.model_policy = Arc::new(
            makima_domain::ModelPolicy::new(
                &["openai/gpt-5".into(), THINKING_ONLY_MODEL.into()],
                &[],
            )
            .unwrap(),
        );
        let pinned = PinnedCommandTarget::pin(TrustedTarget {
            target: root,
            template,
        })
        .unwrap();
        let admissions: Arc<Mutex<HashMap<InvocationTargetId, PinnedCommandTarget>>> =
            Arc::new(Mutex::new(HashMap::from([(target_id, pinned)])));
        let _ = registry;
        Arc::new(
            ModelArgSource::new(
                Arc::new(ArcSwapOption::from(Some(Arc::new(vec![
                    model_id("openai/gpt-5"),
                    model_id(THINKING_ONLY_MODEL),
                    model_id("disallowed/model"),
                ])))),
                seeded(
                    &[
                        ("openai/gpt-5", ALL_OPTIONS),
                        (THINKING_ONLY_MODEL, THINKING_ONLY),
                    ],
                    &[],
                ),
            )
            .with_targets(admissions),
        )
    }

    fn complete_insertions(
        session: &makima_commands::CompletionSession,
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

    fn pickmodel_session(variadic: bool) -> makima_commands::CompletionSession {
        let registry = CommandRegistry::new();
        let producer = registry.create_producer(ProducerPrecedence::Application);
        let target = registry.bind_target(TargetCapabilities::ALL, Arc::new(NoBehavior));
        let source = model_source_with_pinned_target(&registry, target.id());
        let mut model_arg = PositionalArgument::optional("model", ArgumentKind::Model);
        model_arg.variadic = variadic;
        producer
            .replace(vec![Registration {
                spec: CommandSpec {
                    name: Arc::from("/pickmodel"),
                    aliases: Vec::new().into(),
                    arguments: CommandArguments::Positional(Arc::from([model_arg])),
                    docs: CommandDocs {
                        summary: Arc::from("pick a model"),
                        argument_hint: None,
                    },
                    required_capabilities: TargetCapabilities::default(),
                },
                behavior: Arc::new(NoBehavior),
                argument_completions: vec![None],
            }])
            .unwrap();
        let command = registry.resolve_for(&target, "/pickmodel").unwrap();
        let defaults = CompletionProviders::default().with(
            CompletionKind::Model,
            source as Arc<dyn makima_commands::CommandCompletion>,
        );
        registry
            .open_completion_with_defaults(command, target.id(), defaults, Arc::from(""))
            .unwrap()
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
        // (a) builtin /model via its CompletionKey path
        let registry_a = CommandRegistry::new();
        let producer_a = registry_a.create_producer(ProducerPrecedence::Application);
        let definition = makima_commands::BUILTIN_COMMANDS
            .iter()
            .find(|definition| definition.id == makima_commands::BuiltinId::Model)
            .unwrap();
        let target_a = registry_a.bind_target(TargetCapabilities::ALL, Arc::new(NoBehavior));
        let source_a = model_source_with_pinned_target(&registry_a, target_a.id());
        producer_a
            .replace(vec![Registration {
                spec: definition.spec(),
                behavior: Arc::new(NoBehavior),
                argument_completions: vec![Some(source_a)],
            }])
            .unwrap();
        let command_a = registry_a.resolve_for(&target_a, "/model").unwrap();
        let session_a = registry_a
            .open_completion(command_a, target_a.id())
            .unwrap();

        // (b) application command with a Model-kind arg + kind default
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
            assert_eq!(a, b, "builtin vs kind-default mismatch for {arguments:?}");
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
        let registry = CommandRegistry::new();
        let producer = registry.create_producer(ProducerPrecedence::Application);
        let target = registry.bind_target(TargetCapabilities::ALL, Arc::new(NoBehavior));
        let source = model_source_with_pinned_target(&registry, target.id());
        producer
            .replace(vec![Registration {
                spec: CommandSpec {
                    name: Arc::from("/pick"),
                    aliases: Vec::new().into(),
                    arguments: CommandArguments::Positional(Arc::from([
                        PositionalArgument::required("first", ArgumentKind::String),
                        PositionalArgument::required("second", ArgumentKind::String),
                        PositionalArgument::required("model", ArgumentKind::Model),
                    ])),
                    docs: CommandDocs {
                        summary: Arc::from("pick"),
                        argument_hint: None,
                    },
                    required_capabilities: TargetCapabilities::default(),
                },
                behavior: Arc::new(NoBehavior),
                argument_completions: vec![None, None, None],
            }])
            .unwrap();
        let command = registry.resolve_for(&target, "/pick").unwrap();
        let defaults = CompletionProviders::default().with(
            CompletionKind::Model,
            source as Arc<dyn makima_commands::CommandCompletion>,
        );
        let session = registry
            .open_completion_with_defaults(command, target.id(), defaults, Arc::from(""))
            .unwrap();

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

    const BASE_THEME: &str = "dracula";
    const SELECTED_THEME: &str = "tokyonight";

    #[test]
    fn bare_theme_invocation_reverts_stale_accepted_preview() {
        let (source, registry) = theme_fixture();
        source.provider.select(BASE_THEME);
        let target = accepted_preview(&registry, &source, SELECTED_THEME);

        // Opening the picker (empty arguments) must not commit the abandoned
        // selection.
        source.finish(target, false);
        assert_eq!(source.provider.current_theme_name(), BASE_THEME);
    }

    #[test]
    fn executing_a_selection_commits_its_preview() {
        let (source, registry) = theme_fixture();
        source.provider.select(BASE_THEME);
        let target = accepted_preview(&registry, &source, SELECTED_THEME);

        source.finish(target, true);
        assert_eq!(source.provider.current_theme_name(), SELECTED_THEME);
    }

    struct FixtureResolver {
        reads: std::sync::Mutex<Vec<PathBuf>>,
        entries: Vec<FileCandidate>,
    }

    impl FileResolver for FixtureResolver {
        fn read_dir(&self, path: &Path) -> std::io::Result<Vec<FileCandidate>> {
            self.reads.lock().unwrap().push(path.to_path_buf());
            Ok(self.entries.clone())
        }
    }

    fn fixture_source(
        entries: Vec<FileCandidate>,
        home: Option<PathBuf>,
    ) -> (Arc<FixtureResolver>, PathArgSource) {
        let resolver = Arc::new(FixtureResolver {
            reads: std::sync::Mutex::new(Vec::new()),
            entries,
        });
        let source = PathArgSource::with_discovery(PathDiscovery::with_resolver(
            Arc::clone(&resolver) as Arc<dyn FileResolver>,
            home,
        ));
        (resolver, source)
    }

    fn file(name: &str) -> FileCandidate {
        FileCandidate {
            path: name.into(),
            is_directory: false,
        }
    }

    fn directory(name: &str) -> FileCandidate {
        FileCandidate {
            path: name.into(),
            is_directory: true,
        }
    }

    fn session_fixture(
        source: Arc<PathArgSource>,
        cwd: &str,
        kind: makima_commands::ArgumentKind,
    ) -> makima_commands::CompletionSession {
        let registry = CommandRegistry::new();
        let producer = registry.create_producer(ProducerPrecedence::Application);
        producer
            .replace(vec![Registration {
                spec: CommandSpec {
                    name: Arc::from("/cd"),
                    aliases: Vec::new().into(),
                    arguments: makima_commands::CommandArguments::Positional(Arc::from([
                        makima_commands::PositionalArgument::optional("path", kind),
                    ])),
                    docs: CommandDocs {
                        summary: Arc::from("Change working directory."),
                        argument_hint: None,
                    },
                    required_capabilities: TargetCapabilities::default(),
                },
                behavior: Arc::new(NoBehavior),
                argument_completions: vec![None],
            }])
            .unwrap();
        let target = registry.bind_target(TargetCapabilities::default(), Arc::new(NoBehavior));
        let command = registry.resolve_for(&target, "/cd").unwrap();
        let defaults = makima_commands::CompletionProviders::default()
            .with(
                makima_commands::CompletionKind::Directory,
                Arc::clone(&source) as Arc<dyn makima_commands::CommandCompletion>,
            )
            .with(
                makima_commands::CompletionKind::File,
                source as Arc<dyn makima_commands::CommandCompletion>,
            );
        registry
            .open_completion_with_defaults(command, target.id(), defaults, Arc::from(cwd))
            .unwrap()
    }

    fn candidates(
        session: &makima_commands::CompletionSession,
        argument: &str,
    ) -> Vec<CompletionItem> {
        match smol::block_on(session.complete(
            Arc::from(argument),
            Arc::from(argument),
            0,
            Arc::from("default"),
        )) {
            makima_commands::CompletionResult::Items(items) => items
                .into_iter()
                .map(|candidate| candidate.item().clone())
                .collect(),
            other => panic!("unexpected completion result: {other:?}"),
        }
    }

    #[test]
    fn typed_path_prefix_filters_relative_and_marks_directories() {
        let tmp = Arc::new(tempfile::tempdir().unwrap());
        let cwd = tmp.path().to_string_lossy().to_string();
        std::fs::create_dir_all(tmp.path().join("release apple")).unwrap();
        std::fs::write(tmp.path().join("release.txt"), b"x").unwrap();
        let source = Arc::new(PathArgSource::new(None));
        let session = session_fixture(source, &cwd, makima_commands::ArgumentKind::Directory);

        let mut items = candidates(&session, "./release ");
        let names: Vec<&str> = items
            .iter_mut()
            .map(|item| item.insertion.as_ref())
            .collect();
        assert!(names.contains(&"./release apple/"));
        assert!(!names.contains(&"./release.txt"));
    }

    #[cfg(unix)]
    #[test]
    fn typed_file_with_trailing_backslash_has_terminal_navigation() {
        let (resolver, source) = fixture_source(vec![file("report\\")], None);
        let session = session_fixture(
            source.into(),
            "/workspace/project",
            makima_commands::ArgumentKind::File,
        );

        let result = smol::block_on(session.complete(
            Arc::from("report"),
            Arc::from("report"),
            0,
            Arc::from("default"),
        ));
        let makima_commands::CompletionResult::Items(items) = result else {
            panic!("unexpected completion result: {result:?}");
        };
        assert_eq!(items.len(), 1);
        assert_eq!(
            resolver.reads.lock().unwrap().as_slice(),
            &[PathBuf::from("/workspace/project")]
        );
        assert_eq!(items[0].item().insertion.as_ref(), "report\\");
        assert_eq!(items[0].navigation(), CompletionItemNavigation::Terminal);
    }

    #[test]
    fn typed_path_uses_shared_resolver_and_excludes_files_for_directories() {
        let cwd = PathBuf::from("/workspace/project");
        let (resolver, source) = fixture_source(
            vec![
                file("alpha.txt"),
                file("archive"),
                directory("archive"),
                directory("beta"),
            ],
            None,
        );
        let session = session_fixture(
            source.into(),
            "/workspace/project",
            makima_commands::ArgumentKind::Directory,
        );

        let mut items = candidates(&session, "ar");
        let names: Vec<&str> = items
            .iter_mut()
            .map(|item| item.insertion.as_ref())
            .collect();
        assert_eq!(names, vec!["archive/"]);
        assert_eq!(resolver.reads.lock().unwrap().as_slice(), &[cwd]);

        let _ = candidates(&session, "other");
        assert!(resolver.reads.lock().unwrap().len() == 2);
    }

    #[test]
    fn typed_path_home_and_absolute_namespaces_use_shared_resolution() {
        let home = PathBuf::from("/home/tester");
        let resolver = Arc::new(FixtureResolver {
            reads: std::sync::Mutex::new(Vec::new()),
            entries: vec![file("notes.txt")],
        });
        let source = Arc::new(PathArgSource::with_discovery(PathDiscovery::with_resolver(
            Arc::clone(&resolver) as Arc<dyn FileResolver>,
            Some(home.clone()),
        )));

        let items = source
            .typed_items("/workspace/project", "~/not", false)
            .expect("home discovery must not fail");
        assert_eq!(
            items[0].0, "~/notes.txt",
            "tilde namespace must be preserved"
        );
        assert_eq!(resolver.reads.lock().unwrap().as_slice(), &[home]);

        let items = source
            .typed_items("/workspace/project", "/tmp/not", false)
            .expect("absolute discovery must not fail");
        assert_eq!(items[0].0, "/tmp/notes.txt");
        assert_eq!(
            resolver.reads.lock().unwrap().last().unwrap(),
            &PathBuf::from("/tmp")
        );
    }

    #[test]
    fn typed_path_provider_stops_at_materialization_limit() {
        let entries = (0..MAX_COMPLETION_CANDIDATES + 100)
            .map(|index| directory(&format!("entry-{index}")))
            .collect();
        let (_resolver, source) = fixture_source(entries, None);
        let session = session_fixture(
            source.into(),
            "/workspace/project",
            makima_commands::ArgumentKind::Directory,
        );

        let items = candidates(&session, "");

        assert_eq!(items.len(), MAX_COMPLETION_CANDIDATES);
    }

    struct GatedResolver {
        visited: AtomicUsize,
        reached_batch: mpsc::SyncSender<()>,
        release: Mutex<mpsc::Receiver<()>>,
        directories: bool,
    }

    impl FileResolver for GatedResolver {
        fn read_dir(&self, _path: &Path) -> std::io::Result<Vec<FileCandidate>> {
            unreachable!()
        }

        fn visit_dir(
            &self,
            _path: &Path,
            visitor: &mut dyn FnMut(FileCandidate) -> bool,
        ) -> std::io::Result<()> {
            for index in 0..MAX_COMPLETION_CANDIDATES {
                if index == PATH_COMPLETION_BATCH_SIZE {
                    self.reached_batch.send(()).unwrap();
                    self.release.lock().unwrap().recv().unwrap();
                }
                self.visited.fetch_add(1, Ordering::Relaxed);
                let candidate = if self.directories {
                    directory(&format!("entry-{index}"))
                } else {
                    file(&format!("entry-{index}"))
                };
                if !visitor(candidate) {
                    break;
                }
            }
            Ok(())
        }
    }

    #[test_case("", true, true; "matching_entries")]
    #[test_case("no-match", true, false; "nonmatching_prefix")]
    #[test_case("", false, false; "directory_only_rejects_files")]
    fn typed_path_stops_after_cancellation(query: &str, directories: bool, expects_snapshot: bool) {
        let (reached_tx, reached_rx) = mpsc::sync_channel(1);
        let (release_tx, release_rx) = mpsc::sync_channel(1);
        let resolver = Arc::new(GatedResolver {
            visited: AtomicUsize::new(0),
            reached_batch: reached_tx,
            release: Mutex::new(release_rx),
            directories,
        });
        let source = Arc::new(PathArgSource::with_discovery(PathDiscovery::with_resolver(
            Arc::clone(&resolver) as Arc<dyn FileResolver>,
            None,
        )));
        let session = session_fixture(
            source,
            "/workspace/project",
            makima_commands::ArgumentKind::Directory,
        );
        let (snapshots_tx, snapshots_rx) = mpsc::channel();
        let query: Arc<str> = Arc::from(query);
        let worker = {
            let session = session.clone();
            thread::spawn(move || {
                smol::block_on(session.complete_input_with_sink(
                    CompletionInput {
                        arguments: Arc::clone(&query),
                        argument: query,
                        argument_index: 0,
                        argument_range: Some(0..0),
                        mode: Arc::from("default"),
                    },
                    Some(CompletionSnapshotSink::new(move |snapshot| {
                        snapshots_tx.send(snapshot).unwrap();
                    })),
                ))
            })
        };

        reached_rx.recv().unwrap();
        if expects_snapshot {
            let first = snapshots_rx.recv().unwrap();
            assert_eq!(first.candidates.len(), PATH_COMPLETION_BATCH_SIZE);
        } else {
            assert!(snapshots_rx.try_recv().is_err());
        }
        session.cancel().unwrap();
        release_tx.send(()).unwrap();

        assert!(matches!(
            worker.join().unwrap(),
            CompletionResult::Cancelled
        ));
        assert_eq!(
            resolver.visited.load(Ordering::Relaxed),
            PATH_COMPLETION_BATCH_SIZE + 1
        );
    }

    #[test]
    fn cancelled_typed_path_request_returns_empty_without_io() {
        let (resolver, source) = fixture_source(vec![file("alpha.txt")], None);
        let session = session_fixture(
            source.into(),
            "/workspace/project",
            makima_commands::ArgumentKind::Directory,
        );
        session.cancel().unwrap();

        let result = smol::block_on(session.complete(
            Arc::from("al"),
            Arc::from("al"),
            0,
            Arc::from("default"),
        ));
        assert!(matches!(
            result,
            makima_commands::CompletionResult::Cancelled | makima_commands::CompletionResult::Stale
        ));
        assert!(resolver.reads.lock().unwrap().is_empty());
    }
}
