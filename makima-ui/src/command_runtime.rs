use std::sync::Arc;

#[cfg(test)]
use makima_commands::{CommandRegistry, TargetHandle};
use makima_lua::CommandMenuReader;
#[cfg(test)]
use makima_lua::session_commands::PreparedCommands;

use crate::components::arg_completion::ThemeCompletion;
#[cfg(test)]
use crate::components::arg_completion::test_support::RegistryCompleter;
use crate::components::command::CommandPalette;

pub(crate) const CLOSED_TARGET_ERR: &str = "the selected agent has closed; switch to a live chat";

pub(crate) struct CommandRuntime {
    menu: CommandMenuReader,
    themes: Arc<ThemeCompletion>,
    #[cfg(test)]
    pub registry: CommandRegistry,
    #[cfg(test)]
    _standard: Option<makima_agent::command::StandardCommands>,
}

impl CommandRuntime {
    pub fn new(menu: CommandMenuReader, themes: Arc<ThemeCompletion>) -> Self {
        Self {
            menu,
            themes,
            #[cfg(test)]
            registry: CommandRegistry::new(),
            #[cfg(test)]
            _standard: None,
        }
    }

    /// Reads {registry} in place, after the standard commands went in.
    #[cfg(test)]
    pub(crate) fn with_standard(
        custom: &[makima_agent::command::CustomCommand],
        registry: CommandRegistry,
        themes: Arc<dyn crate::theme::ThemesProvider>,
    ) -> Self {
        let standard = makima_agent::command::StandardCommands::register(&registry, custom);
        let menu = CommandMenuReader::of(registry.clone());
        Self {
            _standard: Some(standard.unwrap()),
            registry,
            ..Self::new(menu, Arc::new(ThemeCompletion::new(themes)))
        }
    }

    /// Completes paths and plugin arguments without a session.
    #[cfg(test)]
    pub(crate) fn completer(&self, target: &TargetHandle, cwd: &str) -> RegistryCompleter {
        use makima_commands::{CompletionKind, CompletionProviders};
        let paths = Arc::new(makima_lua::path_completion::PathArgSource::new(
            makima_storage::paths::home(),
        ));
        let defaults = CompletionProviders::default()
            .with(CompletionKind::File, Arc::clone(&paths) as Arc<_>)
            .with(CompletionKind::Directory, paths);
        RegistryCompleter::new(self.registry.clone(), target.clone(), defaults, cwd.into())
    }

    pub(crate) fn palette(&self) -> CommandPalette {
        CommandPalette::new(self.menu.clone(), Arc::clone(&self.themes))
    }

    /// A target for a palette without a session, whose commands go nowhere.
    #[cfg(test)]
    pub(crate) fn bind_target(&self) -> TargetHandle {
        self.registry
            .bind_target(makima_commands::TargetCapabilities::ALL, Arc::new(NoHost))
    }

    #[cfg(test)]
    pub(crate) fn prepare_target(&self) -> PreparedCommands {
        PreparedCommands::new(self.registry.clone())
    }
}

#[cfg(test)]
struct NoHost;

#[cfg(test)]
impl makima_commands::CommandHost for NoHost {
    fn request(
        &self,
        _: makima_commands::HostRequest,
    ) -> makima_commands::CommandFuture<
        Result<makima_commands::HostResponse, makima_commands::CommandError>,
    > {
        Box::pin(async { Err(makima_commands::CommandError::StaleTarget) })
    }
}
