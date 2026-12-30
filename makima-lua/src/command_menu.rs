//! The commands as a frontend reads them.

use std::sync::Arc;

use makima_commands::{CommandMenu, CommandRegistry};

use crate::published::Published;

#[derive(Clone)]
pub struct CommandMenuReader(pub(crate) MenuSource);

#[derive(Clone)]
pub(crate) enum MenuSource {
    Registry(CommandRegistry),
    /// What a worker sent.
    Sent(Arc<Published<CommandMenu>>),
}

impl CommandMenuReader {
    pub fn empty() -> Self {
        Self(MenuSource::Sent(Arc::default()))
    }

    /// Always shows {registry} as it is now.
    pub fn of(registry: CommandRegistry) -> Self {
        Self(MenuSource::Registry(registry))
    }

    pub fn load(&self) -> Arc<CommandMenu> {
        match &self.0 {
            MenuSource::Registry(registry) => Arc::new(registry.menu()),
            MenuSource::Sent(menu) => menu.load_full(),
        }
    }
}
