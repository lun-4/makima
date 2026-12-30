//! The commands as a frontend lists them, without what runs them.

use std::sync::Arc;

use crate::arguments::CommandArguments;
use crate::dispatch::{ParsedInput, ResolvedCommand};
use crate::registry::normalize;
use crate::spec::CompletionKey;

/// One spelling that runs a command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MenuCommand {
    pub name: Arc<str>,
    /// Differs from the name for an alias.
    pub canonical: Arc<str>,
    pub summary: Arc<str>,
    pub argument_hint: Option<Arc<str>>,
    pub arguments: CommandArguments,
    /// What the frontend completes the arguments with itself.
    pub frontend_completion: Option<CompletionKey>,
    /// See [`CommandBehavior::wakes_agent`](crate::CommandBehavior::wakes_agent).
    pub wakes_agent: bool,
}

impl From<&ResolvedCommand> for MenuCommand {
    fn from(command: &ResolvedCommand) -> Self {
        let spec = command.spec();
        Self {
            wakes_agent: command.behavior().wakes_agent(),
            name: Arc::from(command.invoked_name()),
            canonical: Arc::clone(&spec.name),
            summary: Arc::clone(&spec.docs.summary),
            argument_hint: spec.argument_hint(),
            arguments: spec.arguments.clone(),
            frontend_completion: command
                .argument_completions()
                .iter()
                .flatten()
                .find_map(|completion| completion.frontend()),
        }
    }
}

/// Every spelling once, in the order a frontend shows them.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CommandMenu {
    pub commands: Vec<MenuCommand>,
}

impl CommandMenu {
    pub fn resolve(&self, spelling: &str) -> Option<&MenuCommand> {
        let spelling = normalize(spelling);
        self.commands
            .iter()
            .find(|command| normalize(&command.name) == spelling)
    }

    /// The command that {input} runs, and its arguments.
    pub fn resolve_input<'a>(&self, input: &'a str) -> Option<(&MenuCommand, &'a str)> {
        let parsed = ParsedInput::parse(input)?;
        Some((self.resolve(parsed.name)?, parsed.arguments))
    }
}
