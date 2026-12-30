//! The command menu and argument candidates.

use makima_commands::{
    ArgumentKind, CommandArguments, CommandMenu, CompletionCandidate, CompletionItemNavigation,
    CompletionKey, CompletionPolicy, MenuCommand, PositionalArgument,
};
use makima_protocol::command::{
    self as wire, ArgumentInfo, ClientCompletion, CommandInfo, CommandList, CompletionItem,
};

pub(in crate::wire) fn wire_menu(menu: &CommandMenu) -> CommandList {
    CommandList {
        commands: menu.commands.iter().map(wire_command).collect(),
    }
}

pub(in crate::wire) fn menu(list: CommandList) -> CommandMenu {
    CommandMenu {
        commands: list.commands.into_iter().map(menu_command).collect(),
    }
}

fn wire_command(command: &MenuCommand) -> CommandInfo {
    let MenuCommand {
        name,
        canonical,
        summary,
        argument_hint,
        arguments,
        frontend_completion,
        wakes_agent,
    } = command;
    CommandInfo {
        name: name.to_string(),
        alias_of: (name != canonical).then(|| canonical.to_string()),
        description: summary.to_string(),
        argument_hint: argument_hint.as_deref().map(str::to_owned),
        arguments: match arguments {
            CommandArguments::Positional(arguments) => wire::CommandArguments::Positional {
                arguments: arguments.iter().map(wire_argument).collect(),
            },
            CommandArguments::Raw { required, name } => wire::CommandArguments::Raw {
                required: *required,
                name: name.as_deref().map(str::to_owned),
            },
        },
        client_completion: frontend_completion.map(|key| match key {
            CompletionKey::Theme => ClientCompletion::Themes,
        }),
        wakes_agent: *wakes_agent,
    }
}

fn menu_command(command: CommandInfo) -> MenuCommand {
    let CommandInfo {
        name,
        alias_of,
        description,
        argument_hint,
        arguments,
        client_completion,
        wakes_agent,
    } = command;
    MenuCommand {
        canonical: alias_of.unwrap_or_else(|| name.clone()).into(),
        name: name.into(),
        summary: description.into(),
        argument_hint: argument_hint.map(Into::into),
        arguments: match arguments {
            wire::CommandArguments::Positional { arguments } => {
                CommandArguments::Positional(arguments.into_iter().map(argument).collect())
            }
            wire::CommandArguments::Raw { required, name } => CommandArguments::Raw {
                required,
                name: name.map(Into::into),
            },
        },
        frontend_completion: client_completion.map(|completion| match completion {
            ClientCompletion::Themes => CompletionKey::Theme,
        }),
        wakes_agent,
    }
}

fn wire_argument(argument: &PositionalArgument) -> ArgumentInfo {
    let PositionalArgument {
        name,
        kind,
        optional,
        variadic,
        completion,
    } = argument;
    ArgumentInfo {
        name: name.to_string(),
        kind: match kind {
            ArgumentKind::String => wire::ArgumentKind::String,
            ArgumentKind::Integer => wire::ArgumentKind::Integer,
            ArgumentKind::Enum(choices) | ArgumentKind::EnumWithDefault { choices, .. } => {
                wire::ArgumentKind::Enum {
                    choices: choices.iter().map(ToString::to_string).collect(),
                    default: kind.default_value().map(str::to_owned),
                }
            }
            ArgumentKind::File => wire::ArgumentKind::File,
            ArgumentKind::Directory => wire::ArgumentKind::Directory,
            ArgumentKind::Model => wire::ArgumentKind::Model,
        },
        optional: *optional,
        variadic: *variadic,
        completes: *completion != CompletionPolicy::Disabled,
    }
}

fn argument(argument: ArgumentInfo) -> PositionalArgument {
    let ArgumentInfo {
        name,
        kind,
        optional,
        variadic,
        completes,
    } = argument;
    PositionalArgument {
        name: name.into(),
        kind: match kind {
            wire::ArgumentKind::String => ArgumentKind::String,
            wire::ArgumentKind::Integer => ArgumentKind::Integer,
            wire::ArgumentKind::Enum { choices, default } => {
                let choices = choices.into_iter().map(Into::into).collect();
                match default {
                    Some(default) => ArgumentKind::EnumWithDefault {
                        choices,
                        default: default.into(),
                    },
                    None => ArgumentKind::Enum(choices),
                }
            }
            wire::ArgumentKind::File => ArgumentKind::File,
            wire::ArgumentKind::Directory => ArgumentKind::Directory,
            wire::ArgumentKind::Model => ArgumentKind::Model,
        },
        optional,
        variadic,
        completion: if completes {
            CompletionPolicy::Default
        } else {
            CompletionPolicy::Disabled
        },
    }
}

pub(crate) fn wire_candidate(candidate: &CompletionCandidate) -> CompletionItem {
    let item = candidate.item();
    CompletionItem {
        label: item.label.to_string(),
        insertion: item.insertion.to_string(),
        description: item.description.as_deref().map(str::to_owned),
        descend: candidate.navigation() == CompletionItemNavigation::Directory,
    }
}
