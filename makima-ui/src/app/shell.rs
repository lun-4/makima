use std::collections::{HashMap, HashSet};

use makima_agent::{AgentId, ToolDoneEvent, ToolInput, ToolStartEvent};
use makima_domain::shell::shell_message_start;
use makima_lua::{ShellNews, ShellNewsParams};

use super::App;
use crate::components::{DisplayMessage, DisplayRole};

/// How the client's session names the commands of the user.
pub(crate) const SHELL_ID_PREFIX: &str = "shell-";

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ShellPrefix {
    pub prefix_len: usize,
    pub command: String,
    pub visible: bool,
}

pub(crate) fn parse_shell_prefix(text: &str) -> Option<ShellPrefix> {
    let (sigil_len, visible) = if text.starts_with("!!") {
        (2, false)
    } else if text.starts_with('!') {
        (1, true)
    } else {
        return None;
    };
    let rest = &text[sigil_len..];
    let prefix_len = if rest.starts_with(' ') {
        sigil_len + 1
    } else {
        sigil_len
    };
    let command = rest.trim();
    if command.is_empty() {
        return None;
    }
    Some(ShellPrefix {
        prefix_len,
        command: command.to_owned(),
        visible,
    })
}

pub(crate) enum ShellEvent {
    Start {
        id: String,
        command: String,
    },
    Output {
        id: String,
        content: String,
    },
    Done {
        id: String,
        output: String,
        is_error: bool,
    },
}

impl From<ShellNewsParams> for ShellEvent {
    fn from(params: ShellNewsParams) -> Self {
        let ShellNewsParams {
            session_id: _,
            id,
            news,
        } = params;
        match news {
            ShellNews::Output { content } => Self::Output { id, content },
            ShellNews::Done { output, is_error } => Self::Done {
                id,
                output,
                is_error,
            },
        }
    }
}

#[derive(Default)]
pub(crate) struct ShellState {
    targets: HashMap<String, AgentId>,
    active_ids: HashSet<String>,
}

impl ShellState {
    pub(crate) fn begins(&mut self, id: String, target: AgentId) {
        self.active_ids.insert(id.clone());
        self.targets.insert(id, target);
    }

    pub fn active_ids(&self) -> &HashSet<String> {
        &self.active_ids
    }

    pub fn release_id(&mut self, id: &str) {
        self.active_ids.remove(id);
        self.targets.remove(id);
    }
}

/// Adds the `!` rows among {shown} to the {reloaded} ones. The history does not
/// have them, only the message a `!` command leaves for the next prompt, and
/// a row takes the place of that. The other rows keep their place behind the
/// rows that are still there and any answer that came back, unless the prompt
/// they came before is gone.
pub(super) fn keep_shell_rows(
    shown: &[DisplayMessage],
    reloaded: Vec<DisplayMessage>,
) -> Vec<DisplayMessage> {
    if !shown.iter().any(is_shell_row) {
        return reloaded;
    }
    let mut next = 0;
    let places: Vec<Option<usize>> = shown
        .iter()
        .map(|row| {
            let found = next
                + reloaded[next..]
                    .iter()
                    .position(|other| is_same_row(row, other))?;
            next = found + 1;
            Some(found)
        })
        .collect();
    let is_shell = |index: usize| places[index].is_none() && is_shell_row(&shown[index]);
    let mut prompt_stays = vec![true; shown.len() + 1];
    for (index, row) in shown.iter().enumerate().rev() {
        prompt_stays[index] = if row.role == DisplayRole::User && !is_shell(index) {
            places[index].is_some()
        } else {
            prompt_stays[index + 1]
        };
    }

    let mut returned: Vec<bool> = reloaded
        .iter()
        .map(|row| row.role != DisplayRole::User)
        .collect();
    for place in places.iter().flatten() {
        returned[*place] = false;
    }
    let mut reloaded: Vec<Option<DisplayMessage>> = reloaded.into_iter().map(Some).collect();
    let mut kept: Vec<(usize, &DisplayMessage)> = Vec::new();
    let mut place = 0;
    let mut replaces_message = false;
    for (index, row) in shown.iter().enumerate() {
        if !is_shell(index) {
            place = places[index].map_or(place, |found| found + 1);
            continue;
        }
        if let Some(prefix) = shell_prompt(row) {
            let start = shell_message_start(&prefix.command);
            let message = reloaded[place..].iter().position(|row| {
                row.as_ref().is_some_and(|row| {
                    row.role == DisplayRole::User && row.text.starts_with(&start)
                })
            });
            replaces_message = prefix.visible && message.is_some();
            if let Some(message) = message.filter(|_| replaces_message) {
                place += message;
                reloaded[place] = None;
            }
        }
        if replaces_message {
            kept.push((place, row));
        } else if prompt_stays[index] {
            let after = returned[place..].iter().take_while(|row| **row).count();
            kept.push((place + after, row));
        }
    }
    kept.sort_by_key(|(place, _)| *place);

    let mut kept = kept.into_iter().peekable();
    let mut rows = Vec::new();
    for (index, row) in reloaded.into_iter().chain([None]).enumerate() {
        while let Some((_, shell)) = kept.next_if(|(place, _)| *place == index) {
            rows.push(shell.clone());
        }
        rows.extend(row);
    }
    rows
}

fn shell_prompt(row: &DisplayMessage) -> Option<ShellPrefix> {
    (row.role == DisplayRole::User)
        .then(|| parse_shell_prefix(&row.text))
        .flatten()
}

pub(super) fn is_shell_row(row: &DisplayMessage) -> bool {
    match &row.role {
        DisplayRole::Tool(tool) => tool.id.starts_with(SHELL_ID_PREFIX),
        _ => shell_prompt(row).is_some(),
    }
}

fn is_same_row(row: &DisplayMessage, other: &DisplayMessage) -> bool {
    match (&row.role, &other.role) {
        (DisplayRole::Tool(tool), DisplayRole::Tool(other)) => tool.id == other.id,
        (role, other_role) => role == other_role && row.text.trim() == other.text.trim(),
    }
}

impl App {
    /// The worker runs {command} beside {agent}.
    pub(super) fn show_shell_command(
        &mut self,
        agent: AgentId,
        id: String,
        command: String,
        is_visible: bool,
    ) {
        let sigil = if is_visible { "!" } else { "!!" };
        if let Some(chat) = self.chat_of(agent) {
            self.chats[chat].settle_sent();
            self.chats[chat].show_user_message(format!("{sigil} {command}"), Vec::new());
        }
        self.shell.begins(id.clone(), agent);
        self.handle_shell_event(ShellEvent::Start { id, command });
    }

    pub(crate) fn handle_shell_event(&mut self, event: ShellEvent) {
        let id = match &event {
            ShellEvent::Start { id, .. }
            | ShellEvent::Output { id, .. }
            | ShellEvent::Done { id, .. } => id,
        };
        let Some(target) = self.shell.targets.get(id).copied() else {
            return;
        };
        if matches!(event, ShellEvent::Done { .. }) {
            self.shell.release_id(id);
        }
        let Some(chat_idx) = self
            .chats
            .iter()
            .position(|chat| chat.agent_id == Some(target))
        else {
            return;
        };
        match event {
            ShellEvent::Start { id, command } => {
                self.chats[chat_idx].shell_tool_start(ToolStartEvent {
                    call: id.into(),
                    tool: "bash".into(),
                    summary: command.clone(),
                    annotation: None,
                    input: Some(ToolInput::Code {
                        language: "bash".into(),
                        code: command,
                    }),
                    raw_input: None,
                    output: None,
                    render_header: None,
                    children: None,
                });
            }
            ShellEvent::Output { id, content } => {
                self.chats[chat_idx].shell_tool_output(&id, &content);
            }
            ShellEvent::Done {
                id,
                output,
                is_error,
            } => {
                self.chats[chat_idx].shell_tool_done(ToolDoneEvent {
                    is_error,
                    ..ToolDoneEvent::failed(id, "bash", output)
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::{SHELL_ID_PREFIX, ShellPrefix, keep_shell_rows, parse_shell_prefix};
    use crate::components::{DisplayMessage, DisplayRole, ToolRole, ToolStatus};
    use makima_domain::shell::shell_message_start;
    use test_case::test_case;

    const FIRST: &str = "first prompt";
    const ANSWER: &str = "=answer";
    const SECOND: &str = "second prompt";
    const LS: &str = "! ls";
    const RAN_LS: &str = "#shell-1";
    const LS_MESSAGE: &str = "I ran: $ ls\n\nOutput:\nREADME.md";
    const HIDDEN: &str = "!! pwd";
    const RAN_HIDDEN: &str = "#shell-2";

    /// `=` starts an answer, `#` the id of a tool call, and anything else is
    /// what the user typed.
    fn rows(texts: &[&str]) -> Vec<DisplayMessage> {
        texts
            .iter()
            .map(|text| {
                let role = match text.as_bytes()[0] {
                    b'=' => DisplayRole::Assistant,
                    b'#' => DisplayRole::Tool(Box::new(ToolRole {
                        id: text[1..].into(),
                        status: ToolStatus::Success,
                        name: Arc::from("bash"),
                    })),
                    _ => DisplayRole::User,
                };
                DisplayMessage::new(role, (*text).into())
            })
            .collect()
    }

    #[test_case(&[FIRST, ANSWER], &[FIRST], &[FIRST] ; "no_shell_row")]
    #[test_case(&[FIRST, ANSWER, LS, RAN_LS], &[FIRST], &[FIRST, LS, RAN_LS] ; "after_a_dropped_answer")]
    #[test_case(&[FIRST, ANSWER, LS, RAN_LS], &[FIRST, ANSWER], &[FIRST, ANSWER, LS, RAN_LS] ; "after_a_kept_answer")]
    #[test_case(&[FIRST, LS, RAN_LS, ANSWER], &[FIRST, ANSWER], &[FIRST, LS, RAN_LS, ANSWER] ; "during_an_answer")]
    #[test_case(&[FIRST, LS, RAN_LS], &[FIRST, ANSWER], &[FIRST, ANSWER, LS, RAN_LS] ; "after_an_answer_that_came_back")]
    #[test_case(&[LS, RAN_LS, FIRST, ANSWER], &[LS_MESSAGE, FIRST], &[LS, RAN_LS, FIRST] ; "replaces_its_message")]
    #[test_case(&[LS, RAN_LS, HIDDEN, RAN_HIDDEN, FIRST], &[LS_MESSAGE, FIRST], &[LS, RAN_LS, HIDDEN, RAN_HIDDEN, FIRST] ; "several_before_a_prompt")]
    #[test_case(&[FIRST, ANSWER, LS, RAN_LS, HIDDEN, RAN_HIDDEN, SECOND], &[FIRST, ANSWER], &[FIRST, ANSWER] ; "gone_with_its_prompt")]
    #[test_case(&[FIRST, ANSWER, LS, RAN_LS, SECOND], &[FIRST, ANSWER, LS_MESSAGE], &[FIRST, ANSWER, LS, RAN_LS] ; "its_message_outlives_the_prompt")]
    #[test_case(&[LS_MESSAGE, FIRST, LS, RAN_LS], &[LS_MESSAGE, FIRST], &[LS_MESSAGE, FIRST, LS, RAN_LS] ; "same_command_from_before_a_restart")]
    #[test_case(&[LS, ANSWER], &[LS, ANSWER], &[LS, ANSWER] ; "prompt_of_another_client")]
    fn shell_rows_keep_their_place(shown: &[&str], reloaded: &[&str], expected: &[&str]) {
        assert!(LS_MESSAGE.starts_with(&shell_message_start("ls")));
        assert!(RAN_LS[1..].starts_with(SHELL_ID_PREFIX));
        let merged = keep_shell_rows(&rows(shown), rows(reloaded));
        let texts: Vec<_> = merged.iter().map(|row| row.text.as_str()).collect();
        assert_eq!(texts, expected);
    }

    #[test_case("! ls",                     Some(ShellPrefix { prefix_len: 2, command: "ls".into(), visible: true })           ; "simple_visible")]
    #[test_case("!! ls",                    Some(ShellPrefix { prefix_len: 3, command: "ls".into(), visible: false })          ; "simple_anonymous")]
    #[test_case("! cargo test --release",   Some(ShellPrefix { prefix_len: 2, command: "cargo test --release".into(), visible: true })  ; "multi_word_command")]
    #[test_case("!! cargo build",           Some(ShellPrefix { prefix_len: 3, command: "cargo build".into(), visible: false }) ; "multi_word_anonymous")]
    #[test_case("! ",                       None                        ; "bang_space_only")]
    #[test_case("!",                        None                        ; "bang_alone")]
    #[test_case("!!",                       None                        ; "double_bang_alone")]
    #[test_case("!! ",                      None                        ; "double_bang_space_only")]
    #[test_case("hello ! world",            None                        ; "bang_mid_string")]
    #[test_case(" ! ls",                    None                        ; "leading_space")]
    #[test_case("!echo hi",                 Some(ShellPrefix { prefix_len: 1, command: "echo hi".into(), visible: true })      ; "no_space_after_bang")]
    #[test_case("!!echo hi",                Some(ShellPrefix { prefix_len: 2, command: "echo hi".into(), visible: false })     ; "no_space_after_double_bang")]
    #[test_case("!  ls",                    Some(ShellPrefix { prefix_len: 2, command: "ls".into(), visible: true })           ; "extra_spaces_trimmed")]
    fn parse_shell_prefix_cases(input: &str, expected: Option<ShellPrefix>) {
        assert_eq!(parse_shell_prefix(input), expected);
    }
}
