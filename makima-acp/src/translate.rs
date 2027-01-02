use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

use agent_client_protocol_schema::{
    Content, ContentBlock, ContentChunk, Cost, Diff, ImageContent, Meta, SessionUpdate, StopReason,
    TextContent, ToolCall, ToolCallContent, ToolCallId, ToolCallLocation, ToolCallStatus,
    ToolCallUpdate, ToolCallUpdateFields, ToolKind, UsageUpdate,
};
use makima_agent::DoneReason;
use makima_agent::calls::{CallRef, saved_end};
use makima_agent::tools::ToolRegistry;
use makima_agent::types::{ToolDoneEvent, ToolOutput, ToolStartEvent, TurnCompleteEvent};
use makima_providers::{
    ContentBlock as MsgBlock, ImageMediaType, ImageSource, Message, Role as MsgRole,
};
use makima_storage::calls::{SavedCall, SavedCalls};
use serde_json::Value;

const MIN_FENCE_LEN: usize = 3;
const WRITE_TOOL: &str = "write";
/// One task pumps every session update, so reading a giant file to render a
/// diff nobody can read would stall the whole stream.
const MAX_DIFF_OLD_TEXT_BYTES: u64 = 256 * 1024;
/// ACP has no block-boundary primitive, so consecutive thinking chunks are
/// kept visually separate with a paragraph break.
const THINKING_SEPARATOR: &str = "\n\n";
/// Model pricing is quoted in US dollars, so that is the reported currency.
const CURRENCY: &str = "USD";
/// Where makima keeps its own fields in the `_meta` of a message.
const META_NAMESPACE: &str = "makima";
/// Names the call that made this one, for a client that shows calls in a tree.
const META_PARENT: &str = "parentToolCallId";

/// File-level tools report a location so the client can follow along. Directory
/// scoped tools (glob, grep, list) and commands (bash) target no single file.
const FILE_TOOLS: &[&str] = &[
    "read",
    "write",
    "edit",
    "multiedit",
    "edit_lines",
    "insert_lines",
    "index",
    "view_image",
];

/// Zed renders tool output as markdown, so bare text loses its newlines.
/// We wrap it in a backtick fence (longer than any run inside the text)
/// to keep the original formatting.
fn fenced(text: &str) -> String {
    let longest_backtick_run = text
        .split(|c: char| c != '`')
        .map(str::len)
        .max()
        .unwrap_or(0);
    let fence = "`".repeat(MIN_FENCE_LEN.max(longest_backtick_run + 1));
    format!("{fence}\n{text}\n{fence}")
}

pub fn tool_kind(name: &str) -> ToolKind {
    let entry = match ToolRegistry::global().get(name) {
        Some(e) => e,
        None => return ToolKind::Other,
    };
    entry
        .tool
        .tool_kind()
        .map(parse_tool_kind)
        .unwrap_or(ToolKind::Other)
}

fn parse_tool_kind(s: &str) -> ToolKind {
    match s {
        "read" => ToolKind::Read,
        "edit" => ToolKind::Edit,
        "delete" => ToolKind::Delete,
        "move" => ToolKind::Move,
        "search" => ToolKind::Search,
        "execute" => ToolKind::Execute,
        "think" => ToolKind::Think,
        "fetch" => ToolKind::Fetch,
        "switch_mode" => ToolKind::SwitchMode,
        _ => ToolKind::Other,
    }
}

pub fn text_delta(text: &str) -> SessionUpdate {
    SessionUpdate::AgentMessageChunk(ContentChunk::new(ContentBlock::Text(TextContent::new(
        text.to_string(),
    ))))
}

/// A message the client has not shown yet, as a replay sends it.
pub fn user_message(text: String, images: Vec<ImageSource>) -> Vec<SessionUpdate> {
    user_updates(&Message::user_with_images(text, images)).collect()
}

fn user_updates(msg: &Message) -> impl Iterator<Item = SessionUpdate> {
    let text = msg
        .user_text()
        .map(|text| ContentBlock::Text(TextContent::new(text.to_string())));
    let images = msg.content.iter().filter_map(|block| match block {
        MsgBlock::Image { source } => Some(ContentBlock::Image(ImageContent::new(
            source.data.to_string(),
            mime_type(&source.media_type),
        ))),
        _ => None,
    });
    text.into_iter()
        .chain(images)
        .map(|content| SessionUpdate::UserMessageChunk(ContentChunk::new(content)))
}

/// A failed turn as a message of its own, apart from the reply after it.
pub fn turn_failure(message: &str) -> SessionUpdate {
    text_delta(&format!("The turn failed: {message}\n\n"))
}

pub fn thinking_delta(text: &str) -> SessionUpdate {
    SessionUpdate::AgentThoughtChunk(ContentChunk::new(ContentBlock::Text(TextContent::new(
        text.to_string(),
    ))))
}

pub fn thinking_block_end() -> SessionUpdate {
    thinking_delta(THINKING_SEPARATOR)
}

pub fn local_operation_pending(id: &str, title: &str) -> SessionUpdate {
    SessionUpdate::ToolCall(
        ToolCall::new(ToolCallId::from(id.to_string()), title.to_string())
            .status(ToolCallStatus::Pending),
    )
}

pub fn local_operation_started(id: &str) -> SessionUpdate {
    SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
        ToolCallId::from(id.to_string()),
        ToolCallUpdateFields::new().status(ToolCallStatus::InProgress),
    ))
}

pub fn permission_request(
    call: &CallRef,
    title: String,
    tool: &str,
    raw_input: Option<&Value>,
    cwd: Option<&Path>,
    home: Option<&Path>,
) -> ToolCallUpdate {
    let mut fields = ToolCallUpdateFields::new()
        .title(title)
        .status(ToolCallStatus::Pending);

    if let Some(raw_input) = raw_input {
        fields = fields.kind(tool_kind(tool)).raw_input(raw_input.clone());

        let locations = tool_locations(tool, Some(raw_input), cwd, home);
        if !locations.is_empty() {
            fields = fields.locations(locations);
        }

        if let Some(diff) = write_diff(tool, raw_input, cwd, home) {
            fields = fields.content(vec![ToolCallContent::Diff(diff)]);
        }
    }

    ToolCallUpdate::new(ToolCallId::from(call.id.clone()), fields).meta(parent_meta(call))
}

/// Ends the {call} of a subagent, of which the client knows only that it asked
/// for a permission. A client that does not know how to cancel a request takes
/// the prompt away with it.
pub fn permission_withdrawn(call: &CallRef) -> SessionUpdate {
    let fields = ToolCallUpdateFields::new().status(ToolCallStatus::Failed);
    let update = ToolCallUpdate::new(ToolCallId::from(call.id.clone()), fields);
    SessionUpdate::ToolCallUpdate(update.meta(parent_meta(call)))
}

fn write_diff(
    tool: &str,
    raw_input: &Value,
    cwd: Option<&Path>,
    home: Option<&Path>,
) -> Option<Diff> {
    if tool != WRITE_TOOL {
        return None;
    }
    let new_text = raw_input.get("content")?.as_str()?;
    let path = resolve_path(input_path(raw_input)?, cwd, home)?;

    let old_text = match std::fs::metadata(&path) {
        Ok(meta) if meta.len() > MAX_DIFF_OLD_TEXT_BYTES || !meta.is_file() => return None,
        Ok(_) => std::fs::read_to_string(&path).ok(),
        Err(_) => None,
    };
    Some(Diff::new(path, new_text.to_string()).old_text(old_text))
}

pub fn local_operation_terminal(id: &str, error: Option<&str>) -> SessionUpdate {
    let mut fields = ToolCallUpdateFields::new().status(if error.is_some() {
        ToolCallStatus::Failed
    } else {
        ToolCallStatus::Completed
    });
    if let Some(error) = error {
        fields = fields.content(vec![ToolCallContent::Content(Content::new(
            ContentBlock::Text(TextContent::new(error.to_string())),
        ))]);
    }
    SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
        ToolCallId::from(id.to_string()),
        fields,
    ))
}

/// Who made {call}. Repeated on each message about it, because ACP does not
/// merge `_meta`.
fn parent_meta(call: &CallRef) -> Option<Meta> {
    let parent = call.parent.as_ref()?;
    let ours = serde_json::json!({ META_PARENT: parent });
    Some(Meta::from_iter([(META_NAMESPACE.to_owned(), ours)]))
}

/// Tells the client about the calls of a session, whether they run or ran
/// before, and whoever made them. A client learns of a call once, and gets
/// updates to it from then on.
#[derive(Default)]
pub struct CallUpdates {
    home: Option<PathBuf>,
    known: HashSet<String>,
}

/// A call from the record of a session or from its history.
struct PastCall<'a> {
    call: CallRef,
    tool: &'a str,
    input: Option<&'a Value>,
    saved: Option<&'a SavedCall<ToolOutput>>,
}

impl<'a> PastCall<'a> {
    fn of_model(id: &str, tool: &'a str, input: &'a Value, calls: &'a PastCalls) -> Self {
        Self {
            call: CallRef::outermost(id),
            tool,
            input: Some(input),
            saved: calls.get(id),
        }
    }

    /// The calls that this one made.
    fn children(&self, calls: &'a PastCalls) -> Vec<Self> {
        let children = calls.children(&self.call.id);
        children
            .filter_map(|(id, saved)| {
                let start = saved.start.as_ref()?;
                Some(Self {
                    call: self.call.child(id.to_owned()),
                    tool: &start.tool,
                    input: start.input.as_ref(),
                    saved: Some(saved),
                })
            })
            .collect()
    }

    /// What the call is called while it runs. The tool says so again, because
    /// what it said then came after the hooks and is not saved.
    async fn title(&self) -> String {
        let registry = ToolRegistry::global();
        let invocation = self
            .input
            .and_then(|input| registry.get(self.tool)?.try_parse(input));
        if let Some(invocation) = invocation {
            return invocation.start_header().await.text();
        }
        let start = self.saved.and_then(|saved| saved.start.as_ref());
        match start {
            Some(start) if !start.summary.is_empty() => start.summary.clone(),
            _ => self.tool.to_owned(),
        }
    }
}

type PastCalls = SavedCalls<ToolOutput>;

/// The titles of the calls in {messages} and of those under them, by id.
async fn past_titles(messages: &[Message], calls: &PastCalls) -> HashMap<String, String> {
    let blocks = messages.iter().flat_map(|message| &message.content);
    let mut open: Vec<_> = blocks
        .filter_map(|block| match block {
            MsgBlock::ToolUse {
                id, name, input, ..
            } => Some(PastCall::of_model(id, name, input, calls)),
            _ => None,
        })
        .collect();
    let mut titles = HashMap::new();
    while let Some(past) = open.pop() {
        open.extend(past.children(calls));
        let title = past.title().await;
        titles.insert(past.call.id, title);
    }
    titles
}

impl CallUpdates {
    pub fn new(home: Option<PathBuf>) -> Self {
        Self {
            home,
            known: HashSet::new(),
        }
    }

    pub fn home(&self) -> Option<&Path> {
        self.home.as_deref()
    }

    /// Announces {call} if the client does not know it, and updates it if it
    /// does.
    fn update(
        &mut self,
        call: &CallRef,
        tool: &str,
        fields: ToolCallUpdateFields,
    ) -> SessionUpdate {
        let id = ToolCallId::from(call.id.clone());
        if !self.known.insert(call.id.clone()) {
            let update = ToolCallUpdate::new(id, fields).meta(parent_meta(call));
            return SessionUpdate::ToolCallUpdate(update);
        }
        let mut announced = ToolCall::new(id, tool)
            .kind(tool_kind(tool))
            .meta(parent_meta(call));
        announced.update(fields);
        SessionUpdate::ToolCall(announced)
    }

    /// A call that is known runs again, so what it had shown goes.
    pub fn pending(&mut self, call: &CallRef, tool: &str) -> SessionUpdate {
        let fields = ToolCallUpdateFields::new()
            .title(tool)
            .kind(tool_kind(tool))
            .status(ToolCallStatus::Pending)
            .content(Vec::new());
        self.update(call, tool, fields)
    }

    pub fn start(&mut self, event: &ToolStartEvent, cwd: Option<&Path>) -> SessionUpdate {
        let (tool, input) = (&*event.tool, event.raw_input.as_ref());
        let fields = self.start_fields(tool, &event.summary, input, cwd);
        self.update(&event.call, tool, fields)
    }

    fn start_fields(
        &self,
        tool: &str,
        title: &str,
        input: Option<&Value>,
        cwd: Option<&Path>,
    ) -> ToolCallUpdateFields {
        let locations = tool_locations(tool, input, cwd, self.home());
        ToolCallUpdateFields::new()
            .status(ToolCallStatus::Pending)
            .title(title)
            .raw_input(input.cloned())
            .locations((!locations.is_empty()).then_some(locations))
    }

    /// `None` for a call that the client never heard of.
    pub fn execution_start(&self, call: &CallRef) -> Option<SessionUpdate> {
        let fields = ToolCallUpdateFields::new().status(ToolCallStatus::InProgress);
        let update = ToolCallUpdate::new(ToolCallId::from(call.id.clone()), fields);
        self.known
            .contains(&call.id)
            .then(|| SessionUpdate::ToolCallUpdate(update.meta(parent_meta(call))))
    }

    pub fn done(&mut self, event: &ToolDoneEvent, cwd: Option<&Path>) -> SessionUpdate {
        let written = event.written_path().filter(|_| !event.is_error);
        let fields = self.done_fields(&event.tool, &event.output, event.is_error, written, cwd);
        self.update(&event.call, &event.tool, fields)
    }

    fn done_fields(
        &self,
        tool: &str,
        output: &ToolOutput,
        is_error: bool,
        written_path: Option<&str>,
        cwd: Option<&Path>,
    ) -> ToolCallUpdateFields {
        let status = if is_error {
            ToolCallStatus::Failed
        } else {
            ToolCallStatus::Completed
        };
        let text = output.as_text();
        let content = match output {
            ToolOutput::Diff {
                path,
                before,
                after,
                ..
            } => {
                let old_text = (!before.is_empty()).then(|| before.clone());
                let diff = Diff::new(path.as_str(), after.clone()).old_text(old_text);
                vec![ToolCallContent::Diff(diff)]
            }
            _ if text.is_empty() => Vec::new(),
            _ => vec![ToolCallContent::Content(Content::new(ContentBlock::Text(
                TextContent::new(fenced(&text)),
            )))],
        };
        let location = done_location(tool, written_path, cwd, self.home());
        ToolCallUpdateFields::new()
            .status(status)
            .content(content)
            .raw_output((!text.is_empty()).then_some(Value::String(text)))
            .locations(location.map(|location| vec![location]))
    }

    /// The conversation so far, for a client that opens a session. A call that
    /// has no result yet runs again, and shows its calls then.
    pub async fn replay_history(
        &mut self,
        messages: &[Message],
        calls: &PastCalls,
        cwd: Option<&Path>,
    ) -> Vec<SessionUpdate> {
        let titles = past_titles(messages, calls).await;
        let results: HashMap<&str, (bool, &str)> = messages
            .iter()
            .flat_map(|message| &message.content)
            .filter_map(|block| match block {
                MsgBlock::ToolResult {
                    tool_use_id,
                    content,
                    is_error,
                } => Some((tool_use_id.as_str(), (*is_error, content.as_str()))),
                _ => None,
            })
            .collect();
        let mut replay = Replay {
            updates: Vec::new(),
            calls,
            titles,
            results,
            cwd,
            to: self,
        };
        for message in messages {
            match message.role {
                MsgRole::User => replay.user(message),
                MsgRole::Assistant => replay.assistant(message),
            }
        }
        replay.updates
    }
}

struct Replay<'a> {
    updates: Vec<SessionUpdate>,
    calls: &'a PastCalls,
    titles: HashMap<String, String>,
    /// Whether each call of the history failed, and what the model read.
    results: HashMap<&'a str, (bool, &'a str)>,
    cwd: Option<&'a Path>,
    to: &'a mut CallUpdates,
}

impl<'a> Replay<'a> {
    fn user(&mut self, msg: &Message) {
        if !msg.is_observation() && !msg.is_system_note() {
            self.updates.extend(user_updates(msg));
        }
    }

    fn assistant(&mut self, msg: &'a Message) {
        let mut prev_thinking = false;
        for block in &msg.content {
            match block {
                MsgBlock::Text { text } => self.updates.push(text_delta(text)),
                MsgBlock::Thinking { thinking, .. } => {
                    if prev_thinking {
                        self.updates.push(thinking_block_end());
                    }
                    self.updates.push(thinking_delta(thinking));
                }
                MsgBlock::ToolUse {
                    id, name, input, ..
                } => {
                    let past = PastCall::of_model(id, name, input, self.calls);
                    match self.results.get(id.as_str()).copied() {
                        Some(told) => self.ended_call(past, Some(told)),
                        None => self.open(&past),
                    }
                }
                _ => {}
            }
            prev_thinking = matches!(block, MsgBlock::Thinking { .. });
        }
    }

    fn open(&mut self, past: &PastCall<'a>) {
        let title = self.titles.get(&past.call.id);
        let title = title.map_or(past.tool, String::as_str);
        let fields = self.to.start_fields(past.tool, title, past.input, self.cwd);
        self.updates
            .push(self.to.update(&past.call, past.tool, fields));
    }

    fn ended_call(&mut self, past: PastCall<'a>, told: Option<(bool, &str)>) {
        self.open(&past);
        for child in past.children(self.calls) {
            self.ended_call(child, None);
        }
        let end = saved_end(past.saved, told);
        let Some(output) = &end.output else {
            return;
        };
        let written = end
            .written_path
            .as_deref()
            .or_else(|| output.written_path())
            .filter(|_| !end.is_error);
        let fields = self
            .to
            .done_fields(past.tool, output, end.is_error, written, self.cwd);
        self.updates
            .push(self.to.update(&past.call, past.tool, fields));
    }
}

/// File locations the tool call touches, per ACP "Following the Agent". The
/// client expects absolute paths, so `~` and relative paths are resolved
/// against the session's home and cwd.
fn tool_locations(
    tool: &str,
    raw_input: Option<&Value>,
    cwd: Option<&Path>,
    home: Option<&Path>,
) -> Vec<ToolCallLocation> {
    if !FILE_TOOLS.contains(&tool) {
        return Vec::new();
    }
    let Some(raw) = raw_input else {
        return Vec::new();
    };
    let Some(path) = input_path(raw) else {
        return Vec::new();
    };
    let Some(resolved) = resolve_path(path, cwd, home) else {
        return Vec::new();
    };
    vec![location(resolved, input_line(tool, raw))]
}

/// The target file: `path`, or its schema alias `file_path` when the model
/// used that spelling.
fn input_path(raw_input: &Value) -> Option<&str> {
    raw_input
        .get("path")
        .or_else(|| raw_input.get("file_path"))?
        .as_str()
        .filter(|s| !s.is_empty())
}

/// `~`, `~/x`, and relative paths become absolute; other `~` spellings
/// (`~user`) have no expansion. ACP clients require absolute paths in
/// locations, so anything unresolvable, a relative path with no known cwd
/// included, yields None instead of a bogus path.
fn resolve_path(raw: &str, cwd: Option<&Path>, home: Option<&Path>) -> Option<PathBuf> {
    if raw.starts_with('~') {
        if raw == "~" {
            return home.map(Path::to_path_buf);
        }
        let rest = raw.strip_prefix("~/")?;
        return home.map(|h| h.join(rest));
    }
    let p = Path::new(raw);
    if p.is_absolute() {
        Some(p.to_path_buf())
    } else {
        cwd.map(|cwd| cwd.join(p))
    }
}

/// The line a tool call focuses on, when its input says so. ACP `line` is
/// 0-based (Zed uses it as a buffer row), but tool inputs are 1-based.
fn input_line(tool: &str, raw_input: &Value) -> Option<u32> {
    let key = match tool {
        "read" => "offset",
        "edit_lines" => "start",
        // insert_lines writes *after* `line`, so the new text's 0-based row
        // is the raw value itself, and 0 (insert at the top) is valid.
        "insert_lines" => return raw_input.get("line").and_then(as_number),
        _ => return None,
    };
    raw_input.get(key).and_then(as_line).map(|l| l - 1)
}

fn as_line(v: &Value) -> Option<u32> {
    as_number(v).filter(|&l| l >= 1)
}

/// raw_input is pre-validation, so models sometimes send numbers as strings.
fn as_number(v: &Value) -> Option<u32> {
    let n = v
        .as_u64()
        .or_else(|| v.as_str().and_then(|s| s.parse().ok()))?;
    u32::try_from(n).ok()
}

fn location(path: PathBuf, line: Option<u32>) -> ToolCallLocation {
    let mut loc = ToolCallLocation::new(prompt_path(&path));
    if let Some(l) = line {
        loc = loc.line(l);
    }
    loc
}

/// ACP locations reach a client that may be on another machine, so they carry
/// `/` on every platform, as the paths prompt completion inserts do.
fn prompt_path(path: &Path) -> PathBuf {
    if std::path::MAIN_SEPARATOR == '/' {
        return path.to_path_buf();
    }
    PathBuf::from(
        path.to_string_lossy()
            .replace(std::path::MAIN_SEPARATOR, "/"),
    )
}

/// A finished call's location comes from what it wrote. File tools already
/// reported that path at start, sometimes with a line, and an update replaces
/// locations instead of merging them, so re-reporting would drop the line the
/// client is following. Paths are already absolute (the plugins abspath them),
/// so resolve_path is a no-op here; it only guards against a relative slip.
fn done_location(
    tool: &str,
    written_path: Option<&str>,
    cwd: Option<&Path>,
    home: Option<&Path>,
) -> Option<ToolCallLocation> {
    if FILE_TOOLS.contains(&tool) {
        return None;
    }
    Some(location(resolve_path(written_path?, cwd, home)?, None))
}

pub fn map_done_reason(reason: DoneReason) -> StopReason {
    match reason {
        DoneReason::EndTurn | DoneReason::Compact => StopReason::EndTurn,
        DoneReason::MaxTokens => StopReason::MaxTokens,
        DoneReason::MaxTurns => StopReason::MaxTurnRequests,
    }
}

/// Per ACP "Session Usage Updates": the current context gauge plus the
/// session's cumulative cost. Each turn's event only carries its own turn's
/// share, so the caller tracks the running total across turns.
pub fn usage_update(event: &TurnCompleteEvent, cost_total: Option<f64>) -> SessionUpdate {
    let used = event
        .context_size
        .unwrap_or_else(|| event.usage.context_tokens());
    context_update(used, event.context_window, cost_total)
}

/// The context gauge at {used} of {window} tokens, with the session's
/// {cost_total} so far.
pub fn context_update(used: u32, window: u32, cost_total: Option<f64>) -> SessionUpdate {
    let mut update = UsageUpdate::new(u64::from(used), u64::from(window));
    if let Some(cost) = cost_total {
        update = update.cost(Cost::new(cost, CURRENCY));
    }
    SessionUpdate::UsageUpdate(update)
}

fn mime_type(media: &ImageMediaType) -> &'static str {
    match media {
        ImageMediaType::Png => "image/png",
        ImageMediaType::Jpeg => "image/jpeg",
        ImageMediaType::Gif => "image/gif",
        ImageMediaType::Webp => "image/webp",
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use makima_agent::calls::INTERRUPTED_TEXT;
    use makima_domain::ModelId;
    use makima_storage::calls::{CallEnd, CallOp, CallStart};
    use serde_json::json;
    use test_case::test_case;

    use super::*;

    const CWD: &str = "/home/user/project";
    const HOME: &str = "/home/user";

    #[test_case("1: mod render\n2: mod segment", "```\n1: mod render\n2: mod segment\n```" ; "plain_text_gets_default_fence")]
    #[test_case("has ```rust\ncode\n``` inside", "````\nhas ```rust\ncode\n``` inside\n````" ; "fence_longer_than_inner_backticks")]
    fn fenced_wraps_in_code_block(input: &str, expected: &str) {
        assert_eq!(fenced(input), expected);
    }

    /// The only pair whose names disagree, and the one ACP clients read to tell
    /// "the model stopped" from "the agent ran out of turns".
    #[test]
    fn max_turns_maps_to_max_turn_requests() {
        assert_eq!(
            map_done_reason(DoneReason::MaxTurns),
            StopReason::MaxTurnRequests
        );
    }

    fn assistant(content: Vec<MsgBlock>) -> Message {
        Message {
            role: MsgRole::Assistant,
            content,
            display_text: None,
            ..Default::default()
        }
    }

    fn updates() -> CallUpdates {
        CallUpdates::new(Some(HOME.into()))
    }

    fn updates_json(messages: &[Message]) -> Vec<Value> {
        replay_json(messages, &SavedCalls::default())
    }

    fn replay_json(messages: &[Message], calls: &SavedCalls<ToolOutput>) -> Vec<Value> {
        let cwd = Some(Path::new(CWD));
        smol::block_on(updates().replay_history(messages, calls, cwd))
            .iter()
            .map(|u| serde_json::to_value(u).unwrap())
            .collect()
    }

    #[test]
    fn replay_full_conversation_in_order() {
        let messages = vec![
            Message::user("hello".into()),
            assistant(vec![
                MsgBlock::Thinking {
                    thinking: "hmm".into(),
                    signature: None,
                },
                MsgBlock::Text {
                    text: "let me check".into(),
                },
                MsgBlock::tool_use("tu-1", "bash", serde_json::json!({"command": "ls"})),
            ]),
            Message {
                role: MsgRole::User,
                content: vec![MsgBlock::ToolResult {
                    tool_use_id: "tu-1".into(),
                    content: "file.rs".into(),
                    is_error: false,
                }],
                display_text: None,
                ..Default::default()
            },
            assistant(vec![MsgBlock::Text {
                text: "done".into(),
            }]),
        ];

        let json = updates_json(&messages);
        assert_eq!(json.len(), 6);
        assert_eq!(json[0]["sessionUpdate"], "user_message_chunk");
        assert_eq!(json[0]["content"]["text"], "hello");
        assert_eq!(json[1]["sessionUpdate"], "agent_thought_chunk");
        assert_eq!(json[1]["content"]["text"], "hmm");
        assert_eq!(json[2]["sessionUpdate"], "agent_message_chunk");
        assert_eq!(json[2]["content"]["text"], "let me check");
        assert_eq!(json[3]["sessionUpdate"], "tool_call");
        assert_eq!(json[3]["toolCallId"], "tu-1");
        assert!(json[3]["kind"].is_null());
        assert_eq!(json[3]["rawInput"]["command"], "ls");
        assert_eq!(json[4]["sessionUpdate"], "tool_call_update");
        assert_eq!(json[4]["toolCallId"], "tu-1");
        assert_eq!(json[4]["status"], "completed");
        assert_eq!(
            json[4]["content"][0]["content"]["text"],
            "```\nfile.rs\n```"
        );
        assert_eq!(json[5]["sessionUpdate"], "agent_message_chunk");
        assert_eq!(json[5]["content"]["text"], "done");
    }

    #[test]
    fn replay_prefers_display_text_over_model_text() {
        let msg = Message::user_display("expanded with context".into(), "what user typed".into());
        let json = updates_json(&[msg]);
        assert_eq!(json.len(), 1);
        assert_eq!(json[0]["content"]["text"], "what user typed");
    }

    #[test]
    fn replay_hides_synthetic_messages() {
        assert!(updates_json(&[Message::synthetic("injected".into())]).is_empty());
    }

    #[test]
    fn thinking_block_end_emits_separator() {
        let json = serde_json::to_value(thinking_block_end()).unwrap();
        assert_eq!(json["sessionUpdate"], "agent_thought_chunk");
        assert_eq!(json["content"]["text"], THINKING_SEPARATOR);
    }

    #[test]
    fn replay_separates_consecutive_thinking_blocks() {
        let msg = assistant(vec![
            MsgBlock::Thinking {
                thinking: "first".into(),
                signature: None,
            },
            MsgBlock::Thinking {
                thinking: "second".into(),
                signature: None,
            },
        ]);
        let json = updates_json(&[msg]);
        assert_eq!(json.len(), 3);
        assert_eq!(json[0]["sessionUpdate"], "agent_thought_chunk");
        assert_eq!(json[0]["content"]["text"], "first");
        assert_eq!(json[1]["content"]["text"], THINKING_SEPARATOR);
        assert_eq!(json[2]["content"]["text"], "second");
    }

    #[test_case(Message::observation("[monitor] build failed".into()) ; "an_observation")]
    #[test_case(Message::system_note("[system] Your tool list changed.".into(), None) ; "a_system_note")]
    fn replay_never_speaks_what_makima_told_the_model_as_the_user(told: Message) {
        assert!(updates_json(&[told]).is_empty());
    }

    fn result(id: &str, content: &str, is_error: bool) -> Message {
        Message {
            role: MsgRole::User,
            content: vec![MsgBlock::ToolResult {
                tool_use_id: id.into(),
                content: content.into(),
                is_error,
            }],
            ..Default::default()
        }
    }

    #[test]
    fn replay_failed_tool_result_maps_to_failed_status() {
        let call = assistant(vec![MsgBlock::tool_use("tu-err", "bash", json!({}))]);
        let json = updates_json(&[call, result("tu-err", "boom", true)]);
        assert_eq!(json[1]["sessionUpdate"], "tool_call_update");
        assert_eq!(json[1]["status"], "failed");
    }

    const OUTER: &str = "tu-1";

    fn opened(tool: &str, parent: Option<&str>) -> CallOp<ToolOutput> {
        CallOp::Opened(CallStart {
            parent: parent.map(str::to_owned),
            tool: tool.into(),
            summary: format!("{tool} it"),
            ..CallStart::default()
        })
    }

    /// A batch whose first call ended and whose second one was cut off, each
    /// under the one before it.
    fn nested_calls() -> PastCalls {
        let mut calls = PastCalls::default();
        calls.apply(OUTER, opened("batch", None));
        calls.apply("read-1", opened("read", Some(OUTER)));
        let output = ToolOutput::Plain("contents".into());
        calls.apply("read-1", CallOp::Ended(CallEnd::of(output)));
        calls.apply("bash-1", opened("bash", Some("read-1")));
        calls
    }

    fn outer_call() -> Message {
        assistant(vec![MsgBlock::tool_use(OUTER, "batch", json!({}))])
    }

    /// Calls stand between the start and the end of the one that made them.
    #[test]
    fn replay_nests_the_saved_calls() {
        const RAN: &str = "ran both";
        let messages = [outer_call(), result(OUTER, RAN, false)];
        let mut calls = nested_calls();
        calls.apply(
            OUTER,
            CallOp::Ended(CallEnd::of(ToolOutput::Plain(RAN.into()))),
        );
        let json = replay_json(&messages, &calls);
        let told: Vec<_> = json
            .iter()
            .map(|update| {
                let of = |value: &Value| value.as_str().unwrap_or_default().to_owned();
                let text = &update["content"][0]["content"]["text"];
                [
                    of(&update["toolCallId"]),
                    of(&update["_meta"][META_NAMESPACE][META_PARENT]),
                    of(&update["title"]),
                    of(text).lines().nth(1).unwrap_or_default().to_owned(),
                ]
            })
            .collect();
        assert_eq!(
            told,
            [
                [OUTER, "", "batch it", ""],
                ["read-1", OUTER, "read it", ""],
                ["bash-1", "read-1", "bash it", ""],
                ["bash-1", "read-1", "", INTERRUPTED_TEXT],
                ["read-1", OUTER, "", "contents"],
                [OUTER, "", "", RAN],
            ]
        );
    }

    /// The client knows the call from the replay, so its second run updates it
    /// and clears what it had shown.
    #[test]
    fn a_call_without_a_result_runs_again() {
        let mut updates = updates();
        let messages = [outer_call()];
        let replayed = smol::block_on(updates.replay_history(&messages, &nested_calls(), None));
        assert_eq!(replayed.len(), 1, "its calls are made again");
        let rerun = serde_json::to_value(updates.pending(&OUTER.into(), "batch")).unwrap();
        assert_eq!(rerun["sessionUpdate"], "tool_call_update");
        assert_eq!(rerun["content"], json!([]));
    }

    #[test]
    fn replay_user_image_keeps_mime_type() {
        let msg = Message::user_with_images(
            String::new(),
            vec![ImageSource::new(
                ImageMediaType::Png,
                std::sync::Arc::from("b64data"),
            )],
        );
        let json = updates_json(&[msg]);
        assert_eq!(json.len(), 1);
        assert_eq!(json[0]["sessionUpdate"], "user_message_chunk");
        assert_eq!(json[0]["content"]["type"], "image");
        assert_eq!(json[0]["content"]["mimeType"], "image/png");
        assert_eq!(json[0]["content"]["data"], "b64data");
    }

    #[test_case(parse_tool_kind, "read", ToolKind::Read ; "read")]
    #[test_case(parse_tool_kind, "edit", ToolKind::Edit ; "edit")]
    #[test_case(parse_tool_kind, "delete", ToolKind::Delete ; "delete")]
    #[test_case(parse_tool_kind, "move", ToolKind::Move ; "move_kind")]
    #[test_case(parse_tool_kind, "search", ToolKind::Search ; "search")]
    #[test_case(parse_tool_kind, "execute", ToolKind::Execute ; "execute")]
    #[test_case(parse_tool_kind, "think", ToolKind::Think ; "think")]
    #[test_case(parse_tool_kind, "fetch", ToolKind::Fetch ; "fetch")]
    #[test_case(parse_tool_kind, "switch_mode", ToolKind::SwitchMode ; "switch_mode")]
    #[test_case(parse_tool_kind, "other", ToolKind::Other ; "other")]
    #[test_case(parse_tool_kind, "bogus", ToolKind::Other ; "unknown_maps_to_other")]
    #[test_case(tool_kind, "nonexistent_plugin_tool", ToolKind::Other ; "unregistered_tool_is_other")]
    fn tool_kind_maps_names(kind_of: fn(&str) -> ToolKind, input: &str, expected: ToolKind) {
        assert_eq!(kind_of(input), expected);
    }

    fn start_event(tool: &str, raw_input: Option<Value>) -> ToolStartEvent {
        ToolStartEvent {
            call: "t-1".into(),
            tool: Arc::from(tool),
            summary: String::new(),
            render_header: None,
            annotation: None,
            input: None,
            raw_input,
            output: None,
            children: None,
        }
    }

    fn start_locations(tool: &str, raw_input: Option<Value>) -> Option<Value> {
        let update = updates().start(&start_event(tool, raw_input), Some(Path::new(CWD)));
        serde_json::to_value(update)
            .unwrap()
            .get("locations")
            .cloned()
    }

    #[test_case("read", Some(json!({"path": "/a/b.rs", "offset": 42, "limit": 5})), Some(json!([{"path": "/a/b.rs", "line": 41}])) ; "read_absolute_with_offset")]
    #[test_case("read", Some(json!({"path": "/a/b.rs", "offset": 1, "limit": 5})), Some(json!([{"path": "/a/b.rs", "line": 0}])) ; "offset_one_reports_line_zero")]
    #[test_case("read", Some(json!({"path": "src/lib.rs", "offset": 1, "limit": 0})), Some(json!([{"path": "/home/user/project/src/lib.rs", "line": 0}])) ; "read_relative_resolved_against_cwd")]
    #[test_case("read", Some(json!({"path": "~/notes.md", "offset": 1, "limit": 0})), Some(json!([{"path": "/home/user/notes.md", "line": 0}])) ; "read_tilde_expanded")]
    #[test_case("read", Some(json!({"path": "~", "offset": 1, "limit": 0})), Some(json!([{"path": "/home/user", "line": 0}])) ; "read_bare_tilde_expands_to_home")]
    #[test_case("read", Some(json!({"path": "~other/x", "offset": 1, "limit": 0})), None ; "read_tilde_user_prefix_unresolvable")]
    #[test_case("read", Some(json!({"file_path": "/a/b.rs", "offset": 7, "limit": 5})), Some(json!([{"path": "/a/b.rs", "line": 6}])) ; "read_file_path_alias")]
    #[test_case("read", Some(json!({"path": "/a/b.rs", "offset": "42", "limit": 5})), Some(json!([{"path": "/a/b.rs", "line": 41}])) ; "read_string_offset_coerced")]
    #[test_case("write", Some(json!({"path": "/a/b.rs", "content": "x"})), Some(json!([{"path": "/a/b.rs"}])) ; "write_no_line")]
    #[test_case("edit", Some(json!({"path": "c.rs", "old_string": "a", "new_string": "b"})), Some(json!([{"path": "/home/user/project/c.rs"}])) ; "edit_relative_no_line")]
    #[test_case("multiedit", Some(json!({"path": "c.rs", "edits": []})), Some(json!([{"path": "/home/user/project/c.rs"}])) ; "multiedit_relative_no_line")]
    #[test_case("edit_lines", Some(json!({"path": "/a", "start": 3, "end": 9, "new_string": "n"})), Some(json!([{"path": "/a", "line": 2}])) ; "edit_lines_start_becomes_line")]
    #[test_case("insert_lines", Some(json!({"path": "/a", "line": 5, "new_string": "n"})), Some(json!([{"path": "/a", "line": 5}])) ; "insert_lines_reports_the_inserted_row")]
    #[test_case("insert_lines", Some(json!({"path": "/a", "line": 0, "new_string": "n"})), Some(json!([{"path": "/a", "line": 0}])) ; "insert_lines_at_top")]
    #[test_case("index", Some(json!({"path": "/a/b.rs"})), Some(json!([{"path": "/a/b.rs"}])) ; "index_file_path")]
    #[test_case("view_image", Some(json!({"path": "img.png"})), Some(json!([{"path": "/home/user/project/img.png"}])) ; "view_image_relative")]
    #[test_case("glob", Some(json!({"pattern": "*.rs", "path": "src"})), None ; "glob_directory_path_ignored")]
    #[test_case("grep", Some(json!({"pattern": "x", "path": "src"})), None ; "grep_directory_path_ignored")]
    #[test_case("bash", Some(json!({"command": "ls", "workdir": "/tmp"})), None ; "bash_workdir_ignored")]
    #[test_case("read", None, None ; "missing_input_no_locations")]
    #[test_case("read", Some(json!({"offset": 1, "limit": 0})), None ; "missing_path_no_locations")]
    #[test_case("read", Some(json!({"path": "", "offset": 1, "limit": 0})), None ; "empty_path_no_locations")]
    fn tool_start_locations(tool: &str, input: Option<Value>, expected: Option<Value>) {
        assert_eq!(start_locations(tool, input), expected);
    }

    #[test]
    fn tool_start_with_no_raw_input_has_no_locations_field() {
        let update = updates().start(&start_event("read", None), Some(Path::new(CWD)));
        let json = serde_json::to_value(update).unwrap();
        assert!(
            json.get("locations").is_none(),
            "empty locations must be omitted: {json}"
        );
    }

    #[test]
    fn relative_path_without_cwd_has_no_locations() {
        let update = updates().start(
            &start_event("read", Some(json!({"path": "src/lib.rs"}))),
            None,
        );
        let json = serde_json::to_value(update).unwrap();
        assert!(
            json.get("locations").is_none(),
            "a relative path must not resolve without a cwd: {json}"
        );
    }

    fn done_event(
        tool: &str,
        output: ToolOutput,
        is_error: bool,
        written: Option<&str>,
    ) -> ToolDoneEvent {
        ToolDoneEvent {
            call: "t-1".into(),
            tool: Arc::from(tool),
            output,
            is_error,
            annotation: None,
            written_path: written.map(str::to_owned),
            run: None,
            cut_short: false,
            answers: Default::default(),
        }
    }

    fn done_locations_of(event: &ToolDoneEvent) -> Option<Value> {
        let update = updates().done(event, Some(Path::new(CWD)));
        serde_json::to_value(update)
            .unwrap()
            .get("locations")
            .cloned()
    }

    #[test]
    fn done_written_path_reports_location_without_line() {
        let event = done_event(
            "memory",
            ToolOutput::Plain("wrote 3 bytes".into()),
            false,
            Some("/home/user/project/a.rs"),
        );
        assert_eq!(
            done_locations_of(&event),
            Some(json!([{"path": "/home/user/project/a.rs"}]))
        );
    }

    /// A file tool's start event already reported the path, with the line the
    /// client is following. Re-reporting it here would replace that line.
    #[test_case("edit_lines" ; "edit_lines_keeps_start_line")]
    #[test_case("insert_lines" ; "insert_lines_keeps_start_line")]
    #[test_case("write" ; "write_keeps_start_location")]
    fn done_file_tool_omits_written_path_location(tool: &str) {
        let event = done_event(
            tool,
            ToolOutput::Plain("wrote 3 bytes".into()),
            false,
            Some("/home/user/project/a.rs"),
        );
        assert_eq!(done_locations_of(&event), None);
    }

    #[test]
    fn done_error_suppresses_written_path_location() {
        let event = done_event(
            "memory",
            ToolOutput::Plain("write error: permission denied".into()),
            true,
            Some("/home/user/project/a.rs"),
        );
        assert_eq!(done_locations_of(&event), None);
    }

    #[test]
    fn done_without_file_output_has_no_locations() {
        let event = done_event("memory", ToolOutput::Plain("done".into()), false, None);
        assert_eq!(done_locations_of(&event), None);
    }

    #[test]
    fn replay_tool_use_reports_locations() {
        let msg = assistant(vec![MsgBlock::tool_use(
            "tu-1",
            "read",
            json!({"path": "src/lib.rs", "offset": 10, "limit": 0}),
        )]);
        let json = updates_json(&[msg]);
        assert_eq!(json.len(), 1);
        assert_eq!(json[0]["sessionUpdate"], "tool_call");
        assert_eq!(json[0]["toolCallId"], "tu-1");
        assert_eq!(
            json[0]["locations"],
            json!([{"path": "/home/user/project/src/lib.rs", "line": 9}])
        );
    }

    #[test]
    fn replay_non_file_tool_has_no_locations() {
        let msg = assistant(vec![MsgBlock::tool_use(
            "tu-1",
            "bash",
            json!({"command": "ls"}),
        )]);
        let json = updates_json(&[msg]);
        assert!(json[0].get("locations").is_none(), "{:?}", json[0]);
    }

    fn turn_event(
        context_size: Option<u32>,
        context_window: u32,
        cost: Option<f64>,
    ) -> TurnCompleteEvent {
        TurnCompleteEvent {
            message: Message::default(),
            usage: makima_providers::TokenUsage {
                input: 1_000,
                output: 200,
                cache_creation: 0,
                cache_read: 50_000,
            },
            model: ModelId::new("test", "model"),
            cost,
            context_size,
            context_window,
        }
    }

    #[test]
    fn usage_update_reports_gauge_and_cumulative_cost() {
        let event = turn_event(Some(60_000), 200_000, Some(0.05));
        let json = serde_json::to_value(usage_update(&event, Some(0.125))).unwrap();
        assert_eq!(json["sessionUpdate"], "usage_update");
        assert_eq!(json["used"], 60_000);
        assert_eq!(json["size"], 200_000);
        assert_eq!(json["cost"]["amount"], 0.125);
        assert_eq!(json["cost"]["currency"], CURRENCY);
    }

    #[test]
    fn usage_update_without_cost_omits_cost() {
        let event = turn_event(Some(60_000), 200_000, None);
        let json = serde_json::to_value(usage_update(&event, None)).unwrap();
        assert_eq!(json["used"], 60_000);
        assert_eq!(json["size"], 200_000);
        assert!(json.get("cost").is_none(), "{json}");
    }

    const EDIT_TOOL: &str = "edit";
    const PERMISSION_ID: &str = "tu-perm";
    const PERMISSION_TITLE: &str = "write: src/main.rs";
    const REL_PATH: &str = "src/main.rs";
    const ABS_PATH: &str = "/home/user/project/src/main.rs";
    const OLD_TEXT: &str = "fn main() {}\n";
    const NEW_TEXT: &str = "fn main() { run() }\n";

    fn permission_json(tool: &str, raw_input: Option<&Value>, cwd: &Path) -> Value {
        let update = permission_request(
            &PERMISSION_ID.into(),
            PERMISSION_TITLE.to_string(),
            tool,
            raw_input,
            Some(cwd),
            Some(Path::new(HOME)),
        );
        serde_json::to_value(update).unwrap()
    }

    fn write_permission_json(dir: &Path) -> Value {
        permission_json(
            WRITE_TOOL,
            Some(&json!({"path": REL_PATH, "content": NEW_TEXT})),
            dir,
        )
    }

    #[test_case(WRITE_TOOL, json!({"path": REL_PATH, "content": NEW_TEXT}), true ; "write_input_gets_a_diff")]
    #[test_case(EDIT_TOOL, json!({"path": REL_PATH, "old_string": "a", "new_string": "b"}), false ; "edit_input_has_no_diff")]
    fn permission_update_carries_file_context(tool: &str, raw_input: Value, has_diff: bool) {
        let json = permission_json(tool, Some(&raw_input), Path::new(CWD));
        assert_eq!(json["toolCallId"], PERMISSION_ID);
        assert_eq!(json["title"], PERMISSION_TITLE);
        assert_eq!(json["rawInput"], raw_input);
        assert_eq!(json["locations"], json!([{"path": ABS_PATH}]));
        assert_eq!(!json["content"].is_null(), has_diff, "{json}");
        assert!(!json["kind"].is_null(), "{json}");
    }

    #[test_case(None, None ; "a_new_file_has_no_old_text")]
    #[test_case(Some(OLD_TEXT.to_string()), Some(OLD_TEXT) ; "an_existing_file_diffs_against_disk")]
    fn write_permission_diffs_against_the_file_on_disk(
        on_disk: Option<String>,
        expected_old: Option<&str>,
    ) {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join(REL_PATH);
        if let Some(contents) = on_disk {
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(&path, contents).unwrap();
        }

        let json = write_permission_json(dir.path());
        assert_eq!(json["content"][0]["type"], "diff");
        assert_eq!(json["content"][0]["path"], path.to_str().unwrap());
        assert_eq!(json["content"][0]["newText"], NEW_TEXT);
        assert_eq!(json["content"][0]["oldText"], json!(expected_old));
    }

    #[test]
    fn write_permission_skips_the_diff_for_an_oversized_file() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join(REL_PATH);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, "x".repeat(MAX_DIFF_OLD_TEXT_BYTES as usize + 1)).unwrap();

        let json = write_permission_json(dir.path());
        assert!(json["content"].is_null(), "{json}");
        assert_eq!(json["rawInput"]["content"], NEW_TEXT);
    }

    #[test]
    fn write_permission_skips_the_diff_for_a_path_that_is_not_a_regular_file() {
        let dir = tempfile::TempDir::new().unwrap();
        std::fs::create_dir_all(dir.path().join(REL_PATH)).unwrap();

        let json = write_permission_json(dir.path());
        assert!(json["content"].is_null(), "{json}");
    }

    #[test]
    fn permission_update_without_cached_input_is_title_only() {
        let json = permission_json(WRITE_TOOL, None, Path::new(CWD));
        assert_eq!(json["toolCallId"], PERMISSION_ID);
        assert_eq!(json["title"], PERMISSION_TITLE);
        for field in ["kind", "locations", "rawInput", "content"] {
            assert!(json[field].is_null(), "{field} must stay unset: {json}");
        }
    }

    #[test]
    fn usage_update_falls_back_to_usage_when_context_size_missing() {
        let event = turn_event(None, 200_000, None);
        let json = serde_json::to_value(usage_update(&event, None)).unwrap();
        assert_eq!(json["used"], 51_200);
    }
}
