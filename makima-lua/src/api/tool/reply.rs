use super::TOOL_HANDLER_RETURN_ERR;
use crate::api::ui::buf::BufHandle;
use crate::api::util::lua_serde::{LuaJson, from_lua, from_lua_data};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use makima_agent::tools::offload::{OutputLimitOptions, OutputLimits, PreviewShape};
use makima_agent::tools::{Deadline, OutputFinalization, ToolContext, ToolOutputMode};
use makima_agent::{BufferSnapshot, ImageMediaType, ImageSource, InstructionBlock, SharedBuf};
use makima_config::AgentConfig;
use makima_domain::LockExt;
use mlua::{FromLua, Lua, UserDataRef, Value as LuaValue};
use serde::Deserialize;
use serde_json::Value;
use std::sync::Arc;
use std::time::Instant;

pub(crate) type ToolCallResult = Result<String, String>;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum LuaOutputFormat {
    #[default]
    Plain,
    Markdown,
}

pub(super) const LUA_FORMAT_MARKDOWN: &str = "markdown";
pub(super) const LUA_FORMAT_PLAIN: &str = "plain";
pub(super) const OUTPUT_PREVIEW_HEAD: &str = "head";
pub(super) const OUTPUT_PREVIEW_HEAD_TAIL: &str = "head_tail";
const BODY_KEY: &str = "body";
const HEADER_KEY: &str = "header";
const OUTPUT_LIMITS_KEY: &str = "output_limits";
const OUTPUT_LIMITS_TEXT_ERR: &str = "requires a text llm_output";
const OUTPUT_LIMITS_FORMAT_ERR: &str = "requires plain text format";
const IMAGE_DATA_EMPTY_ERR: &str = "tool image 'data' is empty";

pub(crate) struct DiffPayload {
    pub path: String,
    pub before: String,
    pub after: String,
}

pub(crate) struct ToolCallReply {
    pub result: ToolCallResult,
    pub snapshot: Option<BufferSnapshot>,
    pub header: Option<BufferSnapshot>,
    pub agent: Option<String>,
    pub live_buf: Option<Arc<SharedBuf>>,
    pub format: LuaOutputFormat,
    pub annotation: Option<String>,
    pub instructions: Option<Vec<InstructionBlock>>,
    pub written_path: Option<String>,
    pub diff: Option<DiffPayload>,
    /// Set via `image = { media_type = "image/png", data = <base64> }` in the
    /// handler return; becomes `ToolOutput::Image` with `llm_output` as caption.
    pub image: Option<ImageSource>,
    pub state: Option<Value>,
    pub(super) output_limits: Option<OutputLimitOptions>,
    pub(crate) deadline: Option<Instant>,
    pub(crate) timeout_cleanup: bool,
}

impl ToolCallReply {
    pub(crate) fn from_lua_value_with_config(
        lua: &Lua,
        val: &LuaValue,
        config: &AgentConfig,
    ) -> Self {
        Self::from_lua_value_with_limits(lua, val, OutputLimits::from_config(config))
    }

    pub(crate) fn from_lua_value_with_limits(
        lua: &Lua,
        val: &LuaValue,
        limits: OutputLimits,
    ) -> Self {
        match ToolReply::from_lua(val.clone(), lua) {
            Ok(ToolReply::Text(text)) => Self::plain(Ok(text)),
            Ok(ToolReply::Reply(reply)) => Self::from_reply(*reply, limits),
            Err(error) => Self::err(reply_error(error)),
        }
    }

    fn from_reply(reply: ReplyTable, limits: OutputLimits) -> Self {
        let ReplyTable {
            fields,
            output_limits,
            body,
            header,
        } = reply;
        let output_limits = output_limits
            .map(|opts| opts.and_then(|opts| opts.resolve(&fields, limits)))
            .transpose();
        let mut result = match fields.llm_output {
            Some(output) if fields.is_error => Err(output),
            Some(output) => Ok(output),
            None => Err(TOOL_HANDLER_RETURN_ERR.to_owned()),
        };
        // A malformed image fails the call; dropping it silently would leave
        // a caption claiming pixels the model never receives.
        let image = match fields.image.map(ToolImage::into_source).transpose() {
            Ok(image) => image,
            Err(e) => {
                result = Err(e);
                None
            }
        };
        let output_limits = match output_limits {
            Ok(limits) => limits,
            Err(error) => {
                result = Err(format!("output_limits: {error}"));
                None
            }
        };
        let (snapshot, live_buf) = body
            .map(|h| (Some(h.buf.take()), Some(Arc::clone(&h.buf))))
            .unwrap_or_default();
        Self {
            result,
            snapshot,
            header: header.map(|h| h.buf.take()),
            agent: fields.agent,
            live_buf,
            format: LuaOutputFormat::from_name(fields.format.as_deref()),
            annotation: fields.annotation,
            instructions: fields.instructions.filter(|blocks| !blocks.is_empty()),
            written_path: fields.written_path,
            diff: fields.diff_path.map(|path| DiffPayload {
                path,
                before: fields.diff_before.unwrap_or_default(),
                after: fields.diff_after.unwrap_or_default(),
            }),
            image,
            state: fields
                .state
                .map(|LuaJson(state)| state)
                .filter(|state| !state.is_null()),
            output_limits,
            deadline: None,
            timeout_cleanup: false,
        }
    }

    pub(crate) fn has_output_limits(&self) -> bool {
        self.output_limits.is_some()
    }

    pub(super) async fn finalize(mut self, ctx: &ToolContext) -> Self {
        let mut ctx = ctx.clone();
        ctx.deadline = Deadline::from(self.deadline);
        if let Some(pending) = &ctx.pending_output_limits {
            let mut pending = pending.lock_unpoisoned();
            let metadata = pending.get_or_insert_with(|| OutputFinalization {
                limits: None,
                deadline: self.deadline,
                terminal_cleanup: self.timeout_cleanup,
            });
            metadata.deadline = self.deadline;
            metadata.terminal_cleanup = self.timeout_cleanup;
            if let Some(opts) = metadata.limits.as_mut() {
                opts.deadline = self.deadline;
            }
        }
        if let Some(mut opts) = self.output_limits.take() {
            opts.deadline = self.deadline;
            if ctx.pending_output_limits.is_some() {
                ctx.defer_output_limits(opts);
                return self;
            }
            // Full results skip presentation limits and offload: the nested
            // caller asked for the complete text.
            let full = ctx.output_mode == ToolOutputMode::Full;
            let result = std::mem::replace(&mut self.result, Ok(String::new()));
            let is_error = result.is_err();
            let body = match result {
                Ok(body) | Err(body) => body,
            };
            let body = if full {
                opts.apply_trailer(body)
            } else {
                opts.apply(body, ctx.offload.clone()).await
            };
            self.result = if is_error { Err(body) } else { Ok(body) };
        }
        self
    }

    pub fn plain(result: ToolCallResult) -> Self {
        Self {
            result,
            snapshot: None,
            header: None,
            agent: None,
            live_buf: None,
            format: LuaOutputFormat::default(),
            annotation: None,
            instructions: None,
            written_path: None,
            diff: None,
            image: None,
            state: None,
            output_limits: None,
            deadline: None,
            timeout_cleanup: false,
        }
    }

    pub fn err(msg: impl Into<String>) -> Self {
        Self::plain(Err(msg.into()))
    }
}

impl LuaOutputFormat {
    pub(super) fn from_name(name: Option<&str>) -> Self {
        match name {
            Some(LUA_FORMAT_MARKDOWN) => Self::Markdown,
            _ => Self::Plain,
        }
    }
}

/// What a tool handler returns: its output text, or a reply table.
enum ToolReply {
    Text(String),
    Reply(Box<ReplyTable>),
}

struct ReplyTable {
    fields: ReplyFields,
    output_limits: Option<Result<OutputLimitsSpec, String>>,
    body: Option<UserDataRef<BufHandle>>,
    header: Option<UserDataRef<BufHandle>>,
}

#[derive(Deserialize)]
struct ReplyFields {
    llm_output: Option<String>,
    #[serde(default)]
    is_error: bool,
    format: Option<String>,
    annotation: Option<String>,
    instructions: Option<Vec<InstructionBlock>>,
    written_path: Option<String>,
    diff_path: Option<String>,
    diff_before: Option<String>,
    diff_after: Option<String>,
    image: Option<ToolImage>,
    state: Option<LuaJson>,
    agent: Option<String>,
}

impl FromLua for ToolReply {
    fn from_lua(value: LuaValue, _: &Lua) -> mlua::Result<Self> {
        let reply = match &value {
            LuaValue::String(text) => return Ok(Self::Text(text.to_str()?.to_owned())),
            LuaValue::Table(reply) => reply,
            _ => return Err(mlua::Error::runtime(TOOL_HANDLER_RETURN_ERR)),
        };
        let buf = |key: &str| match reply.get::<LuaValue>(key)? {
            LuaValue::UserData(ud) => Ok(ud.borrow::<BufHandle>().ok()),
            _ => Ok::<_, mlua::Error>(None),
        };
        let body = buf(BODY_KEY)?;
        let header = buf(HEADER_KEY)?;
        let output_limits = match reply.get::<LuaValue>(OUTPUT_LIMITS_KEY)? {
            LuaValue::Nil => None,
            opts => Some(from_lua(opts).map_err(reply_error)),
        };
        Ok(Self::Reply(Box::new(ReplyTable {
            fields: from_lua_data(value)?,
            output_limits,
            body,
            header,
        })))
    }
}

/// A reply error as the model reads it, without mlua's error kind prefix.
fn reply_error(error: mlua::Error) -> String {
    match error {
        mlua::Error::RuntimeError(message) => message,
        other => other.to_string(),
    }
}

/// `image = { media_type, data }`, a base64 image the model sees.
#[derive(Deserialize)]
struct ToolImage {
    media_type: String,
    data: String,
}

impl ToolImage {
    fn into_source(self) -> Result<ImageSource, String> {
        let media_type = ImageMediaType::from_mime(&self.media_type).ok_or_else(|| {
            let supported: Vec<&str> = ImageMediaType::ALL.iter().map(|m| m.mime()).collect();
            format!(
                "unsupported tool image media_type '{}' ({})",
                self.media_type,
                supported.join(", ")
            )
        })?;
        // Bad base64 would land in history and fail every later request;
        // validate once at the boundary.
        if self.data.is_empty() {
            return Err(IMAGE_DATA_EMPTY_ERR.to_owned());
        }
        BASE64
            .decode(self.data.as_bytes())
            .map_err(|e| format!("tool image 'data' is not valid base64: {e}"))?;
        Ok(ImageSource::new(media_type, Arc::from(self.data)))
    }
}

/// `output_limits`: how the host bounds a plain-text `llm_output`.
#[derive(Deserialize)]
struct OutputLimitsSpec {
    trailer: Option<String>,
    preview: Option<String>,
    #[serde(default)]
    lines_clipped: bool,
    max_lines: Option<usize>,
    max_bytes: Option<usize>,
}

impl OutputLimitsSpec {
    fn resolve(
        self,
        reply: &ReplyFields,
        mut limits: OutputLimits,
    ) -> Result<OutputLimitOptions, String> {
        if reply.llm_output.is_none() {
            return Err(OUTPUT_LIMITS_TEXT_ERR.to_owned());
        }
        let sidecars = [
            ("image", reply.image.is_some()),
            ("diff_path", reply.diff_path.is_some()),
            ("diff_before", reply.diff_before.is_some()),
            ("diff_after", reply.diff_after.is_some()),
            ("state", reply.state.is_some()),
            ("instructions", reply.instructions.is_some()),
        ];
        if let Some((field, _)) = sidecars.iter().find(|(_, present)| *present) {
            return Err(format!("cannot be combined with {field}"));
        }
        if reply
            .format
            .as_deref()
            .is_some_and(|format| format != LUA_FORMAT_PLAIN)
        {
            return Err(OUTPUT_LIMITS_FORMAT_ERR.to_owned());
        }
        let shape = match self.preview.as_deref() {
            None | Some(OUTPUT_PREVIEW_HEAD) => PreviewShape::Head,
            Some(OUTPUT_PREVIEW_HEAD_TAIL) => PreviewShape::HeadTail,
            Some(other) => {
                return Err(format!(
                    "preview must be \"{OUTPUT_PREVIEW_HEAD}\" or \"{OUTPUT_PREVIEW_HEAD_TAIL}\", got \"{other}\""
                ));
            }
        };
        if let Some(max_lines) = self.max_lines {
            limits.max_lines = max_lines;
        }
        if let Some(max_bytes) = self.max_bytes {
            limits.max_bytes = max_bytes;
        }
        Ok(OutputLimitOptions {
            deadline: None,
            trailer: self.trailer,
            shape,
            lines_clipped: self.lines_clipped,
            limits,
        })
    }
}
