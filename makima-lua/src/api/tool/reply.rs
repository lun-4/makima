use super::TOOL_HANDLER_RETURN_ERR;
use crate::api::ui::buf::BufHandle;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use makima_agent::tools::offload::{OutputLimitOptions, OutputLimits, PreviewShape};
use makima_agent::tools::{Deadline, OutputFinalization, ToolContext, ToolOutputMode};
use makima_agent::{BufferSnapshot, ImageMediaType, ImageSource, InstructionBlock, SharedBuf};
use makima_config::AgentConfig;
use makima_domain::LockExt;
use mlua::{Lua, Table, Value as LuaValue};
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

pub(crate) struct DiffPayload {
    pub path: String,
    pub before: String,
    pub after: String,
}

pub(crate) struct ToolCallReply {
    pub result: ToolCallResult,
    pub snapshot: Option<BufferSnapshot>,
    pub header: Option<BufferSnapshot>,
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
    #[cfg(test)]
    pub fn from_lua_value(lua: &Lua, val: &LuaValue) -> Self {
        Self::from_lua_value_with_limits(lua, val, OutputLimits::from_config(&Default::default()))
    }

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
        let mut result = coerce_tool_result(val);
        let LuaValue::Table(t) = val else {
            return Self::plain(result);
        };
        let (snapshot, live_buf) = Self::extract_body_handle(t);
        let header = t
            .get::<LuaValue>("header")
            .ok()
            .and_then(|v| Self::extract_snapshot(&v));
        let format = extract_format(t);
        let annotation = t.get::<String>("annotation").ok();
        let instructions = extract_instructions(t);
        let written_path = t.get::<String>("written_path").ok();
        let diff = t.get::<String>("diff_path").ok().map(|path| DiffPayload {
            path,
            before: t.get::<String>("diff_before").ok().unwrap_or_default(),
            after: t.get::<String>("diff_after").ok().unwrap_or_default(),
        });
        // A malformed image fails the call; dropping it silently would leave
        // a caption claiming pixels the model never receives.
        let image = match extract_image(t) {
            Ok(image) => image,
            Err(e) => {
                result = Err(e);
                None
            }
        };
        let output_limits = match extract_output_limits(t, limits) {
            Ok(limits) => limits,
            Err(error) => {
                result = Err(format!("output_limits: {error}"));
                None
            }
        };
        let state = match t.get::<LuaValue>("state") {
            Ok(LuaValue::Nil) | Err(_) => None,
            Ok(v) => crate::api::util::convert::lua_to_json(lua, &v)
                .inspect_err(|e| tracing::warn!(error = %e, "tool state is not JSON-serializable, dropping it"))
                .ok(),
        };
        Self {
            result,
            snapshot,
            header,
            live_buf,
            format,
            annotation,
            instructions,
            written_path,
            diff,
            image,
            state,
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

    pub(super) fn extract_body_handle(
        t: &mlua::Table,
    ) -> (Option<BufferSnapshot>, Option<Arc<SharedBuf>>) {
        t.get::<LuaValue>("body")
            .ok()
            .and_then(|v| {
                let ud = v.as_userdata()?;
                let h = ud.borrow::<BufHandle>().ok()?;
                Some((Some(h.buf.take()), Some(Arc::clone(&h.buf))))
            })
            .unwrap_or((None, None))
    }

    pub(super) fn extract_snapshot(val: &LuaValue) -> Option<BufferSnapshot> {
        let ud = val.as_userdata()?;
        let h = ud.borrow::<BufHandle>().ok()?;
        Some(h.buf.take())
    }

    pub fn plain(result: ToolCallResult) -> Self {
        Self {
            result,
            snapshot: None,
            header: None,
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

pub(super) fn extract_output_limits(
    t: &Table,
    mut limits: OutputLimits,
) -> mlua::Result<Option<OutputLimitOptions>> {
    let opts = match t.get::<LuaValue>("output_limits")? {
        LuaValue::Nil => return Ok(None),
        LuaValue::Table(opts) => opts,
        _ => return Err(mlua::Error::runtime("expected an options table")),
    };
    match t.get::<LuaValue>("llm_output")? {
        LuaValue::String(output) if output.to_str().is_ok() => {}
        _ => return Err(mlua::Error::runtime("requires a text llm_output")),
    }
    for field in [
        "image",
        "diff_path",
        "diff_before",
        "diff_after",
        "state",
        "instructions",
    ] {
        if !matches!(t.get::<LuaValue>(field)?, LuaValue::Nil) {
            return Err(mlua::Error::runtime(format!(
                "cannot be combined with {field}"
            )));
        }
    }
    if !matches!(t.get::<LuaValue>("format")?, LuaValue::Nil)
        && t.get::<String>("format")? != LUA_FORMAT_PLAIN
    {
        return Err(mlua::Error::runtime("requires plain text format"));
    }

    let trailer = opts.get("trailer")?;
    let shape = match opts.get::<Option<String>>("preview")?.as_deref() {
        None | Some(OUTPUT_PREVIEW_HEAD) => PreviewShape::Head,
        Some(OUTPUT_PREVIEW_HEAD_TAIL) => PreviewShape::HeadTail,
        Some(other) => {
            return Err(mlua::Error::runtime(format!(
                "preview must be \"{OUTPUT_PREVIEW_HEAD}\" or \"{OUTPUT_PREVIEW_HEAD_TAIL}\", got \"{other}\""
            )));
        }
    };
    let lines_clipped = opts.get::<Option<bool>>("lines_clipped")?.unwrap_or(false);
    if let Some(max_lines) = opts.get("max_lines")? {
        limits.max_lines = max_lines;
    }
    if let Some(max_bytes) = opts.get("max_bytes")? {
        limits.max_bytes = max_bytes;
    }

    Ok(Some(OutputLimitOptions {
        deadline: None,
        trailer,
        shape,
        lines_clipped,
        limits,
    }))
}

pub(super) fn extract_format(t: &mlua::Table) -> LuaOutputFormat {
    let Ok(LuaValue::String(s)) = t.get::<LuaValue>("format") else {
        return LuaOutputFormat::default();
    };
    let Ok(s) = s.to_str() else {
        return LuaOutputFormat::default();
    };
    match &*s {
        LUA_FORMAT_MARKDOWN => LuaOutputFormat::Markdown,
        LUA_FORMAT_PLAIN => LuaOutputFormat::Plain,
        _ => LuaOutputFormat::default(),
    }
}

pub(super) fn extract_image(t: &mlua::Table) -> Result<Option<ImageSource>, String> {
    let entry = match t.get::<LuaValue>("image") {
        Ok(LuaValue::Table(entry)) => entry,
        Ok(LuaValue::Nil) | Err(_) => return Ok(None),
        Ok(other) => {
            return Err(format!(
                "tool 'image' field must be a table {{ media_type, data }}, got {}",
                other.type_name()
            ));
        }
    };
    let media_type = entry
        .get::<String>("media_type")
        .map_err(|_| "tool image is missing 'media_type'".to_owned())?;
    let media_type = ImageMediaType::from_mime(&media_type).ok_or_else(|| {
        let supported: Vec<&str> = ImageMediaType::ALL.iter().map(|m| m.mime()).collect();
        format!(
            "unsupported tool image media_type '{media_type}' ({})",
            supported.join(", ")
        )
    })?;
    let data = entry
        .get::<String>("data")
        .map_err(|_| "tool image is missing base64 'data'".to_owned())?;
    // Bad base64 would land in history and fail every later request;
    // validate once at the boundary.
    if data.is_empty() {
        return Err("tool image 'data' is empty".to_owned());
    }
    BASE64
        .decode(data.as_bytes())
        .map_err(|e| format!("tool image 'data' is not valid base64: {e}"))?;
    Ok(Some(ImageSource::new(media_type, Arc::from(data))))
}

pub(super) fn extract_instructions(t: &mlua::Table) -> Option<Vec<InstructionBlock>> {
    let Ok(LuaValue::Table(arr)) = t.get::<LuaValue>("instructions") else {
        return None;
    };
    let mut blocks = Vec::new();
    for pair in arr.sequence_values::<LuaValue>() {
        let Ok(LuaValue::Table(entry)) = pair else {
            continue;
        };
        let Ok(path) = entry.get::<String>("path") else {
            continue;
        };
        let Ok(content) = entry.get::<String>("content") else {
            continue;
        };
        blocks.push(InstructionBlock { path, content });
    }
    if blocks.is_empty() {
        None
    } else {
        Some(blocks)
    }
}

pub(super) fn extract_tool_output(t: &Table) -> mlua::Result<Option<String>> {
    match t.get::<LuaValue>("llm_output")? {
        LuaValue::Nil => Ok(None),
        LuaValue::String(output) => output.to_str().map(|output| Some(output.to_owned())),
        _ => Err(mlua::Error::runtime("tool output must be a string")),
    }
}

pub(crate) fn coerce_tool_result(result: &LuaValue) -> ToolCallResult {
    match result {
        LuaValue::String(s) => s.to_str().map(|s| s.to_owned()).map_err(|e| e.to_string()),
        LuaValue::Table(t) => match extract_tool_output(t) {
            Ok(Some(output))
                if matches!(t.get::<LuaValue>("is_error"), Ok(LuaValue::Boolean(true))) =>
            {
                Err(output)
            }
            Ok(Some(output)) => Ok(output),
            Ok(None) | Err(_) => Err(TOOL_HANDLER_RETURN_ERR.to_string()),
        },
        _ => Err(TOOL_HANDLER_RETURN_ERR.to_string()),
    }
}
