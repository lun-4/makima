local shorten_path = require("makima.shorten_path")
local regular_file = require("makima.regular_file")

local DESCRIPTION =
  [[View an image file (png, jpeg, gif, webp) so you can actually see it; it is returned as vision input alongside the tool result. Use instead of `read` for images.

- Paths: absolute, relative, or ~/.
- The caption gives the size of the file. An image over your limits reaches you downscaled (animated gif/webp then keep only the first frame).]]

-- Refuse absurdly large files up front; makima.image.decode also enforces a
-- host-side pixel cap against decode bombs.
local MAX_INPUT_BYTES = 50 * 1024 * 1024

local MEDIA_TYPES = {
  png = "image/png",
  jpeg = "image/jpeg",
  gif = "image/gif",
  webp = "image/webp",
}

local function format_size(bytes)
  if bytes >= 1024 * 1024 then
    return string.format("%.1fMB", bytes / (1024 * 1024))
  end
  return string.format("%dKB", math.ceil(bytes / 1024))
end

local function caption(path, bytes, width, height)
  -- Shortened path, not basename: two screenshot.png in different dirs must
  -- stay distinguishable when several images land in one turn.
  return string.format("[image: %s %s %dx%d]", shorten_path(path), format_size(bytes), width, height)
end

local function fail(msg)
  return { llm_output = msg, is_error = true }
end

local function load_image(path)
  local bytes, read_err = makima.fs.read_bytes(path)
  if not bytes then
    return fail("cannot read " .. path .. ": " .. (read_err or "unknown error"))
  end
  local size = buffer.len(bytes)
  if size > MAX_INPUT_BYTES then
    return fail(
      string.format("%s is too large to view (%s; limit %s)", path, format_size(size), format_size(MAX_INPUT_BYTES))
    )
  end

  local info, probe_err = makima.image.probe(bytes)
  if not info then
    return fail(path .. " is not an image (" .. (probe_err or "unrecognized format") .. ")")
  end
  local media_type = MEDIA_TYPES[info.format]
  if not media_type then
    return fail("unsupported image format " .. info.format .. ": only png, jpeg, gif, and webp can be viewed")
  end

  -- Decoded only to catch a corrupt file: shipped, it poisons message history
  -- and fails every later request.
  local img, decode_err = makima.image.decode(bytes)
  if not img then
    return fail("cannot decode " .. path .. ": " .. (decode_err or "unknown error"))
  end

  return {
    llm_output = caption(path, size, info.width, info.height),
    image = { media_type = media_type, data = makima.base64.encode(bytes) },
  }
end

makima.api.register_tool({
  name = "view_image",
  kind = "read",
  description = DESCRIPTION,
  -- No interpreter audience: the code_execution bridge flattens tool output
  -- to text, so the pixels could never reach the model from there.
  audiences = { "main", "research_sub", "general_sub" },

  schema = {
    type = "object",
    properties = {
      path = {
        type = "string",
        description = "Path to the image file",
        required = true,
        alias = "file_path",
      },
    },
  },

  header = function(input)
    local buf = makima.ui.buf()
    buf:line({ { shorten_path(input.path or ""), "path" } })
    return buf
  end,

  handler = function(input, ctx)
    local raw = input.path
    if not raw then
      return fail("error: path is required")
    end
    local path, path_err = ctx:resolve_path(raw)
    if not path then
      return fail("error: " .. tostring(path_err))
    end
    local meta = makima.fs.metadata(path)
    if not meta then
      return fail("error: path not found: " .. path)
    end
    if meta.is_dir then
      return fail("error: " .. path .. " is a directory")
    end
    local kind_err = regular_file.check(path, meta)
    if kind_err then
      return fail("error: " .. kind_err)
    end
    return load_image(path)
  end,
})
