-- Keeps the file tools away from paths that are neither a file nor a
-- directory. Opening a FIFO blocks until something writes to it, so a tool
-- that reads one hangs until the user cancels it.

local M = {}

-- Why {path} cannot be read as a file, or nil. {meta} is what
-- `makima.fs.metadata` returned for it. A missing path and a directory pass:
-- each tool has its own answer to those.
function M.check(path, meta)
  if meta and not meta.is_file and not meta.is_dir then
    return path .. " is not a regular file"
  end
  return nil
end

return M
