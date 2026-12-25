-- How a request that failed and is sent again reads, the same in the bar and in
-- a window. A retry is `{ message, attempt, deadline_ms }`, from an agent view
-- or from `AgentTurn:retry`.

local ERROR = "status_retry_error"
local INFO = "status_retry_info"
local RETRYING_IN = " · retrying in "
local MS_PER_SEC = 1000
local NANOS_PER_MS = 1000000

local M = {}

local function spans(retry, countdown)
  return {
    { retry.message, ERROR },
    { RETRYING_IN, INFO },
    countdown,
    { " (#" .. tostring(retry.attempt) .. ")", INFO },
  }
end

-- For a bar item: the host counts down.
function M.bar_spans(retry)
  return spans(retry, { countdown_to = retry.deadline_ms, style = INFO })
end

-- For a buffer row: the time left as of now, rounded as the bar does.
function M.buf_spans(retry)
  local now = makima.time.now()
  local now_ms = now.secs * MS_PER_SEC + now.nanosecs // NANOS_PER_MS
  local left = math.max(retry.deadline_ms - now_ms, 0) // MS_PER_SEC
  return spans(retry, { string.format("%ds", left), INFO })
end

return M
