-- Tells a key that is held down from one that is pressed again. A terminal
-- sends the same event for both, so only the time between presses differs.

-- A held key repeats faster than this, and a hand is slower.
local REPEAT_GAP_MS = 120
local MS_PER_SEC = 1000
local NANOS_PER_MS = 1000000

local HeldKey = {}
HeldKey.__index = HeldKey

function HeldKey.new()
  return setmetatable({}, HeldKey)
end

-- Call this when the key did something that holding it must not do again.
function HeldKey:watch()
  self.last = makima.time.now()
end

-- Call this for every other key.
function HeldKey:release()
  self.last = nil
end

-- Whether this press of a watched key comes from holding it. The first repeat
-- comes after a pause, so it looks like a new press. Only the one after it
-- tells, and the caller then takes back what the first one started.
function HeldKey:is_repeat()
  local last = self.last
  if not last then
    return false
  end
  local now = makima.time.now()
  self.last = now
  return (now.secs - last.secs) * MS_PER_SEC + (now.nanosecs - last.nanosecs) / NANOS_PER_MS < REPEAT_GAP_MS
end

return HeldKey
