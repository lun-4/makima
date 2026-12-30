--!strict
-- Tells the user when a thread waits for them, is done or failed, and what the daemon warns about.

local plugin = require '@ukai-plugin'
local schema = require '@ukai-schema'
local notify = require '@ukai-contracts/notify'
local threads = require '@ukai-contracts/threads'

local settings = schema.object {
  permission = schema.default(schema.boolean, true),
  question = schema.default(schema.boolean, true),
  finished = schema.default(schema.boolean, true),
  failed = schema.default(schema.boolean, true),
}

local TITLES: { [threads.Happening]: string } = {
  permission = 'A thread asks for permission',
  question = 'A thread has a question',
  finished = 'A thread is done',
  failed = 'A thread failed',
}

return plugin.consumer<<schema.Output<typeof(settings)>>> {
  name = 'notifications',
  requires = { threads, notify },
  schema = settings,
  init = function(context, config)
    local pushes = context:require(notify)
    local wanted: { [threads.Happening]: boolean } = {
      permission = config.permission,
      question = config.question,
      finished = config.finished,
      failed = config.failed,
    }
    context:require(threads):subscribe(context.owner, function(event: threads.ThreadEvent)
      -- Whoever follows the thread sees it there.
      if wanted[event.kind] and event.thread.attached == 0 then
        pushes:push { title = TITLES[event.kind], body = event.thread.cwd, thread = event.thread.id }
      end
    end)
    pushes:subscribe(context.owner, function(warning: notify.Warning)
      pushes:push { title = warning.text }
    end)
  end,
}
