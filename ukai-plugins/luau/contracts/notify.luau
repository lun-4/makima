--!strict
-- Generated from ukai-plugins/src/contracts.rs by `just gen-contracts`.
-- Tells the user something, also on a phone.

local plugin = require '@ukai-plugin'

export type Push = {
  read title: string,
  read body: string?,
  -- Opened by a tap.
  read thread: string?,
}

-- Something the user should hear about from the daemon itself.
export type Warning = {
  read text: string,
}

export type Service = {
  -- Without a client that shows it, the newest one per thread waits for the next.
  read push: (Service, push: Push) -> (),
  -- Calls `handler` with warnings of the daemon, such as that it has to be restarted.
  read subscribe: (Service, owner: plugin.Owner, handler: (Warning, call: plugin.Call) -> ()) -> (),
}

return plugin.contract<<Service>> { name = 'ukai/notify', version = 1 }
