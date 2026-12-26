--!strict
-- What may be copied between machines, what a copy is called, and when to ask first.

local plugin = require '@ukai-plugin'
local schema = require '@ukai-schema'
local transfer = require '@ukai-contracts/transfer'

local GIB = 2 ^ 30

local settings = schema.object {
  -- Clients ask before they start a bigger copy.
  confirm_above_bytes = schema.default(schema.number, GIB),
  -- A copy of a worktree has no history.
  allow_worktrees = schema.default(schema.boolean, false),
}

return plugin.consumer<<schema.Output<typeof(settings)>>> {
  name = 'transfer-policy',
  requires = { transfer },
  schema = settings,
  init = function(context, config)
    context:require(transfer):govern(context.owner, {
      send = function(_self: transfer.Policy, sending: transfer.Sending): transfer.Verdict
        if sending.worktree and not config.allow_worktrees then
          return { reject = 'primary is a worktree. Make the main checkout the primary' }
        end
        return {}
      end,
      receive = function(_self: transfer.Policy, receiving: transfer.Receiving): transfer.Decision
        local bytes = receiving.bytes
        return {
          folder = receiving.name,
          confirm = if bytes and bytes > config.confirm_above_bytes
            then string.format('that is a lot: %.1f GiB', bytes / GIB)
            else nil,
        }
      end,
    })
  end,
}
