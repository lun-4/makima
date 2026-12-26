--!strict
-- What clients suggest for a new thread: the machine with the project's primary, or this one.

local plugin = require '@ukai-plugin'
local directory = require '@ukai-contracts/directory'
local nodes = require '@ukai-contracts/nodes'
local routing = require '@ukai-contracts/routing'

return plugin.provider<<unknown, routing.Service>> {
  name = 'routing',
  contract = routing,
  requires = { directory, nodes },
  build = function(context, _settings)
    local known = context:require(directory)
    local reachable = context:require(nodes)

    local function this(): string
      for _, node in known:nodes() do
        if node.this then
          return node.id
        end
      end
      error 'this machine is not in the directory'
    end

    local function nameOf(machine: string): string
      for _, node in known:nodes() do
        if node.id == machine then
          return node.name
        end
      end
      return machine
    end

    local function isReachable(machine: string): boolean
      for _, node in reachable:list() do
        if node.id == machine then
          return true
        end
      end
      return false
    end

    return {
      defaults = function(_self: routing.Service, place: routing.Where): routing.Defaults
        for _, project in known:projects() do
          if project.id == place.project then
            local machine = project.primary.machine
            return {
              machine = machine,
              warning = if isReachable(machine)
                then nil
                else `{nameOf(machine)} has the primary and is offline. A copy may be older or differ.`,
            }
          end
        end
        return { machine = this() }
      end,
    }
  end,
}
