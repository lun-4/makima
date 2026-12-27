--!strict
-- The only module plugins need: contracts, definitions and the context every side effect goes through.

local native = require '@ukai-native'

local plugin = {}

-- `witness` carries the service type, so `Context:require` knows what it returns.
export type Contract<T> = {
  read name: string,
  read version: number,
  read witness: (T) -> T,
}

export type Effect = {
  read dispose: (Effect) -> (),
}

-- Names an activation and nothing else. A provider's registering methods take one, so what they register is
-- released when that activation ends.
export type Owner = {
  read active: (Owner) -> boolean,
}

-- What a handler, a task and a method that ukai calls get last: the run that they are in. Nothing outside of it says
-- so, because several runs of one plugin may wait at the same time.
export type Call = {
  -- Tells runs apart, for example in a log.
  read task: number,
  -- Whether the plugin was stopped or replaced while this waited, so that nobody needs the rest.
  read cancelled: (Call) -> boolean,
  -- Whether the composition lets the plugin use `value` with a contract that it requires, as in
  -- `call:permits(threads, 'projects', id)`.
  read permits: <T>(Call, contract: Contract<T>, dimension: string, value: string) -> boolean,
}

export type Context = {
  read owner: Owner,
  read require: <T>(Context, Contract<T>) -> T,
  -- Runs `acquire` and keeps the inverse it returns for unload.
  read effect: (Context, acquire: () -> () -> ()) -> Effect,
  -- As `effect`, on behalf of `owner`: the inverse runs when that activation ends.
  read acquire: (Context, owner: Owner, acquire: () -> () -> ()) -> Effect,
  -- As `acquire`, for something that is used meanwhile: `acquire` returns it and its inverse.
  read resource: <T>(Context, owner: Owner, acquire: () -> (T, () -> ())) -> (T, Effect),
  -- Awaited before any inverse runs, within a deadline.
  read drain: (Context, finish: () -> ()) -> Effect,
  -- Starts a task that may yield. It is cancelled at unload, and an error while loading fails the activation.
  read spawn: (Context, task: (call: Call) -> ()) -> Effect,
  read child: <C>(Context, Definition<C>) -> (),
  read active: (Context) -> boolean,
}

-- Serves a declared contract. A provider may publish from a task after `init` returned. Its consumers wait.
export type Publish = <T>(Contract<T>, T) -> ()

type AnyContract = { read name: string, read version: number, read witness: (never) -> unknown }

-- As in `@ukai-schema`. `parse` checks settings, and says with its second argument where a problem is.
export type Schema<S, I = unknown> = {
  read parse: (value: unknown, at: string?) -> S,
  -- Only carries the type of what `ukai.luau` may say.
  read accepts: ((given: I) -> ())?,
}

-- `C` is what `plugin.configure` takes for it.
export type Definition<C = unknown> = {
  read accepts: ((given: C) -> ())?,
  read name: string,
  read requires: { AnyContract },
  read provides: { AnyContract },
  read exclusive: boolean,
  read parse: (unknown) -> unknown,
  read start: (activation: number, settings: unknown) -> (),
}

export type Spec<S, C = unknown> = {
  read name: string,
  read requires: { AnyContract }?,
  read provides: { AnyContract }?,
  -- Two activations cannot run at once, so a replacement stops this one first.
  read exclusive: boolean?,
  read schema: Schema<S, C>?,
  read init: (Context, S, Publish) -> (),
}

export type ProviderSpec<S, T, C = unknown> = {
  read name: string,
  read contract: Contract<T>,
  read requires: { AnyContract }?,
  read exclusive: boolean?,
  read schema: Schema<S, C>?,
  read build: (Context, S) -> T,
}

export type ConsumerSpec<S, C = unknown> = {
  read name: string,
  read requires: { AnyContract }?,
  read schema: Schema<S, C>?,
  read init: (Context, S) -> (),
}

local activations: { [Owner]: number } = setmetatable({}, { __mode = 'k' }) :: any
local definitions: { [unknown]: boolean } = setmetatable({}, { __mode = 'k' }) :: any

local function keyOf(contract: AnyContract): string
  return contract.name .. '@' .. contract.version
end

function plugin.contract<T>(spec: { read name: string, read version: number }): Contract<T>
  if type(spec.name) ~= 'string' or not string.find(spec.name, '^[%w-]+/[%w-]+$') then
    error("contract: name is 'authority/name', not " .. tostring(spec.name), 2)
  end
  if type(spec.version) ~= 'number' or spec.version < 1 or spec.version % 1 ~= 0 then
    error('contract: version is a positive integer, not ' .. tostring(spec.version), 2)
  end
  return table.freeze {
    name = spec.name,
    version = spec.version,
    witness = function(value: T): T
      return value
    end,
  }
end

-- Looks the provider up on every read, so a replaced provider serves the next call and an ended one raises.
local function serviceProxy(activation: number, key: string): unknown
  local view = table.freeze {
    __index = function(_self: unknown, field: unknown): unknown
      return native.read(activation, key, field)
    end,
    __newindex = function(_self: unknown, field: unknown): ()
      error('service ' .. key .. ' is read-only, so ' .. tostring(field) .. ' cannot be assigned', 2)
    end,
  }
  return table.freeze(setmetatable({}, view :: any) :: any)
end

local function effectHandle(activation: number, id: number): Effect
  return table.freeze {
    dispose = function(_self: Effect): ()
      local inverse = native.take(activation, id)
      if inverse then
        inverse()
      end
    end,
  }
end

local function acquireOn(activation: number, acquire: () -> () -> ()): Effect
  native.check(activation)
  local inverse = acquire()
  if type(inverse) ~= 'function' then
    error('effect: acquire returns the function that undoes it, not a ' .. type(inverse), 3)
  end
  local kept, id = pcall(native.effect, activation, 'inverse', inverse)
  if not kept then
    inverse()
    error(id, 3)
  end
  return effectHandle(activation, id :: number)
end

local function contextFor(activation: number, requires: { AnyContract }): Context
  local owner: Owner = table.freeze {
    active = function(_self: Owner): boolean
      return native.active(activation)
    end,
  }
  activations[owner] = activation
  native.own(activation, owner)
  local function ownedBy(target: Owner): number
    local owning = activations[target]
    if owning == nil then
      error('acquire: the owner is not a context owner', 3)
    end
    return owning
  end
  local services: { [string]: unknown } = {}
  for _, contract in requires do
    services[keyOf(contract)] = serviceProxy(activation, keyOf(contract))
  end
  return table.freeze {
    owner = owner,
    require = function<T>(_self: Context, contract: Contract<T>): T
      local service = services[keyOf(contract)]
      if service == nil then
        error('require: ' .. keyOf(contract) .. ' is not declared in requires', 2)
      end
      return service :: T
    end,
    effect = function(_self: Context, acquire: () -> () -> ()): Effect
      return acquireOn(activation, acquire)
    end,
    acquire = function(_self: Context, target: Owner, acquire: () -> () -> ()): Effect
      return acquireOn(ownedBy(target), acquire)
    end,
    resource = function<T>(_self: Context, target: Owner, acquire: () -> (T, () -> ())): (T, Effect)
      local value: T
      local effect = acquireOn(ownedBy(target), function()
        local acquired, inverse = acquire()
        value = acquired
        return inverse
      end)
      return value, effect
    end,
    drain = function(_self: Context, finish: () -> ()): Effect
      return effectHandle(activation, native.effect(activation, 'drain', finish))
    end,
    spawn = function(_self: Context, task: (call: Call) -> ()): Effect
      return effectHandle(activation, native.spawn(activation, task))
    end,
    child = function<C>(_self: Context, definition: Definition<C>): ()
      if not definitions[definition] then
        error('child: not a plugin definition', 2)
      end
      native.child(activation, definition)
    end,
    active = function(_self: Context): boolean
      return native.active(activation)
    end,
  } :: Context
end

local function identity(value: unknown): unknown
  return value
end

function plugin.define<S, C>(spec: Spec<S, C>): Definition<C>
  if type(spec.name) ~= 'string' or spec.name == '' then
    error('define: name is a non-empty string', 2)
  end
  if type(spec.init) ~= 'function' then
    error('define: init is a function, not a ' .. type(spec.init), 2)
  end
  local requires = table.freeze(table.clone(spec.requires or {}))
  local provides = table.freeze(table.clone(spec.provides or {}))
  local schema = spec.schema
  local definition: Definition<C> = table.freeze {
    accepts = if schema then schema.accepts else nil,
    name = spec.name,
    requires = requires,
    provides = provides,
    exclusive = spec.exclusive == true,
    parse = if schema then schema.parse :: (unknown) -> unknown else identity,
    start = function(activation: number, settings: unknown): ()
      local publish = function<T>(contract: Contract<T>, service: T): ()
        native.publish(activation, keyOf(contract), service)
      end
      spec.init(contextFor(activation, requires), settings :: any, publish)
    end,
  }
  definitions[definition] = true
  return definition
end

function plugin.provider<S, T, C>(spec: ProviderSpec<S, T, C>): Definition<C>
  return plugin.define {
    name = spec.name,
    requires = spec.requires,
    provides = { spec.contract } :: { AnyContract },
    exclusive = spec.exclusive,
    schema = spec.schema,
    init = function(context: Context, settings: S, publish: Publish): ()
      publish(spec.contract, spec.build(context, settings))
    end,
  }
end

function plugin.consumer<S, C>(spec: ConsumerSpec<S, C>): Definition<C>
  return plugin.define {
    name = spec.name,
    requires = spec.requires,
    schema = spec.schema,
    init = function(context: Context, settings: S, _publish: Publish): ()
      spec.init(context, settings)
    end,
  }
end

-- Limits on what an entry may do with a contract: allowed values by dimension, such as `methods`.
export type Narrow = { [string]: { [string]: { string } } }

-- An entry of the composition: a plugin, a group of entries, or a group from another file.
export type Entry = {
  read id: string,
  -- A file in the plugin folder without its ending. What ukai brings begins with `@ukai/`.
  read package: string?,
  read config: unknown,
  read entries: { Entry }?,
  -- A file that returns `{ Entry }`, relative to this one.
  read include: string?,
  -- Ids of the projects whose threads use what is isolated here.
  read projects: { string }?,
  read disabled: boolean?,
  -- Contracts that get a provider of their own in here: a list, or names of realms to share them in.
  read isolate: ({ string } | { [string]: string })?,
  read narrow: Narrow?,
}

-- What `ukai.luau` returns. Entries are named by path, as in `group/child`.
export type Composition = {
  read add: { Entry }?,
  read enable: { string }?,
  read disable: { string }?,
  read configure: { [string]: unknown }?,
  -- Another package for an entry, which stays as the fallback. A spawner and a transfer policy have none.
  read replace: { [string]: string | { read package: string, read config: unknown } }?,
  read narrow: { [string]: Narrow }?,
  -- The `ukai/` contracts that each entry of yours may use.
  read grants: { [string]: { string } }?,
}

-- Returns its argument, so that the type checker knows what it is.
function plugin.compose(composition: Composition): Composition
  return composition
end

-- Settings for an entry that runs `target`, as in `plugin.configure(require '@user/busy') { name = 'x' }`. The type
-- checker compares them with the schema there, and a wrong one raises here.
function plugin.configure<C>(target: Definition<C>): (config: C) -> C
  return function(config: C): C
    target.parse(config)
    return config
  end
end

-- As `compose`, for a file that is included.
function plugin.entries(entries: { Entry }): { Entry }
  return entries
end

-- Runs `connect` whenever a provider of `contract` is there, without making the parent wait for one.
function plugin.connectOptional<T>(context: Context, contract: Contract<T>, connect: (Context, T) -> ()): ()
  context:child(plugin.consumer {
    name = contract.name,
    requires = { contract } :: { AnyContract },
    init = function(child: Context, _settings: unknown): ()
      connect(child, child:require(contract))
    end,
  })
end

return table.freeze(plugin)
