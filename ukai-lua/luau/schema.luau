--!strict
-- Describes the settings of a plugin. `parse` returns them checked and completed, or raises an error that says
-- which one is wrong.

export type Schema<S> = {
  read parse: (value: unknown, at: string?) -> S,
}

-- The settings that a table of schemas describes.
export type function Settings(fields: type)
  local settings = types.newtable()
  for name, field in fields:properties() do
    local parse = (field.read :: type):readproperty(types.singleton('parse')) :: type
    settings:setproperty(name, (parse:returns().head :: { type })[1])
  end
  return settings
end

-- The settings that a schema describes, as in `schema.Output<typeof(settings)>`.
export type function Output(schema: type)
  local parse = schema:readproperty(types.singleton('parse')) :: type
  return (parse:returns().head :: { type })[1]
end

local schema = {}

local function fail(expected: string, value: unknown, at: string?): never
  error((at or 'config') .. ' is ' .. expected .. ', not ' .. type(value), 0)
end

local function inside(at: string?, key: string): string
  return if at then at .. '.' .. key else key
end

local function entriesOf(value: unknown, at: string?): { [unknown]: unknown }
  if type(value) ~= 'table' then
    return fail('a table', value, at)
  end
  return value :: any
end

schema.string = table.freeze {
  parse = function(value: unknown, at: string?): string
    return if type(value) == 'string' then value else fail('a string', value, at)
  end,
} :: Schema<string>

schema.number = table.freeze {
  parse = function(value: unknown, at: string?): number
    return if type(value) == 'number' then value else fail('a number', value, at)
  end,
} :: Schema<number>

schema.boolean = table.freeze {
  parse = function(value: unknown, at: string?): boolean
    return if type(value) == 'boolean' then value else fail('a boolean', value, at)
  end,
} :: Schema<boolean>

function schema.optional<S>(inner: Schema<S>): Schema<S?>
  return table.freeze {
    parse = function(value: unknown, at: string?): S?
      return if value == nil then nil else inner.parse(value, at)
    end,
  }
end

function schema.default<S>(inner: Schema<S>, fallback: S): Schema<S>
  return table.freeze {
    parse = function(value: unknown, at: string?): S
      return if value == nil then fallback else inner.parse(value, at)
    end,
  }
end

function schema.array<S>(inner: Schema<S>): Schema<{ S }>
  return table.freeze {
    parse = function(value: unknown, at: string?): { S }
      local parsed: { S } = {}
      for index, item in entriesOf(value, at) do
        if type(index) ~= 'number' then
          return fail('a list', value, inside(at, tostring(index)))
        end
        table.insert(parsed, inner.parse(item, inside(at, tostring(index))))
      end
      return parsed
    end,
  }
end

function schema.map<S>(inner: Schema<S>): Schema<{ [string]: S }>
  return table.freeze {
    parse = function(value: unknown, at: string?): { [string]: S }
      local parsed: { [string]: S } = {}
      for key, item in entriesOf(value, at) do
        parsed[tostring(key)] = inner.parse(item, inside(at, tostring(key)))
      end
      return parsed
    end,
  }
end

-- A table with these fields and no others, so that a misspelled setting is noticed.
function schema.object<Fields>(fields: Fields): Schema<Settings<Fields>>
  local known: { [string]: Schema<unknown> } = fields :: any
  return table.freeze {
    parse = function(value: unknown, at: string?): Settings<Fields>
      local given = entriesOf(if value == nil then {} else value, at)
      for key in given do
        if known[tostring(key)] == nil then
          error('there is no setting ' .. inside(at, tostring(key)), 0)
        end
      end
      local parsed: { [string]: unknown } = {}
      for key, field in known do
        parsed[key] = field.parse(given[key], inside(at, key))
      end
      return parsed :: any
    end,
  }
end

return table.freeze(schema)
