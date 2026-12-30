--!strict
-- Generated from ukai-plugins/src/contracts.rs by `just gen-contracts`.
-- Copies of projects between machines.

local plugin = require '@ukai-plugin'

export type NewCopy = {
  read project: string,
  -- The machine that gets the copy.
  read to: string,
  -- The primary when absent.
  read from: string?,
}

-- A folder that another machine wants a copy of, asked on the machine that has it.
export type Sending = {
  read project: string,
  read path: string,
  -- Its history is somewhere else, so a copy would have none.
  read worktree: boolean,
}

export type Verdict = {
  -- Why this must not happen.
  read reject: string?,
}

-- A copy to be made, asked on the machine that gets it.
export type Receiving = {
  read project: string,
  read name: string,
  read from: string,
  -- Known when the user is told about the copy, and not any more when it starts.
  read files: number?,
  read bytes: number?,
}

export type Decision = {
  -- Why this must not happen.
  read reject: string?,
  -- What the folder is called. The daemon makes it a plain and unique name.
  read folder: string?,
  -- Clients show this and ask before they start the copy.
  read confirm: string?,
}

-- Asked about every copy. The first refusal counts.
export type Policy = {
  read send: ((Policy, Sending, call: plugin.Call) -> Verdict)?,
  read receive: ((Policy, Receiving, call: plugin.Call) -> Decision)?,
}

export type Service = {
  -- Returns the id of the copy, which goes on by itself.
  read start: (Service, copy: NewCopy) -> string,
  -- Asks `policy` about every copy until the owner's activation ends. Call it in `init`: until
  -- then nobody knows that there is a policy.
  read govern: (Service, owner: plugin.Owner, policy: Policy) -> (),
}

return plugin.contract<<Service>> { name = 'ukai/transfer', version = 1 }
