--!strict
-- Types of the host functions behind `@ukai-plugin`. Plugins cannot require this module.

export type Native = {
  read check: (activation: number) -> (),
  read active: (activation: number) -> boolean,
  -- Lets Rust tell whose an owner is.
  read own: (activation: number, owner: unknown) -> (),
  read effect: (activation: number, kind: 'inverse' | 'drain', run: () -> ()) -> number,
  read take: (activation: number, effect: number) -> (() -> ())?,
  read spawn: (activation: number, task: (call: any) -> ()) -> number,
  read read: (activation: number, contract: string, field: unknown) -> unknown,
  read publish: (activation: number, contract: string, service: unknown) -> (),
  read child: (activation: number, definition: unknown) -> (),
}

return (nil :: any) :: Native
