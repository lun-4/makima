# luau-check

Luau's type checker as a small Rust API: give it module names, a resolver and definition files, get back diagnostics. It runs in the same process as mlua.

## Origin

`src/check.cpp` and `src/lib.rs` started from the analyzer in [lunette](https://github.com/philpax/lunette), `crates/lunette-lovr/src/analyze.{cpp,rs}`, at commit `1d5b1e3a8e27c0c442feb9da11112e217723038d`.

lunette is MIT, copyright (c) 2026 philpax and the lunette contributors ([LICENSE-MIT](https://github.com/philpax/lunette/blob/main/LICENSE-MIT)). Only its crates `lunette-compositor` and `lunette-host-backends` have GPL code, and nothing here comes from those ([philpax/lunette#108](https://github.com/philpax/lunette/pull/108)). At the commit above all of it was still GPL: philpax approved using this code under MIT in [philpax/lunette#102](https://github.com/philpax/lunette/issues/102).

`vendor/luau` is [Luau](https://github.com/luau-lang/luau), MIT ([LICENSE.txt](vendor/luau/LICENSE.txt), [lua_LICENSE.txt](vendor/luau/lua_LICENSE.txt)):

- `Analysis` from tag `0.709` (`b968ef742741bb2b703afc3b3c53f06608c87481`), unmodified.
- The headers of `Ast`, `Config`, `Common`, `Compiler` and `VM` from the crate `luau0-src 0.18.3+luau709`, because mlua's build changes `lua.h`.

This crate depends on nothing in makima, so it can move to its own repository with `git subtree split`.

## One Luau per process

mlua already links Luau through `luau0-src`, without `Analysis`. A second full copy would clash with it, so this crate compiles only `Analysis` and takes everything else from mlua's archives.

Both halves must come from the same release and use the same defines (`build.rs`). The workspace pins `luau0-src` exactly, and a test compares the VM's `_VERSION` with the vendored tag. To bump Luau, update mlua, the pin, `vendor/luau` and that test together.

`luau0-src` does not tell build scripts where its headers are, and `mlua-sys` exports no `DEP_LUA_*` metadata, which is why the headers are vendored.

## Flags

Luau's feature flags are global to the process. The first check enables the flags that `Analysis` defines, as `luau-analyze` does, and leaves the VM, compiler and codegen flags alone. Two flags live in the parser that mlua shares:

- `LuauExplicitTypeInstantiationSyntax` (`f<<T>>()`): after a check, mlua accepts this syntax too. A host that wants it should call `Lua::set_fflag` at startup, so that it does not depend on whether a check ran.
- `LuauSolverV2`: only `Analysis` reads it.
