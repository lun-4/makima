# Vision

makima is an extensible harness for AI coding agents built on a small, durable Rust kernel and a programmable Luau guest environment. It defines the target architecture and design principles makima is built toward.

In this architecture, the native host provides a dependable foundation for state persistence and concurrent execution, while the surrounding agent behavior lives in guest plugins. By building the default capabilities on the same public contracts available to any user, every part of the workflow is meant to be customizable or replaceable without forking the core.

The session engine is decoupled from presentation so that a single runtime can be deployed anywhere and driven from any interface. Sessions run as a durable graph of actors that scales from a single interactive prompt to a coordinated swarm of subagents, paired with responsive interface affordances that make it easy to guide the agent while work is in flight.

makima began as a hardfork of [maki](https://github.com/tontinton/maki). While good ideas from upstream are still welcome, makima has no obligation to preserve compatibility with `maki` and will freely redesign any subsystem or API to serve its own architectural goals.

## Design touchstones

makima combines five properties from existing harnesses and tools into a single architecture:

| Reference | Property adopted by makima |
| :--- | :--- |
| [maki.sh](https://maki.sh/) | Native runtime performance, immediate startup, 60 FPS terminal rendering, and non-blocking background execution. |
| [pi.dev](https://pi.dev/) | A thin, policy-free core that adapts to the user's workflow rather than enforcing a fixed set of opinions. |
| [deepseek-harness](https://github.com/deepseek-ai/deepseek-harness) | Interoperable extensibility where capabilities compose as plugins with explicit contracts and revertible effects. |
| [polytoken.dev](https://polytoken.dev/) | Deliberate UX craft, live human-in-the-loop steerability, and transparent, inspectable prompts and modes. |
| [prime-agent](https://github.com/PrimeIntellect-ai/prime-agent) | Scalable multi-agent swarms and programmatic orchestration where agents spawn, message, and coordinate subagents. |

## Tight host, swappable guest

makima follows a "batteries included, batteries swappable" model. The default distribution ships a complete standard library of bundled Luau plugins in `makima-plugins`, so the harness works out of the box. Underneath, the Rust host remains agnostic to the policies those plugins implement.

Target architecture:

```
+-------------------------------------------------------------------+
| Frontends (TUI, ACP, Print/SDK, Web/GUI/Remote)                   |
+-------------------------------------------------------------------+
                                 |
                    Shared session projection & UI
                                 |
+-------------------------------------------------------------------+
| Luau Guest Layer (Cordis service graph)                           |
| Providers | Tools | Modes | Compaction | Commands | Splash | UI   |
+-------------------------------------------------------------------+
                                 |
                 Typed host primitives & capabilities
                                 |
+-------------------------------------------------------------------+
| Rust Kernel (makima-agent, makima-storage, makima-lua)            |
| Actor scheduler | Session journal | Authority | Net / FS / Syntax |
+-------------------------------------------------------------------+
```

### The Rust kernel

The Rust host owns correctness, durability, concurrency, and raw I/O performance:

- The [persistent actor scheduler and agent graph](https://github.com/lun-4/makima/pull/135), where each agent runs on a FIFO actor with [immutable per-turn configuration](https://github.com/lun-4/makima/pull/146) and [typed terminal outcomes](https://github.com/lun-4/makima/pull/78).
- The [single-writer session journal](https://github.com/lun-4/makima/pull/346) (transitioning toward [transactional SQLite storage](https://github.com/lun-4/makima/issues/43)), cross-process session locks, and reversible per-agent history forks.
- The [capability and authority boundary](https://github.com/lun-4/makima/issues/277), ensuring that handles never grant implicit privilege and that tool or subagent actions stay within their permitted scope.
- High-throughput native primitives for guest code: [streaming HTTP and credential storage](https://github.com/lun-4/makima/pull/201), [virtual filesystems](https://github.com/lun-4/makima/issues/345), [windowed file I/O](https://github.com/lun-4/makima/issues/285), tree-sitter parsing, fuzzy matching, process execution, and sandboxed Python execution.

Architecture tests enforce boundaries such as provider neutrality (the Rust kernel never names a specific model provider, vendor model prefix, or endpoint), serde-typed Lua boundaries, and leaf-only plugin embedding, while the core moves toward isolating the remaining host-known workflow details.

### The Luau guest layer

Domain behavior and policy belong in guest code. [Model providers](https://github.com/lun-4/makima/pull/201), [agent modes](https://github.com/lun-4/makima/issues/24), [compaction strategies](https://github.com/lun-4/makima/pull/369), [tier-based model selection](https://github.com/lun-4/makima/issues/89), tools, slash commands, and [home-screen splashes](https://github.com/lun-4/makima/pull/22) are implemented in (or moving into) Luau plugins, with host support kept policy-free where host involvement remains.

To keep guest code reliable and easy to replace without forking the repository, the plugin layer is evolving toward four guarantees:

1. Unprivileged defaults: bundled plugins use the same public Luau APIs and registration contracts as user plugins, and [lifecycle hooks](https://github.com/lun-4/makima/pull/391) allow user configuration to override or replace bundled behavior cleanly.
2. Composable service contracts: the flat plugin loader is moving to a [Cordis-inspired service graph](https://github.com/lun-4/makima/issues/347) with declared dependencies and revertible side effects, so any capability can be unloaded or swapped at runtime.
3. Static typing and execution isolation: plugins are written in [strictly typed Luau validated by `makima check`](https://github.com/lun-4/makima/issues/47), run with [invocation-scoped context](https://github.com/lun-4/makima/issues/349) rather than fragile global state, and respect [per-entry-point execution budgets](https://github.com/lun-4/makima/issues/254) and [bounded event queues](https://github.com/lun-4/makima/issues/171).
4. Native escape hatches: when pure Luau and host primitives are not sufficient, plugins can load [platform-specific native artifacts](https://github.com/lun-4/makima/issues/163) without patching the Rust core.

## One core, arbitrary views

makima separates session execution from presentation so that every interface shares a single core and viewmodel.

`makima-agent` owns the session pipeline, state projections, and [frontend-neutral session operations](https://github.com/lun-4/makima/pull/88). Frontends do not own session state or subagent lifecycles; they attach to the backend, render its projection, and submit typed operations. When a session restarts or a client reconnects, the backend [resumes the active agent graph from the journal](https://github.com/lun-4/makima/pull/346).

Replacing terminal-specific UI actions with a [frontend-neutral widget protocol](https://github.com/lun-4/makima/issues/159) will allow core views and guest plugin UIs to work identically across surfaces without reimplementing viewmodel logic:

- The native 60 FPS Ratatui TUI (`makima-ui`).
- Editor integrations over the Agent Client Protocol (`makima-acp`).
- Headless print and programmatic SDK modes for scripts and CI.
- Future persistent web, desktop, mobile, or VR clients ([such as `polymakima`](https://github.com/lun-4/makima/issues/120)).

## Durable agent graph and swarm scalability

Multi-agent work in makima is built on a durable actor topology rather than ad-hoc background tasks.

Every agent in a session is an actor managed by `AgentManagerHandle` with explicit parent-child links, [capability-scoped Lua handles](https://github.com/lun-4/makima/pull/160), and race-safe subtree cancellation. Agents delegate work asynchronously through `task_spawn`, yield their own turn capacity while observing exact turns with `task_wait`, steer running children with `task_send`, and close subtrees with `task_despawn`.

This foundation scales toward rich multi-agent swarms along two paths:

- Flexible agent topologies: adding [interprocess and inter-agent mailboxes](https://github.com/lun-4/makima/issues/30) for peer-to-peer coordination and [driving external agents over ACP as providers](https://github.com/lun-4/makima/issues/371).
- Programmatic orchestration: combining async subagent primitives with the sandboxed Python interpreter (`code_execution`) and Luau workflows so agents can fan out work, filter intermediate results in code, and pass structured outputs between subagents without polluting the root context window.

## Guided UX and context hygiene

A capable harness makes it effortless for a human operator to direct the agent and understand what it is doing.

makima invests heavily in interactive affordances that guide the user toward effective workflows:

- Input guidance: schema-derived command argument hints and ghost-text completions, fuzzy matching (`makima-match`), and [ubiquitous `@`-autocomplete with inline intent tokens](https://github.com/lun-4/makima/issues/378) (`@model`, `@skill`, `@subagent`, and [plugin-registered spans](https://github.com/lun-4/makima/issues/379)) let users route tasks to specific models or subagents inline.
- Live steerability: configuration changes, permission toggles, `/btw` side-queries, [conversation forking](https://github.com/lun-4/makima/issues/278), and subagent inspection happen mid-flight without stalling the active turn.
- Transparent abstractions: system prompts, modes, skills, and compaction handoffs are plain data and guest scripts that the user can inspect and edit, paired with full status-bar and `/usage` visibility into token usage, cache hit rates, and real vs. billed model costs.

While makima does not sacrifice ergonomics just to shave individual tokens, it aims to enforce prompt-cache economics and context hygiene as core systems invariants:

- Prefix invariance: keeping the [request prefix append-only across turns](https://github.com/lun-4/makima/issues/252) and keeping the [tool schema array immutable within a compaction segment](https://github.com/lun-4/makima/issues/363) so long-running sessions and `/btw` queries hit the provider prompt cache reliably.
- Programmable context management: offloading oversized tool outputs to per-session storage and delegating context reduction to [guest-defined compaction strategies](https://github.com/lun-4/makima/pull/369) (such as cache-friendly self-authored handoffs and [model-aware dynamic thresholds](https://github.com/lun-4/makima/issues/376)).

## Engineering principles

- Clean breaks over compatibility weight: when a format, API, or abstraction is wrong, replace it outright rather than carrying migration shims and deprecated paths.
- Strict complexity budgets: moving policy into Luau must shrink and simplify the Rust host; features that add disproportionate host machinery are redesigned until the core stays tight.
- Enforced boundaries: invariants such as provider neutrality, serde-typed Lua boundaries, leaf-only plugin embedding (`makima-plugins`), and the [Luau GC drop safety rule](https://github.com/lun-4/makima/pull/355) are guarded by automated architecture and lint checks.
- Agent-friendly structure: modules are kept small, cohesive, and fast to compile ([isolated plugin rebuilds](https://github.com/lun-4/makima/pull/380), [decoupled workspace crates](https://github.com/lun-4/makima/pull/377), deterministic tests without timing-dependent sleeps) so both humans and coding agents can modify makima quickly and safely.
