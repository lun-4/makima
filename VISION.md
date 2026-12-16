# Vision

makima is a self-modifiable AI coding harness for professionals, built on a small, durable Rust kernel and a programmable Luau guest environment, and designed to scale with the user's needs. This document defines its target architecture and design principles.

The Rust kernel provides durable state persistence and concurrent execution, and agent behavior lives in guest plugins built on public contracts so every part of the workflow can be customized or replaced. A decoupled session engine and a durable actor graph let a single runtime grow from one interactive prompt to a coordinated swarm of subagents across any frontend.

makima began as a hardfork of [maki](https://github.com/tontinton/maki) with no obligation to preserve upstream compatibility, freeing every subsystem and API to serve its own architecture.

## Design touchstones

makima combines five properties from existing harnesses and tools into a single architecture:

| Reference | Property adopted by makima |
| :--- | :--- |
| [maki.sh](https://maki.sh/) | Native runtime performance and non-blocking background execution. |
| [pi.dev](https://pi.dev/) | A thin, policy-free core that adapts to any workflow. |
| [deepseek-harness](https://github.com/deepseek-ai/deepseek-harness) | Interoperable extensibility where capabilities compose as plugins with explicit contracts and revertible effects. |
| [polytoken.dev](https://polytoken.dev/) | Live human-in-the-loop steerability and transparent, inspectable prompts and modes. |
| [prime-agent](https://github.com/PrimeIntellect-ai/prime-agent) | Scalable multi-agent swarms and programmatic orchestration where agents spawn, message, and coordinate subagents. |

## Tight kernel, swappable guest

makima follows a "(swappable) batteries included" model: the default distribution ships a complete standard library of bundled Luau plugins over a policy-free Rust kernel.

Target architecture:

```
+-------------------------------------------------------------------+
| Rust Kernel                                                       |
| Actor scheduler | Session storage | Authority | Native primitives |
+-------------------------------------------------------------------+
                                 |
                Typed kernel primitives & capabilities
                                 |
+-------------------------------------------------------------------+
| Luau Guest Layer (Cordis service graph)                           |
| Providers | Tools | Modes | Compaction | Commands | UI            |
+-------------------------------------------------------------------+
                                 |
                    Shared session projection & UI
                                 |
+-------------------------------------------------------------------+
| Frontends (Terminal, ACP, Programmatic SDK, Web / GUI / Remote)   |
+-------------------------------------------------------------------+
```

### The Rust kernel

The Rust kernel owns correctness, durability, concurrency, and raw I/O performance:

- Durable actor scheduling for the session's agent graph, with immutable per-turn configuration and typed terminal outcomes.
- [Transactional SQLite storage](https://github.com/lun-4/makima/issues/43) with reversible per-agent history forks, giving users and tools a queryable database to analyze their own session history.
- A [capability and authority boundary](https://github.com/lun-4/makima/issues/277) ensuring handles carry only explicit privileges and actions stay within permitted scope.
- High-throughput native primitives exposed to guest plugins.

### The Luau guest layer

Domain behavior and policy (providers, tools, modes, compaction, commands, and UI) belong in Luau plugins. The plugin layer is built around four guarantees that keep guest capabilities composable and swappable:

1. **Unprivileged defaults:** bundled plugins use the same public Luau contracts as user plugins, and [lifecycle hooks](https://github.com/lun-4/makima/pull/391) let user configuration override or replace bundled behavior cleanly.
2. **Composable service contracts:** a [Cordis-inspired service graph](https://github.com/lun-4/makima/issues/347) declares dependencies and revertible side effects so any capability can be loaded, swapped, or unloaded at runtime.
3. **Static typing and scoped isolation:** plugins use [strictly typed Luau](https://github.com/lun-4/makima/issues/47) and [invocation-scoped context](https://github.com/lun-4/makima/issues/349), keeping extensions composable under concurrent execution.
4. **Native escape hatches:** plugins can load [platform-specific native artifacts](https://github.com/lun-4/makima/issues/163) whenever pure Luau and kernel primitives need extension.

## One core, arbitrary views

makima separates session execution from presentation so every surface attaches to a single runtime, renders a shared projection, and submits typed operations. When a session restarts or a client reconnects, the runtime resumes the active agent graph from storage.

A [frontend-neutral widget protocol](https://github.com/lun-4/makima/issues/159) allows core views and guest plugin UIs to render identically across surfaces:

- Interactive terminal clients.
- Editor integrations over the Agent Client Protocol (ACP).
- Headless and programmatic SDK interfaces for scripts and CI.
- Persistent web, desktop, mobile, or spatial clients (such as [`polymakima`](https://github.com/lun-4/makima/issues/120)).

## Durable agent graph and swarm scalability

Sessions run on a durable parent-child actor topology with capability-scoped handles, explicit turn observation, mid-flight steering, and race-safe subtree cancellation.

This foundation opens three axes for multi-model, multi-agent orchestration:

- **Multi-model coordination and accounting:** [tier-based model profiles](https://github.com/lun-4/makima/issues/89), structured per-agent and per-session state management, and usage and cost accounting (including cache hit rates and list vs. billed costs) let workflows route work across models and track what each run consumes.
- **Flexible agent meshes:** [interprocess and inter-agent mailboxes](https://github.com/lun-4/makima/issues/30) enable peer-to-peer coordination, and [external agents driven over ACP as providers](https://github.com/lun-4/makima/issues/371) let heterogeneous harnesses participate as first-class nodes.
- **Programmatic orchestration:** combining async subagent primitives with a sandboxed Python interpreter and Luau workflows lets agents fan out work, filter intermediate results in code, and pass structured outputs between agents while isolating intermediate data from the root context.

## Guided UX and context hygiene

makima keeps the operator in control while work is in flight and treats prompt-cache economics as a core systems invariant:

- **Extensible intent routing:** uniform `@`-completion and [inline intent tokens](https://github.com/lun-4/makima/issues/378) with [plugin-registered spans](https://github.com/lun-4/makima/issues/379) let users bind models, skills, subagents, or custom capabilities directly in any input surface.
- **Live steerability and inspectable artifacts:** configuration changes, side-queries, [conversation forking](https://github.com/lun-4/makima/issues/278), and subagent inspection happen mid-flight, backed by plain-data prompts, modes, skills, and handoffs that users can inspect and edit.
- **Prefix invariance:** keeping the [request prefix append-only](https://github.com/lun-4/makima/issues/252) and [tool schemas immutable within a compaction segment](https://github.com/lun-4/makima/issues/363) preserves provider prompt-cache hits across long sessions.
- **Programmable context management:** oversized tool outputs offload to session storage, and [guest-defined compaction strategies](https://github.com/lun-4/makima/pull/369) with [model-aware dynamic thresholds](https://github.com/lun-4/makima/issues/376) tailor context reduction to the workflow.

## Engineering principles

- **Clean breaks:** when a format, API, or abstraction is wrong, replace it outright so the architecture stays free of compatibility shims.
- **Strict complexity budgets:** moving policy into Luau must shrink and simplify the Rust kernel; features that add disproportionate kernel machinery are redesigned until the core stays tight.
- **Enforced boundaries:** architectural invariants (provider neutrality, typed Lua boundaries, leaf-only plugin embedding, and [Luau GC drop safety](https://github.com/lun-4/makima/pull/355)) are guarded by automated checks.
- **Decoupled architecture:** [workspace boundaries](https://github.com/lun-4/makima/pull/377) separate runtime domains, embedding, and frontends so each layer evolves independently.
