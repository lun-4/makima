# #120: ukai, a persistent multi-machine agent daemon

## Status: APPROVED (2026-12-21)

Base: `origin/mistress` at `84967f4fc` (includes #442, Lua bars and toasts); start implementation from the latest `origin/mistress`. Design settled in grilling sessions with luna, a review round whose decisions luna confirmed (V1 to V12, A1 to A3), and later review rounds (Opus 5.6 plan review, approved) whose decisions luna also confirmed (S2c, Q5d, I6b to I6e, B1b, C3b, P2b, P2c, V9e, L4). The decision log is authoritative when anything below seems ambiguous.

**Changed on 2026-12-27:** makima is one process again, `/rc` closes a session here and opens it there, and ukai is a codebase beside makima. `120-ukai-split.md` has the design and wins where this file still says otherwise. The rows below are changed to match.

## Name

The product is **ukai**. Issue #120 and early notes call it "polymakima"; that name is retired.

- `ukai` is also the prefix: crates (`ukai-daemon`, `ukai-net`), contract authorities (`ukai/workers`), the protocol namespace (`_ukai/threads/list`), the composition file (`ukai.luau`) and the state directory (`~/.local/state/ukai/`).
- All commands of ukai are below `makima ukai`, the daemon too (`makima ukai daemon`). `ukai` is a second name of the binary for `makima ukai`.
- Names that belong to makima itself (`makima worker`, the worker protocol's `_makima/` namespace) stay makima's.

## Goal

Ship a ukai MVP where:

- every device with a native install runs makima as both a daemon (host) and a client;
- machines and a phone enroll with each other over iroh;
- a thread runs on a chosen machine, inside a project folder that ukai copies there if needed;
- the thread keeps running when every client is gone;
- several ukai clients (a new ukai TUI, a web client, a phone) attach to one thread, render its plugin UI, answer its permission requests and questions, and catch up after reconnecting;
- a running makima TUI session can be handed to the local daemon with `/rc`;
- daemon policy is written in fully typed Luau on a complete Cordis runtime, so it can be extended and replaced.

## Two kinds of program, two protocols

ukai keeps single-host makima and the multi-host daemon apart:

| | Single-host makima | ukai |
|---|---|---|
| Programs | the makima TUI, one process with all its sessions | `makima ukai daemon` with a worker for each thread, the ukai TUI, the web client, phones |
| Lua | one VM (makima plugins) | one VM in the daemon (Cordis, ukai plugins), one in each worker (makima plugins) |
| Protocol | **worker protocol**: ACP plus `_makima/*`, inside the process | **ukai protocol**: `_ukai/*`, plus a channel that carries worker protocol traffic for one thread |
| Network | none for its own sessions, loopback after `/rc` | iroh between devices, loopback between a ukai TUI and its daemon |

The makima TUI never speaks iroh or the ukai protocol. Its only links to ukai are `/rc` and showing a session that the local daemon runs, both through interfaces that ukai implements.

## Decision log

### Projects and transfer

| # | Decision |
|---|---|
| Q1 | A project is `{id, name, primary: (machine, path)}`, merged per project id, last writer wins. Each copy is its own directory entry `{project, machine, path, copied_at, from, created_by_ukai}`, keyed by (project, machine), so two copies made at the same time on different machines never overwrite each other (I13). |
| Q2 | Transfer is one-way. ukai only sends code out. Syncing, conflicts and remotes are the user's and their VCS's job. |
| Q3 | Projects are created explicitly: "Add folder" in a ukai client, or `makima ukai project add [path]`, which talks to the local daemon over the loopback ukai protocol. Starting the ukai TUI in an unknown folder offers a one-click "add this folder as a project?". The makima TUI knows nothing about projects (V4). Nothing is created silently. |
| Q4 | Copies land in `<data_dir>/projects/<name>-<short id>/` on the target. Each machine can change the root in its config. The user never picks a path per transfer. |
| Q5, V2, A1 | Everything in the folder is sent except what is ignored, the way git decides it. In a folder inside a git repository (including colocated jj repositories), the file set is exactly `git ls-files -z --cached --others --exclude-standard`, run from the project folder: tracked files are always sent even if an ignore pattern matches them, untracked files follow every ignore rule git applies (nested `.gitignore`, `.git/info/exclude`, and the global `core.excludesFile`). |
| Q5c | Elsewhere (no git, or a non-colocated jj repository) the `ignore` crate walks with `hidden(false)`, `ignore(false)`, `parents(false)`, `require_git(false)`, `git_ignore`, `git_exclude` and `git_global` on, so only the folder's own `.gitignore` files and the global excludes apply, never `.ignore` files or `.gitignore` files above the folder. `.git/` and `.jj/` are not part of the working tree: they are sent whole and no ignore file is read inside them. There is no `.pmignore` and no special rule for `.env*`. |
| Q5d | The `git ls-files` set is completed per repository: paths listed by `--cached` that no longer exist on disk are skipped; a submodule (listed as a gitlink) and an untracked nested repository (listed as a directory) are entered and the same command runs inside them, recursively, and their own `.git` is sent whole. A project folder that is a subdirectory of a repository, not its root, is refused at transfer time ("the project is inside a repository: make the repository root the project"), because the copy would have no `.git/` and Q11's `git pull` could not work. If `git` is not installed, the `ignore` crate walk (Q5c) is used with a warning that tracked files matching an ignore pattern are not sent. |
| Q6 | Threads on one machine share that machine's copy of a project. No per-thread worktree or workspace in the MVP. |
| Q7 | Transfer format: tar plus zstd over one iroh QUIC stream. A failed transfer restarts from zero. No dedupe. |
| Q8 | The primary machine's daemon streams straight to the target daemon. The requesting client only starts it and shows progress. Enrolled machines accept copies without confirmation. |
| Q9, Q9b | If the primary is offline, the user gets a warning ("primary elpis is offline. Copy from another copy? It may be older or differ."), picks a copy from a list (machine and copy date), and the new copy records its source. |
| Q10 | ukai provides no syncing, tunnels, remote helpers or custom remotes. |
| Q11, Q11b | An existing copy is used as it is. To update it, the user tells the thread to `git pull` (or the VCS equivalent). Projects without a forge are the user's problem. The project view lists each copy as `machine · path · copied <date> from <source>`, as information only. |
| Q12 | Removing a copy deletes its folder on that machine, after a confirmation that shows the path. Removing a project deletes only the record, never any folder. ukai only deletes folders it created, and only when asked to. Copies with `created_by_ukai: false` (former primaries, Q13) are never deleted: removing one only removes its entry. **2026-12-27, luna and philpax:** whether ukai made a folder is what the machine with the folder remembers in its own `ukai.db`. `created_by_ukai` in the directory is only for people, as any node could write it. |
| Q13 | "Make primary" on any copy reassigns the primary and removes that copy's entry, keeping its `created_by_ukai` value on the project's primary record. The old primary becomes a copy entry carrying its own preserved value (`false` for a folder the user added), so threads bound to it keep a location and a later demotion restores the right flag. Nothing is reassigned automatically. |
| Q14 | A copy streams into `<root>/.incoming-<id>/` and is renamed into place only when complete. The thread exists right away, shows "copying…", and its first turn starts after the rename. A failed copy shows the error and the thread never runs on a partial tree. Leftover `.incoming-*` folders are removed at daemon start. **2026-12-23, review:** `<id>` alone proves nothing in a folder that the user already had, so `ukai.db` records every `.incoming-` and `.removing-` folder before it is made, and only recorded ones are deleted at start. A message that a thread does not take stays first in line and the thread shows why. The daemon hands it over again after a crash in between, so it may arrive twice and is never lost: the journal has no id of the message that would tell. |
| Q15 | On the primary machine, a thread works in the live primary folder, as makima does today. |
| Q16 | The agent does not know it runs under ukai. No prompt changes. |
| Q17, Q17b | The message box has project and machine dropdowns, and they are the source of truth. `@project:` and `@node:` completion set the dropdowns, and the token is removed from the message the model sees. |
| Q17c | Changing the project resets the machine to the project's primary, unless the user already chose a machine while writing this message. Machine entries are labelled `has copy`, `will copy · <size>` or `offline`. An offline primary shows the Q9 warning on send. |
| Q17d | "No project" creates a scratch thread in `<data_dir>/scratch/<thread id>/` on the chosen machine. No copy, no project record. |
| Q18 | Threads started at the same time for the same (project, machine) share one transfer. |
| Q19 | Before sending: show the size after ignore rules and ask for confirmation above 1 GB. Refuse if the primary is a git worktree (`.git` is a file) or a secondary jj workspace (`.jj/repo` is a file), with "primary is a worktree. Make the main checkout the primary". Symlinks are sent as symlinks and never followed. File permissions are kept. |
| Q20 | Missing copy: its threads stay readable but cannot start turns, and offer "copy again". Missing primary: an error naming the path, with a "relocate" action that updates it. |
| Q21 | A thread is bound to one (project, machine) for life. In an existing thread the dropdowns show that binding and are disabled. Moving threads between machines is out of scope; migrations may come later. |
| Q22 | A thread's journal lives in the `makima.db` of the machine that runs it. Clients build the thread list by asking every enrolled daemon. Threads on an offline machine show greyed out, and their history is unavailable until it returns. Clients may cache for display only. |

### Processes, storage and lifecycle

| # | Decision |
|---|---|
| I1 | One binary. Daemon, worker and both TUIs are subcommands of `makima`. ukai's are all below `makima ukai`, and the name `ukai` stands for that. |
| I4 | `/rc` is in the MVP. |
| I8, V5 | The makima TUI runs all its sessions in its own process, and talks to them over the worker protocol all the same. Only the daemon starts workers: one `makima worker` process for each thread, which a spawner can put into a sandbox (B1). There is one Lua VM in makima, one in each worker (makima plugins) and one in the daemon (Cordis). **2026-12-27, luna and philpax, overrides one worker for each tab:** plain makima must not start a second process, and one process needs less memory and one set of MCP servers. A crash ends every session in it, so the journal has to bring them back whole. |
| V4 | The makima TUI never depends on the daemon. It opens `makima.db` directly whether or not a daemon runs. Only `/rc` and sessions that the daemon runs involve the daemon. |
| S2 | `/rc` hands over the session on screen. It finds the daemon (I9, P1), asks whether it would take the session, and waits until nothing runs in it: no turn, no tool call, no background job, no open question. Meanwhile the session goes on as usual. The wait has no limit; `/rc` shows what it waits for, offers to stop a background job, and cancels when it is run again. **2026-12-27, luna and philpax:** waiting for the turn is new. What runs would end with the session; carrying it over is later work. |
| S2b | Then makima takes no new input, flushes the writer and closes the session, which releases its lease. It asks the daemon to open it, with the id, the folder, the flags of the session, and for the first worker only `--yolo`, `--trust` and the environment of the shell, which the daemon keeps in memory. The daemon records the thread in the ukai database, starts a worker, and answers once that has the session open. The tab becomes a client of the thread; the other tabs stay. **2026-12-27, luna and philpax, overrides the move of a live worker** with its store and lease. |
| S2c | A failed handoff has one defined outcome. Before the session is closed, any failure leaves it as it is. After that, a refusal has makima open the session again and say why. Without an answer the lease decides: makima opens the session only when it gets the lease, else the daemon has it. If the daemon dies before it recorded the thread, the session is an ordinary one of makima. |
| S1, A2 | Workers, which only the daemon starts, use the daemon's Store RPC and never open `makima.db`. That keeps sandboxed or VM workers possible. The daemon starts its workers with `--storage-server <url>` and the token environment variable (the existing `StorageServer::Url` path), so `choose` never picks the file for them.  Plain makima processes keep opening the file directly. Both share the same `makima.db`. |
| V3 | Store RPC reuses `makima-store-remote`, extended only with the new `Store` method `schema_version()` (V1): its WebSocket `/v1/store` endpoint and `RemoteStore` client. The worker protocol is a second loopback connection (ndjson JSON-RPC). The daemon serves the store endpoint itself and writes `storage-server.json`, so it replaces `makima storage serve` (#43 Q14); VMs on a shared mount keep working. The two are mutually exclusive on one state dir: the daemon holds `storage-server.lock` like `makima storage serve` does (`src/cmd/storage.rs`), so whichever starts second refuses. `storage_setup::choose` stays as it is: same-host processes keep `Mode::Local` and open the file directly (V4). Like `makima storage serve`, the daemon takes `--listen` and `--advertise` for its store endpoint, so VMs on a shared mount can reach it; the default stays loopback (P1). |
| P2 | A session of the makima TUI ends with it, as makima is one process (I8). |
| P2b | The daemon starts every worker in its own session and process group (`setsid` on Unix; `CREATE_NEW_PROCESS_GROUP` with `DETACHED_PROCESS` on Windows), so a terminal hangup never reaches it. A worker watches its connection to the daemon (V1b). The daemon started each one itself, so it can wait for it and end it on every system. |
| P2c | A worker listens on a random loopback port and writes nothing to disk. It prints its port and a per-worker random token on an inherited pipe to the daemon that launched it; every worker protocol connection starts with a hello carrying that token. Clients reach a worker only through the daemon, the TUI after `/rc` too. Another local user cannot drive a worker without its token. |
| V1 | Migration is naive. A plain makima opens `makima.db`, migrates it, and the running daemon may break, depending on the migration. The daemon polls the schema version in the background through a new `Store::schema_version()` method (only makima-storage touches rusqlite); when it moves past what the daemon supports, the daemon logs it and warns every attached client to restart the daemon with the newer makima. |
| V1b | Losing the daemon stops its workers at once: each daemon-owned worker watches its daemon connection and cancels and exits when it drops. Starting the daemon recovers every daemon-owned session that was mid-turn the way `makima -l` does (`SessionOpening::recover` (`makima-agent/src/session/recovery.rs`) with `continue_all_agents`): unfinished turns continue, a cut-off reply is requested again, `resumable` tools (`question`, `task`) run again, and other dangling tool calls get the restart interruption result. |
| V1c | The ukai database (V7) stores each daemon-owned session with its current `LeaseToken`. Workers that died with the daemon leave fresh leases behind, and `claim` does not check whether the owner is alive, so the recovering worker claims with that token as `previous`. If no token is stored, it retries until the lease goes stale (5 s, #43 Q9). A makima TUI still attached when the daemon dies shows that the session stopped with the daemon. Daemon-owned workers never reconnect their Store: `RemoteStore` reconnection is turned off for them, so a worker still cancelling cannot write after a quick daemon restart under the reclaimed lease. |
| U1b | Migrations, run by whichever process opens the file, stay protected by the existing single-transaction `migrate` (`makima-storage/src/store/sqlite/migrations.rs`), never by a full copy. A reflink snapshot is taken first where the filesystem supports it (btrfs, XFS, APFS); elsewhere a log line says none was taken. Before a migration that rewrites a large table, free space is checked against an estimate of touched pages and the migration is refused with a clear message if it does not fit. Downgrades are not supported; bad releases are fixed forward. **2026-12-23, review:** only files named exactly `.schema-<digits>`, with or without `-wal`, are replaced. |
| I9 | `makima ukai daemon` runs the daemon in the foreground. Users keep it running with their own supervisor. `/rc` with no daemon running fails with a clear error. A helper to install a system service and auto-start from `/rc` are later UX work. |
| I10 | Daemon and workers talk over loopback TCP, which `makima-store-remote` already uses and which works on macOS and Windows. |
| P1 | The daemon listens on loopback TCP and writes `<state>/daemon.json` (port, pid, version, protocol versions, `host_id`, token), readable only by its owner, with the token kept across restarts in `<state>/daemon.token`. This is the `storage-server.json` / `storage-server.token` pattern (`makima-store-remote/src/discovery.rs`). `/rc`, the ukai TUI and workers find the daemon through it and classify it with the same `host_id` check as `DiscoveryFile`: a file from another host or a dead pid means no local daemon. Every connection starts with a hello carrying the token and protocol version. **2026-12-27, luna and philpax:** `<state>` is ukai's own directory (V7), for `daemon.json`, `daemon.lock`, `daemon.token` and the slots of the ukai TUI. `ukai.luau` and its plugins go to ukai's config directory, and copies of projects to its data directory. |
| I11, S3 | A daemon-owned worker exits after 15 minutes without any attached client, counted only while it is idle (no turn running, no pending approval or question). The next message starts a new worker that resumes from the journal. **2026-12-23, luna:** a tool call in the background counts as work too. A session with nothing but such a call keeps its worker, also without a client and without a turn, and the 15 minutes start when the last one ends. It is no running turn otherwise: the thread shows "1 job running" instead of "working", the end of the job is no "finished" push, and a shutdown keeps no lease for it. |
| I12 | Models come from makima's provider plugins, which the daemon does not load. The daemon starts a short-lived catalog worker, asks it for the model list, and caches it per machine (refreshed hourly or on demand). The new-thread UI offers a model dropdown from the target machine's cache. |
| I5 | Every machine is assumed to have working providers in its own makima config. ukai ships no credentials. A thread on a machine without a provider fails with "no provider configured on <machine>". Inference proxying is a later idea. |
| I6, A3 | Every device with a native install is a node: daemon and client at once, so a phone with a native install could run threads too. A browser running the web client is a client-only node. Enrolled means fully trusted; no finer permissions in the MVP (those come with #277 / #347 authority work). Trust is the directory: every node accepts every node entry in its synced directory that is not revoked, so enrolling with any member admits a node to the whole mesh, and A may dial B after both enrolled separately with a phone. Revocation is part of the MVP (I6b). **2026-12-23, review 2, overrides "every node entry that is not revoked":** trust is a way through the directory that begins at the node itself. Whoever is trusted lets others in with a node entry. The newcomer writes an `anchor` entry for the node whose ticket it used, which leads the other way. What a node writes about itself gives its name and never trust, or a device that a stolen phone let in could vouch for itself. A directory from before there were anchors gets its own once, at the first start. Peers speak version 2. |
| I6b | `makima ukai revoke <node>` (or the same action in a client) writes a revocation entry. Revocations win over any other entry for that node regardless of clock stamp and are permanent: one loses effect only when the user explicitly declines it while revoking its author (I6c); a revoked node id can never be re-added (re-enrolling needs a new node key). Every daemon refuses a revoked node at hello and closes its live connections as soon as it learns of the revocation. **2026-12-27, luna and philpax:** a phone cannot revoke, and the daemon refuses it. What a stolen phone revoked could not be taken back. And what a phone signs counts for nobody, whoever passes it on: the entries of a `client_only` node are kept and passed on, and never looked at. |
| I6c | When revoking, the revoking daemon re-authors every live entry by the revoked node that it has accepted and the user keeps: projects, copies, kept node entries (whose `introduced_by` becomes the revoking node), tombstones, and revocations. |
| I6d | Revocations written by the revoked node are shown to the user first, because a stolen device may have revoked healthy nodes; each one the user keeps is re-authored, each one declined is dropped with the rest. The revoking daemon re-signs the kept entries with its own key and fresh stamps, and the revocation entry lists them. Entries by the revoked node that never reached the revoking daemon are lost by design. **2026-12-23, review:** this covers the revocations by everybody who leaves with the node, and is worked out again when the user keeps some of them. **2026-12-27, luna and philpax:** the revocation entry does not list the kept entries. Nobody read the list, and one unknown kind of key in it made the whole revocation unreadable. |
| I6e | After that, every daemon rejects every entry authored by the revoked node, accepted before or not, whatever its stamp, so backdating does not help and all daemons converge on the same directory. `introduced_by` is the signed author, so it cannot be forged. Node entries record `introduced_by`; revoking a node lists the nodes it introduced and revokes them too unless the user keeps them. A daemon that was offline applies the revocation on its next sync with any peer, and a revoked node cannot sync it away because it is refused before sync. Per-device tokens of the node are revoked with it (V10). **2026-12-23, review 2:** a revocation also takes the trust and the say of whoever only the revoked node had let in, also when the revoking daemon had not heard of them. They are not revoked by name, so a new ticket lets them in again. A machine whose issuer was revoked, and that was kept, anchors to the one machine that is certain to be meant; if there are several, the user enrolls it again. **2026-12-23, review 3:** one set of links (introductions and anchors) decides whom a daemon trusts, who has a say in who is out, and who goes along with a revoked node. Nobody who is only reached through somebody revoked has a say, by whichever kind of link; the owner keeps its say in its own directory until it is revoked by name. A decline is part of the revocation it came with and falls with that; nodes that decline each other in a circle are all out. The impact takes the same choices as the revocation, kept nodes and declined revocations, and is the same calculation. `ukai-directory/tests/model.rs` checks all of this against an independent model. **2026-12-23, review 4:** revoking somebody again keeps what was declined the first time, and always declines that he threw the owner out. Whoever is out before a revocation is out after it, unless the user says otherwise: if somebody would be back because the one who had revoked it loses its say, the owner revokes it, and the impact names it. The words of whoever stays out this way do not count either. Whoever a leaver had let in and who stays is let in by the owner, whoever described that node last. A revocation that would put the owner itself out is refused. That takes a choice of the user, or somebody who had declined the word of the owner while only the one that leaves stood against it. The rules are written down at the top of `ukai-directory/tests/model.rs`, which works them out a second time without the directory. **2026-12-25:** node and anchor entries name in `asked_by` the node that had the author write them, for example a phone that asked the desk for a ticket. Such a link holds only while the asker is trusted too, so whoever came in that way is part of the impact and goes with the asker, and a ticket that a revoked node asked for lets nobody in. Entries without an asker are written as before, and older nodes overlook the field: they follow the revocations by name. |
| P3 | A permission request or question goes to every attached client. The first answer wins, and the others show "answered on <client>". With no client attached, the request waits indefinitely, keeps the worker alive (S3), and the `notifications` entry sends a push. No timeout denial in the MVP. |
| V7 | ukai keeps its own state in `~/.local/state/ukai/` with its own database, separate from `makima.db`: the directory (I13), enrollment keys (the set of trusted nodes is derived from the directory, I6), per-device tokens (W2), the list of daemon-owned sessions, and ukai plugin state. Thread journals stay in `makima.db`, since they are ordinary makima sessions. The new database is reached through its own store type in makima-storage, so only makima-storage touches rusqlite. **2026-12-27, luna and philpax:** that store is a crate of ukai, `ukai-store`, the second one that may use rusqlite. Daemon code and Cordis host contracts call either store through `smol::unblock` or a dedicated thread, never on an executor. |
| I13 | The directory (enrolled nodes and projects) is stored in each node's ukai database (V7) as entries keyed by id, each stamped with a hybrid logical clock, with tombstones for removals. Peers exchange entries newer than what the other has seen on connect, and the newest stamp wins per entry. Entry kinds: node, project, copy (keyed by project and machine), revocation. A browser client keeps its copy in browser storage. Every entry carries `author` (the node id that wrote it) and a signature by that node's key; entries with a bad signature are dropped. A node entry's `introduced_by` must equal its `author`; the first node of a mesh writes its own entry self-signed, with `introduced_by` equal to itself, and the I6c cascade never applies to self-introduced entries. **2026-12-27, luna and philpax:** what is signed begins with a constant that says that it is an entry of ukai, so that a signature with the same key can never stand for something else. |

### Protocols and clients

| # | Decision |
|---|---|
| I2 | Both protocols are JSON-RPC 2.0, newline-delimited. Every payload is a serde DTO from one shared protocol crate, never an internal makima type. **Worker protocol** (loopback): standard ACP methods for prompting, cancelling, permissions and config options, plus `_makima/` extensions for replay (`subscribe {after_ord}`), the UI bridge (V5), commands, client state, questions (V11) and models. A worker accepts several client connections at once. |
| I2b | **ukai protocol** (iroh between nodes, loopback between a ukai TUI and its daemon): `_ukai/` methods for `threads/list`, `projects/*`, `directory/*`, `transfer/*` (progress), `models/list`, `nodes/*`, enrollment, and `thread/open {machine, thread}`, which opens a channel carrying worker protocol traffic for that thread. |
| I3, V6 | First clients: a **new ukai TUI**, built to explore ukai's design on the ukai protocol, and a web client. The existing makima TUI only gains `/rc` and tabs on sessions of the daemon. **2026-12-27, luna and philpax:** both share one screen for a session and one client below it, `makima-client`. The ukai TUI wraps them and adds threads, projects and machines. Desktop and native mobile apps are later. |
| A3 | The ukai TUI talks to its local daemon over loopback. The daemon forwards traffic for threads on other machines, so tokio and iroh stay in the daemon. Browsers and phones dial iroh themselves, because they are nodes (I6). |
| W1 | The web client is TypeScript (Solid or React), with types generated from the protocol DTO crate, built and embedded into the binary. The build output is not in git: `just web-all` makes it, releases and nix demand it, and a plain `cargo build` without it gives a makima that says it has no web client. No client-side plugins in the MVP. |
| W2 | Browsers cannot open raw QUIC. The first option is iroh compiled to wasm: iroh 1.x supports browsers through relays only, with the relay client on WebSocket, and `n0-computer/iroh-examples/browser-echo` is the starting point. The same bundle is served by the daemon on loopback for desktop use and hosted as a static page for phones. |
| V10 | If the wasm spike fails, the phone opens the web client from a daemon over a network the user provides (Tailscale), with a WebSocket transport of the same protocol and a durable, revocable per-device token issued at enrollment. The non-loopback listener is opt-in through `listen_addr`, assumes a trusted network, and ships without TLS. This fallback is not final; other transports may replace it. |
| V5 | The worker protocol carries every UI surface (see the capability map). `UiAction` is not wire-ready today and gets DTOs: the worker owns every window buffer and pushes snapshots then line diffs, `WinCommand`s travel as messages, `WinEvent`s come back, and every reply channel becomes a request with an id that the client answers. Bars and toasts, shared through `ArcSwap` snapshots since #442, are pushed as messages on change. The agent and session views the TUI writes into Lua since #442 (`FrontendViewStore`, with live `AgentRef`s) cross as DTOs carrying agent ids. `ToolWake`, `UsageFetch` and `ProviderUsageAck` stay inside the worker. |
| V12 | Requests from a worker that need one client's answer (`OpenEditor`, picker results, `WinSaveView`, window sizing from `FloatConfig`, `SessionRequest`) go to the client whose action triggered them, otherwise the most recently active client, and windows are sized for that client. Other clients draw the same window clipped to their own size, with scrolling. With no client attached they fail at once with a shared error constant and do not count as pending for I11. Permissions and questions keep P3 fan-out. |
| V11 | Workers run the `question` tool in its elicitation mode (`QuestionMode::Elicitation`, already used by ACP: `AgentEvent::Question` keyed by an `AnswerKey`, JSON in and out), sent as `_makima/question` with P3 fan-out, so every client draws questions natively. All other plugin UI also works in every ukai client in the MVP: plugin windows render as a grid of styled lines with key events sent back (the #159 fallback rendering), pickers render as native lists, and notices, toasts and bars render from their data. Login UI stays in the makima TUI because machines are assumed logged in (I5). |

### Networking

| # | Decision |
|---|---|
| N1 | n0 public relays by default, `relay_url` config to use a self-hosted `iroh-relay`. DNS discovery on by default with a switch to turn it off. mDNS local discovery on. iroh pinned to an exact version. |
| N2 | Enrollment uses a ticket with the issuer's node id, relay and addresses, plus a one-time pairing secret that expires after 10 minutes. The newcomer dials with it, the issuer checks it and accepts the newcomer, the newcomer accepts the issuer, both add the node to the directory with `introduced_by` set to the issuer, the directory sync spreads it to every member (I6), and the secret is spent. A phone uses the same flow and the same ticket through a QR code. CLI: `makima ukai invite` (QR code and command), `makima ukai enroll --print-ticket` and `makima ukai enroll <ticket>`. **2026-12-24, one way in:** machines and phones share one ticket, `ukai1` + node id (64 hex) + secret (32 hex) + places separated by commas: the relay url if there is one, then up to 4 direct addresses as `ip:port`, IPv6 without brackets. It says nothing about its expiry, which the issuer decides. One request, `_ukai/nodes/invite`, answers with the ticket, the url of the phone page and the modules of the QR code. A browser needs the relay in it. **2026-12-23, review:** the issuer spends the ticket in the same step that records the newcomer, and lets a node that it recorded in again with the same ticket. The newcomer reports success only once the issuer is in its own directory on the disk. **2026-12-23, review 2:** that is the anchor (I6). It is on the disk once both sides said welcome, and the issuer's own entry may follow later. |
| N3 | iroh runs on a tokio runtime on its own thread inside `ukai-net`, bridged to smol with flume channels. An architecture test keeps tokio out of every other crate. |
| B2 | The directory (I13) is the durable list of nodes and only changes on enroll or removal. `ukai/nodes` is a broker of currently reachable nodes: each live connection registers a node as an effect of that connection, and a dropped link reverts it. Consumers depend on the broker and subscribe to membership, so a flapping link never reloads plugins. Clients join both: every directory node, marked online or offline. Going offline never deletes anything. |

### Plugins (Cordis)

| # | Decision |
|---|---|
| I7 | ukai plugins use a different API from makima plugins, so they run in a different Lua state: one in the daemon. Workers keep loading normal makima plugins. |
| C4 | One shared Luau state in the daemon holds every ukai plugin, each in its own sandboxed environment. MVP loads bundled plugins and plugins from the user's local folder only, with grants and narrowing. Docs say plainly that this limits mistakes, not malicious code. No installing plugins from the internet. |
| C1, V9 | ukai is the first Cordis host and builds **complete** Cordis, as #347 and the paper describe it, with nothing deferred: contracts with versions, fibers and the inertial state machine, `context:effect` with inverses and drains, one provider per contract (per realm), brokers, interception metadata, isolation realms, the declarative loader with live reconcile, groups and includes, and module-graph hot reload. makima moves onto the same runtime later under #347. Every contract that may cross a process or machine is async. Confirmed by luna after the architecture review, which had proposed deferring realms, groups and module-graph reload. |
| V9b | **Groups and includes.** A group is an entry whose config is a list of child entries; they load, unload, reload and are configured as one unit, and disabling the group disables every child. An include is a group whose children come from another file (`include '~/.config/ukai/ukai.d/work.luau'`), evaluated in the same side-effect-free sandbox as `ukai.luau` (L1). Reconcile diffs a group's children by stable id and recurses (paper §5.2.1). Includes that include each other are reported as a cycle at preflight. Patches address nested entries by path (`sandboxing/audit-log`). |
| V9c | **Isolation realms.** An entry or group can isolate contracts (`isolate = { 'ukai/spawner' }`). Inside it, the contract resolves to a binding private to that subtree (a local realm); a string names a global realm shared by every entry that uses the same name (paper §3.2.3, §5.2.1 managed realms). Outside, the parent's binding applies. One provider per contract holds per realm, not per daemon. Every provider lookup goes through one resolution function that takes the requester's realm. Main uses: per-project policy (a container spawner for one project), testing a plugin against a fake provider, separate users on one daemon. |
| V9e | A group selects the threads it applies to with `projects = { 'prj_7f3a' }` (project ids): a thread's realm is the realm of the innermost group whose selector names its project, or the root realm. `ukai/threads` resolves the spawner per launch with `resolve('ukai/spawner', realm_of(thread))`. If that realm isolates the spawner but has no active provider, new threads for that project fail with an error naming the realm; they never fall through to the outer spawner, because isolation means isolation. `projects` matches project ids, not names. Two groups selecting the same project is a preflight error, unless one is inside the other. **2026-12-23, luna:** the root realm follows the same rule for a spawner of the user, see L5b. |
| V9d | **Module-graph hot reload.** The daemon tracks which Luau modules each entry imports. When files change, it marks the modules that changed and everything that imports them, finds the entries whose import tree reaches a changed module, and reloads exactly those, using the L5b rule (preflight first, then replace entry by entry with fallback to the previous source). `makima ukai reload-plugins --watch` drives it during development (paper §5.2.2). For `ukai/spawner` and `ukai/transfer` the previous source counts only if it is of the same package (L5b, 2026-12-23). |
| C2 | Typed from day one: host contract declarations generated from Rust with a drift check, a Luau type checker in `just lint`, `makima ukai check` for user plugins, every ukai plugin file is `--!strict` `.luau`. Contracts inside one process match on exact version (as in #347). Contracts that cross machines carry major.minor: same major is compatible, minors only add. |
| I14 | Rust holds the Cordis runtime, iroh and enrollment, the protocols, the stores, raw process start and supervision, the tar/zstd stream with atomic renames, directory merge, and client rendering. Policy lives in bundled Luau entries that can be replaced. The default spawner is native Rust (C3); the other bundled entries are Luau. |
| B1 | The host contract `ukai/workers` owns every worker process. The replaceable `spawner` entry only turns a request into a launch spec and requires nothing: `ukai/threads` asks `ukai/spawner` for a spec, then hands it to `ukai/workers`, so there is no hidden cycle. |
| B1b | A launch spec is structured: `Spec { argv, env, cwd, mounts: { path }, network: "host" \| "none" }`. The request lists every path a worker needs besides the Store: the project folder, `auth/`, the session's `sessions/offload/<id>/`, makima config and plugin directories, `plans/`, and the worker binary with its runtime closure (for example its `/nix/store` paths). Rust checks every returned spec before starting it: `mounts` covers every required path, `network` is `host` (workers need loopback for the Store RPC and the worker protocol, and the network for model providers; `none` is refused), and the launcher (the first element of `argv`) is in the `allowed_launchers` setting. These are checks of what the spawner declares, not proof of what the launcher enforces: allowing `bwrap` allows whatever `bwrap` runs. This is policy against mistakes, not confinement. **2026-12-23, review 2:** `makima` in `allowed_launchers` is the daemon's own program and no other file of that name. A path allows that one program, a bare name the program of that name wherever it is. |
| C3 | MVP contracts are listed under "Plugins" below. Projects are records inside `ukai/directory`, not a separate contract. `ukai/threads` does not require `ukai/spawner`: it looks the spawner up per launch through `resolve(contract, realm)` (V9e), so replacing, failing or quarantining a spawner never deactivates `ukai/threads`; only new threads fail, with an error naming the spawner. The default `spawner` is a native (Rust) entry with no sandbox. `replace` keeps it in the composition, disabled, as the fallback. **2026-12-23, luna, overrides the last sentence for the spawner:** once `ukai.luau` names a spawner of the user, the native one is no fallback for it (L5b). |
| C3b | `makima ukai force-release <entry>` moves a quarantined entry to `Inactive` (a new operator transition in `cordis-graph`; lunette and #347 have no exit from quarantine before shutdown), drops its reservation, and disables the entry until its source or the composition changes, so it cannot reload and compete. It re-enables the native fallback only in the realm where `replace` displaced it; in an isolated realm without a native fallback it only clears the quarantine, and that realm's threads keep failing until a provider loads there (V9e). None of this restarts the daemon (which would stop every worker, V1b). **2026-12-23, luna, overrides the native fallback:** for a spawner or a transfer policy of the user, `force-release` only clears the quarantine, in every realm. Launches keep failing with an error that names the entry, until its source or the composition changes. |
| L1 | The composition lives in `ukai.luau`, which returns patches to the default composition (enable, disable, configure, replace, narrow), the same shape #347 picks for makima's `init.luau`. It runs sandboxed with no side effects and only yields a table. The daemon re-runs it on change and applies the difference with the Cordis loader rules: narrowing changes in place, config goes to the entry, a changed package rebuilds the entry, `disabled` unloads or reloads it. No write-back. `makima ukai reload-plugins --watch` reloads plugin sources for development. |
| R1 | Crates: `cordis-graph` and `cordis-runtime` (graph, fibers, state machine, brokers, realms, intercept merging; no Lua, no makima types; `cordis-graph` shared with lunette and `cordis-runtime` makima-owned, per L2), a shared Luau host crate, and `ukai-*` crates (daemon, protocol DTOs, net, typed Luau facade). The shared Luau host crate takes only VM creation, the memory limit, the sandbox setup and the watchdog interrupt out of makima-lua (`makima-lua/src/runtime/plugins.rs`, `makima-lua/src/runtime/watchdog.rs`, `INTERRUPT_DEADLINE_MSG`, `KILL_GRACE`). The rest of `runtime/plugins.rs` reaches into autocmds, keymaps, slots, bars, toasts and permissions and stays in makima-lua until #347 replaces it. The type checker driver is **new work**. Architecture tests keep makima-lua off `ukai-*` crates and keep `cordis` free of Lua. **2026-12-27, luna and philpax:** `120-ukai-split.md` has the crates that came with the split, and the rule that no crate of makima depends on one of ukai. |
| R2 | The new runtime has no global current-task slot: every handler receives a call value with its task, cancellation and authority (#349). Every Lua call has a deadline through the shared watchdog from the first commit, since unloading depends on stopping Lua that never yields (#254, #171). |
| L0 | Vocabulary follows #347 (`contract`, `context.owner`), because makima adopts the same runtime later. Everything else follows lunette's facade (lunette at `1d5b1e3`, `lua/lunette-plugin/`; see Sources): `requires` lists contract values, `plugin.provider<<C, S, T>>` / `plugin.consumer<<C, S>>` with `build` / `init(context, settings)`, `context:child`, `acquire(owner, fn)`, `resource`, `plugin.connectOptional`, `plugin.compose` / `plugin.configure`, and config typed through `schema.Input` / `schema.Output`. |
| L2 | ukai starts from lunette's code instead of re-deriving it. philpax approved using his code under MIT (philpax/lunette#102). Development happens in makima's workspace first: lunette's lifecycle core (`crates/lunette/src/plugin/graph/` at `1d5b1e3`) is copied in as `cordis-graph`, and its analyzer (`crates/lunette-lovr/src/analyze.{cpp,rs}`) as `luau-check`. Each crate records its source commit and the approval in its README, depends on nothing in makima (architecture test), and can therefore be moved to its own repository later with `git subtree split`. ukai's changes (async completion, `CancelLoad`, overlapping replacement) are made in this copy and offered upstream; lunette can ignore them. See "Sharing with lunette". |
| L3 | `init` and inverses are synchronous and cannot yield (as in lunette and #347). Async setup starts a task from `init` and publishes the service when the task finishes. Drains are async with a deadline. Service methods may be async and are called through `Function::call_async`. Lua deadlines do not bound a Rust future, so every pending action (a load waiting for late publication, an async drain) carries its own deadline and a cancel path, and a completion that arrives for an activation that is no longer current is rejected by activation id. Disabling an entry while it is loading emits `CancelLoad` from the graph instead of waiting for the load. |
| L4 | The Luau analyzer is compiled into makima, as lunette does with `lunette check`, so `makima ukai check` and `just lint` need no external `luau-analyze` or luau-lsp and always use the same strict settings. mlua already links Luau through `luau0-src 0.18.3+luau709`, which has no `Analysis`, and two copies of Luau in one binary hang static initialisation on their FFlag statics (lunette's `lunette-lovr/build.rs` warns about this). So `luau-check` vendors only `Analysis` (and any library it needs that `luau0-src` lacks) at the same Luau tag (709) and links it against `luau0-src`'s `Ast`, `Config`, `Common` and `Require`; the tag is bumped together with `luau0-src`. If that link proves impossible, the checker runs as a separate helper binary. |
| L5 | Adopted from lunette: budgeted, resumable drains; quarantine when an inverse raises; frozen, revocable service proxies; opaque native contract tokens; `schema`-typed config; definitions generated from Rust with a drift check; positive and negative type fixtures; proptest model tests for the graph. |
| L5b | Checked against the paper: lunette's flat reverse inverse order and its methods that stay callable after revocation match Cordis in practice, so ukai keeps both. Its non-transactional source reload is a documented gap. ukai reloads like #347: a preflight compiles and evaluates every changed module and checks the new composition before any fiber changes, so a syntax or import error changes nothing; then entries are replaced one at a time (start the new one, rebind consumers, stop the old one), and an entry whose new `init` fails falls back to its previous source, which is the paper's per-entry backup (§5.2.2) without whole-graph rollback. One real lunette bug, `Effect:dispose()` inside an inverse doing nothing during unload, is reported upstream and avoided in ukai. Lunette's stricter choices (children fully unload before the parent's inverses, retry on binding change, quarantine) are kept. **2026-12-23, luna, overrides the fallback for contracts that decide what is allowed (`ukai/spawner`, `ukai/transfer`):** never without the user's sandbox. An entry that provides or requires one of them runs the package that the composition names, or an older source of that same package, and never another package instead: not while the new one starts, not after it failed, and not after a force-release. While `ukai.luau` cannot be applied, at start or at run time, or is gone, the entries of these contracts that came with ukai are not asked, since nobody can tell whether the file names others. The only ways back to the native spawner are to take the replacement out of the composition, or never to have had one. Every other entry keeps the rule above. **2026-12-23, luna, for a `ukai.luau` that is gone:** the daemon remembers in `ukai.db` that the user had a spawner or a transfer policy, or may have had one. It then starts no worker without the file, also after a restart. Only `makima ukai reload-plugins --use-defaults`, or a file that names none, ends that. No reload, `--watch` or poll does. **2026-12-23, review 2:** a child that a plugin starts gets no more than its entry. It uses or serves a contract that decides, and serves any `ukai/` contract, only if the entry itself declares that. It keeps the realms and the limits of the entry, however deep it is. While an activation is undone, it acquires nothing new. **2026-12-27, review of #515:** a bare package name in `ukai.luau` means a file of the user and nothing else. What ukai brings is named `@ukai/<name>`, the native spawner too (`@ukai/spawner`), so a missing file is an error and never the bundled plugin of the same name. A previous source goes on, or starts again, only if every grant that it had is still there. |
| V8 | Inverses and drains that run Lua execute on the Lua thread at safe points, taken from a Lua-free queue. No `Drop` reachable from Lua touches the VM (AGENTS.md invariant), and Lua callbacks run through `Function::call_async`. Fiber teardown triggered from Rust enqueues work, never calls Lua inline. |

### Testing

| # | Decision |
|---|---|
| T1, T1b | Integration tests first, following luna's testing pillars: in-process daemons with real databases in a temp dir, connected over real iroh, driven by real protocol clients acting like users. Plugin tests run against a real daemon with the real stores, not a mocked context. Cordis gets short scenario tests through its public API, without Lua. No sleeps; tests wait on events. Error messages are shared constants that tests assert against. |
| T1c | Tests never use the internet: iroh endpoints bind to loopback with relays and discovery turned off and direct addresses passed in. The relay-only path (browser) is tested with an in-process relay from `iroh::test_utils::run_relay_server()` (`test-utils` feature; endpoints skip its self-signed certificate). No test touches n0's relays. |

## Non-goals for the MVP

- Moving threads between machines, "bring it home", read-only frozen copies.
- Syncing copies, VCS plugins (git, jj, files), per-thread worktrees or workspaces.
- iroh-blobs transfer, dedupe, resumable transfers.
- Shipping credentials, inference proxying, forwarded capabilities (`gh` and the like).
- The agent knowing it runs under ukai.
- Installing a system service, auto-starting the daemon from `/rc`.
- Handing a thread back from the daemon to makima, and an update of the daemon that does not cut its threads. The handoff protocol leaves room for both.
- Workers surviving a daemon restart, protecting the daemon from migrations, trial start and rollback, self-update, downgrades.
- The makima TUI speaking iroh or the ukai protocol; nesting a makima TUI inside the ukai TUI.
- Desktop and native mobile apps, client-side plugins, native widgets for plugin windows (#159).
- Placement policies, load balancing threads across machines.
- Third-party plugins from the internet, sandboxing untrusted plugins.
- Scoped client permissions.

## Architecture

```
  phone / browser          ukai TUI           other node's daemon
        |                        |                          |
        | iroh (relay; wasm      | loopback,                | iroh (direct or relay)
        |  in browsers)          | ukai protocol      |
        v                        v                          v
  +---------------------------------------------------------------+
  | makima ukai daemon (one per node, host + client)              |
  |   ukai protocol server, forwards threads of other nodes |
  |   ukai-net: iroh on its own tokio thread                      |
  |   ~/.local/state/ukai/ database: directory, keys, owned list  |
  |   Store RPC server for makima.db (ws /v1/store)               |
  |   Cordis runtime + one Luau state with ukai plugins           |
  |   transfer: tar+zstd stream, .incoming + rename               |
  +---------------------------------------------------------------+
        | loopback: worker protocol (ndjson) + Store RPC (ws)
        v
  daemon-owned makima worker (one per thread; makima plugins in its own Lua state)

  makima TUI, one process: tabs -- worker protocol, inside --> its sessions ----> makima.db (direct)
                           a tab after /rc -- loopback, through the daemon ----> worker of the thread
```

- A thread always runs in a worker that the daemon owns (B1). Sessions of the makima TUI run in the process of the TUI (I8).
- Plain makima opens `makima.db` directly. Workers use Store RPC (S1). Any process may migrate the file; the daemon notices and warns (V1).
- Clients never touch a store. They see projections and events through the protocols, and a client's own state goes through its worker (capability map).

## Projects and transfer

### Records

```
Project   { id, name, primary: Location, primary_created_by_ukai }   key: id
Location  { machine: NodeId, path }
Copy      { project, machine: NodeId, path, copied_at, from, created_by_ukai }   key: (project, machine)
```

Projects and copies are separate directory entries (I13), so concurrent copies never overwrite each other. Every entry also carries its signed `author` (I13). `created_by_ukai` is `false` for folders the user added; ukai never deletes those (Q12, Q13).

### Starting a thread

1. The client resolves project and machine from the dropdowns (Q17). `routing` supplies defaults (Q17c).
2. If the machine is the primary: run in the primary folder (Q15).
3. If the machine has a copy: run there as is (Q11).
4. Otherwise: the client asks the primary's daemon to transfer (Q8). If the primary is offline, show the Q9 warning and let the user pick a source copy.
5. `transfer-policy` checks the plan: size confirmation above 1 GB, worktree refusal, destination name (Q4, Q19).
6. Concurrent requests for the same (project, machine) join one transfer (Q18).
7. The target writes into `.incoming-<id>/`, renames on completion, records the copy, then the thread's first turn starts (Q14).

### Transfer stream

- Build the file set the way git does: `git ls-files -z --cached --others --exclude-standard` inside a git repository, the `ignore` crate walk elsewhere (Q5).
- Add every `.git/` and `.jj/` directory whole, without reading ignore files inside them, wherever its parent is included.
- Stream tar entries through zstd over one QUIC stream. Keep symlinks and modes (Q19).
- A live repository is not a snapshot: a commit or `gc` during the walk can leave `.git/` inconsistent. The sender records the full path set of `.git/` and `.jj/` with each file's size and mtime before streaming, and compares the full set again at the end, so added, removed and changed files are all caught. If anything differs, the transfer restarts (up to three times) and then fails with "the repository kept changing during the copy". The stream ends with a verified commit marker sent only after that check; the target renames `.incoming-<id>/` into place only after receiving it.
- On any error the target deletes its `.incoming-<id>/` and the requesting client shows the error. A retry starts from zero (Q7).

## Threads and `/rc`

- Thread journals live where they run (Q22). The thread list is built from every daemon's `_ukai/threads/list`.
- A ukai client opens a thread with `_ukai/thread/open`, then speaks the worker protocol through that channel: `_makima/subscribe {after_ord}` replays and then streams live events. The journal `ord` is the cursor.
- Permission requests and questions fan out (P3).
- `/rc` in a makima TUI:
  1. Fails if `daemon.json` is missing or stale (I9, P1).
  2. Asks the daemon whether it would take the session, and shows the pending state.
  3. Waits until nothing runs in the session (S2). `/rc` again cancels.
  4. Saves and closes the session, and asks the daemon to open it (S2b). If that fails, S2c says who has it.
  5. The tab shows the thread as a client of the daemon. Quitting the TUI does not stop it.

### Worker protocol capability map (V5, V11)

Every surface the makima TUI uses. ukai clients use the same messages through `_ukai/thread/open`.

| Surface | How it crosses |
|---|---|
| Chat rendering, input editing, tabs, scroll, selection, mouse hit registry | client-local |
| Input history, recent models, settings | client-local, persisted through the worker as `_makima/state/*` |
| Prompts, cancel, steering, queue | ACP `session/prompt`, `session/cancel` plus `_makima/` queue methods |
| Journal events and projection | `_makima/subscribe {after_ord}` |
| Live tool output (`AgentEvent::LiveToolBuf`, a `SharedBuf` Lua writes while a tool runs, such as `bash` streaming) | worker-owned buffer, `_makima/tool/buf` snapshots then line diffs, like plugin windows |
| Finished tool bodies (today the UI fires `RestoreItem`s into Lua and gets a `RestoreReply`) | restore runs inside the worker; clients request a tool body by tool call id with `_makima/tool/body` and cache it; the warm cache moves to the worker |
| Tool header and body clicks (`ClickFallback` path) | `_makima/tool/click {id, target}` events |
| Permission requests | ACP permission requests, fan-out per P3 |
| `question` tool | `_makima/question` through the elicitation mode (V11) |
| Plugin windows (`UiAction::OpenWin`) | worker-owned buffer, `_makima/ui/win/update` snapshots and diffs, `WinCommand` messages, `_makima/ui/win/event` back |
| Pickers, notices, window title, message labels (`OpenListPicker`, `Notice`, `SetWindowTitle`, `MessageLabelChanged`) | `_makima/ui/action` messages; picker results as requests with an id |
| `Builtin {action, anchor}` (mode, thinking and permission menus, resume auto-scroll) | `_makima/ui/action`; the anchor names a bar item, so the client places the menu from its own bar layout |
| Bars (`makima.ui.bar`) and toasts (`makima.ui.toast`) | snapshots pushed as `_makima/ui/bar` and `_makima/ui/toast` on change; toast dismissal and expiry come back as events; spinners, countdowns and toast timers run in the client |
| Agent and session views (`FrontendViewStore`) | the client sends `_makima/ui/views` with agent ids in place of `AgentRef`s; the worker publishes them and fires `AgentViewChanged` / `SessionViewChanged` |
| Bar item clicks | `_makima/ui/click {handle}` |
| `WinSaveView`, `WinRestView` | requests with an id, client answers |
| `UiAction::OpenEditor` | request with an id carrying the file content, not a path: the makima TUI writes it to a local temporary file, opens `$EDITOR`, and returns the new content; the web client edits it in a built-in text editor; the worker writes the result back to its own path. Since review 3 the text is saved by a request of the client (`_makima/ui/editor/save`), with an id that outlives the connection. The client keeps the text until that is answered, sends it again after a reconnect, and offers it again when the same file is opened; the worker no longer keeps text that it could not write Since review 4 the request also carries the resolved path. An earlier text is only offered for the same session, path and starting content, and counts as saved by nobody until the user saves it in the editor. Without a path there is no offer. |
| File picker and `@` path completion (today `makima-ui/src/components/file_walker.rs` walks the local disk) | `_makima/files/list` and `_makima/files/complete`, served by the worker from its own working directory |
| Image and file attachments | the client sends the bytes with `_makima/attach`; the worker stores them as today |
| `UiAction::Session`: `List`, `ListAll`, `Live`, `Read`, `Messages` | answered by the makima TUI from its own sessions; in ukai clients by the daemon |
| `UiAction::Session`: `New`, `Focus`, `Delete`, `SetTitle` | the makima TUI manages its own sessions; in ukai clients and daemon-owned workers the daemon handles them: `New` starts a daemon thread on the same machine and project, `Focus` is sent to the triggering client (V12), `Delete` stops the worker and deletes the session, `SetTitle` updates the thread |
| `ToolWake`, `UsageFetch`, `ProviderUsageAck` | inside the worker |
| Commands and argument completion | `_makima/commands/list`, `_makima/commands/run`, `_makima/commands/complete` |
| Keymaps, hints | `_makima/ui/keymaps`, `_makima/ui/hints` snapshots pushed on change |
| Login UI (`makima-lua/src/login_ui.rs`) | makima TUI only, through the plugin window path |
| Model and thinking switching | ACP `session/set_config_option` plus `_makima/models/list` |
| Splash (`splash` plugin) | rendered by the worker into a window buffer, frames sent as `_makima/ui/win/update` diffs; frame rate capped by the worker |
| Git branch for the session view (`makima-ui/src/git_branch.rs`) | computed by the worker, which shares the session's cwd |

## Plugins

### Host contracts (Rust)

| Contract | Role |
|---|---|
| `ukai/workers` | start, supervise and stop worker processes from a launch spec; narrowed per command |
| `ukai/directory` | durable nodes and projects (I13) |
| `ukai/nodes` | broker of reachable nodes, membership subscriptions (B2) |
| `ukai/threads` | broker: combined thread list, send a prompt, subscribe to status, permission and question events |
| `ukai/transfer` | start a copy; registry where entries inspect, change or reject the plan |
| `ukai/commands` | registry of commands shown in clients |
| `ukai/notify` | push notifications to clients |
| `ukai/models` | cached model list per machine (I12) |

### Bundled Luau entries

| Entry | Kind | Role |
|---|---|---|
| `spawner` | provides `ukai/spawner` (native Rust entry, C3) | request to launch spec without a sandbox (B1); a Luau entry replaces it to sandbox workers, and nothing stands in for that one (L5b, 2026-12-23) |
| `routing` | provides `ukai/routing` | dropdown defaults, offline-primary warning (Q17c, Q9) |
| `transfer-policy` | links `ukai/transfer` and `ukai/directory` | size confirmation, worktree refusal, destination naming (Q4, Q19) |
| `notifications` | links `ukai/threads` and `ukai/notify` | pushes for permission requests, questions and finished turns; the migration warning (V1) |

### Shape

Follows #347's facade. A replacement spawner that wraps workers in bwrap. It is a pure spec builder and requires nothing (B1). Daemon-owned workers reach `makima.db` through Store RPC (S1), so the sandbox does not need the database file:

```luau
--!strict
local plugin = require '@ukai-plugin'
local spawner = require '@ukai-contracts/spawner'

return plugin.provider<<{}, {}, spawner.Service>> {
  name = 'bwrap-spawner',
  contract = spawner,
  build = function(context, settings)
    return {
      spec = function(self, request: spawner.Request): spawner.Spec
        local argv = {
          'bwrap', '--ro-bind', '/usr', '/usr', '--proc', '/proc', '--dev', '/dev',
          '--ro-bind', '/etc/resolv.conf', '/etc/resolv.conf', '--ro-bind', '/etc/ssl', '/etc/ssl',
        }
        for _, path in request.paths do -- project, auth/, offload dir, config, plugins, plans, binary (B1b)
          table.insert(argv, '--bind')
          table.insert(argv, path)
          table.insert(argv, path)
        end
        table.insert(argv, '--')
        for _, arg in request.argv do
          table.insert(argv, arg)
        end
        return {
          argv = argv,
          env = request.env,
          cwd = request.cwd,
          mounts = request.paths,
          network = 'host',
        }
      end,
    }
  end,
}
```

Selected in `ukai.luau`, with the launchers Rust accepts from any spawner:

```luau
return {
  replace = { spawner = 'bwrap-spawner' },
  configure = { workers = { allowed_launchers = { 'bwrap', 'makima' } } },
}
```

Rules from #347 that apply unchanged: every side effect goes through `context:effect`, contracts are typed values, there is one provider per contract and registries for many contributors, there is no event bus (owning contracts expose typed subscriptions taking an owner handle), and grants come only from global config.

### Sharing with lunette

lunette (`philpax/lunette`) implements the same model for a different host: a synchronous, single-threaded VR desktop on a LÖVR fork of Luau and mlua 0.12. philpax approved using his code under MIT. The rule is to share the graph and the tooling, not the runtime: a shared lifecycle scenario suite keeps the two hosts aligned more cheaply than shared runtime code. Layer by layer:

| Layer | Share? | Notes |
|---|---|---|
| Lifecycle graph (`crates/lunette/src/plugin/graph/`) | yes, now (`cordis-graph`) | pure `std`, proptest models, a "host asks for the next action, reports completion" API. see the graph changes below the table |
| Runtime above the graph: effect ledger, authority, drain driver, intercept merging, loader with groups and includes, module-graph reload | later (`cordis-runtime` depends on no makima crate, and a test keeps it so) | It does not cover what lunette needs yet. One entry can be reloaded, retried or force-released (`Runtime::reload`, `retry`, `force_release`), but not enabled, disabled or disposed of, and a child only ends with its parent. `Runtime::entries` says how entries do, but not their children and effects. An effect that is disposed of early (`take_effect`) cannot report that it raised. [These notes](https://gist.github.com/lun-4/e92a2ce1d4300223775993d8a3a8dbd9) have the whole list as of 24 December 2026; the crate has changed since. Its host asks for one step after the other (`next_step`) and reports each when it is done (`finish_load`, `finish_effect`), at once or later (V8, L3). lunette's drain is entangled with its reentrancy guards and Lua values, so adopting it would mean rewriting working code |
| Attachment to Lua (`plugin/attachment/`) | no, per host | synchronous, `Rc<RefCell>`, tied to lunette's declarations; its contract token holds a `Weak` that breaks under makima's mlua `send` feature |
| Luau facade (`lua/lunette-plugin/`) | mostly per host | lunette's is synchronous; ukai needs awaited drains, late publication and narrowing patches. `compose.luau` can be shared if the patch shape agrees; lunette could add `contract` as an alias of `capability` so docs share one word (L0) |
| Luau type model (`crates/lunette-luau`, the `Typed` trait) | later, if both want it | no dependencies; only without its `mlua` feature until both sides use one mlua version |
| Declaration rendering (`src/lua/declarations`) | later, signature model only | tied to lunette: `render.rs:5-26` imports windows, seats, audio and glyphs, `declarations/mod.rs:24-28` imports textures and control handles, and registration uses mlua directly. makima already has `#[lua_fn]` metadata, so it needs a rendering backend, not lunette's macros |
| Type checker (`lunette-lovr/src/analyze.cpp`, `analyze.rs`) | no; `luau-check` stays with the hosts on upstream Luau | It cannot sit beside lunette's patched Luau in one binary, and lacks its lints and declarations. Clean C API over `Luau/Frontend.h`. It must vendor upstream Luau Analysis at a pinned tag, because makima's `luau0-src` has no `Analysis` (L4) |
| Tiered native compilation (what Phil called the faux-JIT: `execution/promoter.rs`, `compileHot`) | no | needs patches in lunette's Luau fork; little value for makima's I/O-bound Lua, which already enables `luau-jit` |
| Host contracts, LÖVR and compositor bindings, iroh, Store, sandbox and watchdog | no | host-specific |

Graph changes ukai makes in its copy of `cordis-graph`: `Action::CancelLoad` and load deadlines (`plan_unload` only selects `Active` instances, `planning.rs:85-98`, so a load that hangs blocks its provider's unload); replacement that overlaps old and new as #347 requires (today a replacement waits for the rival and consumers unload on a generation change, `planning.rs:49-52,164-181`), which is a state machine change, not a layer; several loads and unloads in flight proven in the model tests. Children waiting for an `Active` parent (`planning.rs:134`) stays and is documented for async `init`. A new operator transition takes a quarantined activation to `Inactive` and drops its reservation (C3b `force-release`). Realms change provider resolution in the graph itself (one provider per contract per realm, requirements resolved against the requester's realm), so they are graph work, not a layer.

Target layout:

```
free of makima and ukai, split to a neutral MIT repo later:
  cordis-graph    pure std: lifecycle, planning, ids, diagnostics, proptest model   (from lunette 1d5b1e3)
  luau-check      Luau analyzer with its own vendored Analysis                       (from lunette-lovr)
  cordis-runtime  pure: effect ledger, authority, step/complete drains, intercept merging, loader (groups, includes, reconcile), module-graph reload
  luau host crate VM creation, memory limit, sandbox, watchdog (R1)

lunette: cordis-graph + its own attachment, analyzer and facade
ukai:    cordis-graph, luau-check, cordis-runtime, luau host crate + its own attachment and facade
makima:  the same as ukai, under #347
```

Location and governance: the shared crates live in makima's workspace while ukai is built, pinned to nothing external. Once both hosts run them, they move to a small standalone MIT repository with philpax and luna as maintainers, consumed by git revision (crates.io as 0.x only after both hosts ship on one API; check the `cordis-*` names with the paper's authors first). Either maintainer merges fixes; changes to the state machine need both, plus a model test. Each host may stay on an older revision, and either may fork.

Blockers, in order:
1. **License:** philpax approved using his code under MIT (philpax/lunette#102); ask him to note it on the issue so the approval is written down. The whole repo cannot become MIT, because lunette incorporates GPL-3.0-only WayVR code (`crates/lunette-compositor/src/wayvr/`, `crates/lunette/src/import/shm.rs`, the `wlx-capture` dependency). The crates ukai shares contain none of it and have only two authors (philpax, lun-4), so each split crate is relicensed MIT on its own while the lunette binary stays GPL. Done on 27 December 2026: lunette itself is MIT, apart from `lunette-compositor` and `lunette-host-backends`, which have the WayVR code (philpax/lunette#108).
2. **mlua 0.11 vs 0.12 and `send`:** crates exposing mlua types stay per host until both use one version and the code is `Send`-clean. The pure crates are not affected.
3. **Async completion in the graph:** `CancelLoad`, load deadlines and several loads in flight, proven with the proptest model in makima's copy.
4. **Overlapping replacement:** a state machine change in the graph, offered upstream; lunette can keep its current behaviour.

Reported to lunette: `Effect:dispose()` called inside an inverse is a no-op during unload or rollback (effects are moved out with `mem::take` before inverses run), and a suggestion to compile changed modules before tearing down on source reload.

## Testing

Integration scenarios (T1b), each a short test against real daemons with real databases in a temp dir. Time (idle exit, ticket expiry, migration polling) is injected, never slept.

**Enrollment and directory**
- `enroll`: enroll two daemons with a ticket; the spent secret is refused on reuse; an expired ticket is refused; with three nodes, a phone that enrolled with A and B separately lets A dial B after the directory syncs (N2, I6).
- `directory_merge`: concurrent edits on two daemons converge by HLC; a removal wins over an older edit through its tombstone; an offline node stays in the directory; copies made at the same time on two machines both survive the merge; the directory lives in the ukai database, not `makima.db` (I13, B2, V7, Q1).
- `revoke`: revoking a node refuses it at hello on every daemon, closes its live connections and invalidates its per-device tokens; a daemon that was offline refuses the node after its next sync with any peer; a revoked node that reaches an un-updated daemon cannot undo the revocation with newer stamps; entries it wrote after the revocation are rejected; nodes it introduced are revoked with it unless kept; a node enrolled after the revocation still sees the revoked phone's kept project and can dial a kept node it introduced; after A revokes the phone and B later revokes A, the phone stays refused on every daemon, including one enrolled later, and a project A had removed stays removed after an offline peer syncs; a backdated entry from the revoked node and an entry with a forged `introduced_by` or a bad signature are rejected (I6b to I6e, I13).

**Local plumbing and lifecycle**
- `hello`, and `a_worker_refuses` in `tui_sessions`: a wrong token and an unsupported protocol version are refused with their messages, on the daemon and on a worker (P2c); a stale `daemon.json` (dead pid, other `host_id`) counts as no daemon (P1).
- `db_modes`: a plain worker opens `makima.db` directly while a daemon runs; a daemon-owned worker uses Store RPC; the daemon and `makima storage serve` refuse to run together (S1, V3, V4).
- `migration_detect`: a newer plain makima migrates `makima.db`; the daemon's poll notices, logs it, and every attached client gets the restart warning (V1).
- `daemon_death`: killing the daemon cancels and stops its workers at once, and a cancelling worker never reconnects its Store; a makima TUI attached after `/rc` shows that the session stopped with the daemon (V1b).
- `daemon_recovery`: restarting the daemon immediately (leases still fresh) continues a thread that was mid-turn by claiming with the stored lease token, and the ukai database still holds the same token afterwards; a `/rc` followed at once by a daemon crash still recovers, because the thread was recorded before the handoff was confirmed; a pending `question` reopens; a non-resumable tool call in flight gets the restart interruption result (V1b).
- `daemon_owned_no_client`: a daemon-owned thread finishes its turn with every client detached, and a client attaching later replays the whole turn (Goal, Q22).
- `idle_exit`: a daemon-owned worker exits after 15 idle minutes without clients, stays alive while a turn or a call in the background runs or an approval or question is pending, and resumes on the next message (I11, S3).
- `tui_crash`: killing the makima TUI ends its sessions, and the next makima resumes them from the journal (P2).
- `migration_space`: a large-table migration is refused when the free-space estimate does not fit; on a filesystem with reflink a snapshot is taken before migrating; on one without, the "no snapshot taken" log line appears (U1b).

**`/rc`**
- `rc_no_daemon`: `/rc` without a daemon fails with its message (I9).
- `rc_mid_turn`: `/rc` in the middle of a turn with a tool call and a `task` subagent working: everything finishes first, a live `bash` stream keeps updating the TUI meanwhile, and then a worker of the daemon has the session; the TUI shows it as a client, exits, and the thread stays (S2, S2b, S1, V3).
- `rc_handoff_failure`: a daemon that refuses, or is gone before the session is closed or before it recorded the thread, leaves the session to makima with a message; a daemon that dies after it recorded the thread leaves it to the makima that is still there and gets the lease, and recovers it at its next start when there is none; at no moment do two processes have the session (S2c).
- `rc_cancel`: `/rc` again while pending cancels it and the session continues unchanged (S2).
- `rc_waits_on_prompt`: a permission prompt, a question or a background job holds `/rc`; a background job can be stopped from there (S2).

**Projects and transfer**
- `copy_and_run`: add a project, start a thread on a machine without a copy: transfer, rename, first turn; the copy appears with its source and date (Q1, Q8, Q11b, Q14).
- `transfer_rules`: a jj repo plus a `.gitignore` with `logs/` and `*.pack` arrives with `.git/` and `.jj/` intact; ignored untracked files are absent; a tracked file matching an ignore pattern is still sent; a `.env` that is not ignored is sent; a `.ignore` file and a `~/.gitignore` containing `*` above a non-repo folder change nothing; a submodule and an untracked nested repository arrive with their contents and their own `.git`; a tracked file deleted on disk is skipped; a project that is a subdirectory of a repository is refused with its message; without `git` installed the fallback walk runs with its warning; symlinks and modes are kept (Q5, Q19).
- `transfer_live_repo`: a commit landing in the primary during the walk, including a newly added object file, restarts the transfer; a repository that keeps changing fails with its message; the target never renames before the verified commit marker (Transfer stream).
- `transfer_guards`: worktree primary refused; size confirmation above 1 GB; offline primary offers source copies and records the source; concurrent starts share one transfer; an interrupted transfer leaves no `.incoming-*` after restart (Q9, Q14, Q18, Q19).
- `project_lifecycle`: `makima ukai project add` registers a folder through the daemon; make primary turns the old primary into a copy that removing never deletes from disk; the ukai TUI started in an unknown folder offers to add it; remove a copy (folder deleted after confirmation), remove a project (no folder deleted), make primary, relocate a moved primary, "copy again" for a missing copy (Q3, Q12, Q13, Q20).
- `routing`: `@project:` and `@node:` set the dropdowns and are stripped from the model message; changing project resets the machine unless chosen; machine labels; scratch thread without a project; the dropdowns are disabled in an existing thread (Q17, Q17b, Q17c, Q17d, Q21).
- `models`: `models/list` returns the target machine's cached catalog from a catalog worker (I12).

**Clients**
- `fan_out`: a permission request and a question answered from a second client; the first client sees who answered; with no clients the request waits and a push is sent (P3, V11).
- `offline_replay`: a node goes offline; its threads grey out; reconnect replays from `after_ord`; a link that drops and returns several times reloads no plugin fiber (Q22, B2).
- `pm_tui_remote`: the ukai TUI lists threads across two nodes through its local daemon and opens one on the other node (I3, A3).
- `ui_bridge`: through the worker protocol, `$EDITOR` editing through content (the makima TUI) and the built-in editor (the web client), `@` path completion and the file picker served by the worker, an image attachment, a live tool buffer, a restored tool body, a tool click, a plugin window with key events, a picker, an anchored builtin menu, a bar update, a toast with dismissal, a view change reaching Lua, and a command with completion all work, from the makima TUI and from a ukai client. With two clients attached, a picker goes only to the client that triggered it; with none, the request fails with its shared error (V5, V11, V12).
- `web_client`: the embedded web client loads from the daemon, lists threads, answers a permission request and a question, and renders a plugin window as styled lines with key events (W1, V11).
- `phone_client`: a phone enrolls and answers a permission request over the path chosen after spike 1: wasm iroh through the in-process relay (W2, T1c), or the fallback WebSocket listener with a per-device token, which a revoked token can no longer use (V10).

**Plugins and typing**
- `spawner_swap`: replacing `spawner` changes new launch specs and leaves running workers alone; listing threads and prompting existing threads keep working while the spawner is replaced, failed or quarantined; a spec whose `mounts` miss a required path, whose `network` is "none", or whose launcher is outside `allowed_launchers` is refused by Rust; a replacement whose inverse raises is quarantined and blocks only new threads, with an error naming it; `force-release` moves it to `Inactive` without a daemon restart, and new threads keep failing, because the native spawner does not come back; the released entry stays disabled until its source or the composition changes (B1, B1b, C3, C3b, L5).
- `pending_deadlines`: disabling an entry while its async setup is pending emits `CancelLoad`; a setup or drain past its deadline is cancelled; a late completion for an old activation is rejected (L3).
- `live_config`: editing `ukai.luau` narrowing applies without a reload; changing an entry's package rebuilds only that entry, and its consumers rebind to the new provider before the old one stops, with no moment where the contract is missing; a syntax error in a changed module changes nothing; an entry whose new `init` raises falls back to its previous source (L1, L5b).
- `grants`: a local non-bundled plugin whose requirement is not granted in global config stays inactive with a diagnostic; a grant in a project-level config is ignored; a narrowed requirement refuses a call outside its narrowing (C4).
- `lua_deadline`: a plugin handler that never yields is interrupted at its deadline and its fiber unloads cleanly (R2, V8).
- `contract_versions`: a cross-machine contract with the same major and a newer minor is accepted; a different major is refused (C2).
- `lint` (CI, not a test file): the Luau type checker passes on bundled plugins, the generated declarations have no drift, and `makima ukai check` reports a type error in a broken user plugin (C2).

**Cordis** (scenario tests through the public API, no Lua): activation order, a provider leaving deactivates its dependents first, inverses run in reverse order, a broker survives provider churn, isolation realms bind one contract differently per realm (a local realm stays private, a named global realm is shared, and moving an entry between groups moves its bindings correctly), two providers of one contract in different realms are accepted while two in one realm are a composition error, disabling a group unloads all its children, a group's reconcile only touches children whose ids or fields changed, the loader reconciles a changed config to the same state as a fresh load, module-graph reload reloads exactly the entries whose import tree reaches a changed module, cycles are reported from declarations.

**ukai plugins with Cordis features**
- `realm_spawner`: a group with `projects = { 'prj_7f3a' }` (the `infra` project's id) isolates `ukai/spawner` with a container spawner; threads of `infra` get container launch specs while other projects keep the global spawner; disabling the container spawner makes new `infra` threads fail with an error naming the realm instead of falling back; force-releasing a quarantined spawner inside the realm only clears the quarantine and new `infra` threads keep failing until a spawner loads there; two sibling groups selecting the same project id fail preflight (V9c, V9e, C3b).
- `group_include`: an included file adds a group of entries; disabling the group stops all of them; editing the included file reconciles only that group; a patch addressed to `group/child` configures the nested entry; two files that include each other are reported as a cycle (V9b).
- `module_reload`: editing a shared helper module reloads exactly the two entries that import it; a syntax error in it changes nothing (V9d, L5b).

## Done when

| Goal | Shown by |
|---|---|
| One install acts as daemon and client | `hello`, `db_modes`, `daemon_recovery` |
| Machines and a phone enroll over iroh, and can be revoked | `enroll`, `directory_merge`, `revoke`, `phone_client` |
| A thread runs on a chosen machine in a copied project | `copy_and_run`, `transfer_rules`, `transfer_live_repo`, `transfer_guards`, `project_lifecycle`, `routing`, `models` |
| Threads keep running with no clients | `daemon_owned_no_client`, `idle_exit` |
| Several clients attach, render plugin UI, answer prompts, catch up | `fan_out`, `offline_replay`, `pm_tui_remote`, `ui_bridge`, `web_client` |
| `/rc` hands a running makima TUI session to the daemon | `rc_no_daemon`, `rc_mid_turn`, `rc_handoff_failure`, `rc_cancel`, `rc_waits_on_prompt` |
| The makima TUI works without a daemon | `tui_crash`, `db_modes`, `ui_bridge` |
| Typed Luau policy on complete Cordis | `spawner_swap`, `pending_deadlines`, `live_config`, `grants`, `realm_spawner`, `group_include`, `module_reload`, `lua_deadline`, `contract_versions`, `lint`, Cordis scenarios |
| Daemon lifecycle and migrations | `migration_detect`, `daemon_death`, `daemon_recovery`, `migration_space` |

Plus `just ci` green, `just gen-docs-check` clean, and the architecture tests from N3 and R1 in place.

## Spikes before Phase 1

1. **iroh in the browser:** build `browser-echo` style wasm, connect through a relay from mobile Safari and Chrome (W2). If it fails, use V10 or find another transport.
2. **In-process relay:** confirm `iroh::test_utils::run_relay_server()` works for a browser-style relay-only endpoint in tests (T1c). If it does not, start `iroh_relay::server::Server::spawn` with the `server::testing` TLS config on loopback instead.
3. **Luau type checker:** vendor Luau `Analysis` at tag 709 (L4), link it against the `Ast`, `Config`, `Common` and `Require` libraries that `luau0-src` builds, confirm their headers and archives are reachable from `luau-check`'s build script, and start one binary that contains both mlua's Luau and the checker without hanging on FFlag initialisation. Then check that #347-style phantom-typed contracts pass in strict mode (C2, L4). If linking fails, use the helper binary fallback.
4. **Reflink detection and touched-page estimate** for U1b, on btrfs, XFS, APFS and ext4.
5. **Splash over the worker protocol:** measure the splash's frame traffic as `_makima/ui/win/update` diffs on loopback (V5).

## Risks

| Risk | Severity | Mitigation |
|---|---|---|
| The worker split touches every makima TUI surface, and `UiAction`, tool buffers, restore, bars, toasts and views need DTOs | High | capability map, `ui_bridge`; the protocol lands before the daemon |
| Transfer damaging `.git` or `.jj` | High | Q5 rule, `transfer_rules` |
| `/rc` waiting a long time on long tool calls | Medium | accepted; pending state shown, `/rc` again cancels |
| A plain makima migration breaks the running daemon | Medium | accepted (V1); the poll and warning tell the user to restart; `migration_detect` |
| Losing the daemon stops all its threads | Medium | accepted (V1b); restart recovers mid-turn threads like `-l`; `daemon_recovery` |
| Plugin windows rendered outside the makima TUI | Medium | styled-line grid fallback (#159), `ui_bridge`, `web_client` |
| iroh in mobile browsers | Medium | spike 1, fallback V10 |
| tokio next to smol | Medium | N3 architecture test, A3 keeps iroh in the daemon |
| Lua drop safety during unload | Medium | V8, R2, `lua_deadline` |
| Store calls on executors in the daemon | Medium | V7 |
| A quarantined plugin blocking new threads | Medium | an error that names it, `force-release`, and taking it out of `ukai.luau` (C3, C3b, V9e), `spawner_swap` |
| A stolen phone has full access | High | signed entries and permanent revocation in the MVP (I13, I6b to I6e), `revoke` |
| Concurrent copies lost in the directory merge | Medium | copies keyed by (project, machine) (Q1), `directory_merge` |
| Free-space estimate and reflinks | Low | spike 4, `migration_space` |

## Suggested order

This order was not part of the grilling. Change it freely. "MVP" in this plan means the full scope luna wants, not a reduced first cut: complete Cordis is part of the foundation and is built properly before the daemon depends on it. Schedule is not treated as a risk.

1. Worker protocol DTO crate and the makima TUI worker split over loopback (I8, P2, V5, V11): plain makima works with no daemon. Its own PR series. **2026-12-27:** the protocol stays, and the workers of the TUI go again (I8).
2. `cordis-graph` (copied from lunette), `cordis-runtime`, `luau-check` and the shared Luau host crate (C1, R1, R2, V8), with Cordis scenario tests.
3. Daemon: `daemon.json`, ukai database, Store RPC server, worker supervision, idle exit, migration poll, recovery, `/rc` (I9, P1, S1, S2, V1, V3, V7, I11).
4. `ukai-net`: iroh, enrollment, directory sync, `ukai/nodes` (N1 to N3, I13, B2).
5. ukai protocol and the new ukai TUI (I2b, I3, A3).
6. Projects and transfer (Q1 to Q22).
7. Bundled Luau entries and `ukai.luau` composition (C3, L1).
8. Web client (W1, W2, V11).

## Prior art

Researched while designing. Every source is pinned under "Sources" below; the local clones used during design are gone.

- **T3 Code:** one server per machine owning agents, git and state; thin web, desktop and mobile clients; event sourcing in SQLite with `afterSequence` subscriptions and a `snapshot-required` fallback; projects are per machine; "continue on another machine" moves a thread and freezes the source; updates run a stable launcher, a database snapshot, a trial start and a commit gate. Running turns are killed by updates and resumed from an outbox; a turn waiting on the user is never resumed automatically.
- **Codex:** `codex app-server` is its own JSON-RPC protocol (not ACP) over stdio, a unix socket, ws or a relay; daemon mode; many clients subscribe to one thread with replay on rejoin; idle threads unload after 60 s without subscribers; `exec-server` runs tools on another host than the agent loop; cloud gets code by git reference only.
- **Claude Code:** cloud sessions clone from GitHub (non-GitHub repos only as a one-way bundle); teleport needs a clean tree and a pushed branch; Remote Control (`/rc`) keeps execution local and relays through Anthropic; secrets are added by an egress proxy and never enter the VM.
- **Cordis paper** (Shi, Zhang, Cui, arXiv 2608.25512): revertible effects and reactive coeffects. The parts used here: the system boundary (process start is a revertible acquisition, transfers are emissions that are withheld until complete), service brokers for churn and cross-process providers with async contracts, interception metadata for narrowing that changes without reloads, isolation realms, the declarative loader, and the limit that language-level access control does not sandbox untrusted code.
- **iroh in browsers:** iroh 1.x, relay-only through a WebSocket relay client; `n0-computer/iroh-examples` (`browser-echo`, `browser-chat`); docs at `docs.iroh.computer` (wasm browser support page).

## Sources

Every path in this plan that names lunette, T3 Code, Codex or the paper refers to these pinned sources. Clone them at the given commit; do not use a newer revision without rechecking the cited lines.

| Source | Where | Pinned at | Used for |
|---|---|---|---|
| lunette | <https://github.com/philpax/lunette> | `1d5b1e3a8e27c0c442feb9da11112e217723038d` | `cordis-graph` (`crates/lunette/src/plugin/graph/`), `luau-check` (`crates/lunette-lovr/src/analyze.{cpp,rs}`), facade shape (`lua/lunette-plugin/`), docs (`docs/development/architecture.md`, `ownership.md`), licence context (`CREDITS.md`) |
| lunette relicensing | <https://github.com/philpax/lunette/issues/102> | open issue | philpax's approval to use his code under MIT |
| Cordis paper | Shi, Zhang, Cui, "A Programming Paradigm for Spatiotemporal Composability", arXiv:2608.25512, <https://arxiv.org/abs/2608.25512> (PDF: <https://arxiv.org/pdf/2608.25512>) | v1 | section numbers cited as § (3.2.3 isolation and interception, 5.1 core library, 5.2 loader and hot reload, 6.1 system boundary, 6.2 brokers, 6.3 access control, 6.6 versioning) |
| makima #347 | <https://github.com/lun-4/makima/issues/347> | issue text as of 2026-12-21 | Cordis design for makima: terms, facade, runtime split, authority, composition |
| Cordis reference implementations | DeepSeek Harness <https://github.com/deepseek-ai/deepseek-harness>; Cordis itself (cordisjs, used by Koishi) | latest | background only |
| T3 Code | <https://github.com/pingdotgg/t3code> | `7ada8de34e8e978edda278f60ea671947d77120e` | prior art: `docs/internals/01_architecture.md`, `05_remote.md`, `07_server-updates.md`, `09_connection-runtime.md` |
| Codex | <https://github.com/openai/codex> | `c5f1086a89787a895d8f04089adb32bc550bdbbc` | prior art: `codex-rs/app-server`, `app-server-daemon`, `exec-server`, `cloud-client` |
| Claude Code docs | <https://code.claude.com/docs/en/remote-control>, <https://code.claude.com/docs/en/claude-code-on-the-web>, <https://code.claude.com/docs/en/desktop-ssh> | as of 2026-12-19 | prior art for `/rc` and cloud sessions |
| iroh in browsers | <https://docs.iroh.computer/deployment/wasm-browser-support>, <https://github.com/n0-computer/iroh-examples/tree/main/browser-echo> | iroh 1.x | W2, spike 1 |
| iroh test relay | `iroh::test_utils::run_relay_server` (<https://docs.rs/iroh/latest/iroh/test_utils/fn.run_relay_server.html>), `iroh-relay` `server` feature | iroh 1.x | T1c, spike 2 |

## References

- #120 (filed as polymakima), #347 Cordis plugin system, #349 invocation-scoped context, #254 and #171 bounding Lua, #47 typed Luau, #159 widget protocol, #277 authority model, #43 SQLite storage, #442 Lua bars and toasts.
- `.agents/makima-plans/43-sqlite.md` (Store trait, remote store, leases), `.agents/makima-plans/24-pr-6-frontend-interface.md` (shared session interface).
