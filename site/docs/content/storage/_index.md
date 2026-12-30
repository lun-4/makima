+++
title = "Storage"
weight = 24
[extra]
group = "Guides"
+++

# Storage

Makima keeps your sessions and its own small settings in one SQLite database, `makima.db`, inside the state directory (`~/.local/state/makima/` on Linux and macOS, `%APPDATA%\makima\` on Windows; see [Configuration](/docs/configuration/#directory-layout)). This page explains what lives there, how older state moves in, and how to share one state directory between a host and its VMs.

## What lives where

| In `makima.db` | Still plain files in the state dir |
|----------------|------------------------------------|
| sessions: every message, fork, compaction, and summary | `auth/`: provider credentials, readable only by you |
| which makima holds which session open (leases) | `plans/`: plan files from plan mode |
| last model, recent models, model-tier overrides | `sessions/offload/<id>/`: tool output too big for the context |
| theme, preferences, input history | `projects/<id>/memories/`: memory notes |
| trusted and rejected folders, plugin session state | `write-locks/`: which file a makima is editing right now, empty when none is |

A session is an append-only log that starts with its [first message](/docs/agent-work/#session-storage): makima only adds records to it, and removes them when you delete the session. Two makimas can never write the same session, because a session belongs to the makima that holds its lease.

A session keeps its images as they came, with one limit: a single record, such as a message with everything attached to it, takes up to 63 MiB, of which 32 MiB can be images, so a [VM](#running-makima-in-vms) can read it as well. [Session storage](/docs/agent-work/#session-storage) says what makima does with more than that.

## Upgrading from session files

Older makimas wrote each session to `sessions/<id>.jsonl`, plus a set of small state files. The first makima that starts on a state dir moves all of it into `makima.db` before it opens the UI, and prints its progress:

```
migrating 798 sessions to makima.db...
[1/798] CfSJUx9LKFnMxrFDFYfuo
...
migrated 797, 0 failed (see warnings)
```

- A session that an older makima still has open is skipped, and makima warns about it once: in the UI, or on stderr when there is no UI. Makima tries it again on every start until none are left.
- Each imported log moves to `sessions/archive/<id>/v{N}.jsonl`, where `N` is its old format version. State files move to `sessions/archive/state/`. Nothing is deleted. If a state file was imported but cannot move, makima warns and tries only the move again on the next start, so a setting you changed since then stays as you set it.
- A log that cannot be imported stays where it is. Makima warns about it with the reason, in the same places, on every start until you fix or remove it.
- The upgrade goes one way. An older makima no longer sees the sessions that were imported, so update every makima that shares this state dir.

When two makimas start at the same moment, the second one prints `waiting for another makima to finish migrating...` and then finds nothing left to do.

## When the database format changes

A new makima may need another layout inside `makima.db`. It changes that on its first start, and looks after your data first:

- If a big table has to be written anew and the disk is too full for it, makima refuses to start, says how much space it needs, and leaves the database as it was.
- On file systems that can share blocks between files (btrfs, XFS, APFS), makima first keeps a snapshot next to the database, `makima.db.schema-<N>`, with `<N>` the old layout version, plus a `-wal` file if there was one. It takes almost no space at first, and more as the database moves on. The next upgrade replaces it, and you can delete it yourself at any time.
- On other file systems there is no snapshot, and the upgrade goes on without one. Makima does not make a full copy, because your database may be bigger than the space you have left.

## Export a session

`makima storage export <id>` writes one session to stdout as JSONL, the same format the old session files used. Use it to inspect a session or keep a copy:

```bash
makima storage export CfSJUx9LKFnMxrFDFYfuo | jq -c 'select(.t == "msg")'
makima storage export CfSJUx9LKFnMxrFDFYfuo > session.jsonl
```

## Free the archive

Once you are happy with the upgrade, the archive is only taking space. `makima storage prune-archive` shows its size and asks before it deletes `sessions/archive/`. Add `--yes` to skip the question. Run it on the machine that owns the database, not inside a VM.

## Running makima in VMs

Say you run makima on a host and inside a few VMs, and every VM mounts the host's state dir so they all share sessions. SQLite must never be opened over a shared mount (virtiofs, 9p, NFS, SMB, VirtualBox, VMware and Parallels shared folders, Docker Desktop host mounts, and friends): file locks do not cross that boundary, and two machines writing the same file will corrupt it. Instead, the host serves the database and the VMs talk to it over the network.

```
 host                                      VM (its own hostname)
+-------------------------------------+   +-----------------------------+
| makima storage serve                |   | makima                      |
|   listens on 10.0.2.1:7744  <-------+---+-- sessions, settings, trust |
|   opens makima.db locally           |   |                             |
| makima (host) -> makima.db          |   |                             |
|                                     |   |                             |
| ~/.local/state/makima/  <-----------+---+-- /mnt/makima-state (mount) |
|   makima.db        (host only)      |   |   auth/ plans/ offload/     |
|   storage-server.json               |   |   storage-server.json       |
|   auth/ plans/ sessions/offload/    |   |                             |
+-------------------------------------+   +-----------------------------+
```

On the host, start the server on an address the VMs can reach, such as the bridge IP:

```bash
makima storage serve --listen 10.0.2.1:7744
```

The default is `127.0.0.1:7744`, which only the host itself can reach. To listen on every interface, pass `--listen 0.0.0.0:7744` together with the address the VMs should dial, `--advertise ws://10.0.2.1:7744/v1/store`.

The server first finishes any pending upgrade, then writes `storage-server.json` into the state dir with its address and token. That is all the VMs need: a makima inside a VM sees the file on the shared mount and connects by itself, no config. Makima on the host keeps opening `makima.db` directly next to the server, which is safe on one machine.

The token lives in `storage-server.token` and stays the same across restarts, so you can restart or update the server while VMs keep running: they reconnect on their own. Delete that file to rotate the token. Running makimas read `storage-server.json` again each time they reconnect, so they pick up the new token by themselves. A makima that got its token from `MAKIMA_STORAGE_TOKEN` keeps that token, so update the variable and restart it.

A few rules keep this working:

- Every VM needs its own hostname. Makima tells the host's file apart from its own by the hostname inside it.
- `storage-server.json` is readable only by its owner. When the VM user has a different uid and cannot read it, copy the token from the host into `MAKIMA_STORAGE_TOKEN` in the VM.
- `auth/`, `plans/`, and `sessions/offload/` stay plain files, and VMs read and write them on the mount as before.
- Containers share the host's kernel, so they open `makima.db` locally and need no server.
- Use this only on networks you trust. The connection has no TLS, and the token travels in clear text.

### Choosing the mode yourself

Makima picks local or remote storage on its own: remote when the state dir is on a shared mount or when the server file was written by another host. When detection gets it wrong, choose with the `--storage-server` flag or the `MAKIMA_STORAGE_SERVER` variable (the flag wins):

| Value | Effect |
|-------|--------|
| `auto` | the default, detect as described above |
| `off` | always open `makima.db` locally; refused on a shared mount |
| `ws://10.0.2.1:7744/v1/store` | connect to this server; the token comes from `MAKIMA_STORAGE_TOKEN` or the server file |

### When the connection drops

If a VM loses the server, the top bar shows `storage disconnected` with how long ago it happened. The makima keeps working and holds new session records in memory, then writes them once the server is back. Nothing is lost while the makima keeps running. When the server answers but turns the makima away, for example because of an old token or a server from another makima version, makima logs the reason and keeps trying, so fixing the server is enough.

If a VM refuses to start because the storage server is unreachable (the error names the URL and `storage-server.json`), the server is not running, often after a host reboot or crash. Start `makima storage serve` on the host again; it writes a fresh `storage-server.json` and the VMs follow. If no host serves that state dir anymore, for example because you copied it from another machine, delete `storage-server.json` and makima opens `makima.db` locally again.
