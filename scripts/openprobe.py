#!/usr/bin/env python3
"""Measure how long makima takes to open a session, and how much memory it takes.

Opening counts from the start of the process to the moment that the last line of the chat is
written to the terminal. Memory is the peak resident set (VmHWM) a few seconds later. Runs go by
turns over the binaries, so that drift of the machine hits all of them, and the medians and the
spreads are reported.

The terminal answers what makima asks it (device attributes, status and the place of the cursor),
as a real one does, and says that it has true colour, so that no time goes into waiting for an
answer that never comes. A folder that asks to be trusted fails the run, as that question waits
for the user.

Each binary first opens the session once on a copy of the state that `long_session` wrote, which
imports or upgrades it, and every measured run then starts from a fresh copy of that.

OPENPROBE_ENV="NAME=value ..." sets more variables for makima, such as MAKIMA_LOG.

Usage (the example writes with a call that only builds without --release):
    cargo run -p makima-agent --example long_session -- <state> 6000 <cwd>
    scripts/openprobe.py --state <state> --cwd <cwd> -s <session-id> -n 7 old/makima new/makima
"""

import argparse
import fcntl
import os
import pty
import select
import shutil
import signal
import statistics
import struct
import tempfile
import termios
import time

LAST_LINE = b"QZXJ-LAST-LINE-OF-THE-CHAT"
# Drawn before the chat, where it waits for the user.
TRUST_CARD = b"Folder Trust"
LONGEST_SIGN = max(len(LAST_LINE), len(TRUST_CARD))
TERM_ROWS, TERM_COLS = 50, 200
SETTLE_SECONDS = 3.0
QUIT_SECONDS = 10.0
DEFAULT_TIMEOUT = 120.0
DEFAULT_RUNS = 7
KIB_PER_MIB = 1024
CTRL_C = b"\x03"
# What makima asks the terminal, and what a terminal without pictures answers.
ANSWERS = {
    b"\x1b[>c": b"\x1b[>1;10;0c",
    b"\x1b[c": b"\x1b[?62;22c",
    b"\x1b[5n": b"\x1b[0n",
    b"\x1b[6n": b"\x1b[1;1R",
}
LONGEST_QUESTION = max(map(len, ANSWERS))
# Without the tools of the user, such as the CLI that a provider asks whether it is logged in.
PATH = "/usr/bin:/bin"


def peak_rss(pid):
    with open(f"/proc/{pid}/status") as f:
        for line in f:
            if line.startswith("VmHWM:"):
                return int(line.split()[1])
    raise RuntimeError("no VmHWM")


def environment(root):
    env = dict(os.environ, TERM="xterm-256color", COLORTERM="truecolor", HOME=root, PATH=PATH)
    for pair in os.environ.get("OPENPROBE_ENV", "").split():
        name, value = pair.split("=", 1)
        env[name] = value
    for name in ("CONFIG", "DATA", "STATE", "CACHE"):
        env[f"XDG_{name}_HOME"] = os.path.join(root, name.lower())
    return env


class Terminal:
    """Answers the questions in what makima writes, also where one spans two reads."""

    def __init__(self, fd):
        self.fd = fd
        self.tail = b""

    def read(self):
        chunk = os.read(self.fd, 1 << 16)
        seen = self.tail + chunk
        asked = sorted(
            (at, question)
            for question in ANSWERS
            for at in find_all(seen, question)
            if at + len(question) > len(self.tail)
        )
        for _, question in asked:
            os.write(self.fd, ANSWERS[question])
        self.tail = seen[-(LONGEST_QUESTION - 1) :]
        return chunk


def find_all(text, part):
    at = text.find(part)
    while at >= 0:
        yield at
        at = text.find(part, at + 1)


def drain(terminal, seconds):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        ready, _, _ = select.select([terminal.fd], [], [], max(0.0, end - time.monotonic()))
        if ready:
            try:
                terminal.read()
            except OSError:
                return


def quit_and_reap(pid, terminal):
    """Ends makima as a user would, so that it lets go of its session."""
    for _ in range(2):
        try:
            os.write(terminal.fd, CTRL_C)
        except OSError:
            break
        drain(terminal, QUIT_SECONDS / 2)
        done, _ = os.waitpid(pid, os.WNOHANG)
        if done:
            return
    os.kill(pid, signal.SIGKILL)
    os.waitpid(pid, 0)


def run_once(binary, root, session, cwd, timeout):
    """Returns (seconds to the last line, peak KiB)."""
    env = environment(root)
    print(f"  starting {binary} at {time.time():.3f}")
    start = time.monotonic()
    pid, fd = pty.fork()
    if pid == 0:
        os.chdir(cwd)
        os.execve(binary, [binary, "-c", session], env)
    fcntl.ioctl(fd, termios.TIOCSWINSZ, struct.pack("HHHH", TERM_ROWS, TERM_COLS, 0, 0))
    terminal = Terminal(fd)
    seen = b""
    everything = []
    opened = None
    try:
        while time.monotonic() - start < timeout:
            ready, _, _ = select.select([fd], [], [], 0.05)
            if not ready:
                continue
            try:
                chunk = terminal.read()
            except OSError:
                break
            everything.append(chunk)
            seen = seen[-LONGEST_SIGN:] + chunk
            if TRUST_CARD in seen:
                raise RuntimeError(f"{cwd} asks to be trusted, measure in a folder that does not")
            if LAST_LINE in seen:
                opened = time.monotonic() - start
                break
        if opened is None:
            dump = os.path.join(root, "terminal.out")
            with open(dump, "wb") as f:
                f.write(b"".join(everything))
            raise RuntimeError(f"{binary} did not show the last line within {timeout}s, see {dump}")
        drain(terminal, SETTLE_SECONDS)
        peak = peak_rss(pid)
    finally:
        quit_and_reap(pid, terminal)
        os.close(fd)
    return opened, peak


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binaries", nargs="+")
    parser.add_argument("--state", required=True, help="the state dir long_session wrote")
    parser.add_argument("--cwd", required=True)
    parser.add_argument("-s", "--session", required=True)
    parser.add_argument("-n", "--runs", type=int, default=DEFAULT_RUNS)
    parser.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT)
    parser.add_argument("--keep", action="store_true", help="keep the state of every run")
    args = parser.parse_args()
    args.binaries = [os.path.abspath(binary) for binary in args.binaries]
    args.state, args.cwd = os.path.abspath(args.state), os.path.abspath(args.cwd)

    work = tempfile.mkdtemp(prefix="openprobe-")
    print(f"working in {work}")
    prepared = {}
    for index, binary in enumerate(args.binaries):
        root = os.path.join(work, f"prepared-{index}")
        shutil.copytree(args.state, os.path.join(root, "state", "makima"))
        run_once(binary, root, args.session, args.cwd, args.timeout)
        prepared[binary] = root

    results = {binary: [] for binary in args.binaries}
    for run in range(args.runs):
        for binary in args.binaries:
            root = os.path.join(work, f"run-{run}-{args.binaries.index(binary)}")
            shutil.copytree(prepared[binary], root)
            opened, peak = run_once(binary, root, args.session, args.cwd, args.timeout)
            results[binary].append((opened, peak))
            if not args.keep:
                shutil.rmtree(root)
            print(f"run {run + 1}/{args.runs} {binary:50} {opened:6.3f}s {peak / KIB_PER_MIB:7.1f}MiB")

    print()
    for binary, runs in results.items():
        opened = statistics.median(o for o, _ in runs)
        peak = statistics.median(p for _, p in runs)
        spread = max(o for o, _ in runs) - min(o for o, _ in runs)
        peak_spread = max(p for _, p in runs) - min(p for _, p in runs)
        print(
            f"{binary:50} opening median={opened:6.3f}s spread={spread:5.3f}s "
            f"memory median={peak / KIB_PER_MIB:7.1f}MiB spread={peak_spread / KIB_PER_MIB:5.1f}MiB"
        )
    if not args.keep:
        shutil.rmtree(work)


if __name__ == "__main__":
    main()
