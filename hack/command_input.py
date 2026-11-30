"""Read command lines without blocking delivery of Python signal handlers."""

import codecs
import io
import os
import select
import signal
import socket
import sys
from collections.abc import Generator
from queue import Empty, Queue, ShutDown
from threading import Thread
from typing import assert_never


def _read_windows_commands() -> Generator[str]:
    # Windows select() only accepts sockets. Let a daemon own stdin until EOF
    # or process exit; finite main-thread waits keep Python signals responsive.
    pending: Queue[str | OSError | UnicodeError] = Queue(maxsize=1)

    def read_stdin() -> None:
        try:
            try:
                for line in iter(sys.stdin.readline, ""):
                    pending.put(line)
                pending.put("")
            except (OSError, UnicodeError) as error:
                pending.put(error)
        except ShutDown:
            return

    Thread(target=read_stdin, daemon=True).start()
    try:
        while True:
            sys.stderr.flush()
            sys.stdout.flush()
            try:
                item = pending.get(timeout=0.1)
            except Empty:
                continue
            match item:
                case str() as line:
                    if not line:
                        return
                    yield line
                case OSError() | UnicodeError():
                    raise item
                case unreachable:
                    assert_never(unreachable)
    finally:
        pending.shutdown(immediate=True)


def read_commands() -> Generator[str]:
    """Yield stdin lines, waking even when a signal precedes the blocking wait."""
    if sys.platform == "win32":
        yield from _read_windows_commands()
        return
    assert sys.stdin.encoding is not None
    assert sys.stdin.errors is not None
    decoder = io.IncrementalNewlineDecoder(
        codecs.getincrementaldecoder(sys.stdin.encoding)(errors=sys.stdin.errors), translate=True
    )
    reader, writer = socket.socketpair()
    with reader, writer:
        writer.setblocking(False)
        previous = signal.set_wakeup_fd(writer.fileno(), warn_on_full_buffer=False)
        try:
            pending = ""
            while True:
                # Match input(): make command responses visible before waiting.
                sys.stderr.flush()
                sys.stdout.flush()
                readable, _, _ = select.select([sys.stdin, reader], [], [])
                if reader in readable:
                    reader.recv(4096)
                if sys.stdin not in readable:
                    continue
                # readline() could wait for a newline after select reported a
                # partial command. Read only available bytes and assemble lines.
                chunk = os.read(sys.stdin.fileno(), 4096)
                lines = (pending + decoder.decode(chunk, final=not chunk)).split("\n")
                pending = lines.pop()
                yield from lines
                if not chunk:
                    if pending:
                        yield pending
                    return
        finally:
            signal.set_wakeup_fd(previous)
