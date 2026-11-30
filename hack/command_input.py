"""Read command lines without blocking delivery of Python signal handlers."""

import codecs
import io
import os
import select
import signal
import socket
import sys
from collections.abc import Generator


def read_commands() -> Generator[str]:
    """Yield stdin lines, waking even when a signal precedes the blocking wait."""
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
