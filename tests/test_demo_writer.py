import os
import selectors
import signal
import subprocess
import sys
import textwrap
import time
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(autouse=True)
def drop_all_database():
    yield


@pytest.fixture
def writer_env(tmp_path: Path) -> dict[str, str]:
    (tmp_path / "sitecustomize.py").write_text(
        textwrap.dedent("""
        import faulthandler
        from types import SimpleNamespace
        import pymongo

        faulthandler.dump_traceback_later(8)

        class Admin:
            def command(self, name):
                return {"ok": 1}
        class Collection:
            def insert_one(self, doc):
                return None
            def update_one(self, query, update):
                return SimpleNamespace(matched_count=1)
            def delete_one(self, query):
                return None
        class Database:
            def __getitem__(self, name):
                return Collection()
        class FakeClient:
            admin = Admin()
            def __init__(self, uri):
                pass
            def __getitem__(self, name):
                return Database()
            def close(self):
                pass
        pymongo.MongoClient = FakeClient
        """)
    )
    return os.environ | {
        "PATH": os.pathsep.join((str(Path(sys.executable).parent), os.environ["PATH"])),
        "PYTHONPATH": str(tmp_path),
        "PYTHONUNBUFFERED": "1",
        "SOURCE_URI": "mongodb://source.invalid",
        "TARGET_URI": "mongodb://target.invalid",
    }


def wait_for_output(process: subprocess.Popen, marker: bytes) -> bytes:
    assert process.stdout is not None
    output = b""
    deadline = time.monotonic() + 5
    with selectors.DefaultSelector() as selector:
        selector.register(process.stdout, selectors.EVENT_READ)
        while marker not in output:
            if not selector.select(max(0, deadline - time.monotonic())):
                pytest.fail(f"missing {marker!r}: {output.decode()}")
            chunk = os.read(process.stdout.fileno(), 4096)
            if not chunk:
                pytest.fail(f"exited before {marker!r}: {output.decode()}")
            output += chunk
    return output


@pytest.mark.parametrize("delivery", ["process", "thread"])
@pytest.mark.parametrize("buffered", [True, False], ids=["buffered", "unbuffered"])
def test_demo_writer_sigint_exits_interactive_process(
    writer_env: dict[str, str], delivery: str, buffered: bool
):
    if buffered:
        writer_env.pop("PYTHONUNBUFFERED")
    if delivery == "thread":
        # Deliver SIGINT on another thread while the main thread is inside its
        # blocking C call. The pending Python handler alone cannot wake that call.
        startup = Path(writer_env["PYTHONPATH"]) / "sitecustomize.py"
        with startup.open("a") as hook:
            hook.write(
                textwrap.dedent("""
                import select
                import signal
                import sys
                import threading

                ready = threading.Event()
                # Hold the GIL from ready.set() until read/select releases it,
                # so the signal thread cannot run before the C wait is entered.
                sys.setswitchinterval(60)
                calls = 0
                def entering_read():
                    global calls
                    calls += 1
                    if calls == 2:
                        ready.set()

                original_stdin = sys.stdin
                class Stdin:
                    encoding = original_stdin.encoding
                    errors = original_stdin.errors
                    def fileno(self):
                        return original_stdin.fileno()
                    def readline(self):
                        entering_read()
                        return original_stdin.readline()
                sys.stdin = Stdin()

                original_select = select.select
                def selecting(*args):
                    entering_read()
                    return original_select(*args)
                select.select = selecting

                def interrupt():
                    if ready.wait(5):
                        signal.raise_signal(signal.SIGINT)
                threading.Thread(target=interrupt, daemon=True).start()
                """)
            )

    with subprocess.Popen(
        [PROJECT_ROOT / "hack" / "demo_writer.py"],
        cwd=PROJECT_ROOT,
        env=writer_env,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    ) as process:
        assert process.stdin is not None
        assert process.stdout is not None
        output = b""
        try:
            output += wait_for_output(
                process, b"Commands: pause | repoint | resume | status | quit"
            )
            process.stdin.write(b"status\n")
            process.stdin.flush()
            output += wait_for_output(process, b"WRITING  side=SOURCE")
            if delivery == "process":
                process.send_signal(signal.SIGINT)
            try:
                returncode = process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                returncode = None
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()
            output += process.stdout.read()

    assert returncode == 0, output.decode()
    assert b"Writer stopped." in output
    assert b"Traceback" not in output


@pytest.mark.parametrize(
    "commands",
    [
        b"status\nquit\n",
        b"status",
        b"",
        b"status\r\nquit\r\n",
        b" " * 4095 + "\N{LATIN SMALL LETTER E WITH ACUTE}\nstatus\nquit\n".encode(),
    ],
)
def test_demo_writer_reads_piped_commands_and_eof(writer_env: dict[str, str], commands: bytes):
    result = subprocess.run(
        [PROJECT_ROOT / "hack" / "demo_writer.py"],
        cwd=PROJECT_ROOT,
        env=writer_env,
        input=commands,
        capture_output=True,
        timeout=10,
        check=False,
    )
    assert result.returncode == 0, result.stderr.decode()
    assert b"Writer stopped." in result.stdout
    assert (b"WRITING  side=SOURCE" in result.stdout) == bool(commands)
    if b"\xc3\xa9" in commands:
        assert "unknown command: '\N{LATIN SMALL LETTER E WITH ACUTE}'".encode() in result.stdout
    assert result.stderr == b""
