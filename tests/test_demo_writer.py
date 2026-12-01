import os
import signal
import subprocess
import sys
import textwrap
import time
from pathlib import Path
from queue import Empty, Queue
from threading import Thread

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(autouse=True)
def drop_all_database():
    yield


@pytest.fixture(params=["native"] if sys.platform == "win32" else ["native", "windows"])
def writer_env(tmp_path: Path, request: pytest.FixtureRequest) -> dict[str, str]:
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
    if request.param == "windows":
        # Exercise Windows' sockets-only select contract locally as well as in
        # the native Windows CI job. Import dependencies before changing platform.
        with (tmp_path / "sitecustomize.py").open("a") as hook:
            hook.write(f"\nimport sys\nsys.path.insert(0, {str(PROJECT_ROOT / 'hack')!r})\n")
            hook.write(
                textwrap.dedent("""
                import command_input
                import select
                original_platform_select = select.select
                def sockets_only(readers, writers, exceptional, timeout=None):
                    if sys.stdin in readers:
                        raise OSError(10038, "select cannot wait on Windows stdin")
                    return original_platform_select(readers, writers, exceptional, timeout)
                select.select = sockets_only
                sys.platform = "win32"
                """)
            )
    return os.environ | {
        "PATH": os.pathsep.join((str(Path(sys.executable).parent), os.environ["PATH"])),
        "PYTHONPATH": str(tmp_path),
        "PYTHONUNBUFFERED": "1",
        "PYTHONIOENCODING": "utf-8",
        "TEST_WINDOWS_INPUT": str(sys.platform == "win32" or request.param == "windows"),
        "SOURCE_URI": "mongodb://source.invalid",
        "TARGET_URI": "mongodb://target.invalid",
    }


def collect_output(process: subprocess.Popen[bytes], chunks: Queue[bytes]) -> None:
    assert process.stdout is not None
    while chunk := process.stdout.read(1):
        chunks.put(chunk)
    chunks.put(b"")


def wait_for_output(chunks: Queue[bytes], marker: bytes) -> bytes:
    output = b""
    deadline = time.monotonic() + 5
    while marker not in output:
        try:
            chunk = chunks.get(timeout=max(0, deadline - time.monotonic()))
        except Empty:
            pytest.fail(f"missing {marker!r}: {output.decode()}")
        if not chunk:
            pytest.fail(f"exited before {marker!r}: {output.decode()}")
        output += chunk
    return output


# Windows subprocess.send_signal does not support process-directed SIGINT.
@pytest.mark.parametrize(
    "delivery", ["thread"] if sys.platform == "win32" else ["process", "thread"]
)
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
                import queue
                import signal
                import sys
                import threading

                ready = threading.Event()
                # Hold the GIL from ready.set() until the blocking call releases it,
                # so the signal thread cannot run before the C wait is entered.
                sys.setswitchinterval(60)
                calls = 0
                def entering_read():
                    global calls
                    if threading.current_thread() is not threading.main_thread():
                        return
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
                original_get = queue.Queue.get
                idle_timeouts = 0
                input_consumed = False
                def getting(self, *args, **kwargs):
                    global idle_timeouts, input_consumed
                    is_main = threading.current_thread() is threading.main_thread()
                    if is_main and input_consumed:
                        ready.set()
                    try:
                        item = original_get(self, *args, **kwargs)
                    except queue.Empty:
                        if is_main:
                            idle_timeouts += 1
                            if idle_timeouts == 2:
                                print("IDLE_INPUT_READY", flush=True)
                        raise
                    if is_main:
                        input_consumed = True
                    return item
                queue.Queue.get = getting

                def interrupt():
                    if ready.wait(5):
                        signal.raise_signal(signal.SIGINT)
                threading.Thread(target=interrupt, daemon=True).start()
                """)
            )

    with subprocess.Popen(
        [sys.executable, PROJECT_ROOT / "hack" / "demo_writer.py"],
        cwd=PROJECT_ROOT,
        env=writer_env,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    ) as process:
        assert process.stdin is not None
        assert process.stdout is not None
        chunks: Queue[bytes] = Queue()
        reader = Thread(target=collect_output, args=(process, chunks), daemon=True)
        reader.start()
        output = b""
        try:
            output += wait_for_output(chunks, b"Commands: pause | repoint | resume | status | quit")
            if delivery == "thread" and writer_env["TEST_WINDOWS_INPUT"] == "True":
                output += wait_for_output(chunks, b"IDLE_INPUT_READY")
            process.stdin.write(b"status\n")
            process.stdin.flush()
            output += wait_for_output(chunks, b"WRITING  side=SOURCE")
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
            reader.join(timeout=5)
            assert not reader.is_alive()
            while not chunks.empty():
                output += chunks.get_nowait()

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
    ids=["batch", "unterminated", "empty", "crlf", "utf8-boundary"],
)
def test_demo_writer_reads_piped_commands_and_eof(writer_env: dict[str, str], commands: bytes):
    result = subprocess.run(
        [sys.executable, PROJECT_ROOT / "hack" / "demo_writer.py"],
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
