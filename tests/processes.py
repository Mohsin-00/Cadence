"""Real worker processes, for tests that need to kill them."""

from __future__ import annotations

import os
import re
import socket
import subprocess
import sys
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import psutil

from cadence.config import Settings

ROOT = Path(__file__).resolve().parent.parent


class Process:
    """A `cadence` command running in its own process."""

    def __init__(self, name: str, popen: subprocess.Popen[str], log: Path) -> None:
        self.name = name
        self.log = log
        self._popen = popen
        self._process: psutil.Process | None = None

    def wait_until_ready(self, timeout_s: float = 30) -> None:
        # The pid comes from the process itself: on Windows, a venv's python.exe is only a
        # launcher, and the interpreter doing the work is its child.
        found: list[str] = []
        assert self._popen.stdout
        reader = threading.Thread(target=lambda: found.append(self._popen.stdout.readline()))  # type: ignore[union-attr]
        reader.daemon = True
        reader.start()
        reader.join(timeout_s)
        ready = re.search(r"is ready, pid (\d+)", found[0] if found else "")
        if not ready:
            raise AssertionError(f"{self.name} did not start:\n{self.log.read_text()}")
        self._process = psutil.Process(int(ready[1]))

    @property
    def process(self) -> psutil.Process:
        assert self._process, f"{self.name} is not ready"
        return self._process

    def kill(self) -> None:
        """SIGKILL, or TerminateProcess on Windows. Nothing in the process gets to react."""
        self.process.kill()
        self.process.wait(10)

    def suspend(self) -> None:
        self.process.suspend()

    def resume(self) -> None:
        self.process.resume()

    def clean_up(self) -> None:
        for process in (
            self._process,
            psutil.Process(self._popen.pid) if self._running() else None,
        ):
            if process and process.is_running():
                process.kill()
        self._popen.wait(10)
        if self._popen.stdout:
            self._popen.stdout.close()

    def _running(self) -> bool:
        return self._popen.poll() is None


class Fleet:
    def __init__(self, settings: Settings, folder: Path) -> None:
        self._folder = folder
        self._processes: list[Process] = []
        self.env = {
            **os.environ,
            "CADENCE_DATABASE_URL": settings.database_url,
            "CADENCE_DB_SCHEMA": settings.db_schema,
            "CADENCE_REDIS_URL": settings.redis_url,
            "CADENCE_REDIS_PREFIX": settings.redis_prefix,
            "CADENCE_LEASE_TTL_S": str(settings.lease_ttl_s),
            "CADENCE_SWEEP_INTERVAL_S": str(settings.sweep_interval_s),
            "CADENCE_LEDGER_DIR": str(folder / "ledgers"),
            "CADENCE_DESK_DIR": str(folder / "desk"),
            "CADENCE_GOLDEN_DIR": str(settings.golden_dir),
            "CADENCE_POOL_SIZE": "5",
            "PYTHONUNBUFFERED": "1",
        }

    def start(self, *command: str, name: str, **env: str) -> Process:
        log = self._folder / f"{name}.log"
        with log.open("a") as stderr:
            popen = subprocess.Popen(
                [sys.executable, "-m", "cadence", *command],
                cwd=ROOT, env={**self.env, **env}, text=True,
                stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=stderr,
            )  # fmt: skip
        process = Process(name, popen, log)
        self._processes.append(process)
        return process

    def worker(self, name: str, **env: str) -> Process:
        process = self.start("worker", "--name", name, name=name, **env)
        process.wait_until_ready()
        return process

    def api(self, name: str = "api") -> tuple[Process, str]:
        """Returns the process and the address it is listening on."""
        with socket.create_server(("127.0.0.1", 0)) as probe:
            port = probe.getsockname()[1]
        process = self.start("api", "--port", str(port), name=name)
        process.wait_until_ready()
        return process, f"http://127.0.0.1:{port}"

    def clean_up(self) -> None:
        for process in self._processes:
            process.clean_up()


@contextmanager
def fleet(settings: Settings, folder: Path) -> Iterator[Fleet]:
    workers = Fleet(settings, folder)
    try:
        yield workers
    finally:
        workers.clean_up()
