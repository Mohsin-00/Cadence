"""Run everything Cadence needs on this machine.

    python scripts/dev.py up        servers, migrations, API with the UI, two workers
    python scripts/dev.py services  only the two servers, which is what the tests need
    python scripts/dev.py status    what is running
    python scripts/dev.py down      stop it all (data is kept)
    python scripts/dev.py crash     stop the two servers the way a power cut would

On Windows this needs neither Docker nor admin rights: it downloads Postgres and Garnet
(Microsoft's Redis-compatible server) into .local/, checks their checksums, and runs them
from there. Elsewhere it starts the Postgres and Redis containers from docker-compose.yml.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import os
import shutil
import signal
import socket
import subprocess
import sys
import tarfile
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
LOCAL = ROOT / ".local"
RUN = LOCAL / "run"
LOGS = LOCAL / "logs"
PG_BIN = LOCAL / "pgsql" / "native" / "bin"
PG_DATA = LOCAL / "pgdata"
GARNET = LOCAL / "garnet" / "net10.0" / "GarnetServer.exe"
WINDOWS = os.name == "nt"
PG_PORT, REDIS_PORT, API_PORT = 55432, 56379, 8000

DOWNLOADS = {
    "pg17.tgz": (
        "https://registry.npmjs.org/@embedded-postgres/windows-x64/-/windows-x64-17.12.0-beta.19.tgz",
        "sha512",
        base64.b64decode(
            "BAbR0nRsyJZs/4wO7b5fyF3HsrhTevEo74zUr5nmFS+zX1s7MbrIOVSos0fGQoLNmpP1Ljj+Jik0B3JDz6xx9w=="
        ).hex(),
    ),
    "garnet.7z": (
        "https://github.com/microsoft/garnet/releases/download/v2.2.15/portable.7z",
        "sha256",
        "13ab3ff3b700d2c7e7ad8d8937cd53c0a482695a9e6a4237d88bd45a15e21add",
    ),
}


def say(text: str) -> None:
    print(text, flush=True)


# --- Getting the servers -------------------------------------------------------------


def download(name: str) -> Path:
    url, algorithm, want = DOWNLOADS[name]
    path = LOCAL / "downloads" / name
    path.parent.mkdir(parents=True, exist_ok=True)

    def digest() -> str:
        return hashlib.file_digest(path.open("rb"), algorithm).hexdigest() if path.exists() else ""

    for _ in range(20):
        if digest() == want:
            return path
        have = path.stat().st_size if path.exists() else 0
        say(f"downloading {name} from {url.split('/')[2]} (have {have // 1024} KB)")
        request = urllib.request.Request(url, headers={"Range": f"bytes={have}-"})
        try:
            with urllib.request.urlopen(request, timeout=60) as response:
                mode = "ab" if response.status == 206 else "wb"
                with path.open(mode) as out:
                    shutil.copyfileobj(response, out)
        except urllib.error.HTTPError as exc:
            if exc.code != 416:  # 416: nothing left to fetch, so the file is just wrong
                raise
            path.unlink()
        except OSError as exc:  # a dropped connection resumes where it stopped
            say(f"  interrupted ({exc}), resuming")
    raise SystemExit(f"{name} does not match its published checksum; delete {path} and retry")


def install_servers() -> None:
    if not (PG_BIN / "postgres.exe").exists():
        with tarfile.open(download("pg17.tgz")) as tar:
            tar.extractall(LOCAL / "pgsql.tmp", filter="data")
        (LOCAL / "pgsql.tmp" / "package").rename(LOCAL / "pgsql")
        (LOCAL / "pgsql.tmp").rmdir()
    if not GARNET.exists():
        archive = download("garnet.7z")
        (LOCAL / "garnet").mkdir(exist_ok=True)
        windows_tar = Path(os.environ["SYSTEMROOT"]) / "System32" / "tar.exe"
        subprocess.run([windows_tar, "-xf", archive, "-C", LOCAL / "garnet"], check=True)
    if not (PG_DATA / "PG_VERSION").exists():
        say("creating the Postgres data directory")
        password = LOCAL / "pw.tmp"
        password.write_text("cadence")
        subprocess.run(
            [PG_BIN / "initdb.exe", "-D", PG_DATA, "-U", "cadence", f"--pwfile={password}",
             "-A", "scram-sha-256", "-E", "UTF8", "--locale=C", "--no-instructions"],
            check=True, stdout=subprocess.DEVNULL,
        )  # fmt: skip
        password.unlink()
        with (PG_DATA / "postgresql.conf").open("a") as conf:
            conf.write(
                f"\nport = {PG_PORT}\nlisten_addresses = '127.0.0.1'\n"
                "max_connections = 200\nshared_buffers = 128MB\n"
            )


# --- Processes -----------------------------------------------------------------------


def listening(port: int) -> bool:
    with socket.socket() as s:
        s.settimeout(0.3)
        return s.connect_ex(("127.0.0.1", port)) == 0


def wait_for(port: int, what: str, seconds: float = 30) -> None:
    deadline = time.monotonic() + seconds
    while not listening(port):
        if time.monotonic() > deadline:
            raise SystemExit(f"{what} did not come up on port {port}; see {LOGS}")
        time.sleep(0.1)


def spawn(name: str, command: list[object]) -> None:
    """Start a background process that outlives this one, and remember its pid."""
    RUN.mkdir(parents=True, exist_ok=True)
    LOGS.mkdir(parents=True, exist_ok=True)
    flags: dict[str, object] = {"start_new_session": True}
    if WINDOWS:
        flags = {"creationflags": subprocess.CREATE_NO_WINDOW | subprocess.CREATE_NEW_PROCESS_GROUP}
    with (LOGS / f"{name}.log").open("ab") as log:
        process = subprocess.Popen(
            [str(part) for part in command], cwd=ROOT, stdin=subprocess.DEVNULL,
            stdout=log, stderr=log, **flags,
        )  # fmt: skip
    (RUN / f"{name}.pid").write_text(str(process.pid))


def running(name: str) -> int | None:
    try:
        pid = int((RUN / f"{name}.pid").read_text())
    except (OSError, ValueError):
        return None
    if WINDOWS:
        out = subprocess.run(
            ["tasklist", "/FI", f"PID eq {pid}", "/FO", "CSV", "/NH"],
            capture_output=True,
            text=True,
        ).stdout.lower()
        return pid if ("garnet" in out if name == "redis" else "python" in out) else None
    try:
        os.kill(pid, 0)
        return pid
    except OSError:
        return None


def stop(name: str) -> None:
    pid = running(name)
    if pid is not None:
        if WINDOWS:
            subprocess.run(["taskkill", "/PID", str(pid), "/T", "/F"], capture_output=True)
        else:
            os.kill(pid, signal.SIGTERM)
        say(f"stopped {name}")
    (RUN / f"{name}.pid").unlink(missing_ok=True)


# --- Commands ------------------------------------------------------------------------


def services() -> None:
    if not WINDOWS:
        subprocess.run(
            ["docker", "compose", "up", "-d", "--wait", "postgres", "redis"], cwd=ROOT, check=True
        )
        return
    install_servers()
    LOGS.mkdir(parents=True, exist_ok=True)
    if not listening(PG_PORT):
        # pg_ctl's children inherit its handles, so it must not be given pipes to hold open.
        subprocess.run(
            [PG_BIN / "pg_ctl.exe", "-D", PG_DATA, "-l", LOGS / "postgres.log", "-w", "start"],
            check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )  # fmt: skip
    if not listening(REDIS_PORT):
        spawn("redis", [
            GARNET, "--bind", "127.0.0.1", "--port", REDIS_PORT,
            "--memory", "64m", "--page", "1m", "--index", "8m", "--logger-level", "Warning",
        ])  # fmt: skip
    wait_for(PG_PORT, "Postgres")
    wait_for(REDIS_PORT, "Redis")
    say(f"Postgres on {PG_PORT}, Redis protocol on {REDIS_PORT}")


def up(workers: int) -> None:
    services()
    subprocess.run([sys.executable, "-m", "cadence", "migrate"], cwd=ROOT, check=True)
    if not (ROOT / "web" / "dist" / "index.html").exists() and shutil.which("npm"):
        say("building the UI")
        npm = shutil.which("npm")
        subprocess.run([npm, "ci", "--no-audit", "--no-fund"], cwd=ROOT / "web", check=True)
        subprocess.run([npm, "run", "build"], cwd=ROOT / "web", check=True)
    # Half the default, so that a killed worker's runs are picked up while you watch.
    os.environ.setdefault("CADENCE_LEASE_TTL_S", "5")
    if not running("api"):
        spawn("api", [sys.executable, "-m", "cadence", "api", "--port", API_PORT])
    for n in range(1, workers + 1):
        if not running(f"worker-{n}"):
            spawn(
                f"worker-{n}", [sys.executable, "-m", "cadence", "worker", "--name", f"worker-{n}"]
            )
    wait_for(API_PORT, "the API")
    say(f"UI and API: http://127.0.0.1:{API_PORT}    API docs: http://127.0.0.1:{API_PORT}/docs")


def down() -> None:
    for pid_file in sorted(RUN.glob("*.pid")):
        if pid_file.stem != "redis":
            stop(pid_file.stem)
    if not WINDOWS:
        subprocess.run(["docker", "compose", "stop", "postgres", "redis"], cwd=ROOT, check=True)
        return
    stop("redis")
    if listening(PG_PORT):
        subprocess.run(
            [PG_BIN / "pg_ctl.exe", "-D", PG_DATA, "-m", "fast", "-w", "stop"],
            check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )  # fmt: skip
        say("stopped postgres")


def crash() -> None:
    """No warning and no clean shutdown: Postgres has to recover from its write-ahead log."""
    if not WINDOWS:
        subprocess.run(["docker", "compose", "kill", "postgres", "redis"], cwd=ROOT, check=True)
        return
    stop("redis")
    if listening(PG_PORT):
        subprocess.run(
            [PG_BIN / "pg_ctl.exe", "-D", PG_DATA, "-m", "immediate", "-w", "stop"],
            check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )  # fmt: skip
        say("crashed postgres")


def status() -> None:
    for name, port in (("postgres", PG_PORT), ("redis", REDIS_PORT), ("api", API_PORT)):
        say(f"{name:<10} {'up' if listening(port) else 'down'}  (port {port})")
    for pid_file in sorted(RUN.glob("worker-*.pid")):
        pid = running(pid_file.stem)
        say(f"{pid_file.stem:<10} {f'up  (pid {pid})' if pid else 'down'}")


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("command", choices=["up", "services", "status", "down", "crash"])
    parser.add_argument("--workers", type=int, default=2)
    args = parser.parse_args()
    if args.command == "up":
        up(args.workers)
    else:
        {"services": services, "status": status, "down": down, "crash": crash}[args.command]()


if __name__ == "__main__":
    main()
