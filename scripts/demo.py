"""The story in the README, for real: a pipeline that loses its worker and carries on.

    python scripts/demo.py           you approve the refund in the browser
    python scripts/demo.py --yes     it is approved for you

A customer writes about a broken phone and three agents work on it. While the second one
is thinking, the worker running it is killed without warning. When its lease runs out the
other worker replays the log and continues with the same step. The refund is large enough
to need a manager's approval. Then the money moves, the third agent finds the model
overloaded and is tried again, and the customer gets an email.
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import subprocess
import time
import urllib.request
import webbrowser
from collections.abc import Callable
from typing import Any

import dev

API = f"http://127.0.0.1:{dev.API_PORT}"
TICKET = {
    "from": "usman@example.com",
    "message": "My new phone (order PK-1120) came with a cracked screen!",
}


def call(path: str, body: Any = None) -> Any:
    data = None if body is None else json.dumps(body).encode()
    headers = {"Content-Type": "application/json"}
    with urllib.request.urlopen(urllib.request.Request(API + path, data, headers)) as response:
        return json.load(response)


def until(run_id: str, true: Callable[[dict[str, Any]], bool], seconds: float = 60) -> Any:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        run = call(f"/runs/{run_id}")
        if true(run):
            return run
        time.sleep(0.1)
    raise SystemExit(f"nothing happened for {seconds:g} s; see {dev.LOGS}")


def kill(pid: int) -> None:
    """The process gets no chance to react: SIGKILL, or what comes closest on Windows."""
    if dev.WINDOWS:
        subprocess.run(["taskkill", "/F", "/PID", str(pid)], check=True, capture_output=True)
    else:
        os.kill(pid, signal.SIGKILL)


def story(model: str, yes: bool, browse: bool) -> str:
    ticket = {**TICKET, "model": model}
    body = {"workflow": "refund-desk", "version": 1, "input": ticket}
    run_id: str = call("/runs", body)["id"]
    page = f"{API}/#/runs/{run_id}"
    dev.say(f"started a run: {page}")
    if browse:
        webbrowser.open(page)

    run = until(run_id, lambda r: any(s["name"] == "policy officer" for s in r["steps"]))
    time.sleep(0.5)  # so that it is in the middle of the step
    victim = run["handoffs"][-1]["worker_id"]
    kill(next(w["pid"] for w in call("/workers") if w["worker_id"] == victim))
    dev.say(f"killed {victim} while it was running step {len(run['steps'])}, the policy officer")

    run = until(run_id, lambda r: len(r["handoffs"]) > 1)
    dev.say(f"{run['handoffs'][-1]['worker_id']} took over")

    run = until(run_id, lambda r: r["status"] == "paused")
    done = run["memo_hits"]
    dev.say(f"the {done} steps finished before the kill were not repeated")
    if yes:
        time.sleep(2)
        call(f"/steps/{run['waiting_for']['step_id']}/approve", {"approved": True, "by": "Nadia"})
    else:
        dev.say("the refund needs your approval: click Approve in the browser")
    run = until(run_id, lambda r: r["finished_at"] is not None, seconds=3600)
    dev.say(f"{run['status']}: {json.dumps(run['output'], indent=2)}")
    return run_id


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--yes", action="store_true", help="approve the refund automatically")
    parser.add_argument("--no-browser", action="store_true")
    parser.add_argument("--model", default="offline:1.5:flaky", help="or claude-opus-5-6")
    args = parser.parse_args()
    dev.up(workers=2)
    if not dev.UI.exists():
        dev.say("there is no UI to click Approve in, so the refund is approved for you")
        args.yes = args.no_browser = True
    try:
        story(args.model, args.yes, not args.no_browser)
    finally:
        dev.up(workers=2)  # bring the victim back


if __name__ == "__main__":
    main()
