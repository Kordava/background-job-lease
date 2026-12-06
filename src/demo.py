"""Drive two local report workers through a deterministic lease handoff."""

import multiprocessing
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from multiprocessing.connection import Connection
from pathlib import Path

from leases import acquire, active_owner, initialize, release, renew

JOB = "daily-report"
TTL_MS = 10
WORKER_TIMEOUT_SECONDS = 5


class DemoError(Exception):
    """Report a failed or incomplete worker step."""


def run_worker(path: Path, owner: str, channel: Connection) -> None:
    """Keep the worker's token in its own process between clock steps."""
    token = None
    with channel:
        while (request := channel.recv()) is not None:
            action, at_ms = request
            if action == "acquire":
                acquired = acquire(path, JOB, owner, at_ms, TTL_MS)
                accepted = acquired is not None
                if accepted:
                    token = acquired
            elif action == "renew":
                accepted = token is not None and renew(path, JOB, token, at_ms, TTL_MS)
            elif action == "release":
                accepted = token is not None and release(path, JOB, token, at_ms)
                if accepted:
                    token = None
            else:
                raise DemoError(f"unknown worker action: {action}")
            channel.send(accepted)


@contextmanager
def worker_process(path: Path, owner: str) -> Iterator[Connection]:
    """Start a worker and close its connection and process when the demo ends."""
    context = multiprocessing.get_context("spawn")
    parent, child = context.Pipe()
    with parent, child:
        process = context.Process(target=run_worker, args=(path, owner, child), daemon=True)
        process.start()
        child.close()
        try:
            yield parent
            parent.send(None)
            process.join(WORKER_TIMEOUT_SECONDS)
            if process.exitcode != 0:
                raise DemoError(f"worker {owner} did not shut down cleanly")
        finally:
            if process.is_alive():
                process.kill()
                process.join(WORKER_TIMEOUT_SECONDS)
            if not process.is_alive():
                process.close()


def step(channel: Connection, owner: str, action: str, at_ms: int, expected: bool) -> None:
    """Send a clock step and log the worker's actual lease decision."""
    channel.send((action, at_ms))
    if not channel.poll(WORKER_TIMEOUT_SECONDS):
        raise DemoError(f"worker {owner} did not reply")
    try:
        accepted = channel.recv()
    except EOFError:
        raise DemoError(f"worker {owner} exited during {action}") from None
    outcome = "accepted" if accepted else "rejected"
    print(f"{at_ms:02d} ms {owner} {action}: {outcome}")
    if accepted != expected:
        raise DemoError(f"unexpected lease decision for worker {owner}")


def show_owner(path: Path, at_ms: int) -> None:
    """Print the current owner observed directly in the shared store."""
    lease = active_owner(path, JOB, at_ms)
    if lease is None:
        print(f"{at_ms:02d} ms owner: none")
        return
    owner, expires_ms = lease
    print(f"{at_ms:02d} ms owner: {owner} (expires at {expires_ms} ms)")


def run_demo() -> None:
    """Run the paused-worker handoff against a fresh database."""
    with tempfile.TemporaryDirectory(prefix="background-job-lease-") as directory:
        path = Path(directory) / "leases.sqlite"
        initialize(path)
        with worker_process(path, "A") as first, worker_process(path, "B") as second:
            step(first, "A", "acquire", 0, expected=True)
            print("00 ms A waits without renewing")
            step(second, "B", "acquire", 9, expected=False)
            step(second, "B", "acquire", 10, expected=True)
            print("11 ms A resumes")
            step(first, "A", "release", 11, expected=False)
            show_owner(path, 11)
            step(first, "A", "renew", 12, expected=False)
            step(second, "B", "renew", 12, expected=True)
            show_owner(path, 21)
            step(second, "B", "release", 21, expected=True)
            show_owner(path, 21)
