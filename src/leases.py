"""Store expiring ownership of background jobs in SQLite."""

import sqlite3
from contextlib import closing
from pathlib import Path
from uuid import uuid4

MAX_SQLITE_INTEGER = 2**63 - 1
LOCK_TIMEOUT_SECONDS = 1.0


def initialize(path: Path) -> None:
    """Create the lease table in the demo's private database."""
    with closing(sqlite3.connect(path, autocommit=True)) as connection:
        connection.execute(
            """
            CREATE TABLE leases (
                job TEXT PRIMARY KEY NOT NULL,
                owner TEXT NOT NULL,
                token TEXT NOT NULL,
                expires_ms INTEGER NOT NULL CHECK (expires_ms > 0)
            ) STRICT
            """
        )


def _deadline(now_ms: int, ttl_ms: int) -> int:
    """Convert a positive lease duration to a deadline representable in SQLite."""
    expires_ms = now_ms + ttl_ms
    if now_ms < 0 or ttl_ms <= 0 or expires_ms > MAX_SQLITE_INTEGER:
        raise ValueError("the clock must be nonnegative and the lease duration must fit in SQLite")
    return expires_ms


def _change_lease(path: Path, statement: str, values: tuple[str | int, ...]) -> bool:
    """Commit one conditional lease change and report whether it affected a row."""
    uri = f"{path.absolute().as_uri()}?mode=rw"
    with closing(
        sqlite3.connect(uri, uri=True, autocommit=True, timeout=LOCK_TIMEOUT_SECONDS)
    ) as connection:
        return connection.execute(statement, values).rowcount == 1


def acquire(path: Path, job: str, owner: str, now_ms: int, ttl_ms: int) -> str | None:
    """Grant a fresh token only when the job has no live lease."""
    expires_ms = _deadline(now_ms, ttl_ms)
    token = uuid4().hex
    acquired = _change_lease(
        path,
        """
        INSERT INTO leases (job, owner, token, expires_ms) VALUES (?, ?, ?, ?)
        ON CONFLICT (job) DO UPDATE SET
            owner = excluded.owner,
            token = excluded.token,
            expires_ms = excluded.expires_ms
        WHERE leases.expires_ms <= ?
        """,
        (job, owner, token, expires_ms, now_ms),
    )
    return token if acquired else None


def renew(path: Path, job: str, token: str, now_ms: int, ttl_ms: int) -> bool:
    """Extend the live lease matching the token without shortening its deadline."""
    return _change_lease(
        path,
        """
        UPDATE leases SET expires_ms = max(expires_ms, ?)
        WHERE job = ? AND token = ? AND expires_ms > ?
        """,
        (_deadline(now_ms, ttl_ms), job, token, now_ms),
    )


def release(path: Path, job: str, token: str, now_ms: int) -> bool:
    """Remove a lease only when its job and live token match."""
    return _change_lease(
        path,
        "DELETE FROM leases WHERE job = ? AND token = ? AND expires_ms > ?",
        (job, token, now_ms),
    )


def active_owner(path: Path, job: str, now_ms: int) -> tuple[str, int] | None:
    """Return a live lease's owner and deadline without exposing its token."""
    uri = f"{path.absolute().as_uri()}?mode=ro"
    with closing(
        sqlite3.connect(uri, uri=True, autocommit=True, timeout=LOCK_TIMEOUT_SECONDS)
    ) as connection:
        return connection.execute(
            "SELECT owner, expires_ms FROM leases WHERE job = ? AND expires_ms > ?",
            (job, now_ms),
        ).fetchone()
