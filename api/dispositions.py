"""Analyst decisions: the data model and where they are stored (#126).

A decision is a row that is never changed (#114): changing your mind adds a new row. So a repeat of the same request
must be told apart from a new decision, and only the caller knows which it is: that is what the Idempotency-Key says.
"""

from __future__ import annotations

from datetime import datetime, timezone
from threading import Lock
from typing import Literal, Protocol

from pydantic import BaseModel, Field

from explainer.queries import APP_DISPOSITION_BY_KEY, APP_DISPOSITION_SAVE_ONCE

# API word -> the word already stored in Snowflake and tested by dbt
STORED = {"confirmed": "confirmed_fraud", "false_positive": "false_positive", "unsure": "unsure"}
FROM_STORED = {stored: decision for decision, stored in STORED.items()}


class DispositionIn(BaseModel):
    decision: Literal["confirmed", "false_positive", "unsure"]
    analyst: str = Field(min_length=1, max_length=100)
    note: str | None = Field(default=None, max_length=1000)


class Disposition(DispositionIn):
    alert_id: str
    decided_at: datetime        # UTC


class DispositionStore(Protocol):
    def save_once(self, key: str, alert_id: str, new: DispositionIn) -> tuple[Disposition, bool]:
        """-> (the record stored under this key, True if this call created it)."""


class MemoryDispositions:
    """Demo mode and tests: gone when the process stops."""

    def __init__(self):
        self.rows: dict[str, Disposition] = {}
        self.lock = Lock()

    def save_once(self, key: str, alert_id: str, new: DispositionIn) -> tuple[Disposition, bool]:
        with self.lock:
            created = key not in self.rows
            if created:
                self.rows[key] = Disposition(alert_id=alert_id, decided_at=datetime.now(timezone.utc), **new.model_dump())
            return self.rows[key], created


class SnowflakeDispositions:
    # Snowflake doesn't enforce UNIQUE, so two MERGEs at the same moment could both insert. The lock covers one API
    # process. Running several would need a database that enforces the key, e.g. a UNIQUE column in Postgres.
    lock = Lock()

    def __init__(self, con):
        self.con = con

    def save_once(self, key: str, alert_id: str, new: DispositionIn) -> tuple[Disposition, bool]:
        cur = self.con.cursor()
        try:
            with self.lock:
                cur.execute(APP_DISPOSITION_SAVE_ONCE, {"key": key, "alert_id": alert_id, "note": new.note,
                                                        "disposition": STORED[new.decision], "analyst": new.analyst})
                created = cur.fetchone()[0] == 1             # MERGE returns the number of rows inserted
            cur.execute(APP_DISPOSITION_BY_KEY, {"key": key})
            alert_id, stored, note, analyst, decided_at = cur.fetchone()
        finally:
            cur.close()
        return Disposition(alert_id=alert_id, decision=FROM_STORED[stored], note=note, analyst=analyst,
                           decided_at=decided_at.replace(tzinfo=timezone.utc)), created
