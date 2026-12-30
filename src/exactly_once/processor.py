"""SQLite-backed exactly-once local effect processor."""
import json
import sqlite3
from pathlib import Path
from typing import Any
from .models import FeedEvent, ProcessResult

class ExactlyOnceProcessor:
    """Atomic inbox + projection processor; single-process SQLite reference."""

    def __init__(self, database: str | Path = ":memory:"):
        self._db = sqlite3.connect(str(database))
        self._db.row_factory = sqlite3.Row
        self._create_schema()

    def _create_schema(self):
        with self._db:
            self._db.executescript("""
                CREATE TABLE IF NOT EXISTS processed_events(
                    event_id TEXT PRIMARY KEY,
                    stream_id TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    processed_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
                );
                CREATE TABLE IF NOT EXISTS projections(
                    stream_id TEXT PRIMARY KEY,
                    state_json TEXT NOT NULL
                );
            """)

    def close(self):
        self._db.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def _state(self, stream_id: str) -> dict[str, Any]:
        row = self._db.execute(
            "SELECT state_json FROM projections WHERE stream_id=?", (stream_id,)
        ).fetchone()
        return json.loads(row["state_json"]) if row else {}

    def get_projection(self, stream_id: str) -> dict[str, Any]:
        return self._state(stream_id)

    def processed_count(self) -> int:
        return int(self._db.execute(
            "SELECT COUNT(*) FROM processed_events"
        ).fetchone()[0])

    def process(self, event: FeedEvent) -> ProcessResult:
        payload = json.dumps(event.payload, sort_keys=True, separators=(",", ":"))
        try:
            self._db.execute("BEGIN IMMEDIATE")
            duplicate = self._db.execute(
                "SELECT 1 FROM processed_events WHERE event_id=?", (event.event_id,)
            ).fetchone()
            if duplicate:
                state = self._state(event.stream_id)
                self._db.commit()
                return ProcessResult("duplicate", event.event_id, False, state)

            state = self._state(event.stream_id)
            self._apply_effect(state, event)
            self._db.execute(
                """INSERT INTO projections(stream_id,state_json) VALUES(?,?)
                   ON CONFLICT(stream_id) DO UPDATE SET state_json=excluded.state_json""",
                (event.stream_id, json.dumps(state, sort_keys=True))
            )
            self._db.execute(
                """INSERT INTO processed_events(event_id,stream_id,event_type,payload_json)
                   VALUES(?,?,?,?)""",
                (event.event_id, event.stream_id, event.event_type, payload)
            )
            self._db.commit()
            return ProcessResult("processed", event.event_id, True, state)
        except Exception:
            self._db.rollback()
            raise

    @staticmethod
    def _apply_effect(state: dict[str, Any], event: FeedEvent):
        """Example reducer; replace with domain-specific projection logic."""
        state["event_count"] = state.get("event_count", 0) + 1
        counts = state.setdefault("events_by_type", {})
        counts[event.event_type] = counts.get(event.event_type, 0) + 1
        if event.event_type == "score_update":
            state["score"] = dict(event.payload)
        elif event.event_type == "counter_increment":
            state["counter"] = state.get("counter", 0) + int(event.payload.get("amount", 1))
        state["last_event_id"] = event.event_id
