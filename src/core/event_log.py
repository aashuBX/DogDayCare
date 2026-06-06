from __future__ import annotations
import json
import time
import aiosqlite
from .events import Event, EventType


class EventLog:
    """Append-only SQLite event store. Single source of truth for session state."""

    def __init__(self, db_path: str = "tony.db"):
        self.db_path = db_path

    async def init(self) -> None:
        async with aiosqlite.connect(self.db_path) as db:
            await db.execute("PRAGMA journal_mode=WAL")
            await db.execute("PRAGMA synchronous=NORMAL")
            await db.execute("""
                CREATE TABLE IF NOT EXISTS sessions (
                    session_id TEXT PRIMARY KEY,
                    created_at REAL NOT NULL,
                    status     TEXT NOT NULL DEFAULT 'active'
                )
            """)
            await db.execute("""
                CREATE TABLE IF NOT EXISTS events (
                    seq           INTEGER PRIMARY KEY AUTOINCREMENT,
                    session_id    TEXT    NOT NULL,
                    event_type    TEXT    NOT NULL,
                    payload       TEXT    NOT NULL,
                    generation_id TEXT,
                    timestamp     REAL    NOT NULL,
                    FOREIGN KEY (session_id) REFERENCES sessions(session_id)
                )
            """)
            await db.execute("""
                CREATE INDEX IF NOT EXISTS idx_events_session
                ON events(session_id, seq)
            """)
            await db.commit()

    async def create_session(self, session_id: str) -> None:
        async with aiosqlite.connect(self.db_path) as db:
            await db.execute(
                "INSERT OR IGNORE INTO sessions (session_id, created_at) VALUES (?, ?)",
                (session_id, time.time()),
            )
            await db.commit()

    async def session_exists(self, session_id: str) -> bool:
        async with aiosqlite.connect(self.db_path) as db:
            async with db.execute(
                "SELECT 1 FROM sessions WHERE session_id = ?", (session_id,)
            ) as cur:
                return await cur.fetchone() is not None

    async def append(self, event: Event) -> Event:
        """Persist event and assign its sequence number. Returns the same event with seq filled."""
        async with aiosqlite.connect(self.db_path) as db:
            cur = await db.execute(
                """INSERT INTO events
                   (session_id, event_type, payload, generation_id, timestamp)
                   VALUES (?, ?, ?, ?, ?)""",
                (
                    event.session_id,
                    event.event_type.value,
                    json.dumps(event.payload),
                    event.generation_id,
                    event.timestamp,
                ),
            )
            event.seq = cur.lastrowid
            await db.commit()
        return event

    async def load(self, session_id: str) -> list[Event]:
        """Replay all events for a session in order."""
        async with aiosqlite.connect(self.db_path) as db:
            db.row_factory = aiosqlite.Row
            async with db.execute(
                "SELECT * FROM events WHERE session_id = ? ORDER BY seq",
                (session_id,),
            ) as cur:
                rows = await cur.fetchall()

        return [
            Event(
                seq=row["seq"],
                session_id=row["session_id"],
                event_type=EventType(row["event_type"]),
                payload=json.loads(row["payload"]),
                generation_id=row["generation_id"],
                timestamp=row["timestamp"],
            )
            for row in rows
        ]

    async def list_sessions(self) -> list[str]:
        async with aiosqlite.connect(self.db_path) as db:
            async with db.execute("SELECT session_id FROM sessions ORDER BY created_at DESC") as cur:
                rows = await cur.fetchall()
        return [row[0] for row in rows]
