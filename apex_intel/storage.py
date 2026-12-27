"""Durable local event journal. No server, account, or paid service is required.

All methods run on the runtime's single event-loop thread. Source ingestion is
durable before processing; generated outputs and account state can then commit
atomically with ``commit_outputs``. Replay is explicit, never an automatic order
or backtest execution path.
"""
from __future__ import annotations

from contextlib import contextmanager
import json
from pathlib import Path
import sqlite3
from typing import Any, Iterable, Iterator

from .models import MarketEvent, now_ms


SCHEMA_VERSION = 3


def _json(value: Any) -> str:
    # Refuse NaN/Infinity rather than silently write non-standard JSON.
    return json.dumps(value, separators=(",", ":"), sort_keys=True, allow_nan=False)


class EventStore:
    def __init__(self, path: str | Path):
        self.path = str(path)
        if self.path != ":memory:":
            Path(self.path).expanduser().resolve().parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(self.path, timeout=5.0)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA foreign_keys=ON")
        self._conn.execute("PRAGMA busy_timeout=5000")
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=FULL")
        version = self._conn.execute("PRAGMA user_version").fetchone()[0]
        if version > SCHEMA_VERSION:
            self._conn.close()
            raise RuntimeError(f"Database schema {version} is newer than supported {SCHEMA_VERSION}")
        if version < 1:
            self._conn.executescript("""
                BEGIN IMMEDIATE;
                CREATE TABLE IF NOT EXISTS events (
                    id INTEGER PRIMARY KEY,
                    event_id TEXT NOT NULL UNIQUE,
                    venue TEXT NOT NULL,
                    symbol TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    event_ts_ms INTEGER NOT NULL CHECK(event_ts_ms>0),
                    received_ts_ms INTEGER NOT NULL CHECK(received_ts_ms>0),
                    source TEXT NOT NULL CHECK(source IN ('live','import','fixture')),
                    payload TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS event_receipt_order
                    ON events(received_ts_ms,id);
                CREATE INDEX IF NOT EXISTS event_market_time
                    ON events(venue,symbol,kind,event_ts_ms);
                CREATE INDEX IF NOT EXISTS event_kind_time
                    ON events(kind,event_ts_ms);
                CREATE TABLE IF NOT EXISTS signals (
                    id TEXT PRIMARY KEY,
                    created_ts_ms INTEGER NOT NULL,
                    venue TEXT NOT NULL,
                    symbol TEXT NOT NULL,
                    payload TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS signal_time ON signals(created_ts_ms,id);
                CREATE TABLE IF NOT EXISTS paper_trades (
                    id TEXT PRIMARY KEY,
                    created_ts_ms INTEGER NOT NULL,
                    venue TEXT NOT NULL,
                    symbol TEXT NOT NULL,
                    payload TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS paper_time ON paper_trades(created_ts_ms,id);
                CREATE TABLE IF NOT EXISTS state (
                    key TEXT PRIMARY KEY,
                    updated_ts_ms INTEGER NOT NULL,
                    payload TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS research_events (
                    id TEXT PRIMARY KEY,
                    created_ts_ms INTEGER NOT NULL,
                    venue TEXT NOT NULL,
                    symbol TEXT NOT NULL,
                    anchor_ts_ms INTEGER NOT NULL,
                    horizon_ms INTEGER NOT NULL,
                    payload TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS research_event_lookup
                    ON research_events(venue,symbol,horizon_ms,anchor_ts_ms);
                PRAGMA user_version=1;
                COMMIT;
            """)
        if version < 2:
            self._migrate_counters()
        if version < 3:
            self._conn.executescript("""
                BEGIN IMMEDIATE;
                CREATE INDEX IF NOT EXISTS event_instrument_receipt
                    ON events(venue,symbol,source,received_ts_ms,id);
                CREATE INDEX IF NOT EXISTS event_book_epoch
                    ON events(venue,symbol,source,json_extract(payload,'$.epoch_id'),received_ts_ms,id)
                    WHERE kind IN ('book_snapshot','book_delta','book');
                CREATE INDEX IF NOT EXISTS event_book_snapshot_receipt
                    ON events(venue,symbol,source,received_ts_ms,id)
                    WHERE kind='book_snapshot';
                CREATE INDEX IF NOT EXISTS event_raw_book_epoch
                    ON events(venue,symbol,source,json_extract(payload,'$.epoch_id'),received_ts_ms,id)
                    WHERE kind IN ('book_snapshot','book_delta');
                CREATE INDEX IF NOT EXISTS signal_instrument_time
                    ON signals(venue,symbol,created_ts_ms,id);
                PRAGMA user_version=3;
                COMMIT;
            """)

    def _migrate_counters(self) -> None:
        """Backfill version-1 counts once, then maintain them transactionally.

        Triggers also cover another EventStore/process using the same database;
        rollback, ignored duplicates and deletes cannot leave Python caches stale.
        """
        script = """
            BEGIN IMMEDIATE;
            CREATE TABLE journal_counters (
                scope TEXT NOT NULL,
                name TEXT NOT NULL,
                value INTEGER NOT NULL CHECK(value>=0),
                PRIMARY KEY(scope,name)
            ) WITHOUT ROWID;
            CREATE INDEX event_timestamp_bounds ON events(event_ts_ms);
            INSERT INTO journal_counters(scope,name,value)
                SELECT 'kind',kind,COUNT(*) FROM events GROUP BY kind;
            INSERT INTO journal_counters(scope,name,value)
                SELECT 'venue',venue,COUNT(*) FROM events GROUP BY venue;
            INSERT INTO journal_counters(scope,name,value)
                SELECT 'source',source,COUNT(*) FROM events GROUP BY source;
            INSERT INTO journal_counters(scope,name,value)
                SELECT 'research_horizon',CAST(horizon_ms AS TEXT),COUNT(*)
                FROM research_events GROUP BY horizon_ms;
        """
        for table in ("events", "signals", "paper_trades", "research_events"):
            script += f"INSERT INTO journal_counters VALUES('total','{table}',(SELECT COUNT(*) FROM {table}));\n"
            dimensions = [("total", f"'{table}'", f"'{table}'")]
            if table == "events":
                dimensions += [(field, f"NEW.{field}", f"OLD.{field}") for field in ("kind", "venue", "source")]
            elif table == "research_events":
                dimensions += [("research_horizon", "CAST(NEW.horizon_ms AS TEXT)", "CAST(OLD.horizon_ms AS TEXT)")]
            insert_body = "".join(
                f"INSERT INTO journal_counters(scope,name,value) VALUES('{scope}',{new},1) "
                "ON CONFLICT(scope,name) DO UPDATE SET value=journal_counters.value+1;\n"
                for scope, new, _ in dimensions
            )
            delete_body = "".join(
                f"UPDATE journal_counters SET value=value-1 WHERE scope='{scope}' AND name={old};\n"
                for scope, _, old in dimensions
            )
            script += f"CREATE TRIGGER counters_{table}_insert AFTER INSERT ON {table} BEGIN {insert_body} END;\n"
            script += f"CREATE TRIGGER counters_{table}_delete AFTER DELETE ON {table} BEGIN {delete_body} END;\n"
        script += """
            CREATE TRIGGER events_immutable_v2 BEFORE UPDATE ON events BEGIN
                SELECT RAISE(ABORT,'Raw journal events are immutable');
            END;
            CREATE TRIGGER counters_research_horizon_update
                AFTER UPDATE OF horizon_ms ON research_events
                WHEN NEW.horizon_ms != OLD.horizon_ms BEGIN
                UPDATE journal_counters SET value=value-1
                    WHERE scope='research_horizon' AND name=CAST(OLD.horizon_ms AS TEXT);
                INSERT INTO journal_counters(scope,name,value)
                    VALUES('research_horizon',CAST(NEW.horizon_ms AS TEXT),1)
                    ON CONFLICT(scope,name) DO UPDATE SET value=journal_counters.value+1;
            END;
            PRAGMA user_version=2;
            COMMIT;
        """
        try:
            self._conn.executescript(script)
        except BaseException:
            self._conn.rollback()
            self._conn.close()
            raise

    @contextmanager
    def _read_snapshot(self) -> Iterator[None]:
        """Read counters and extrema consistently, including concurrent commits."""
        owned = not self._conn.in_transaction
        if owned:
            self._conn.execute("BEGIN")
        try:
            yield
        finally:
            if owned:
                self._conn.rollback()  # Read-only transaction; release its WAL snapshot.

    @contextmanager
    def transaction(self) -> Iterator[None]:
        """One atomic write unit; nested transactions are rejected explicitly."""
        if self._conn.in_transaction:
            raise RuntimeError("Nested database transactions are not supported")
        try:
            self._conn.execute("BEGIN IMMEDIATE")
            yield
            self._conn.commit()
        except BaseException:
            self._conn.rollback()
            raise

    def _insert_event(self, event: MarketEvent) -> bool:
        payload = _json(event.payload)
        cursor = self._conn.execute(
            "INSERT OR IGNORE INTO events(event_id,venue,symbol,kind,event_ts_ms,"
            "received_ts_ms,source,payload) VALUES(?,?,?,?,?,?,?,?)",
            (event.event_id, event.venue, event.symbol, event.kind, event.event_ts_ms,
             event.received_ts_ms, event.source, payload),
        )
        if cursor.rowcount:
            return True
        original = self._conn.execute(
            "SELECT venue,symbol,kind,event_ts_ms,source,payload FROM events WHERE event_id=?",
            (event.event_id,),
        ).fetchone()
        expected = (event.venue, event.symbol, event.kind, event.event_ts_ms, event.source, payload)
        if original is None or tuple(original) != expected:
            raise ValueError(f"Conflicting payload for event identity {event.event_id!r}")
        # Later retransmission receive time does not overwrite original knowledge time.
        return False

    def append(self, event: MarketEvent) -> bool:
        with self.transaction():
            return self._insert_event(event)

    def append_many(self, events: Iterable[MarketEvent]) -> dict[str, int]:
        inserted = duplicates = 0
        with self.transaction():
            for event in events:
                if self._insert_event(event):
                    inserted += 1
                else:
                    duplicates += 1
        return {"inserted": inserted, "duplicates": duplicates}

    @staticmethod
    def _event(row: sqlite3.Row) -> MarketEvent:
        return MarketEvent(
            event_id=row["event_id"], venue=row["venue"], symbol=row["symbol"],
            kind=row["kind"], event_ts_ms=row["event_ts_ms"],
            received_ts_ms=row["received_ts_ms"], source=row["source"],
            payload=json.loads(row["payload"]),
        )

    def replay(self, *, venue: str | None = None, symbol: str | None = None,
               kind: str | None = None, source: str | None = None,
               start_ms: int | None = None, end_ms: int | None = None,
               as_of_ms: int | None = None, limit: int | None = None) -> Iterator[MarketEvent]:
        """Replay by original receipt order, preserving insertion order on ties.

        start/end are inclusive *market* time filters. as_of adds BOTH market
        time and receive time restrictions. No implied sorting by future knowledge.
        Callers requesting a limit must check whether their own coverage is complete.
        """
        clauses: list[str] = []
        params: list[Any] = []
        for key, value in (("venue", venue), ("symbol", symbol), ("kind", kind), ("source", source)):
            if value is not None:
                clauses.append(f"{key}=?")
                params.append(value)
        for key, op, value in (("event_ts_ms", ">=", start_ms), ("event_ts_ms", "<=", end_ms),
                               ("event_ts_ms", "<=", as_of_ms), ("received_ts_ms", "<=", as_of_ms)):
            if value is not None:
                clauses.append(f"{key}{op}?")
                params.append(int(value))
        sql = "SELECT * FROM events"
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY received_ts_ms,id"
        if limit is not None:
            if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1:
                raise ValueError("Replay limit must be a positive integer")
            sql += " LIMIT ?"
            params.append(limit)
        cursor = self._conn.execute(sql, params)
        while rows := cursor.fetchmany(512):
            for row in rows:
                yield self._event(row)

    def _save_output(self, table: str, value: dict[str, Any]) -> str:
        if table not in {"signals", "paper_trades"}:
            raise ValueError("Invalid output table")
        for key in ("id", "created_ts_ms", "venue", "symbol"):
            if key not in value or value[key] in (None, ""):
                raise ValueError(f"Missing output field {key}")
        if not isinstance(value["created_ts_ms"], int) or value["created_ts_ms"] <= 0:
            raise ValueError("Output timestamp must be positive integer milliseconds")
        payload = _json(value)
        cursor = self._conn.execute(
            f"INSERT OR IGNORE INTO {table}(id,created_ts_ms,venue,symbol,payload) VALUES(?,?,?,?,?)",
            (str(value["id"]), value["created_ts_ms"], value["venue"], value["symbol"], payload),
        )
        if not cursor.rowcount:
            previous = self._conn.execute(f"SELECT payload FROM {table} WHERE id=?", (str(value["id"]),)).fetchone()
            if previous is None or previous[0] != payload:
                raise ValueError(f"Conflicting {table} identity {value['id']!r}")
        return str(value["id"])

    def _set_state(self, key: str, value: dict[str, Any]) -> None:
        if not key or not isinstance(value, dict):
            raise ValueError("State requires a key and dictionary")
        self._conn.execute(
            "INSERT INTO state(key,updated_ts_ms,payload) VALUES(?,?,?) "
            "ON CONFLICT(key) DO UPDATE SET updated_ts_ms=excluded.updated_ts_ms,payload=excluded.payload",
            (key, now_ms(), _json(value)),
        )

    def commit_outputs(self, *, signals: Iterable[dict[str, Any]] = (),
                       paper_trades: Iterable[dict[str, Any]] = (),
                       states: dict[str, dict[str, Any]] | None = None) -> None:
        """Commit audit outputs plus paper-account/checkpoint state atomically."""
        with self.transaction():
            for signal in signals:
                self._save_output("signals", signal)
            for trade in paper_trades:
                self._save_output("paper_trades", trade)
            for key, value in (states or {}).items():
                self._set_state(key, value)

    def save_signal(self, signal: dict[str, Any]) -> str:
        with self.transaction():
            return self._save_output("signals", signal)

    def save_paper_trade(self, trade: dict[str, Any]) -> str:
        with self.transaction():
            return self._save_output("paper_trades", trade)

    def _list_outputs(self, table: str, limit: int) -> list[dict[str, Any]]:
        if table not in {"signals", "paper_trades", "research_events"}:
            raise ValueError("Invalid output table")
        if not isinstance(limit, int) or isinstance(limit, bool) or not 1 <= limit <= 10_000:
            raise ValueError("Limit must be between 1 and 10000")
        return [json.loads(row[0]) for row in self._conn.execute(
            f"SELECT payload FROM {table} ORDER BY created_ts_ms DESC,id DESC LIMIT ?", (limit,)
        )]

    def list_signals(self, limit: int = 100) -> list[dict[str, Any]]:
        return self._list_outputs("signals", limit)

    def list_paper_trades(self, limit: int = 100) -> list[dict[str, Any]]:
        return self._list_outputs("paper_trades", limit)

    def save_state(self, key: str, value: dict[str, Any]) -> None:
        with self.transaction():
            self._set_state(key, value)

    def load_state(self, key: str) -> dict[str, Any] | None:
        row = self._conn.execute("SELECT payload FROM state WHERE key=?", (key,)).fetchone()
        return json.loads(row[0]) if row else None

    def save_research_events(self, values: Iterable[dict[str, Any]]) -> int:
        count = 0
        with self.transaction():
            for item in values:
                # An identical label is idempotent; changed methodology uses a new id.
                # A censored observation can mature once its future horizon arrives.
                payload = _json(item)
                cur = self._conn.execute(
                    "INSERT OR IGNORE INTO research_events(id,created_ts_ms,venue,symbol,anchor_ts_ms,horizon_ms,payload) "
                    "VALUES(?,?,?,?,?,?,?)",
                    (item["id"], item["created_ts_ms"], item["venue"], item["symbol"],
                     item["anchor_ts_ms"], item["horizon_ms"], payload),
                )
                count += cur.rowcount
                if not cur.rowcount:
                    previous = json.loads(self._conn.execute(
                        "SELECT payload FROM research_events WHERE id=?", (item["id"],)
                    ).fetchone()[0])
                    if not previous.get("complete") and item.get("complete"):
                        self._conn.execute(
                            "UPDATE research_events SET created_ts_ms=?,payload=? WHERE id=?",
                            (item["created_ts_ms"], payload, item["id"]),
                        )
                        count += 1
                    elif previous.get("complete") and item.get("complete"):
                        comparable_old = {key: value for key, value in previous.items() if key != "created_ts_ms"}
                        comparable_new = {key: value for key, value in item.items() if key != "created_ts_ms"}
                        if comparable_old != comparable_new:
                            raise ValueError("A completed research label cannot be silently revised")
        return count

    def list_research_events(self, limit: int = 100) -> list[dict[str, Any]]:
        return self._list_outputs("research_events", limit)

    def research_counts(self) -> dict[str, Any]:
        rows = self._conn.execute(
            "SELECT scope,name,value FROM journal_counters "
            "WHERE scope='research_horizon' OR (scope='total' AND name='research_events')"
        ).fetchall()
        return {"total": next(row["value"] for row in rows if row["scope"] == "total"),
                "by_horizon_ms": {row["name"]: row["value"] for row in rows
                                  if row["scope"] == "research_horizon" and row["value"] > 0}}

    def stats(self) -> dict[str, Any]:
        """Small counter-table reads plus indexed extrema, never journal scans."""
        with self._read_snapshot():
            counters: dict[str, dict[str, int]] = {}
            for row in self._conn.execute("SELECT scope,name,value FROM journal_counters"):
                counters.setdefault(row["scope"], {})[row["name"]] = row["value"]
            totals = counters["total"]
            bounds: list[int | None] = []
            for column, direction in (("event_ts_ms", "ASC"), ("event_ts_ms", "DESC"),
                                      ("received_ts_ms", "ASC"), ("received_ts_ms", "DESC")):
                row = self._conn.execute(
                    f"SELECT {column} FROM events ORDER BY {column} {direction} LIMIT 1"
                ).fetchone() if totals["events"] else None
                bounds.append(row[0] if row else None)
        size = 0
        if self.path != ":memory:":
            for suffix in ("", "-wal", "-shm"):
                candidate = Path(self.path + suffix)
                if candidate.exists():
                    size += candidate.stat().st_size
        return {
            "schema_version": SCHEMA_VERSION, "event_count": totals["events"],
            "first_event_ts_ms": bounds[0], "last_event_ts_ms": bounds[1],
            "first_received_ts_ms": bounds[2], "last_received_ts_ms": bounds[3],
            "by_kind": {key: value for key, value in counters.get("kind", {}).items() if value > 0},
            "by_venue": {key: value for key, value in counters.get("venue", {}).items() if value > 0},
            "by_source": {key: value for key, value in counters.get("source", {}).items() if value > 0},
            "signal_count": totals["signals"],
            "paper_trade_count": totals["paper_trades"],
            "research_event_count": totals["research_events"],
            "database_bytes": size,
        }

    def prune(self, before_received_ts_ms: int, limit: int = 10_000, *,
              extra_protected_ids: Iterable[str] = ()) -> int:
        """Explicit bounded raw-event retention. Signals/positions remain intact.

        Evidence referenced by signals, paper fills or research labels is retained.
        No VACUUM is run; free pages can be reused. The deletion count is bounded;
        scanning retained evidence can take longer on a large audit history.
        """
        if type(before_received_ts_ms) is not int or before_received_ts_ms <= 0 or type(limit) is not int or not 1 <= limit <= 100_000:
            raise ValueError("Invalid retention cutoff or batch size")
        if isinstance(extra_protected_ids, (str, bytes)):
            raise ValueError("Extra audit protection must be a collection of event IDs")
        protected: set[str] = set(extra_protected_ids)
        if any(not isinstance(identity, str) or not identity for identity in protected):
            raise ValueError("Protected event IDs must be nonempty strings")
        with self.transaction():
            # Hold the event writer lock while reading output references, so a
            # concurrently committed alert cannot lose its supporting event.
            for table in ("signals", "paper_trades", "research_events"):
                for row in self._conn.execute(f"SELECT payload FROM {table}"):
                    record = json.loads(row[0])
                    ids = record.get("evidence_event_ids", [])
                    if isinstance(ids, list):
                        protected.update(str(value) for value in ids)
                    if record.get("anchor_event_id"):
                        protected.add(str(record["anchor_event_id"]))
            self._conn.execute("CREATE TEMP TABLE IF NOT EXISTS prune_protected(event_id TEXT PRIMARY KEY)")
            self._conn.execute("CREATE TEMP TABLE IF NOT EXISTS prune_epochs(venue TEXT,symbol TEXT,source TEXT,epoch_id TEXT,PRIMARY KEY(venue,symbol,source,epoch_id))")
            self._conn.execute("CREATE TEMP TABLE IF NOT EXISTS prune_epoch_starts(venue TEXT,symbol TEXT,source TEXT,epoch_id TEXT,first_received_ms INTEGER,PRIMARY KEY(venue,symbol,source,epoch_id))")
            self._conn.execute("DELETE FROM prune_protected")
            self._conn.execute("DELETE FROM prune_epochs")
            self._conn.execute("DELETE FROM prune_epoch_starts")
            self._conn.executemany("INSERT OR IGNORE INTO prune_protected VALUES(?)", ((p,) for p in protected))
            # Reach a fixed point across derived provenance, surviving book
            # epochs and their quality boundaries. Deleting a disconnect while
            # retaining the surrounding book chain would invent continuity on
            # replay. Later quality records also matter: they can invalidate a
            # protected final book even when no later delta was received.
            while True:
                added = self._conn.execute("""INSERT OR IGNORE INTO prune_protected
                    SELECT j.value FROM events e JOIN prune_protected p ON p.event_id=e.event_id,
                        json_each(e.payload,'$.source_event_ids') j WHERE j.type='text'""").rowcount
                added += self._conn.execute("""INSERT OR IGNORE INTO prune_protected
                    SELECT j.value FROM events e JOIN prune_protected p ON p.event_id=e.event_id,
                        json_each(e.payload,'$.component_event_ids') j WHERE j.type='text'""").rowcount
                added += self._conn.execute("""INSERT OR IGNORE INTO prune_protected
                    SELECT json_extract(e.payload,'$.rejected_event_id') FROM events e
                    JOIN prune_protected p ON p.event_id=e.event_id
                    WHERE json_type(e.payload,'$.rejected_event_id')='text'""").rowcount
                # Include Binance deltas received before its asynchronous
                # bootstrap snapshot, and unlisted intermediate delta IDs.
                added += self._conn.execute("""INSERT OR IGNORE INTO prune_epochs
                    SELECT e.venue,e.symbol,e.source,json_extract(e.payload,'$.epoch_id') FROM events e
                    LEFT JOIN prune_protected p ON p.event_id=e.event_id
                    WHERE e.kind IN ('book_snapshot','book_delta','book')
                      AND json_type(e.payload,'$.epoch_id')='text'
                      AND (e.received_ts_ms>=? OR p.event_id IS NOT NULL)""", (before_received_ts_ms,)).rowcount
                self._conn.execute("""INSERT OR REPLACE INTO prune_epoch_starts
                    SELECT b.venue,b.symbol,b.source,b.epoch_id,MIN(e.received_ts_ms)
                    FROM prune_epochs b JOIN events e
                      ON e.venue=b.venue AND e.symbol=b.symbol AND e.source=b.source
                      AND e.kind IN ('book_snapshot','book_delta','book')
                      AND json_extract(e.payload,'$.epoch_id')=b.epoch_id
                    GROUP BY b.venue,b.symbol,b.source,b.epoch_id""")
                added += self._conn.execute("""INSERT OR IGNORE INTO prune_protected
                    SELECT q.event_id FROM events q JOIN prune_epoch_starts b
                      ON q.venue=b.venue AND q.source=b.source
                      AND (q.symbol=b.symbol OR q.symbol='*')
                      AND q.received_ts_ms>=b.first_received_ms
                    WHERE q.kind='quality'""").rowcount
                if not added:
                    break
            removable = self._conn.execute("""SELECT e.id FROM events e
                LEFT JOIN prune_protected p ON p.event_id=e.event_id
                LEFT JOIN prune_epochs b ON e.kind IN ('book_snapshot','book_delta','book')
                  AND b.venue=e.venue AND b.symbol=e.symbol AND b.source=e.source
                  AND b.epoch_id=json_extract(e.payload,'$.epoch_id')
                WHERE e.received_ts_ms<? AND p.event_id IS NULL AND b.epoch_id IS NULL
                ORDER BY e.received_ts_ms,e.id LIMIT ?""", (before_received_ts_ms, limit)).fetchall()
            self._conn.executemany("DELETE FROM events WHERE id=?", removable)
        return len(removable)

    def checkpoint(self) -> None:
        self._conn.execute("PRAGMA wal_checkpoint(PASSIVE)")

    def close(self) -> None:
        self._conn.close()

    def __enter__(self) -> "EventStore":
        return self

    def __exit__(self, *args: Any) -> None:
        self.close()
