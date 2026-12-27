"""Persistent, paginated discovery catalogue and fair active-stream scheduling.

Catalogue size is not limited by the simultaneous subscription budget. Provider
coverage and present eligibility are explicit; first observed is not listing time.
"""
from __future__ import annotations

import json
from pathlib import Path
import sqlite3
from typing import Any

from .models import MarketEvent, now_ms


def sidecar_path(database_path: str, name: str) -> str:
    if database_path == ":memory:":
        return ":memory:"
    path = Path(database_path)
    return str(path.with_name(path.stem + "." + name + ".sqlite3"))


def _json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


class DiscoveryStore:
    def __init__(self, path: str):
        self.path = path
        if path != ":memory:":
            Path(path).resolve().parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(path, timeout=5)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS markets (
              id TEXT PRIMARY KEY, venue TEXT NOT NULL, native_symbol TEXT NOT NULL,
              symbol TEXT NOT NULL, market_type TEXT NOT NULL, scope TEXT NOT NULL,
              authoritative_scope TEXT,
              eligible INTEGER NOT NULL, present INTEGER NOT NULL DEFAULT 1,
              first_seen_ms INTEGER NOT NULL, last_seen_ms INTEGER NOT NULL,
              last_served_ms INTEGER NOT NULL DEFAULT 0, payload TEXT NOT NULL);
            CREATE INDEX IF NOT EXISTS market_venue ON markets(venue,present,eligible,last_served_ms);
            CREATE INDEX IF NOT EXISTS market_seen ON markets(last_seen_ms DESC,id);
            CREATE TABLE IF NOT EXISTS observations (
              id INTEGER PRIMARY KEY, market_id TEXT NOT NULL, observed_ts_ms INTEGER NOT NULL,
              source_event_id TEXT, payload TEXT NOT NULL);
            CREATE INDEX IF NOT EXISTS discovery_observed ON observations(market_id,observed_ts_ms);
            CREATE TABLE IF NOT EXISTS discovery_state (key TEXT PRIMARY KEY,payload TEXT NOT NULL);
        """)
        if "authoritative_scope" not in {row[1] for row in self.db.execute("PRAGMA table_info(markets)")}:
            self.db.execute("ALTER TABLE markets ADD COLUMN authoritative_scope TEXT")
            self.db.commit()

    def close(self) -> None:
        self.db.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def state(self, key: str, default: Any = None) -> Any:
        row = self.db.execute("SELECT payload FROM discovery_state WHERE key=?", (key,)).fetchone()
        return json.loads(row[0]) if row else default

    def save_state(self, key: str, value: Any) -> None:
        with self.db:
            self.db.execute("INSERT INTO discovery_state VALUES (?,?) ON CONFLICT(key) DO UPDATE SET payload=excluded.payload", (key, _json(value)))

    def ingest(self, venue: str, rows: list[dict], timestamp: int, *, scope: str,
               complete_scope: bool = False, source_event_id: str | None = None) -> int:
        if type(timestamp) is not int or timestamp <= 0:
            raise ValueError("Discovery receipt timestamp must be positive UTC milliseconds")
        normalized = []
        for item in rows:
            if not isinstance(item, dict) or not item.get("native_symbol") or not item.get("symbol"):
                raise ValueError("Discovery rows need native and canonical identities")
            native, symbol = str(item["native_symbol"]), str(item["symbol"])
            if len(native) > 300 or len(symbol) > 300 or item.get("venue", venue) != venue:
                raise ValueError("Discovery row identity is invalid")
            normalized.append((venue + "|" + native, native, symbol, _json(item), item))
        previous = self.state("scope:" + scope, {})
        # A late metadata response cannot retire newer catalogue observations.
        if timestamp < previous.get("observed_ts_ms", 0):
            return 0
        with self.db:
            if complete_scope:
                self.db.execute("UPDATE markets SET present=0 WHERE venue=? AND (authoritative_scope=? OR (authoritative_scope IS NULL AND scope=?)) AND last_seen_ms<=?", (venue, scope, scope, timestamp))
            for identity, native, symbol, encoded, item in normalized:
                self.db.execute("""INSERT INTO markets
                    (id,venue,native_symbol,symbol,market_type,scope,authoritative_scope,eligible,first_seen_ms,last_seen_ms,payload)
                    VALUES (?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET
                    symbol=excluded.symbol,market_type=excluded.market_type,scope=excluded.scope,
                    authoritative_scope=COALESCE(excluded.authoritative_scope,markets.authoritative_scope),
                    eligible=excluded.eligible,present=1,last_seen_ms=excluded.last_seen_ms,payload=excluded.payload
                    WHERE excluded.last_seen_ms>=markets.last_seen_ms
                    AND (markets.authoritative_scope IS NULL OR excluded.authoritative_scope IS NOT NULL)""",
                    (identity, venue, native, symbol, item.get("market_type", "unknown"), scope, scope if complete_scope else None,
                     int(item.get("eligible") is True), timestamp, timestamp, encoded))
                self.db.execute("INSERT INTO observations(market_id,observed_ts_ms,source_event_id,payload) VALUES (?,?,?,?)",
                                (identity, timestamp, source_event_id, encoded))
            state = {"venue": venue, "scope": scope, "observed_ts_ms": timestamp,
                     "complete_scope": complete_scope, "rows_in_response": len(normalized),
                     "historical_universe": False}
            self.db.execute("INSERT INTO discovery_state VALUES (?,?) ON CONFLICT(key) DO UPDATE SET payload=excluded.payload", ("scope:" + scope, _json(state)))
        return len(normalized)

    def on_event(self, event: MarketEvent) -> int:
        if event.kind != "universe" or event.source != "live":
            return 0
        rows = event.payload.get("markets")
        if not isinstance(rows, list):
            raise ValueError("Universe event must contain a market list")
        return self.ingest(event.venue, rows, event.received_ts_ms,
                           scope=event.payload.get("scope", event.venue + ":current_listings"),
                           complete_scope=event.payload.get("complete_scope", True) is True,
                           source_event_id=event.event_id)

    @staticmethod
    def _decode(row: sqlite3.Row) -> dict:
        result = json.loads(row["payload"])
        result.update(id=row["id"], first_seen_ts_ms=row["first_seen_ms"],
                      last_seen_ts_ms=row["last_seen_ms"], last_served_ts_ms=row["last_served_ms"] or None,
                      present_in_last_complete_scope=bool(row["present"]),
                      discovery_scope=row["scope"], eligible=bool(row["eligible"]))
        return result

    def page(self, *, venue: str | None = None, query: str = "", limit: int = 100,
             offset: int = 0, eligible_only: bool = False) -> dict:
        if type(limit) is not int or not 1 <= limit <= 1000 or type(offset) is not int or offset < 0:
            raise ValueError("Use a page size of 1..1000 and non-negative offset")
        conditions, params = [], []
        if venue:
            conditions.append("venue=?"); params.append(venue)
        if query:
            conditions.append("(instr(lower(symbol),?)>0 OR instr(lower(native_symbol),?)>0)")
            params.extend([query.lower(), query.lower()])
        if eligible_only:
            conditions.append("eligible=1 AND present=1")
        where = " WHERE " + " AND ".join(conditions) if conditions else ""
        total = self.db.execute("SELECT count(*) FROM markets" + where, params).fetchone()[0]
        rows = self.db.execute("SELECT * FROM markets" + where + " ORDER BY last_seen_ms DESC,id LIMIT ? OFFSET ?", [*params, limit, offset]).fetchall()
        return {"items": [self._decode(row) for row in rows], "total": total, "offset": offset,
                "limit": limit, "has_more": offset + len(rows) < total,
                "coverage": "Observed provider scopes; not an exhaustive global or historical universe"}

    def schedule(self, capacity: int, pins: dict[str, list[str]], enabled_venues: list[str],
                 *, timestamp: int | None = None, freshness_ms: int = 3_600_000) -> dict:
        if type(capacity) is not int or capacity < 1:
            raise ValueError("Active-stream capacity must be positive")
        timestamp = now_ms() if timestamp is None else timestamp
        selected = {venue: list(dict.fromkeys(pins.get(venue, []))) for venue in enabled_venues}
        used = {(venue, native) for venue, natives in selected.items() for native in natives}
        if len(used) > capacity:
            return {"status": "blocked", "reason": "Protected markets exceed the active-stream budget", "symbols": selected}
        # Oldest-serviced eligible markets rotate fairly. Every cycle queries the
        # catalogue, so a page-size limit never becomes a permanent coverage cap.
        if enabled_venues and len(used) < capacity:
            slots = ",".join("?" for _ in enabled_venues)
            rows = self.db.execute(f"SELECT * FROM markets WHERE venue IN ({slots}) AND eligible=1 AND present=1 AND last_seen_ms>=? ORDER BY last_served_ms,last_seen_ms DESC,id", [*enabled_venues, timestamp-freshness_ms])
            for row in rows:
                key = row["venue"], row["native_symbol"]
                if key in used:
                    continue
                selected[key[0]].append(key[1]); used.add(key)
                if len(used) >= capacity:
                    break
        return {"status": "ready", "symbols": selected, "active": len(used), "capacity": capacity,
                "policy": "Configured and paper-position pins, then least recently serviced eligible listings",
                "proposed_ts_ms": timestamp}

    def mark_served(self, symbols: dict[str, list[str]], timestamp: int) -> None:
        with self.db:
            for venue, natives in symbols.items():
                self.db.executemany("UPDATE markets SET last_served_ms=? WHERE venue=? AND native_symbol=?", [(timestamp, venue, native) for native in natives])

    def native_for(self, venue: str, symbol: str) -> str | None:
        row = self.db.execute("SELECT native_symbol FROM markets WHERE venue=? AND symbol=? ORDER BY last_seen_ms DESC LIMIT 1", (venue, symbol)).fetchone()
        return row[0] if row else None

    def canonical_for(self, venue: str, native: str) -> str | None:
        row = self.db.execute("SELECT symbol FROM markets WHERE venue=? AND native_symbol=?", (venue, native)).fetchone()
        return row[0] if row else None

    def summary(self) -> dict:
        groups = self.db.execute("SELECT venue,count(*) total,sum(eligible AND present) eligible FROM markets GROUP BY venue").fetchall()
        return {"total": sum(row["total"] for row in groups),
                "venues": [dict(row) for row in groups], "lifetime_catalogue_cap": None,
                "scope": "Current CEX listings and provider-visible DEX new/trending pools",
                "historical_universe": False, "first_seen_is_listing_time": False,
                "providers": self.state("providers", {}), "rotation": self.state("rotation", {})}
