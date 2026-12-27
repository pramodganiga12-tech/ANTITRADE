"""Receipt-ordered, read-only trade and L2 reconstruction.

Replay creates a private OrderBookEngine. It never invokes live runtime callbacks,
strategies, paper execution, or exchange order APIs. Receipt time is the timeline
axis; exchange time and receipt time must both satisfy the requested as-of bound.
"""
from __future__ import annotations

import base64
from functools import wraps
import hashlib
import json
import math
from time import monotonic
from typing import Any

from .orderbook import OrderBookEngine
from .storage import EventStore


RAW_KINDS = ("trade", "book_snapshot", "book_delta", "quality")
BOOK_KINDS = ("book_snapshot", "book_delta", "quality")
DEFAULT_REPLAY_WORK_BUDGET = 50_000_000
DEFAULT_REPLAY_TIME_BUDGET_SECONDS = 5.0
DEFAULT_REPLAY_BYTE_BUDGET = 32 * 1024 * 1024
EVENT_WORK_OVERHEAD = 500
EVENT_METADATA_COLUMNS = ("id,event_id,venue,symbol,kind,event_ts_ms,received_ts_ms,source,"
                          "length(CAST(payload AS BLOB)) AS payload_bytes")


def _journal_snapshot(method):
    @wraps(method)
    def read(self, *args, **kwargs):
        with self.store._read_snapshot():
            return method(self, *args, **kwargs)
    return read


def _positive(value: Any, name: str) -> int:
    if type(value) is not int or value <= 0:
        raise ValueError(f"{name} must be a positive integer")
    return value


class MarketReplay:
    def __init__(self, store: EventStore, settings: Any, *,
                 work_budget: int = DEFAULT_REPLAY_WORK_BUDGET,
                 time_budget_seconds: float = DEFAULT_REPLAY_TIME_BUDGET_SECONDS,
                 byte_budget: int = DEFAULT_REPLAY_BYTE_BUDGET) -> None:
        self.store, self.settings = store, settings
        self.event_budget = _positive(getattr(settings, "replay_event_budget", 100_000), "Replay event budget")
        if type(work_budget) is not int or not 1 <= work_budget <= 1_000_000_000_000:
            raise ValueError("Replay work budget must be an integer in 1..1000000000000")
        if (type(time_budget_seconds) not in {int, float} or not math.isfinite(time_budget_seconds)
                or not 0 < time_budget_seconds <= 3600):
            raise ValueError("Replay time budget must be finite, positive, and at most 3600 seconds")
        self.work_budget = work_budget
        self.time_budget_seconds = float(time_budget_seconds)
        if type(byte_budget) is not int or not 1 <= byte_budget <= 1024 * 1024 * 1024:
            raise ValueError("Replay byte budget must be an integer in 1..1073741824")
        self.byte_budget = byte_budget

    def _expired(self, started: float) -> bool:
        return monotonic() - started >= self.time_budget_seconds

    @staticmethod
    def _level_rows(event: Any) -> int:
        return sum(len(event.payload.get(side, [])) for side in ("bids", "asks")
                   if isinstance(event.payload.get(side), list))

    def _load_event(self, metadata: Any):
        row = self.store._conn.execute("SELECT payload FROM events WHERE id=? AND event_id=?",
                                       (metadata["id"], metadata["event_id"])).fetchone()
        if row is None:
            raise ValueError("Replay source disappeared from the consistent journal snapshot")
        return self.store._event({**dict(metadata), "payload": row[0]})

    @staticmethod
    def _bounds(venue: str, symbol: str, start_ms: int, end_ms: int,
                as_of_ms: int | None, source: str) -> tuple[int, int]:
        if not isinstance(venue, str) or not venue or not isinstance(symbol, str) or not symbol or symbol == "*":
            raise ValueError("Replay requires one venue and one canonical instrument")
        _positive(start_ms, "start_ms")
        _positive(end_ms, "end_ms")
        cutoff = end_ms if as_of_ms is None else _positive(as_of_ms, "as_of_ms")
        if end_ms < start_ms or cutoff < start_ms:
            raise ValueError("Replay end and as-of must not precede its start")
        if source not in {"live", "import", "fixture"}:
            raise ValueError("Replay uses one explicit source provenance at a time")
        return cutoff, min(end_ms, cutoff)

    @staticmethod
    def _scope(venue: str, symbol: str, start: int, end: int, cutoff: int, source: str) -> str:
        value = json.dumps([venue, symbol, start, end, cutoff, source], separators=(",", ":"))
        return hashlib.sha256(value.encode()).hexdigest()[:24]

    @staticmethod
    def _cursor(scope: str, receipt: int, row_id: int) -> str:
        return base64.urlsafe_b64encode(json.dumps([scope, receipt, row_id], separators=(",", ":")).encode()).decode().rstrip("=")

    @staticmethod
    def _read_cursor(cursor: str, scope: str, start: int, end: int) -> tuple[int, int]:
        try:
            if not isinstance(cursor, str) or not cursor or len(cursor) > 512:
                raise ValueError
            value = json.loads(base64.b64decode(cursor + "=" * (-len(cursor) % 4), altchars=b"-_", validate=True))
            if (not isinstance(value, list) or len(value) != 3 or value[0] != scope
                    or type(value[1]) is not int or not start <= value[1] <= end
                    or type(value[2]) is not int or value[2] <= 0):
                raise ValueError
            return value[1], value[2]
        except (ValueError, TypeError, UnicodeDecodeError) as exc:
            raise ValueError("Replay cursor is invalid or belongs to another query") from exc

    def _rows(self, *, venue: str, symbol: str, source: str, start: tuple[int, int],
              end: int, cutoff: int, kinds: tuple[str, ...], limit: int,
              retain_future_market: bool = False) -> list[Any]:
        # Reading the owning journal connection also works for an in-memory test
        # store. All mutations remain inside EventStore's public methods.
        marks = ",".join("?" for _ in kinds)
        market_clause = "" if retain_future_market else " AND event_ts_ms<=?"
        market_parameters = () if retain_future_market else (cutoff,)
        return self.store._conn.execute(
            f"SELECT {EVENT_METADATA_COLUMNS} FROM events WHERE venue=? AND (symbol=? OR (kind='quality' AND symbol='*')) "
            f"AND source=? AND kind IN ({marks}) AND (received_ts_ms,id)>=(?,?) "
            "AND received_ts_ms<=? AND received_ts_ms<=?" + market_clause + " "
            "ORDER BY received_ts_ms,id LIMIT ?",
            (venue, symbol, source, *kinds, *start, end, cutoff, *market_parameters, limit)).fetchall()

    @_journal_snapshot
    def timeline(self, *, venue: str, symbol: str, start_ms: int, end_ms: int,
                 as_of_ms: int | None = None, limit: int = 1000, source: str = "live",
                 cursor: str | None = None) -> dict[str, Any]:
        """Page original raw events on an inclusive receipt-time range.

        A cursor is a stable (receipt, insertion-ID) continuation, not a market-time
        sort. One extra row probes completeness and is reported in work_count.
        """
        started = monotonic()
        cutoff, end = self._bounds(venue, symbol, start_ms, end_ms, as_of_ms, source)
        if type(limit) is not int or not 1 <= limit <= 1000:
            raise ValueError("Timeline page limit must be 1..1000")
        scope = self._scope(venue, symbol, start_ms, end_ms, cutoff, source)
        beginning = (start_ms, 0)
        if cursor:
            receipt, row_id = self._read_cursor(cursor, scope, start_ms, end)
            beginning = receipt, row_id + 1
        count = min(limit, self.event_budget)
        rows = self._rows(venue=venue, symbol=symbol, source=source, start=beginning,
                          end=end, cutoff=cutoff, kinds=RAW_KINDS, limit=count + 1)
        visible, events, work_used, decoded, raw_bytes = [], [], 0, 0, 0
        reason = None
        for row in rows[:count]:
            if self._expired(started):
                reason = "time_budget"
                break
            if raw_bytes + row["payload_bytes"] > self.byte_budget:
                reason = "byte_budget"
                break
            if work_used + EVENT_WORK_OVERHEAD > self.work_budget:
                reason = "work_budget"
                break
            event = self._load_event(row)
            raw_bytes += row["payload_bytes"]
            decoded += 1
            cost = EVENT_WORK_OVERHEAD + self._level_rows(event)
            if self._expired(started):
                reason = "time_budget"
                break
            if work_used + cost > self.work_budget:
                reason = "work_budget"
                break
            work_used += cost
            # MarketEvent.as_dict deep-copies nested raw book arrays. The event
            # and its payload are already isolated from the live engine/journal;
            # exposing this new read-only result needs no second full-depth copy.
            events.append({"event_id": event.event_id, "venue": event.venue,
                           "symbol": event.symbol, "kind": event.kind,
                           "event_ts_ms": event.event_ts_ms, "received_ts_ms": event.received_ts_ms,
                           "source": event.source, "payload": event.payload, "receipt_order_id": row["id"]})
            visible.append(row)
        more = len(rows) > len(visible)
        if reason is None and more and len(visible) == self.event_budget:
            reason = "event_budget"
        return {"venue": venue, "symbol": symbol, "source": source,
                "axis": "received_ts_ms_then_insertion_id", "start_ms": start_ms,
                "end_ms": end_ms, "effective_end_ms": end, "as_of_ms": cutoff,
                "events": events, "count": len(events), "limit": limit,
                "has_more": more, "complete": not more,
                "exhausted": reason is not None, "exhaustion_reason": reason,
                "next_cursor": self._cursor(scope, visible[-1]["received_ts_ms"], visible[-1]["id"]) if more and visible else None,
                "event_budget": self.event_budget, "work_count": len(rows),
                "work_budget": self.work_budget, "work_units_used": work_used,
                "decoded_event_count": decoded, "time_budget_seconds": self.time_budget_seconds,
                "byte_budget": self.byte_budget, "raw_bytes_read": raw_bytes,
                "elapsed_seconds": monotonic() - started,
                "work_unit_definition": "500 per decoded record plus incoming bid/ask rows; this endpoint performs no state reconstruction.",
                "deadline_scope": "cooperative_between_atomic_operations",
                "coverage_verified": False, "orders_or_strategies_executed": False,
                "note": "This eligibility listing requires both event and receipt timestamps at or before as-of. Future-timestamp receipts are omitted here but remain blocking records in L2 state replay. A complete page does not establish continuous exchange coverage."}

    def _checkpoint(self, venue: str, symbol: str, source: str, start_ms: int) -> tuple[Any | None, tuple[int, int]]:
        snapshot = self.store._conn.execute(
            f"SELECT {EVENT_METADATA_COLUMNS},json_extract(payload,'$.epoch_id') AS epoch_id "
            "FROM events WHERE venue=? AND symbol=? AND source=? AND kind='book_snapshot' "
            "AND received_ts_ms<=? AND event_ts_ms<=? ORDER BY received_ts_ms DESC,id DESC LIMIT 1",
            (venue, symbol, source, start_ms, start_ms)).fetchone()
        if snapshot is None:
            # Include a preceding delta-only epoch if present. It cannot create
            # liquidity, but exposes a missing checkpoint instead of hiding it.
            latest = self.store._conn.execute(
                f"SELECT {EVENT_METADATA_COLUMNS},json_extract(payload,'$.epoch_id') AS epoch_id "
                "FROM events WHERE venue=? AND symbol=? AND source=? AND kind IN ('book_snapshot','book_delta') "
                "AND received_ts_ms<=? AND event_ts_ms<=? ORDER BY received_ts_ms DESC,id DESC LIMIT 1",
                (venue, symbol, source, start_ms, start_ms)).fetchone()
            if latest is None:
                return None, (start_ms, 0)
            candidate = latest
        else:
            candidate = snapshot
        epoch = candidate["epoch_id"]
        if isinstance(epoch, str) and epoch:
            first = self.store._conn.execute(
                "SELECT received_ts_ms,id FROM events WHERE venue=? AND symbol=? AND source=? "
                "AND kind IN ('book_snapshot','book_delta') AND json_extract(payload,'$.epoch_id')=? "
                "AND (received_ts_ms,id)<=(?,?) ORDER BY received_ts_ms,id LIMIT 1",
                (venue, symbol, source, epoch, candidate["received_ts_ms"], candidate["id"])).fetchone()
            if first:
                return snapshot, (first["received_ts_ms"], first["id"])
        return snapshot, (candidate["received_ts_ms"], candidate["id"])

    @_journal_snapshot
    def heatmap(self, *, venue: str, symbol: str, start_ms: int, end_ms: int,
                as_of_ms: int | None = None, columns: int = 120, levels: int = 40,
                source: str = "live", include_evidence: bool = False) -> dict[str, Any]:
        """Sample reconstructed absolute L2 levels without inventing unknown depth.

        A checkpoint's entire retained epoch is replayed, including Binance deltas
        buffered before its REST snapshot. Frames are known only after every
        required earlier receipt has been processed. Missing/stale/budget-limited
        frames contain empty levels with explicit unknown status, never zero depth.

        Work is estimated as 500 + current book depth + incoming level rows per
        source record. A snapshot also reserves buffered_delta_count times its
        incoming depth plus buffered level rows, bounding deferred bootstrap work.
        Time is checked between queries, decoding, complete engine operations and
        frame construction; it never interrupts an atomic book validation.
        """
        started = monotonic()
        cutoff, end = self._bounds(venue, symbol, start_ms, end_ms, as_of_ms, source)
        if type(columns) is not int or not 1 <= columns <= 500 or type(levels) is not int or not 1 <= levels <= 200:
            raise ValueError("Heatmap requires 1..500 columns and 1..200 displayed levels per side")
        if columns * levels * 2 > 100_000:
            raise ValueError("Heatmap display budget exceeds 100000 level cells")
        checkpoint, beginning = self._checkpoint(venue, symbol, source, start_ms)
        rows = self._rows(venue=venue, symbol=symbol, source=source, start=beginning,
                          end=end, cutoff=cutoff, kinds=BOOK_KINDS, limit=self.event_budget + 1,
                          retain_future_market=True)
        exhausted = len(rows) > self.event_budget
        exhaustion_at = rows[self.event_budget]["received_ts_ms"] if exhausted else None
        exhaustion_event_id = rows[self.event_budget]["event_id"] if exhausted else None
        exhaustion_reason = "event_budget" if exhausted else None
        retained = rows[:self.event_budget]
        engine = OrderBookEngine(self.settings)
        sample_times = [end] if columns == 1 else sorted(set(start_ms + (end - start_ms) * index // (columns - 1)
                                                             for index in range(columns)))
        frames, gaps, restarts = [], [], []
        cursor = 0
        previous_epoch: str | None = None
        previous_book_receipt: int | None = None
        processed_ids: list[str] = []
        previous_frame_status: str | None = None
        future_markers: set[str] = set()
        work_used = decoded = current_depth = buffered_count = buffered_rows = raw_bytes = 0
        buffered_epoch = None

        def future_boundary(identity: str, event_stamp: int, received: int) -> None:
            if event_stamp > received and identity not in future_markers:
                future_markers.add(identity)
                gaps.append({"ts_ms": received, "end_ts_ms": event_stamp,
                             "event_id": identity, "code": "FUTURE_MARKET_TIMESTAMP",
                             "detail": "This receipt cannot be applied before its market timestamp; later receipts cannot bypass it."})

        def stop(reason: str, stamp: int, identity: str | None) -> None:
            nonlocal exhausted, exhaustion_at, exhaustion_event_id, exhaustion_reason
            exhausted, exhaustion_at, exhaustion_event_id, exhaustion_reason = True, stamp, identity, reason

        def unknown(stamp: int) -> dict[str, Any]:
            return {"ts_ms": stamp, "status": "unknown_budget_exhausted", "valid": False,
                    "fresh": False, "bids": [], "asks": [], "known_zero_liquidity": False,
                    "exhaustion_reason": exhaustion_reason}

        # One marker per observed error/restart is bounded by the event budget.
        for stamp in sample_times:
            if exhaustion_at is not None and stamp >= exhaustion_at:
                frames.append(unknown(stamp))
                continue
            if self._expired(started):
                stop("time_budget", stamp, None)
                frames.append(unknown(stamp))
                continue
            while cursor < len(retained) and max(retained[cursor]["received_ts_ms"], retained[cursor]["event_ts_ms"]) <= stamp:
                row = retained[cursor]
                if self._expired(started):
                    stop("time_budget", row["received_ts_ms"], row["event_id"])
                    break
                if raw_bytes + row["payload_bytes"] > self.byte_budget:
                    stop("byte_budget", row["received_ts_ms"], row["event_id"])
                    break
                if work_used + EVENT_WORK_OVERHEAD + current_depth > self.work_budget:
                    stop("work_budget", row["received_ts_ms"], row["event_id"])
                    break
                # Decode only the next required raw record. An exhausted request
                # does not parse the rest of a 100000-event/full-depth history.
                event = self._load_event(row)
                raw_bytes += row["payload_bytes"]
                decoded += 1
                level_rows = self._level_rows(event)
                cost = EVENT_WORK_OVERHEAD + current_depth + level_rows
                if event.kind == "book_snapshot" and buffered_count:
                    cost += buffered_count * (level_rows + buffered_rows)
                if self._expired(started):
                    stop("time_budget", row["received_ts_ms"], row["event_id"])
                    break
                if work_used + cost > self.work_budget:
                    stop("work_budget", row["received_ts_ms"], row["event_id"])
                    break
                work_used += cost
                cursor += 1
                processed_ids.append(event.event_id)
                future_boundary(event.event_id, event.event_ts_ms, event.received_ts_ms)
                if event.kind in {"book_snapshot", "book_delta"}:
                    freshness = getattr(self.settings, "stale_after_ms", 15_000)
                    if previous_book_receipt is not None and event.received_ts_ms - previous_book_receipt > freshness:
                        gaps.append({"ts_ms": previous_book_receipt + freshness + 1,
                                     "end_ts_ms": event.received_ts_ms, "event_id": event.event_id,
                                     "code": "BOOK_STALE_INTERVAL",
                                     "detail": "The preceding book exceeded its freshness budget before this receipt."})
                    previous_book_receipt = event.received_ts_ms
                    epoch = event.payload.get("epoch_id")
                    if previous_epoch is not None and epoch != previous_epoch:
                        restarts.append({"ts_ms": event.received_ts_ms, "event_id": event.event_id,
                                         "previous_epoch_id": previous_epoch, "epoch_id": epoch})
                    previous_epoch = epoch
                for output in engine.on_event(event):
                    if output.kind == "quality":
                        gaps.append({"ts_ms": output.received_ts_ms, "event_id": event.event_id,
                                     "code": output.payload.get("code"), "detail": output.payload.get("detail"),
                                     "epoch_id": event.payload.get("epoch_id")})
                states = engine.snapshot(event.received_ts_ms)
                metadata = states[0] if states else {}
                current_depth = metadata.get("bid_levels", 0) + metadata.get("ask_levels", 0)
                pending = metadata.get("buffered_deltas", 0)
                if not pending:
                    buffered_rows = 0
                elif metadata.get("epoch_id") != buffered_epoch:
                    buffered_rows = level_rows
                elif pending > buffered_count:
                    buffered_rows += level_rows
                buffered_count, buffered_epoch = pending, metadata.get("epoch_id")
                if event.kind == "quality" and (event.payload.get("resync_required") or event.payload.get("code") in {
                        "CONNECTED", "DISCONNECTED", "QUEUE_OVERFLOW", "MALFORMED_MESSAGE", "EXCHANGE_STATUS", "PRODUCT_STATUS"}):
                    gaps.append({"ts_ms": event.received_ts_ms, "event_id": event.event_id,
                                 "code": event.payload.get("code", event.payload.get("reason")),
                                 "detail": event.payload.get("message", event.payload.get("detail")),
                                 "epoch_id": event.payload.get("epoch_id")})
            if exhaustion_at is not None and stamp >= exhaustion_at:
                frames.append(unknown(stamp))
                continue
            if self._expired(started):
                stop("time_budget", stamp, None)
                frames.append(unknown(stamp))
                continue
            blocked = retained[cursor] if cursor < len(retained) and retained[cursor]["received_ts_ms"] <= stamp < retained[cursor]["event_ts_ms"] else None
            if blocked is not None:
                future_boundary(blocked["event_id"], blocked["event_ts_ms"], blocked["received_ts_ms"])
            book = engine.levels(venue, symbol, limit=levels)
            last = book.get("last_received_ts_ms")
            fresh = bool(last is not None and 0 <= stamp - last <= getattr(self.settings, "stale_after_ms", 15_000))
            valid = bool(book.get("valid")) and fresh and blocked is None
            status = book.get("status", "unavailable") if valid or not book.get("valid") else "unknown_stale"
            if blocked is not None:
                status = "unknown_future_market_timestamp"
            frame = {**book, "ts_ms": stamp, "status": status, "valid": valid, "fresh": fresh,
                     "bids": book.get("bids", []) if valid else [], "asks": book.get("asks", []) if valid else [],
                     "known_zero_liquidity": False,
                     "view_truncated": bool(book.get("bid_levels", 0) > levels or book.get("ask_levels", 0) > levels),
                     "display_levels_per_side": levels,
                     "blocked_event_id": blocked["event_id"] if blocked is not None else None}
            frame.pop("native_bids", None)
            frame.pop("native_asks", None)
            frames.append(frame)
            if not valid and status != previous_frame_status and blocked is None:
                gaps.append({"ts_ms": stamp, "code": status, "event_id": book.get("current_event_id"),
                             "detail": "No verified fresh reconstructed liquidity is available at this sample."})
            previous_frame_status = status
        if exhausted:
            gaps.append({"ts_ms": exhaustion_at, "code": "REPLAY_BUDGET_EXHAUSTED", "event_id": exhaustion_event_id,
                         "exhaustion_reason": exhaustion_reason,
                         "detail": "The raw-event, depth-work, raw-byte or cooperative time budget was exhausted, including checkpoint bootstrap. Remaining frames are unknown; offline CLI overrides may explicitly allow more work."})
        # Every retained event before the requested end must be consumed. A future
        # timestamp at the front of the receipt stream delays the following state
        # conservatively, never allowing later records to bypass it.
        valid_frames = [frame for frame in frames if frame["valid"]]
        window_gaps = [gap for gap in gaps if gap["ts_ms"] <= end and
                       (gap["end_ts_ms"] > start_ms if "end_ts_ms" in gap else gap["ts_ms"] >= start_ms)]
        window_restarts = [restart for restart in restarts if start_ms <= restart["ts_ms"] <= end]
        complete = not exhausted and len(valid_frames) == len(frames) and not window_gaps and not window_restarts
        processed_set = set(processed_ids)
        audit_set = processed_set | future_markers
        if exhaustion_event_id is not None:
            audit_set.add(exhaustion_event_id)
        audit_ids = [row["event_id"] for row in rows if row["event_id"] in audit_set]
        signature = hashlib.sha256("\n".join(audit_ids).encode()).hexdigest()
        return {"venue": venue, "symbol": symbol, "source": source,
                "axis": "received_ts_ms_then_insertion_id", "start_ms": start_ms, "end_ms": end_ms,
                "effective_end_ms": end, "as_of_ms": cutoff, "frames": frames, "gaps": gaps,
                "restarts": restarts, "complete": complete, "exhausted": exhausted,
                "event_budget": self.event_budget, "work_count": len(rows), "processed_event_count": cursor,
                "exhaustion_at_ms": exhaustion_at, "exhaustion_reason": exhaustion_reason,
                "work_budget": self.work_budget, "work_units_used": work_used,
                "decoded_event_count": decoded, "time_budget_seconds": self.time_budget_seconds,
                "byte_budget": self.byte_budget, "raw_bytes_read": raw_bytes,
                "elapsed_seconds": monotonic() - started,
                "work_unit_definition": "500 + current bid/ask depth + incoming bid/ask rows per source record; a snapshot additionally reserves buffered_delta_count * (snapshot rows + buffered rows).",
                "deadline_scope": "cooperative_between_atomic_operations",
                "checkpoint_event_id": checkpoint["event_id"] if checkpoint else None,
                "bootstrap_receipt_ts_ms": beginning[0], "bootstrap_receipt_order_id": beginning[1],
                "bootstrap_included_in_event_budget": True,
                "evidence_event_ids": audit_ids if include_evidence else None,
                "unapplied_barrier_event_ids": [identity for identity in audit_ids if identity not in processed_set],
                "evidence_manifest_sha256": signature,
                "coverage": {"valid_frames": len(valid_frames), "total_frames": len(frames),
                    "in_window_gap_count": len(window_gaps), "in_window_restart_count": len(window_restarts),
                    "continuity_verified": complete and all(frame.get("continuity_verified", False) for frame in frames),
                    "full_exchange_depth_known": complete and all(frame.get("full_depth_known", False) for frame in frames),
                    "depth_scope": "Each frame declares its provider snapshot bounds; unobserved prices are unknown.",
                    "sampling": "Evenly spaced receipt-time states; brief intermediate states remain in the raw timeline.",
                    "received_time_preserved": True, "source_mixing": False},
                "orders_or_strategies_executed": False,
                "note": "Empty frames mean unavailable evidence. Displayed level limits are distinct from provider depth limits; imported context does not become historically observed liquidity."}
