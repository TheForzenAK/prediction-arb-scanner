#!/usr/bin/env python3
"""Fetch active sports markets from the Kalshi API and snapshot prices to SQLite."""

from __future__ import annotations

import json
import sqlite3
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from datetime import datetime, timezone

BASE_URL = "https://api.elections.kalshi.com/trade-api/v2"
PAGE_SIZE = 200
DB_PATH = "markets.db"
POLL_INTERVAL_SECONDS = 10

SNAPSHOTS_DDL = """
CREATE TABLE IF NOT EXISTS snapshots (
    timestamp TEXT NOT NULL,
    event_ticker TEXT NOT NULL,
    market_ticker TEXT NOT NULL,
    title TEXT NOT NULL,
    status TEXT NOT NULL,
    yes_bid REAL,
    yes_ask REAL,
    no_bid REAL,
    no_ask REAL,
    last_price REAL,
    volume REAL,
    open_interest REAL
)
"""


@dataclass(frozen=True)
class MarketSnapshot:
    timestamp: str
    event_ticker: str
    market_ticker: str
    title: str
    status: str
    yes_bid: float | None
    yes_ask: float | None
    no_bid: float | None
    no_ask: float | None
    last_price: float | None
    volume: float | None
    open_interest: float | None

    @property
    def buy_yes_cost(self) -> float | None:
        """Executable YES buy price for arbitrage: yes_ask from the API."""
        return self.yes_ask

    @property
    def buy_no_cost(self) -> float | None:
        """Executable NO buy price for arbitrage: no_ask from the API."""
        return self.no_ask


def api_get(path: str, params: dict[str, str] | None = None) -> dict:
    query = f"?{urllib.parse.urlencode(params)}" if params else ""
    url = f"{BASE_URL}{path}{query}"
    request = urllib.request.Request(url, headers={"Accept": "application/json"})
    with urllib.request.urlopen(request, timeout=60) as response:
        return json.loads(response.read())


def fetch_open_sports_events() -> list[dict]:
    events: list[dict] = []
    cursor: str | None = None

    while True:
        params: dict[str, str] = {
            "status": "open",
            "with_nested_markets": "true",
            "limit": str(PAGE_SIZE),
        }
        if cursor:
            params["cursor"] = cursor

        payload = api_get("/events", params)
        for event in payload.get("events", []):
            if event.get("category") == "Sports":
                events.append(event)

        cursor = payload.get("cursor") or None
        if not cursor:
            break

    return events


def parse_optional_float(value: str | None) -> float | None:
    if value is None or value == "":
        return None
    try:
        return float(value)
    except ValueError:
        return None


def market_title(event: dict, market: dict) -> str:
    if market.get("title"):
        return market["title"]

    event_title = event.get("title", event.get("event_ticker", "Unknown event"))
    market_label = market.get("yes_sub_title") or market.get("ticker", "Market")
    return f"{event_title} — {market_label}"


def has_market_activity(volume: float | None, open_interest: float | None) -> bool:
    return (volume or 0) > 0 or (open_interest or 0) > 0


def extract_market_snapshot(
    event: dict, market: dict, timestamp: str
) -> MarketSnapshot:
    last_price = parse_optional_float(market.get("last_price_dollars"))
    if last_price == 0:
        last_price = None

    return MarketSnapshot(
        timestamp=timestamp,
        event_ticker=market.get("event_ticker") or event.get("event_ticker", ""),
        market_ticker=market["ticker"],
        title=market_title(event, market),
        status=market.get("status", "unknown"),
        yes_bid=parse_optional_float(market.get("yes_bid_dollars")),
        yes_ask=parse_optional_float(market.get("yes_ask_dollars")),
        no_bid=parse_optional_float(market.get("no_bid_dollars")),
        no_ask=parse_optional_float(market.get("no_ask_dollars")),
        last_price=last_price,
        volume=parse_optional_float(market.get("volume_fp")),
        open_interest=parse_optional_float(market.get("open_interest_fp")),
    )


def init_db(conn: sqlite3.Connection) -> None:
    columns = {
        row[1] for row in conn.execute("PRAGMA table_info(snapshots)").fetchall()
    }
    if columns and "market_ticker" not in columns:
        conn.execute("ALTER TABLE snapshots RENAME TO snapshots_legacy")
    conn.execute(SNAPSHOTS_DDL)
    conn.commit()


def save_snapshot(conn: sqlite3.Connection, events: list[dict], timestamp: str) -> int:
    rows: list[tuple] = []

    for event in events:
        for market in event.get("markets", []):
            volume = parse_optional_float(market.get("volume_fp"))
            open_interest = parse_optional_float(market.get("open_interest_fp"))
            if not has_market_activity(volume, open_interest):
                continue

            snapshot = extract_market_snapshot(event, market, timestamp)
            rows.append(
                (
                    snapshot.timestamp,
                    snapshot.event_ticker,
                    snapshot.market_ticker,
                    snapshot.title,
                    snapshot.status,
                    snapshot.yes_bid,
                    snapshot.yes_ask,
                    snapshot.no_bid,
                    snapshot.no_ask,
                    snapshot.last_price,
                    snapshot.volume,
                    snapshot.open_interest,
                )
            )

    conn.executemany(
        """
        INSERT INTO snapshots (
            timestamp,
            event_ticker,
            market_ticker,
            title,
            status,
            yes_bid,
            yes_ask,
            no_bid,
            no_ask,
            last_price,
            volume,
            open_interest
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        rows,
    )
    conn.commit()
    return len(rows)


def main() -> int:
    conn = sqlite3.connect(DB_PATH)
    init_db(conn)

    print(
        f"Saving sports market snapshots to {DB_PATH} every {POLL_INTERVAL_SECONDS}s. Press Ctrl+C to stop.",
        file=sys.stderr,
    )

    try:
        while True:
            cycle_start = time.monotonic()
            timestamp = datetime.now(timezone.utc).isoformat()

            try:
                events = fetch_open_sports_events()
                saved = save_snapshot(conn, events, timestamp)
                print(
                    f"[{timestamp}] Saved {saved} markets from {len(events)} sports events.",
                    file=sys.stderr,
                )
            except urllib.error.HTTPError as exc:
                print(f"[{timestamp}] Kalshi API error: {exc.code} {exc.reason}", file=sys.stderr)
            except urllib.error.URLError as exc:
                print(f"[{timestamp}] Network error: {exc.reason}", file=sys.stderr)

            elapsed = time.monotonic() - cycle_start
            time.sleep(max(0, POLL_INTERVAL_SECONDS - elapsed))
    except KeyboardInterrupt:
        print("\nStopped.", file=sys.stderr)
    finally:
        conn.close()

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
