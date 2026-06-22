#!/usr/bin/env python3
"""Fetch active sports markets from Polymarket and snapshot prices to SQLite."""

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

BASE_URL = "https://gamma-api.polymarket.com"
SPORTS_TAG_ID = "1"
PAGE_SIZE = 100
DB_PATH = "markets.db"
POLL_INTERVAL_SECONDS = 10

POLY_SNAPSHOTS_DDL = """
CREATE TABLE IF NOT EXISTS poly_snapshots (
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
        return self.yes_ask

    @property
    def buy_no_cost(self) -> float | None:
        return self.no_ask


def api_get(path: str, params: dict[str, str] | None = None) -> list | dict:
    query = f"?{urllib.parse.urlencode(params)}" if params else ""
    url = f"{BASE_URL}{path}{query}"
    request = urllib.request.Request(
        url,
        headers={
            "Accept": "application/json",
            "User-Agent": "prediction-arb-scanner/1.0",
        },
    )
    with urllib.request.urlopen(request, timeout=60) as response:
        return json.loads(response.read())


def fetch_active_sports_events() -> list[dict]:
    events: list[dict] = []
    offset = 0

    while True:
        params = {
            "active": "true",
            "closed": "false",
            "limit": str(PAGE_SIZE),
            "offset": str(offset),
            "tag_id": SPORTS_TAG_ID,
        }
        try:
            batch = api_get("/events", params)
        except urllib.error.HTTPError as exc:
            if exc.code == 422 and events:
                break
            raise

        if not isinstance(batch, list) or not batch:
            break

        events.extend(batch)
        offset += PAGE_SIZE
        if len(batch) < PAGE_SIZE:
            break

    return events


def parse_optional_float(value: object | None) -> float | None:
    if value is None or value == "":
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def market_status(market: dict) -> str:
    if market.get("active") and not market.get("closed"):
        return "active"
    if market.get("closed"):
        return "closed"
    return "inactive"


def no_side_prices(
    yes_bid: float | None, yes_ask: float | None
) -> tuple[float | None, float | None]:
    no_bid = round(1.0 - yes_ask, 4) if yes_ask is not None else None
    no_ask = round(1.0 - yes_bid, 4) if yes_bid is not None else None
    return no_bid, no_ask


def has_market_activity(volume: float | None, open_interest: float | None) -> bool:
    return (volume or 0) > 0 or (open_interest or 0) > 0


def extract_market_snapshot(
    event: dict, market: dict, timestamp: str
) -> MarketSnapshot:
    yes_bid = parse_optional_float(market.get("bestBid"))
    yes_ask = parse_optional_float(market.get("bestAsk"))
    no_bid, no_ask = no_side_prices(yes_bid, yes_ask)

    last_price = parse_optional_float(market.get("lastTradePrice"))
    volume = parse_optional_float(market.get("volumeNum") or market.get("volume"))
    open_interest = parse_optional_float(market.get("openInterest"))

    return MarketSnapshot(
        timestamp=timestamp,
        event_ticker=event.get("slug") or str(event.get("id", "")),
        market_ticker=market.get("slug") or market.get("conditionId", ""),
        title=market.get("question") or market.get("groupItemTitle") or "Unknown market",
        status=market_status(market),
        yes_bid=yes_bid,
        yes_ask=yes_ask,
        no_bid=no_bid,
        no_ask=no_ask,
        last_price=last_price,
        volume=volume,
        open_interest=open_interest,
    )


def init_db(conn: sqlite3.Connection) -> None:
    conn.execute(POLY_SNAPSHOTS_DDL)
    conn.commit()


def save_snapshot(conn: sqlite3.Connection, events: list[dict], timestamp: str) -> int:
    rows: list[tuple] = []

    for event in events:
        for market in event.get("markets") or []:
            if not market.get("active") or market.get("closed"):
                continue

            volume = parse_optional_float(market.get("volumeNum") or market.get("volume"))
            open_interest = parse_optional_float(market.get("openInterest"))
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
        INSERT INTO poly_snapshots (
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
        f"Saving Polymarket sports snapshots to {DB_PATH} every {POLL_INTERVAL_SECONDS}s. Press Ctrl+C to stop.",
        file=sys.stderr,
    )

    try:
        while True:
            cycle_start = time.monotonic()
            timestamp = datetime.now(timezone.utc).isoformat()

            try:
                events = fetch_active_sports_events()
                saved = save_snapshot(conn, events, timestamp)
                print(
                    f"[{timestamp}] Saved {saved} Polymarket markets from {len(events)} sports events.",
                    file=sys.stderr,
                )
            except urllib.error.HTTPError as exc:
                print(
                    f"[{timestamp}] Polymarket API error: {exc.code} {exc.reason}",
                    file=sys.stderr,
                )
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
