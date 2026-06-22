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
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import datetime, timezone

BASE_URL = "https://api.elections.kalshi.com/trade-api/v2"
PAGE_SIZE = 200
DB_PATH = "markets.db"
POLL_INTERVAL_SECONDS = 10
ORDERBOOK_DEPTH = 0
ORDERBOOK_WORKERS = 25

SNAPSHOTS_DDL = """
CREATE TABLE IF NOT EXISTS snapshots (
    timestamp TEXT NOT NULL,
    ticker TEXT NOT NULL,
    title TEXT NOT NULL,
    yes_bid REAL,
    yes_ask REAL,
    no_bid REAL,
    no_ask REAL,
    no_ask_calculated REAL,
    last_price REAL,
    volume REAL,
    open_interest REAL
)
"""

ORDERBOOK_SNAPSHOTS_DDL = """
CREATE TABLE IF NOT EXISTS orderbook_snapshots (
    market_id TEXT NOT NULL,
    timestamp TEXT NOT NULL,
    yes_bid REAL,
    yes_ask REAL,
    no_bid REAL,
    no_ask REAL,
    best_bid_size REAL,
    best_ask_size REAL
)
"""


@dataclass(frozen=True)
class MarketSnapshot:
    timestamp: str
    ticker: str
    title: str
    yes_bid: float | None
    yes_ask: float | None
    no_bid: float | None
    no_ask: float | None
    no_ask_calculated: float | None
    last_price: float | None
    volume: float | None
    open_interest: float | None

    @property
    def buy_yes_cost(self) -> float | None:
        """Executable YES buy price for arbitrage: yes_ask from the API."""
        return self.yes_ask

    @property
    def buy_no_cost(self) -> float | None:
        """Executable NO buy price for arbitrage: API no_ask, else labeled fallback."""
        if self.no_ask is not None:
            return self.no_ask
        return self.no_ask_calculated

    @property
    def buy_no_cost_is_calculated(self) -> bool:
        return self.no_ask is None and self.no_ask_calculated is not None


@dataclass(frozen=True)
class OrderbookSnapshot:
    market_id: str
    timestamp: str
    yes_bid: float | None
    yes_ask: float | None
    no_bid: float | None
    no_ask: float | None
    best_bid_size: float | None
    best_ask_size: float | None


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


def fetch_market_orderbook(ticker: str) -> dict:
    return api_get(f"/markets/{urllib.parse.quote(ticker, safe='')}/orderbook", {"depth": str(ORDERBOOK_DEPTH)})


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


def resolve_no_ask_calculated(
    api_no_ask: float | None, yes_bid: float | None
) -> float | None:
    if api_no_ask is not None or yes_bid is None:
        return None
    return round(1.0 - yes_bid, 4)


def extract_market_snapshot(
    event: dict, market: dict, timestamp: str
) -> MarketSnapshot:
    yes_bid = parse_optional_float(market.get("yes_bid_dollars"))
    yes_ask = parse_optional_float(market.get("yes_ask_dollars"))
    no_bid = parse_optional_float(market.get("no_bid_dollars"))
    no_ask = parse_optional_float(market.get("no_ask_dollars"))
    no_ask_calculated = resolve_no_ask_calculated(no_ask, yes_bid)

    last_price = parse_optional_float(market.get("last_price_dollars"))
    if last_price == 0:
        last_price = None

    return MarketSnapshot(
        timestamp=timestamp,
        ticker=market["ticker"],
        title=market_title(event, market),
        yes_bid=yes_bid,
        yes_ask=yes_ask,
        no_bid=no_bid,
        no_ask=no_ask,
        no_ask_calculated=no_ask_calculated,
        last_price=last_price,
        volume=parse_optional_float(market.get("volume_fp")),
        open_interest=parse_optional_float(market.get("open_interest_fp")),
    )


def extract_orderbook_top(
    market_id: str, timestamp: str, orderbook_payload: dict
) -> OrderbookSnapshot:
    orderbook = orderbook_payload.get("orderbook_fp") or {}
    yes_levels = orderbook.get("yes_dollars") or []
    no_levels = orderbook.get("no_dollars") or []

    yes_bid = yes_ask = no_bid = no_ask = None
    best_bid_size = best_ask_size = None

    if yes_levels:
        best_yes_price, best_yes_size = yes_levels[-1]
        yes_bid = parse_optional_float(best_yes_price)
        best_bid_size = parse_optional_float(best_yes_size)
        if yes_bid is not None:
            no_ask = round(1.0 - yes_bid, 4)

    if no_levels:
        best_no_price, best_no_size = no_levels[-1]
        no_bid = parse_optional_float(best_no_price)
        best_ask_size = parse_optional_float(best_no_size)
        if no_bid is not None:
            yes_ask = round(1.0 - no_bid, 4)

    return OrderbookSnapshot(
        market_id=market_id,
        timestamp=timestamp,
        yes_bid=yes_bid,
        yes_ask=yes_ask,
        no_bid=no_bid,
        no_ask=no_ask,
        best_bid_size=best_bid_size,
        best_ask_size=best_ask_size,
    )


def active_market_tickers(events: list[dict]) -> list[str]:
    tickers: list[str] = []
    for event in events:
        for market in event.get("markets", []):
            if market.get("status") == "active":
                tickers.append(market["ticker"])
    return tickers


def fetch_orderbook_snapshots(
    tickers: list[str], timestamp: str
) -> tuple[list[OrderbookSnapshot], int]:
    snapshots: list[OrderbookSnapshot] = []
    failures = 0

    with ThreadPoolExecutor(max_workers=ORDERBOOK_WORKERS) as executor:
        future_to_ticker = {
            executor.submit(fetch_market_orderbook, ticker): ticker for ticker in tickers
        }
        for future in as_completed(future_to_ticker):
            ticker = future_to_ticker[future]
            try:
                payload = future.result()
                snapshots.append(extract_orderbook_top(ticker, timestamp, payload))
            except (urllib.error.HTTPError, urllib.error.URLError, json.JSONDecodeError):
                failures += 1

    return snapshots, failures


def init_db(conn: sqlite3.Connection) -> None:
    columns = {
        row[1] for row in conn.execute("PRAGMA table_info(snapshots)").fetchall()
    }
    if columns and "no_ask_calculated" not in columns:
        conn.execute("ALTER TABLE snapshots RENAME TO snapshots_legacy")
    conn.execute(SNAPSHOTS_DDL)
    conn.execute(ORDERBOOK_SNAPSHOTS_DDL)
    conn.commit()


def save_snapshot(conn: sqlite3.Connection, events: list[dict], timestamp: str) -> int:
    rows: list[tuple] = []

    for event in events:
        for market in event.get("markets", []):
            if market.get("status") != "active":
                continue

            snapshot = extract_market_snapshot(event, market, timestamp)
            rows.append(
                (
                    snapshot.timestamp,
                    snapshot.ticker,
                    snapshot.title,
                    snapshot.yes_bid,
                    snapshot.yes_ask,
                    snapshot.no_bid,
                    snapshot.no_ask,
                    snapshot.no_ask_calculated,
                    snapshot.last_price,
                    snapshot.volume,
                    snapshot.open_interest,
                )
            )

    conn.executemany(
        """
        INSERT INTO snapshots (
            timestamp,
            ticker,
            title,
            yes_bid,
            yes_ask,
            no_bid,
            no_ask,
            no_ask_calculated,
            last_price,
            volume,
            open_interest
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        rows,
    )
    conn.commit()
    return len(rows)


def save_orderbook_snapshots(
    conn: sqlite3.Connection, snapshots: list[OrderbookSnapshot]
) -> int:
    rows = [
        (
            snapshot.market_id,
            snapshot.timestamp,
            snapshot.yes_bid,
            snapshot.yes_ask,
            snapshot.no_bid,
            snapshot.no_ask,
            snapshot.best_bid_size,
            snapshot.best_ask_size,
        )
        for snapshot in snapshots
    ]

    conn.executemany(
        """
        INSERT INTO orderbook_snapshots (
            market_id,
            timestamp,
            yes_bid,
            yes_ask,
            no_bid,
            no_ask,
            best_bid_size,
            best_ask_size
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """,
        rows,
    )
    conn.commit()
    return len(rows)


def main() -> int:
    conn = sqlite3.connect(DB_PATH)
    init_db(conn)

    print(
        f"Saving sports market and orderbook snapshots to {DB_PATH} every {POLL_INTERVAL_SECONDS}s. Press Ctrl+C to stop.",
        file=sys.stderr,
    )

    try:
        while True:
            cycle_start = time.monotonic()
            timestamp = datetime.now(timezone.utc).isoformat()

            try:
                events = fetch_open_sports_events()
                tickers = active_market_tickers(events)
                saved = save_snapshot(conn, events, timestamp)
                orderbook_snapshots, orderbook_failures = fetch_orderbook_snapshots(
                    tickers, timestamp
                )
                saved_orderbooks = save_orderbook_snapshots(conn, orderbook_snapshots)
                print(
                    f"[{timestamp}] Saved {saved} market snapshots and "
                    f"{saved_orderbooks} orderbook snapshots "
                    f"from {len(events)} sports events "
                    f"({orderbook_failures} orderbook fetch failures).",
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
