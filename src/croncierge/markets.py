"""Sampled stock prices. Operators choose the data source and hold credentials."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Annotated, Self
from zoneinfo import ZoneInfo

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    TypeAdapter,
    model_validator,
)

from . import _env
from ._http import PublicMonitor, client, snapshot
from .catalog import Interval, interval_seconds
from .definitions import MonitorType
from .monitors import Batch, MonitorError

# The names that Alpaca uses for its own tools.
ALPACA = ("APCA_API_KEY_ID", "APCA_API_SECRET_KEY")
_US = ZoneInfo("America/New_York")
Amount = Annotated[float, Field(strict=True, gt=0, allow_inf_nan=False)]
Symbol = Annotated[str, Field(pattern=r"^[A-Z]{1,6}(\.[A-Z])?$")]
_SYMBOL = TypeAdapter(Symbol)


class StockConfig(BaseModel):
    """US stock in USD. Choose above, below, or a signed percent from the daily open.
    Alert on an initial match. Percent fires at most once per New York trading date.
    """

    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)
    above: Amount | None = None
    below: Amount | None = None
    every: Interval = "5m"
    symbol: Symbol
    percent: (
        Annotated[float, Field(strict=True, gt=-100, allow_inf_nan=False)] | None
    ) = Field(
        default=None,
        description="Nonzero. 3 means up at least 3%, -2 means down at least 2%.",
    )

    @model_validator(mode="after")
    def one_condition(self) -> Self:
        if [self.above, self.below, self.percent].count(None) != 2:
            raise ValueError("Choose exactly one of above, below, percent.")
        if self.percent == 0:
            raise ValueError("Use a nonzero signed percent.")
        return self

    def matches(self, price: float) -> bool:
        if self.above is not None:
            return price > self.above
        assert self.below is not None
        return price < self.below


class StockQuote(BaseModel):
    """Latest USD trade and, if available, the corresponding daily bar."""

    price: Amount
    timestamp: AwareDatetime
    open_price: Amount | None = None
    open_timestamp: AwareDatetime | None = None


class StockAlert(BaseModel):
    symbol: Symbol
    price: Amount
    timestamp: AwareDatetime
    threshold: float
    open_price: Amount | None = None
    move_percent: float | None = None


StockReader = Callable[[str], Awaitable[StockQuote]]


class _Position(BaseModel):
    matched: bool = False
    sequence: int = 0
    last_trade: AwareDatetime | None = None
    alerted_day: date | None = None


def _now() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True)
class _Market(PublicMonitor):
    config: StockConfig = field(kw_only=True)
    reader: StockReader = field(kw_only=True, repr=False)

    async def poll(self, cursor: str | None) -> Batch | None:
        config = self.config
        pos = _Position.model_validate_json(cursor) if cursor else _Position()
        key = config.symbol
        try:
            async with asyncio.timeout(20):
                sample = await self.reader(key)
        except MonitorError:
            raise
        except Exception:  # noqa: BLE001 - reader failures may contain credentials
            raise ValueError("Price reader failed.") from None

        threshold = config.above or config.below
        daily: date | None = None
        if not isinstance(sample, StockQuote):
            raise TypeError("Expected a stock quote.")
        at = sample.timestamp.astimezone(UTC)
        now = _now()
        day = at.astimezone(_US).date()
        if (
            not now - timedelta(minutes=15) <= at <= now
            or day != now.astimezone(_US).date()
            or pos.last_trade
            and at <= pos.last_trade
        ):
            return None
        new_day = (
            pos.last_trade is not None and day != pos.last_trade.astimezone(_US).date()
        )
        pos.last_trade = at
        move = None
        if config.percent is not None:
            daily = day
            if pos.alerted_day == day:
                return None
            opening = sample.open_timestamp
            if (
                not opening
                or opening > at
                or opening.astimezone(_US).date() != day
                or sample.open_price is None
            ):
                return None
            # Compare at the threshold before rounding for presentation.
            threshold = config.percent
            base = Decimal(str(sample.open_price))
            move = (Decimal(str(sample.price)) - base) * 100 / base
            target = Decimal(str(threshold))
            matched = move >= target if threshold > 0 else move <= target
            if new_day:
                pos.matched = False
        else:
            matched = config.matches(sample.price)
        assert threshold is not None
        alert = StockAlert(
            symbol=key,
            price=sample.price,
            timestamp=at,
            threshold=threshold,
            open_price=sample.open_price if daily else None,
            move_percent=float(move) if move is not None else None,
        )

        was_matched, pos.matched = pos.matched, matched
        if was_matched or not matched:
            return Batch(pos.model_dump_json())
        if daily:
            pos.alerted_day = daily
            identity = daily.isoformat()
        else:
            pos.sequence += 1
            identity = str(pos.sequence)
        return Batch(pos.model_dump_json(), {identity: alert})


def stock_monitor_type(reader: StockReader | None = None) -> MonitorType[StockConfig]:
    """Watch US stocks through Alpaca, with the keys in the environment, or through
    another source of trades."""

    def build(config: StockConfig) -> _Market:
        kind = (
            "percent"
            if config.percent is not None
            else "above"
            if config.above
            else "below"
        )
        return _Market(
            "stock",
            every=interval_seconds(config.every),
            config=config,
            reader=reader or _alpaca,
            events={f"stock.{kind}": StockAlert},
        )

    env = () if reader else ALPACA
    return MonitorType("stock", StockConfig, build, cadence_field="every", env=env)


async def _alpaca(symbol: str) -> StockQuote:
    key_id, secret_key = map(_env.read, ALPACA)
    return await alpaca_iex(key_id=key_id, secret_key=secret_key)(symbol)


def alpaca_iex(*, key_id: str, secret_key: str) -> StockReader:
    """Latest eligible IEX trade and daily bar, not a consolidated market quote."""
    if not all(
        value and value.isascii() and value.isprintable() and " " not in value
        for value in (key_id, secret_key)
    ):
        raise ValueError("Supply explicit Alpaca API credentials.")

    async def read(symbol: str) -> StockQuote:
        symbol = _SYMBOL.validate_python(symbol)
        async with client() as http:
            http.headers.update(
                {"APCA-API-KEY-ID": key_id, "APCA-API-SECRET-KEY": secret_key}
            )
            result = await snapshot(
                http,
                f"https://data.alpaca.markets/v2/stocks/{symbol}/snapshot?feed=iex",
                None,
                limit=64 * 1024,
            )
        if result is None:
            raise ValueError("Missing snapshot.")
        data = json.loads(result[0])
        if data.get("symbol") != symbol:
            raise ValueError("Unexpected snapshot symbol.")
        trade, bar = data["latestTrade"], data.get("dailyBar") or {}
        return StockQuote(
            price=trade["p"],
            timestamp=trade["t"],
            open_price=bar.get("o"),
            open_timestamp=bar.get("t"),
        )

    return read
