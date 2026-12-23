"""Асинхронная обёртка над Bybit API V5 (REST + WebSocket) для USDT-перпетуалов."""
from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import time
import uuid
from dataclasses import dataclass
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal
from typing import Any, Awaitable, Callable, Iterable, Optional
from urllib.parse import urlencode

import aiohttp
from yarl import URL

from config import Config

log = logging.getLogger("bybit")

RECV_WINDOW = "10000"
INTERVAL_MS = {"5": 300_000, "15": 900_000}


class BybitAPIError(RuntimeError):
    def __init__(self, code: int, message: str, path: str):
        super().__init__(f"Bybit {path}: [{code}] {message}")
        self.code = code
        self.message = message


@dataclass(frozen=True)
class Candle:
    start: int
    open: float
    high: float
    low: float
    close: float
    volume: float
    confirmed: bool


@dataclass(frozen=True)
class Instrument:
    symbol: str
    base_coin: str
    tick_size: Decimal
    qty_step: Decimal
    min_qty: Decimal
    max_market_qty: Decimal
    min_notional: Decimal
    max_leverage: float

    @staticmethod
    def _quantize(value: float, step: Decimal, rounding: str) -> Decimal:
        units = (Decimal(str(value)) / step).to_integral_value(rounding=rounding)
        return units * step

    def price(self, value: float, up: bool) -> str:
        result = self._quantize(value, self.tick_size, ROUND_CEILING if up else ROUND_FLOOR)
        return format(result.normalize(), "f")

    def qty(self, notional: float, price: float) -> Optional[str]:
        """Количество под заданный объём (округление вниз) или None, если ниже минимума."""
        qty = self._quantize(notional / price, self.qty_step, ROUND_FLOOR)
        if self.max_market_qty > 0:
            qty = min(qty, self.max_market_qty)
        if qty < self.min_qty or qty * Decimal(str(price)) < self.min_notional:
            return None
        return format(qty.normalize(), "f")

    def split_qty(self, qty: str, fraction: float) -> Optional[tuple[str, str]]:
        """Делит объём на две части по шагу лота. None — если доля меньше минимума."""
        total = Decimal(qty)
        first = self._quantize(float(total * Decimal(str(fraction))), self.qty_step, ROUND_FLOOR)
        second = total - first
        if first < self.min_qty or second < self.min_qty:
            return None
        return format(first.normalize(), "f"), format(second.normalize(), "f")


class BybitClient:
    def __init__(self, cfg: Config):
        self.cfg = cfg
        self._session: Optional[aiohttp.ClientSession] = None
        self._time_offset = 0
        self.instruments: dict[str, Instrument] = {}

    # ---------- соединение и подпись ----------

    async def open(self) -> None:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=15))
        await self.sync_time()

    async def close(self) -> None:
        if self._session and not self._session.closed:
            await self._session.close()

    @property
    def session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            raise RuntimeError("BybitClient не открыт: вызовите open()")
        return self._session

    def now_ms(self) -> int:
        return int(time.time() * 1000) + self._time_offset

    def _sign(self, payload: str) -> str:
        return hmac.new(self.cfg.api_secret.encode(), payload.encode(), hashlib.sha256).hexdigest()

    async def sync_time(self) -> None:
        before = int(time.time() * 1000)
        data = await self._request("GET", "/v5/market/time", auth=False)
        after = int(time.time() * 1000)
        self._time_offset = int(data["timeNano"]) // 1_000_000 - (before + after) // 2

    async def _request(
        self,
        method: str,
        path: str,
        params: Optional[dict] = None,
        auth: bool = True,
        retries: int = 5,
    ) -> dict:
        params = params or {}
        last_error: Exception = RuntimeError("запрос не выполнен")

        for attempt in range(1, retries + 1):
            url = self.cfg.rest_url + path
            headers = {"Content-Type": "application/json"}
            body = None
            if method == "GET":
                payload = urlencode(params)
                if payload:
                    url += "?" + payload
            else:
                payload = body = json.dumps(params, separators=(",", ":"))

            if auth:
                ts = str(self.now_ms())
                headers.update({
                    "X-BAPI-API-KEY": self.cfg.api_key,
                    "X-BAPI-TIMESTAMP": ts,
                    "X-BAPI-RECV-WINDOW": RECV_WINDOW,
                    "X-BAPI-SIGN": self._sign(ts + self.cfg.api_key + RECV_WINDOW + payload),
                })

            try:
                async with self.session.request(
                    method, URL(url, encoded=True), headers=headers, data=body
                ) as resp:
                    if resp.status == 403:
                        raise BybitAPIError(
                            403, "Доступ запрещён: IP из ограниченного региона или лимит запросов", path
                        )
                    if resp.status >= 500 or resp.status == 429:
                        raise aiohttp.ClientError(f"HTTP {resp.status}")
                    data = await resp.json(content_type=None)

                code = int(data.get("retCode", -1))
                if code == 0:
                    return data.get("result") or {}
                error = BybitAPIError(code, str(data.get("retMsg")), path)
                if code == 10002 and path != "/v5/market/time":
                    await self.sync_time()
                elif code not in (10006, 10016):
                    raise error
                last_error = error
            except (aiohttp.ClientError, asyncio.TimeoutError, json.JSONDecodeError) as exc:
                last_error = exc

            if attempt < retries:
                log.warning("Повтор %s %s (%s/%s): %s", method, path, attempt, retries, last_error)
                delay = 1.0 if getattr(last_error, "code", None) == 10016 else 0.5
                await asyncio.sleep(delay * 2 ** (attempt - 1))

        raise last_error

    async def _set(self, path: str, params: dict, ignore: tuple) -> None:
        """POST-настройка: коды «уже установлено» не считаются ошибкой."""
        try:
            await self._request("POST", path, params)
        except BybitAPIError as exc:
            if exc.code not in ignore:
                raise

    # ---------- рыночные данные ----------

    async def load_instruments(self) -> None:
        found: dict[str, Instrument] = {}
        cursor = ""
        while True:
            params = {"category": "linear", "limit": 1000}
            if cursor:
                params["cursor"] = cursor
            result = await self._request("GET", "/v5/market/instruments-info", params, auth=False)
            for item in result.get("list", []):
                if (
                    item.get("status") != "Trading"
                    or item.get("quoteCoin") != "USDT"
                    or item.get("contractType") != "LinearPerpetual"
                    or item.get("symbolType") in ("stock", "commodity", "xstocks")
                ):
                    continue
                lot, price = item["lotSizeFilter"], item["priceFilter"]
                found[item["symbol"]] = Instrument(
                    symbol=item["symbol"],
                    base_coin=item["baseCoin"],
                    tick_size=Decimal(price["tickSize"]),
                    qty_step=Decimal(lot["qtyStep"]),
                    min_qty=Decimal(lot["minOrderQty"]),
                    max_market_qty=Decimal(lot.get("maxMktOrderQty") or "0"),
                    min_notional=Decimal(lot.get("minNotionalValue") or "0"),
                    max_leverage=float(item["leverageFilter"]["maxLeverage"]),
                )
            cursor = result.get("nextPageCursor") or ""
            if not cursor:
                break
        if not found:
            raise RuntimeError("Bybit вернул пустой список инструментов")
        self.instruments = found

    async def top_symbols(self, count: int) -> list[str]:
        await self.load_instruments()
        result = await self._request("GET", "/v5/market/tickers", {"category": "linear"}, auth=False)
        non_crypto = {"TQQQ", "SQQQ", "SPY", "QQQ", "NVDA", "TSLA", "AAPL", "MSTR", "COIN"}
        ranked = []
        for item in result.get("list", []):
            instrument = self.instruments.get(item.get("symbol", ""))
            if (
                instrument is None
                or instrument.base_coin in self.cfg.excluded_coins
                or instrument.base_coin in non_crypto
            ):
                continue
            if instrument.max_leverage < self.cfg.leverage:
                continue
            ranked.append((float(item.get("turnover24h") or 0), instrument.symbol))
        ranked.sort(reverse=True)
        return [symbol for _, symbol in ranked[:count]]

    async def ticker(self, symbol: str) -> dict:
        result = await self._request(
            "GET", "/v5/market/tickers", {"category": "linear", "symbol": symbol}, auth=False
        )
        item = result["list"][0]
        return {
            "bid": float(item.get("bid1Price") or 0),
            "ask": float(item.get("ask1Price") or 0),
            "last": float(item.get("lastPrice") or 0),
            "funding_rate": float(item.get("fundingRate") or 0),
            "next_funding": int(item.get("nextFundingTime") or 0),
        }

    async def klines(self, symbol: str, interval: str, limit: int) -> list[Candle]:
        """Только закрытые свечи, от старых к новым."""
        result = await self._request(
            "GET",
            "/v5/market/kline",
            {"category": "linear", "symbol": symbol, "interval": interval, "limit": limit + 1},
            auth=False,
        )
        now, step = self.now_ms(), INTERVAL_MS[interval]
        candles = [
            Candle(int(r[0]), float(r[1]), float(r[2]), float(r[3]), float(r[4]), float(r[5]), True)
            for r in result.get("list", [])
            if int(r[0]) + step <= now
        ]
        candles.sort(key=lambda c: c.start)
        return candles[-limit:]

    # ---------- аккаунт и позиции ----------

    async def prepare_account(self) -> None:
        """Cross Margin на уровне UTA и One-Way Mode. Без этого бот не стартует."""
        try:
            await self._request(
                "POST", "/v5/account/set-margin-mode", {"setMarginMode": "REGULAR_MARGIN"}
            )
        except BybitAPIError as exc:
            log.warning("set-margin-mode: %s", exc)
        info = await self._request("GET", "/v5/account/info")
        if info.get("marginMode") != "REGULAR_MARGIN":
            raise RuntimeError(
                f"Режим маржи {info.get('marginMode')}: переключите аккаунт на Cross Margin вручную"
            )
        try:
            await self._set(
                "/v5/position/switch-mode",
                {"category": "linear", "coin": "USDT", "mode": 0},
                ignore=(110025,),
            )
        except BybitAPIError as exc:
            try:
                positions = await self.positions()
            except Exception as pos_exc:
                log.warning("switch-mode: %s; позиции проверить не удалось: %s", exc, pos_exc)
                return
            if any(p["position_idx"] != 0 for p in positions):
                raise RuntimeError("Есть позиции в Hedge Mode: закройте их и включите One-Way") from exc
            log.warning("switch-mode: %s", exc)

    async def set_leverage(self, symbol: str) -> None:
        value = str(self.cfg.leverage)
        await self._set(
            "/v5/position/set-leverage",
            {"category": "linear", "symbol": symbol, "buyLeverage": value, "sellLeverage": value},
            ignore=(110043,),
        )

    async def positions(self) -> list[dict]:
        out: list[dict] = []
        cursor = ""
        while True:
            params = {"category": "linear", "settleCoin": "USDT", "limit": 200}
            if cursor:
                params["cursor"] = cursor
            result = await self._request("GET", "/v5/position/list", params)
            out.extend(
                self.parse_position(p) for p in result.get("list", []) if float(p.get("size") or 0) > 0
            )
            cursor = result.get("nextPageCursor") or ""
            if not cursor:
                return out

    @staticmethod
    def parse_position(p: dict) -> dict:
        return {
            "symbol": p["symbol"],
            "side": p.get("side", ""),
            "size": p.get("size") or "0",
            "entry": float(p.get("avgPrice") or p.get("entryPrice") or 0),
            "mark": float(p.get("markPrice") or 0),
            "upnl": float(p.get("unrealisedPnl") or 0),
            "sl": float(p.get("stopLoss") or 0),
            "tp": float(p.get("takeProfit") or 0),
            "position_idx": int(p.get("positionIdx") or 0),
            "created": int(p.get("createdTime") or 0),
        }

    async def wallet(self) -> dict:
        result = await self._request("GET", "/v5/account/wallet-balance", {"accountType": "UNIFIED"})
        account = result["list"][0]
        usdt = next((c for c in account.get("coin", []) if c.get("coin") == "USDT"), {})
        return {
            "equity": float(account.get("totalEquity") or 0),
            "available": float(account.get("totalAvailableBalance") or 0),
            "usdt": float(usdt.get("walletBalance") or 0),
        }

    async def closed_pnl(self, symbol: str, start_ms: int) -> list[dict]:
        result = await self._request(
            "GET",
            "/v5/position/closed-pnl",
            {"category": "linear", "symbol": symbol, "startTime": start_ms, "limit": 100},
        )
        return result.get("list", [])

    # ---------- ордера ----------

    async def market_order(
        self, symbol: str, side: str, qty: str, sl: str, tp: Optional[str] = None
    ) -> str:
        """Маркет-вход со стопом. TP можно не ставить: его выставят отдельными лимитами."""
        link_id = "amd-" + uuid.uuid4().hex[:24]
        params = {
            "category": "linear",
            "symbol": symbol,
            "side": side,
            "orderType": "Market",
            "qty": qty,
            "positionIdx": 0,
            "stopLoss": sl,
            "tpslMode": "Full",
            "slTriggerBy": "LastPrice",
            "orderLinkId": link_id,
        }
        if tp:
            params["takeProfit"] = tp
            params["tpTriggerBy"] = "LastPrice"
        try:
            await self._request("POST", "/v5/order/create", params)
        except BybitAPIError as exc:
            if exc.code != 110072:
                raise
        return link_id

    async def place_reduce_limit(self, symbol: str, side: str, qty: str, price: str) -> str:
        """Лимит на сокращение позиции. side — сторона открытой позиции."""
        link_id = "amd-tp-" + uuid.uuid4().hex[:22]
        try:
            await self._request("POST", "/v5/order/create", {
                "category": "linear",
                "symbol": symbol,
                "side": "Sell" if side == "Buy" else "Buy",
                "orderType": "Limit",
                "qty": qty,
                "price": price,
                "timeInForce": "GTC",
                "positionIdx": 0,
                "reduceOnly": True,
                "orderLinkId": link_id,
            })
        except BybitAPIError as exc:
            if exc.code != 110072:
                raise
        return link_id

    async def cancel_all(self, symbol: str) -> None:
        try:
            await self._request(
                "POST", "/v5/order/cancel-all", {"category": "linear", "symbol": symbol}
            )
        except BybitAPIError as exc:
            if exc.code not in (110001, 110008, 110010):
                raise

    async def open_orders(self, symbol: str) -> list[dict]:
        result = await self._request(
            "GET",
            "/v5/order/realtime",
            {"category": "linear", "symbol": symbol, "openOnly": 0, "limit": 50},
        )
        return result.get("list", [])

    async def close_position(self, symbol: str, side: str, size: str) -> None:
        """Закрытие reduceOnly-маркетом. side — сторона открытой позиции."""
        link_id = "amd-x-" + uuid.uuid4().hex[:24]
        try:
            await self._request("POST", "/v5/order/create", {
                "category": "linear",
                "symbol": symbol,
                "side": "Sell" if side == "Buy" else "Buy",
                "orderType": "Market",
                "qty": size,
                "positionIdx": 0,
                "reduceOnly": True,
                "orderLinkId": link_id,
            })
        except BybitAPIError as exc:
            if exc.code not in (110072, 110017):
                raise

    async def set_trading_stop(
        self, symbol: str, sl: Optional[str] = None, tp: Optional[str] = None
    ) -> None:
        params: dict[str, Any] = {
            "category": "linear", "symbol": symbol, "positionIdx": 0, "tpslMode": "Full",
        }
        if sl:
            params["stopLoss"] = sl
        if tp:
            params["takeProfit"] = tp
        await self._set("/v5/position/trading-stop", params, ignore=(34040, 34036))


class BybitWebSocket:
    """WebSocket с heartbeat, автопереподключением и динамической подпиской."""

    def __init__(
        self,
        url: str,
        on_message: Callable[[dict], Awaitable[None]],
        client: BybitClient,
        private: bool = False,
        on_reconnect: Optional[Callable[[], Awaitable[None]]] = None,
    ):
        self.url = url
        self.client = client
        self.private = private
        self.on_message = on_message
        self.on_reconnect = on_reconnect
        self.topics: set[str] = set()
        self._ws: Optional[aiohttp.ClientWebSocketResponse] = None
        self._stopped = asyncio.Event()
        self._connections = 0
        self._tasks: set[asyncio.Task] = set()
        self.name = "private" if private else "public"

    async def _send(self, op: str, args: Iterable[str]) -> None:
        args = list(args)
        if self._ws is None or self._ws.closed:
            return
        for i in range(0, len(args), 10):
            await self._ws.send_json({"op": op, "args": args[i:i + 10]})

    async def set_topics(self, topics: Iterable[str]) -> None:
        new = set(topics)
        removed, added = self.topics - new, new - self.topics
        self.topics = new
        try:
            await self._send("unsubscribe", sorted(removed))
            await self._send("subscribe", sorted(added))
        except (ConnectionError, aiohttp.ClientError) as exc:
            log.warning("ws %s: подписка отложена до переподключения: %s", self.name, exc)

    async def _ping(self) -> None:
        while self._ws is not None and not self._ws.closed:
            await asyncio.sleep(20)
            try:
                await self._ws.send_json({"op": "ping"})
            except (ConnectionError, aiohttp.ClientError):
                return

    async def _connect_once(self) -> None:
        async with self.client.session.ws_connect(self.url, autoping=True) as ws:
            self._ws = ws
            if self.private:
                expires = self.client.now_ms() + 10_000
                signature = self.client._sign(f"GET/realtime{expires}")
                await ws.send_json({"op": "auth", "args": [self.client.cfg.api_key, expires, signature]})
                reply = await ws.receive_json(timeout=10)
                if not reply.get("success"):
                    raise ConnectionError(f"Ошибка авторизации WebSocket: {reply.get('ret_msg')}")
            await self._send("subscribe", sorted(self.topics))
            log.info("ws %s подключён, топиков: %s", self.name, len(self.topics))

            self._connections += 1
            if self._connections > 1 and self.on_reconnect:
                self._spawn(self.on_reconnect())

            ping = asyncio.create_task(self._ping())
            try:
                while not self._stopped.is_set():
                    message = await ws.receive(timeout=45)
                    if message.type != aiohttp.WSMsgType.TEXT:
                        raise ConnectionError(f"соединение закрыто ({message.type.name})")
                    data = json.loads(message.data)
                    if data.get("success") is False:
                        log.error("ws %s: %s", self.name, data.get("ret_msg"))
                    if "topic" in data:
                        try:
                            await self.on_message(data)
                        except Exception:
                            log.exception("ws %s: ошибка обработчика", self.name)
            finally:
                ping.cancel()
                self._ws = None

    def _spawn(self, coro: Awaitable[None]) -> None:
        task = asyncio.ensure_future(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def run(self) -> None:
        delay = 1.0
        while not self._stopped.is_set():
            started = time.monotonic()
            try:
                await self._connect_once()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.warning("ws %s: обрыв: %s", self.name, exc or type(exc).__name__)
            if time.monotonic() - started > 60:
                delay = 1.0
            if not self._stopped.is_set():
                await asyncio.sleep(delay)
                delay = min(delay * 2, 30.0)

    async def stop(self) -> None:
        self._stopped.set()
        if self._ws is not None and not self._ws.closed:
            await self._ws.close()


def parse_kline_message(message: dict) -> tuple[str, str, list[Candle]]:
    """topic вида kline.5.BTCUSDT -> (symbol, interval, свечи)."""
    _, interval, symbol = message["topic"].split(".", 2)
    candles = [
        Candle(
            int(k["start"]), float(k["open"]), float(k["high"]), float(k["low"]),
            float(k["close"]), float(k["volume"]), bool(k["confirm"]),
        )
        for k in message.get("data", [])
    ]
    return symbol, interval, candles
