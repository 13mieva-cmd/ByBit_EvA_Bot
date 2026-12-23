"""AMD State Machine, исполнение входов, безубыток, учёт PnL и Kill-Switch.

Публичный интерфейс для EVA-treiding.py / tg_bot.py:
  start, set_symbols, resync, on_kline, on_position, reconcile,
  radar, open_positions, stats, close_position, panic_close, pause, resume
"""
from __future__ import annotations

import asyncio
import html
import json
import logging
import os
from collections import deque
from dataclasses import asdict, dataclass, field, fields
from datetime import datetime, timezone
from enum import Enum
from typing import Awaitable, Callable, Optional

from bybit_client import INTERVAL_MS, BybitClient, Candle
from config import Config
from journal import TradeJournal

log = logging.getLogger("engine")

BTC = "BTCUSDT"
Notifier = Callable[[str, Optional[str]], Awaitable[None]]

class Phase(str, Enum):
    SEARCH_RANGE = "SEARCH_RANGE"
    RANGE_LOCKED = "RANGE_LOCKED"
    SWEEP_DETECTED = "SWEEP_DETECTED"
    IN_POSITION = "IN_POSITION"

@dataclass
class SymbolState:
    symbol: str
    phase: Phase = Phase.SEARCH_RANGE
    c15: deque = field(default_factory=lambda: deque(maxlen=64))
    c5: deque = field(default_factory=lambda: deque(maxlen=64))
    last_price: float = 0.0
    range_high: float = 0.0
    range_low: float = 0.0
    locked_at: int = 0
    side: str = ""
    extreme: float = 0.0
    sweep_count: int = 0
    vol_ratio: float = 0.0
    blocked_until: int = 0

    @property
    def width(self) -> float:
        return self.range_high - self.range_low

    def reset(self) -> None:
        self.phase = Phase.SEARCH_RANGE
        self.range_high = self.range_low = self.extreme = self.vol_ratio = 0.0
        self.locked_at = self.sweep_count = 0
        self.side = ""

@dataclass
class Position:
    symbol: str
    side: str          # Buy | Sell
    size: str
    entry: float
    sl: float
    tp: float
    grade: str
    opened_ms: int
    be_done: bool = False
    mark: float = 0.0
    upnl: float = 0.0
    tp1: float = 0.0
    tp1_qty: str = ""
    tp2_qty: str = ""
    tp1_done: bool = False
    init_size: str = ""
    init_sl: float = 0.0
    risk_usdt: float = 0.0
    range_low: float = 0.0
    range_high: float = 0.0
    extreme: float = 0.0
    vol_ratio: float = 0.0
    rr: float = 0.0
    mae_r: float = 0.0
    mfe_r: float = 0.0
    journal_id: int = 0

@dataclass
class DayStats:
    day: str = ""
    start_equity: float = 0.0
    trades: int = 0
    wins: int = 0
    losses: int = 0
    breakeven: int = 0
    pnl: float = 0.0
    loss_streak: int = 0
    halted: str = ""   # "" | streak | drawdown

@dataclass(frozen=True)
class Signal:
    symbol: str
    side: str
    grade: str
    range_high: float
    range_low: float
    extreme: float
    vol_ratio: float
    closed_ms: int

class AMDEngine:
    def __init__(self, cfg: Config, client: BybitClient, notify: Notifier):
        self.cfg = cfg
        self.client = client
        self.notify = notify
        self.states: dict[str, SymbolState] = {BTC: SymbolState(BTC)}
        self.watchlist: list[str] = []
        self.positions: dict[str, Position] = {}
        self.day = DayStats()
        self.paused = not cfg.autostart
        self.synced = False
        self._trade_lock = asyncio.Lock()
        self._be_inflight: set[str] = set()
        self._be_retry_at: dict[str, int] = {}
        self._tasks: set[asyncio.Task] = set()
        self._state_file = os.path.join(cfg.state_dir, "amd_state.json")
        self.journal = TradeJournal(cfg.state_dir)

    # ---------- служебное ----------

    def _spawn(self, coro: Awaitable) -> None:
        task = asyncio.ensure_future(coro)
        self._tasks.add(task)
        task.add_done_callback(self._task_done)

    def _task_done(self, task: asyncio.Task) -> None:
        self._tasks.discard(task)
        if not task.cancelled() and task.exception():
            log.error("Фоновая задача упала", exc_info=task.exception())

    async def drain(self, timeout: float = 15.0) -> None:
        if self._tasks:
            await asyncio.wait(set(self._tasks), timeout=timeout)

    async def _say(self, text: str, symbol: Optional[str] = None) -> None:
        try:
            await self.notify(text, symbol)
        except Exception as exc:
            log.warning("Уведомление не отправлено: %s", exc)

    def _save(self) -> None:
        data = {
            "paused": self.paused,
            "day": asdict(self.day),
            "positions": [asdict(p) for p in self.positions.values()],
        }
        tmp = self._state_file + ".tmp"
        try:
            os.makedirs(self.cfg.state_dir, exist_ok=True)
            with open(tmp, "w", encoding="utf-8") as fh:
                json.dump(data, fh)
            os.replace(tmp, self._state_file)
        except OSError as exc:
            log.error("Не удалось сохранить состояние: %s", exc)

    def _load(self) -> None:
        try:
            with open(self._state_file, encoding="utf-8") as fh:
                data = json.load(fh)
            self.paused = bool(data["paused"])
            day_fields = {item.name for item in fields(DayStats)}
            pos_fields = {item.name for item in fields(Position)}
            self.day = DayStats(**{k: v for k, v in data["day"].items() if k in day_fields})
            self.positions = {
                p["symbol"]: Position(**{k: v for k, v in p.items() if k in pos_fields})
                for p in data["positions"]
            }
        except FileNotFoundError:
            return
        except (OSError, ValueError, KeyError, TypeError) as exc:
            log.error("Файл состояния повреждён, старт на паузе: %s", exc)
            self.paused = True

    # ---------- запуск и подписки ----------

    async def start(self) -> None:
        self._load()
        await self._roll_day()
        last_exc: Optional[Exception] = None
        for attempt in range(1, 6):
            try:
                await self.reconcile()
                return
            except Exception as exc:
                last_exc = exc
                log.warning("Стартовая сверка %s/5 не удалась: %s", attempt, exc)
                await asyncio.sleep(min(2 * attempt, 8))
        log.error("Стартовая сверка не удалась, новые входы закрыты до успешной сверки: %s", last_exc)
        await self._say(
            "⚠️ Стартовая сверка позиций не удалась: "
            f"{html.escape(str(last_exc))[:400]}. Бот запущен, повтор будет автоматически."
        )

    @property
    def symbols(self) -> list[str]:
        return sorted(set(self.watchlist) | set(self.positions) | {BTC})

    def topics(self) -> list[str]:
        return [f"kline.{tf}.{s}" for s in self.symbols for tf in ("5", "15")]

    async def set_symbols(self, watchlist: list[str]) -> None:
        self.watchlist = list(watchlist)
        needed = set(self.symbols)
        for symbol in list(self.states):
            if symbol not in needed:
                del self.states[symbol]
        missing = []
        for symbol in needed:
            state = self.states.setdefault(symbol, SymbolState(symbol))
            if len(state.c5) <= self.cfg.volume_lookback or len(state.c15) < self.cfg.range_lookback:
                missing.append(symbol)
        await self._load_history(missing)

    async def resync(self) -> None:
        for state in self.states.values():
            if state.phase != Phase.IN_POSITION:
                state.reset()
            state.c5.clear()
            state.c15.clear()
        await self._load_history(list(self.states))
        await self.reconcile()

    async def _load_history(self, symbols: list[str]) -> None:
        limiter = asyncio.Semaphore(5)

        async def load(symbol: str) -> None:
            async with limiter:
                try:
                    c5 = await self.client.klines(symbol, "5", 60)
                    c15 = await self.client.klines(symbol, "15", 60)
                except Exception as exc:
                    log.warning("История %s не загружена: %s", symbol, exc)
                    return
            state = self.states.get(symbol)
            if state is None:
                return
            for buffer, candles in ((state.c5, c5), (state.c15, c15)):
                merged = {c.start: c for c in (*candles, *buffer)}
                buffer.clear()
                buffer.extend(merged[k] for k in sorted(merged))
            if state.c5:
                state.last_price = state.last_price or state.c5[-1].close

        await asyncio.gather(*(load(s) for s in symbols))

    # ---------- поток свечей ----------

    async def on_kline(self, symbol: str, interval: str, candle: Candle) -> None:
        state = self.states.get(symbol)
        if state is None:
            return
        state.last_price = candle.close

        position = self.positions.get(symbol)
        if position:
            self._update_excursions(position, candle.high, candle.low)
            self._check_breakeven(position, candle.close)

        if not candle.confirmed:
            return
        buffer = state.c5 if interval == "5" else state.c15
        if buffer and candle.start <= buffer[-1].start:
            return
        if buffer and candle.start - buffer[-1].start > INTERVAL_MS[interval]:
            buffer.clear()
            if state.phase != Phase.IN_POSITION:
                state.reset()
            self._spawn(self._load_history([symbol]))
        buffer.append(candle)

        if symbol not in self.watchlist or symbol in self.positions:
            return
        if interval == "15":
            self._process_15m(state, candle)
        else:
            await self._process_5m(state, candle)

    # ---------- 1. Accumulation ----------

    def _process_15m(self, state: SymbolState, candle: Candle) -> None:
        step = INTERVAL_MS["15"]
        closed_at = candle.start + step
        if state.phase in (Phase.RANGE_LOCKED, Phase.SWEEP_DETECTED):
            if state.phase == Phase.RANGE_LOCKED and closed_at - state.locked_at > self.cfg.range_ttl_candles * step:
                state.reset()
            return
        if state.phase != Phase.SEARCH_RANGE or closed_at < state.blocked_until:
            return
        window = list(state.c15)[-self.cfg.range_lookback:]
        if len(window) < self.cfg.range_lookback:
            return
        high = max(c.high for c in window)
        low = min(c.low for c in window)
        if low <= 0 or not self.cfg.range_min_pct <= (high - low) / low <= self.cfg.range_max_pct:
            return
        if not self._range_is_valid(window, high, low):
            return
        if not low < candle.close < high:
            return
        state.phase = Phase.RANGE_LOCKED
        state.range_high, state.range_low, state.locked_at = high, low, closed_at
        log.info("%s RANGE_LOCKED low=%s high=%s", state.symbol, low, high)

    def _range_is_valid(self, window: list[Candle], high: float, low: float) -> bool:
        width = high - low
        if width <= 0:
            return False
        tol = width * self.cfg.range_touch_tol
        high_touches = sum(1 for c in window if c.high >= high - tol)
        low_touches = sum(1 for c in window if c.low <= low + tol)
        if high_touches < self.cfg.range_min_touches or low_touches < self.cfg.range_min_touches:
            return False
        spanning = sum(1 for c in window if (c.high - c.low) >= width * 0.85)
        return spanning <= len(window) * 0.35

    # ---------- 2. Manipulation и 3. Distribution ----------

    async def _process_5m(self, state: SymbolState, candle: Candle) -> None:
        if state.phase not in (Phase.RANGE_LOCKED, Phase.SWEEP_DETECTED):
            return
        if candle.start < state.locked_at:
            return
        above = candle.high > state.range_high
        below = candle.low < state.range_low
        first_break = False

        if state.phase == Phase.RANGE_LOCKED:
            if not above and not below:
                return
            if above and below:
                self._abort_setup(state, candle, "пробиты обе границы")
                return
            state.phase = Phase.SWEEP_DETECTED
            state.side = "Sell" if above else "Buy"
            state.extreme = candle.high if above else candle.low
            state.sweep_count = 1
            first_break = True
        else:
            state.sweep_count += 1
            if (state.side == "Sell" and below) or (state.side == "Buy" and above):
                self._abort_setup(state, candle, "пробиты обе границы")
                return

        short = state.side == "Sell"
        pierced = above if short else below
        if pierced:
            state.extreme = max(state.extreme, candle.high) if short else min(state.extreme, candle.low)
            state.vol_ratio = max(state.vol_ratio, self._volume_ratio(state))

        depth = state.extreme - state.range_high if short else state.range_low - state.extreme
        if depth > self.cfg.sweep_max_depth * state.width:
            self._abort_setup(state, candle, "пробой слишком глубокий (истинный тренд)")
            return

        # Возврат в диапазон минимум на 10% ширины боковика + разворотная свеча
        deep_return = (
            candle.close <= state.range_high - state.width * 0.10 and candle.close < candle.open
            if short
            else candle.close >= state.range_low + state.width * 0.10 and candle.close > candle.open
        )

        if deep_return and state.range_low < candle.close < state.range_high:
            signal = Signal(
                symbol=state.symbol,
                side=state.side,
                grade="A" if state.vol_ratio > self.cfg.volume_spike_mult else "B",
                range_high=state.range_high,
                range_low=state.range_low,
                extreme=state.extreme,
                vol_ratio=state.vol_ratio,
                closed_ms=candle.start + INTERVAL_MS["5"],
            )
            state.reset()
            state.blocked_until = signal.closed_ms + max(self.cfg.reset_pause_candles, 3) * INTERVAL_MS["15"]
            if first_break:
                await self._say(self._sweep_text(signal.symbol, signal.side, signal.extreme))
            self._spawn(self._enter(signal))
            return

        if state.sweep_count >= self.cfg.sweep_timeout_candles:
            self._abort_setup(state, candle, "нет подтверждённого возврата в диапазон")
            return

        if first_break:
            await self._say(self._sweep_text(state.symbol, state.side, state.extreme))

    def _abort_setup(self, state: SymbolState, candle: Candle, reason: str) -> None:
        log.info("%s сброс: %s", state.symbol, reason)
        state.reset()
        closed_at = candle.start + INTERVAL_MS["5"]
        pause_candles = max(self.cfg.reset_pause_candles, 3)
        state.blocked_until = closed_at + pause_candles * INTERVAL_MS["15"]

    def _volume_ratio(self, state: SymbolState) -> float:
        candles = list(state.c5)
        previous = candles[-self.cfg.volume_lookback - 1:-1]
        if len(previous) < self.cfg.volume_lookback:
            return 0.0
        average = sum(c.volume for c in previous) / len(previous)
        return candles[-1].volume / average if average > 0 else 0.0

    @staticmethod
    def _sweep_text(symbol: str, side: str, extreme: float) -> str:
        direction = "вверх → ждём SHORT" if side == "Sell" else "вниз → ждём LONG"
        return f"⚡ <b>{symbol}</b>: вынос ликвидности {direction}\nЭкстремум: <code>{extreme}</code>"

    # ---------- фильтры ----------

    def _btc_change_15m(self) -> Optional[float]:
        state = self.states[BTC]
        cutoff = self.client.now_ms() - INTERVAL_MS["15"]
        step = INTERVAL_MS["5"]
        base = next((c for c in reversed(state.c5) if c.start + step <= cutoff), None)
        if base is None or cutoff - (base.start + step) > step or state.last_price <= 0:
            return None
        return (state.last_price - base.close) / base.close

    def _block_reason(self, signal: Signal, ticker: dict, tick_size: float) -> str:
        long = signal.side == "Buy"
        if signal.symbol != BTC:
            change = self._btc_change_15m()
            if change is None:
                return "нет свежих данных BTC"
            if (long and change < -self.cfg.btc_filter_pct) or (
                not long and change > self.cfg.btc_filter_pct
            ):
                return f"фильтр BTC: {change:+.2%} за 15 мин"

        rate, next_funding = ticker["funding_rate"], ticker["next_funding"]
        minutes = (next_funding - self.client.now_ms()) / 60_000
        against = rate > self.cfg.funding_block_rate if long else rate < -self.cfg.funding_block_rate
        if next_funding and against and minutes < self.cfg.funding_block_minutes:
            return f"фандинг {rate:+.3%} через {max(minutes, 0):.0f} мин"

        bid, ask = ticker["bid"], ticker["ask"]
        if bid <= 0 or ask <= 0:
            return "пустой стакан"
        max_spread = max(bid * self.cfg.max_spread_pct, tick_size * 2.5)
        if (ask - bid) > max_spread:
            return f"спред {(ask - bid) / bid:.3%}"
        return ""

    # ---------- вход ----------

    def _can_trade(self) -> bool:
        return self.synced and not self.paused and not self.day.halted

    async def _enter(self, signal: Signal) -> None:
        if not self._can_trade() or (signal.grade == "B" and not self.cfg.allow_grade_b):
            return
        async with self._trade_lock:
            try:
                await self._enter_locked(signal)
            except Exception as exc:
                log.exception("%s: ошибка входа", signal.symbol)
                await self._say(
                    f"⚠️ <b>{signal.symbol}</b>: ошибка входа: {html.escape(str(exc))}\n"
                    "Проверьте позиции на бирже."
                )

    async def _enter_locked(self, signal: Signal) -> None:
        cfg, symbol, long = self.cfg, signal.symbol, signal.side == "Buy"

        def skip(reason: str) -> None:
            log.info("%s вход пропущен: %s", symbol, reason)
            if cfg.notify_skips:
                self._spawn(self._say(
                    f"⏭ <b>{symbol}</b> (Grade {signal.grade}): вход пропущен — {html.escape(reason)}"
                ))

        await self._roll_day()
        await self._check_drawdown()
        if not self._can_trade():
            return skip("торговля остановлена")
        if self.client.now_ms() - signal.closed_ms > cfg.max_signal_age_sec * 1000:
            return skip("сигнал устарел")

        exchange = await self.client.positions()
        if any(p["symbol"] == symbol for p in exchange):
            return skip("позиция уже открыта")
        if len(exchange) >= cfg.max_open_positions:
            return skip("достигнут лимит позиций")
        same_side = sum(1 for p in exchange if p.get("side") == signal.side)
        if same_side >= cfg.max_same_side:
            return skip("лимит односторонних позиций")

        instrument = self.client.instruments.get(symbol)
        if instrument is None:
            return skip("нет параметров инструмента")
        await self.client.set_leverage(symbol)
        available = (await self.client.wallet())["available"]

        ticker = await self.client.ticker(symbol)
        reason = self._block_reason(signal, ticker, float(instrument.tick_size))
        if reason:
            return skip(reason)

        price = ticker["ask"] if long else ticker["bid"]
        if not signal.range_low < price < signal.range_high:
            return skip("цена уже вне диапазона")
        width = signal.range_high - signal.range_low
        progress = (price - signal.range_low) / width if long else (signal.range_high - price) / width
        if progress > cfg.entry_zone:
            return skip("цена уже ушла от выноса")

        # Буфер стопа: SL_BUFFER_PCT либо 15% ширины боковика
        range_width = signal.range_high - signal.range_low
        dyn_buffer = max(signal.extreme * cfg.sl_buffer_pct, range_width * 0.15)
        raw_sl = signal.extreme - dyn_buffer if long else signal.extreme + dyn_buffer
        sl = instrument.price(raw_sl, up=not long)
        tp = instrument.price(signal.range_high if long else signal.range_low, up=not long)
        tp1 = instrument.price(
            price + (float(tp) - price) * cfg.tp1_path if long
            else price - (price - float(tp)) * cfg.tp1_path,
            up=not long,
        )

        fee = price * cfg.taker_fee_roundtrip
        reward = (float(tp) - price if long else price - float(tp)) - fee
        risk = (price - float(sl) if long else float(sl) - price) + fee
        if risk <= 0 or reward <= 0 or reward / risk < cfg.min_rr:
            return skip(f"R:R {reward / risk if risk > 0 else 0:.2f} < {cfg.min_rr}")

        max_notional = min(cfg.trade_margin_usdt * cfg.leverage, available * cfg.leverage)
        risk_notional = (cfg.risk_usdt / risk) * price
        qty = instrument.qty(min(risk_notional, max_notional), price)
        if qty is None:
            return skip("объём ниже минимального")
        split = instrument.split_qty(qty, cfg.tp1_fraction)
        if split is None:
            return skip("объём слишком мал для тейка в 2 этапа")
        tp1_qty, tp2_qty = split
        if not (
            (long and float(sl) < price < float(tp1) < float(tp))
            or (not long and float(tp) < float(tp1) < price < float(sl))
        ):
            return skip("уровни TP1/TP2 некорректны после округления")
        required_margin = float(qty) * price / cfg.leverage
        if available < required_margin * 1.05:
            return skip(f"мало свободного баланса: {available:.2f}")
        if not self._can_trade():
            return skip("пауза во время проверки")

        opened_ms = self.client.now_ms()
        await self.client.market_order(symbol, signal.side, qty, sl)

        actual = None
        for _ in range(10):
            await asyncio.sleep(0.5)
            try:
                actual = next((p for p in await self.client.positions() if p["symbol"] == symbol), None)
            except Exception as exc:
                log.warning("%s: проверка позиции не удалась: %s", symbol, exc)
            if actual:
                break

        if actual is None:
            try:
                await self.client.close_position(symbol, signal.side, qty)
            except Exception as exc:
                log.warning("%s: аварийное закрытие не удалось: %s", symbol, exc)
            await self._say(
                f"🚨 <b>{symbol}</b>: вход отправлен, но позиция на бирже не подтверждена. "
                "Проверьте счёт вручную."
            )
            return

        if actual["sl"] <= 0:
            try:
                await self.client.set_trading_stop(symbol, sl=sl)
            except Exception as exc:
                await self.client.close_position(symbol, actual["side"], actual["size"])
                await self._say(
                    f"🚨 <b>{symbol}</b>: стоп не установлен, позиция закрывается. "
                    f"{html.escape(str(exc))}"
                )
                return

        try:
            await self._place_take_profits(symbol, actual["side"], tp1_qty, tp1, tp2_qty, tp)
        except Exception as exc:
            await self.client.cancel_all(symbol)
            await self.client.close_position(symbol, actual["side"], actual["size"])
            await self._say(
                f"🚨 <b>{symbol}</b>: тейки не выставлены, позиция закрывается. "
                f"{html.escape(str(exc))}"
            )
            return

        fill = actual["entry"] or price
        risk_usdt = abs(fill - float(sl)) * float(actual["size"])
        sweep_depth = (
            (signal.extreme - signal.range_high) / range_width
            if not long
            else (signal.range_low - signal.extreme) / range_width
        )
        position = Position(
            symbol=symbol,
            side=signal.side,
            size=actual["size"],
            entry=fill,
            sl=float(sl),
            tp=float(tp),
            grade=signal.grade,
            opened_ms=opened_ms,
            mark=price,
            tp1=float(tp1),
            tp1_qty=tp1_qty,
            tp2_qty=tp2_qty,
            init_size=actual["size"],
            init_sl=float(sl),
            risk_usdt=risk_usdt,
            range_low=signal.range_low,
            range_high=signal.range_high,
            extreme=signal.extreme,
            vol_ratio=signal.vol_ratio,
            rr=reward / risk,
        )
        position.journal_id = self.journal.open_trade({
            "opened_ms": opened_ms,
            "symbol": symbol,
            "side": signal.side,
            "grade": signal.grade,
            "range_low": signal.range_low,
            "range_high": signal.range_high,
            "range_width_pct": range_width / signal.range_low * 100,
            "extreme": signal.extreme,
            "sweep_depth": sweep_depth,
            "vol_ratio": signal.vol_ratio,
            "entry": fill,
            "sl": float(sl),
            "tp1": float(tp1),
            "tp2": float(tp),
            "qty": float(actual["size"]),
            "risk_usdt": risk_usdt,
            "rr": reward / risk,
        })
        self.positions[symbol] = position
        state = self.states.get(symbol)
        if state:
            state.phase = Phase.IN_POSITION
        self.day.trades += 1
        self._save()

        await self._say(
            f"✅ Открыт <b>{'LONG' if long else 'SHORT'} {symbol}</b> (Grade {signal.grade}, "
            f"объём ×{signal.vol_ratio:.1f})\n"
            f"Вход: <code>{position.entry}</code>\n"
            f"Объём: {float(position.size) * position.entry:.2f} USDT ({position.size})\n"
            f"Риск до стопа: {risk_usdt:.2f} USDT\n"
            f"SL: <code>{sl}</code>\n"
            f"TP1: <code>{tp1}</code> ({tp1_qty}) | TP2: <code>{tp}</code> ({tp2_qty})\n"
            f"R:R до TP2 (с комиссией): {reward / risk:.2f}",
            symbol,
        )

    async def _place_take_profits(
        self, symbol: str, side: str, tp1_qty: str, tp1: str, tp2_qty: str, tp2: str
    ) -> None:
        await self.client.place_reduce_limit(symbol, side, tp1_qty, tp1)
        await self.client.place_reduce_limit(symbol, side, tp2_qty, tp2)

    def _tp1_reached(self, position: Position, size: str) -> bool:
        if position.tp1_done or not position.init_size:
            return False
        remaining = float(size)
        if position.tp2_qty:
            return remaining <= float(position.tp2_qty) + 1e-12
        initial = float(position.init_size)
        return remaining <= initial * (1 - self.cfg.tp1_fraction) + 1e-12

    def _update_excursions(self, position: Position, high: float, low: float) -> None:
        stop = position.init_sl or position.sl
        risk_dist = abs(position.entry - stop)
        if risk_dist <= 0:
            return
        direction = 1 if position.side == "Buy" else -1
        favorable = high if direction > 0 else low
        adverse = low if direction > 0 else high
        position.mfe_r = max(position.mfe_r, (favorable - position.entry) * direction / risk_dist)
        position.mae_r = min(position.mae_r, (adverse - position.entry) * direction / risk_dist)
        if position.journal_id:
            self.journal.update_excursions(position.journal_id, position.mae_r, position.mfe_r)

    # ---------- безубыток ----------

    def _check_breakeven(self, position: Position, price: float) -> None:
        if position.be_done or position.symbol in self._be_inflight:
            return
        direction = 1 if position.side == "Buy" else -1
        distance = (position.tp - position.entry) * direction
        if position.tp <= 0 or position.sl <= 0 or distance <= 0:
            return
        if (price - position.entry) * direction < distance * self.cfg.be_trigger:
            return
        if self.client.now_ms() < self._be_retry_at.get(position.symbol, 0):
            return
        self._be_inflight.add(position.symbol)
        self._spawn(self._move_to_breakeven(position, price, direction))

    async def _move_to_breakeven(self, position: Position, price: float, direction: int) -> None:
        symbol = position.symbol
        try:
            instrument = self.client.instruments[symbol]
            target = position.entry * (1 + direction * self.cfg.be_offset_pct)
            stop = instrument.price(target, up=direction > 0)
            if not position.tp1_done and (price - float(stop)) * direction <= 0:
                return
            await self.client.set_trading_stop(symbol, sl=stop)
            position.sl, position.be_done = float(stop), True
            self._save()
            await self._say(f"🛡 <b>{symbol}</b>: стоп переведён в безубыток (<code>{stop}</code>)", symbol)
        except Exception as exc:
            self._be_retry_at[symbol] = self.client.now_ms() + 5000
            log.warning("%s: безубыток не выставлен: %s", symbol, exc)
        finally:
            self._be_inflight.discard(symbol)

    # ---------- синхронизация позиций ----------

    async def on_position(self, raw: dict) -> None:
        if raw.get("category", "linear") != "linear":
            return
        update = self.client.parse_position(raw)
        position = self.positions.get(update["symbol"])
        if position is None:
            return
        if float(update["size"]) <= 0:
            self._spawn(self.reconcile())
            return
        size_changed = update["size"] != position.size
        position.size = update["size"]
        position.sl = update["sl"] or position.sl
        if update["tp"]:
            position.tp = update["tp"]
        position.mark = update["mark"] or position.mark
        position.upnl = update["upnl"]
        if position.mark:
            self._update_excursions(position, position.mark, position.mark)
        if size_changed:
            self._spawn(self.reconcile())

    async def reconcile(self) -> None:
        async with self._trade_lock:
            exchange = {p["symbol"]: p for p in await self.client.positions()}
            closed = []
            for symbol, position in list(self.positions.items()):
                actual = exchange.get(symbol)
                if actual is None or actual["side"] != position.side:
                    if self.client.now_ms() - position.opened_ms < 10_000:
                        continue
                    closed.append(self.positions.pop(symbol))
                    state = self.states.get(symbol)
                    if state:
                        state.reset()
                        state.blocked_until = self.client.now_ms() + self.cfg.cooldown_minutes * 60_000
                    continue
                position.size = actual["size"]
                position.entry = actual["entry"] or position.entry
                if actual["sl"] > 0:
                    position.sl = actual["sl"]
                if actual["tp"] > 0:
                    position.tp = actual["tp"]
                position.mark, position.upnl = actual["mark"], actual["upnl"]
                if self._tp1_reached(position, actual["size"]):
                    position.tp1_done = True
                    self._spawn(self._after_tp1(position))
                elif position.tp1 > 0:
                    self._spawn(self._ensure_take_profits(position))

            if self.cfg.manage_external:
                for symbol, actual in exchange.items():
                    if symbol in self.positions:
                        continue
                    direction = 1 if actual["side"] == "Buy" else -1
                    protected = actual["sl"] > 0 and (actual["sl"] - actual["entry"]) * direction >= 0
                    self.positions[symbol] = Position(
                        symbol=symbol, side=actual["side"], size=actual["size"],
                        entry=actual["entry"], sl=actual["sl"], tp=actual["tp"], grade="—",
                        opened_ms=actual["created"] or self.client.now_ms(),
                        be_done=protected, mark=actual["mark"], upnl=actual["upnl"],
                    )
                    self.states.setdefault(symbol, SymbolState(symbol)).phase = Phase.IN_POSITION
                    log.info("%s: позиция принята на сопровождение", symbol)

            for symbol in self.positions:
                self.states.setdefault(symbol, SymbolState(symbol)).phase = Phase.IN_POSITION
            self._save()
            self.synced = True

        for position in closed:
            self._spawn(self._finalize(position))
        await self._roll_day()
        await self._check_drawdown()

    async def _ensure_take_profits(self, position: Position) -> None:
        if position.tp1 <= 0 or position.symbol not in self.positions:
            return
        try:
            orders = await self.client.open_orders(position.symbol)
        except Exception as exc:
            log.warning("%s: не удалось проверить тейки: %s", position.symbol, exc)
            return
        reduces = [
            order for order in orders
            if str(order.get("reduceOnly")).lower() in {"true", "1"}
            and str(order.get("orderType", "")).lower() == "limit"
        ]
        if reduces:
            return
        try:
            if position.tp1_done:
                await self.client.place_reduce_limit(
                    position.symbol, position.side, position.size, str(position.tp)
                )
            else:
                await self._place_take_profits(
                    position.symbol, position.side,
                    position.tp1_qty, str(position.tp1),
                    position.tp2_qty, str(position.tp),
                )
            log.info("%s: тейки восстановлены", position.symbol)
        except Exception as exc:
            log.warning("%s: тейки не восстановлены: %s", position.symbol, exc)

    async def _after_tp1(self, position: Position) -> None:
        await self._say(
            f"🎯 <b>{position.symbol}</b>: TP1 исполнен, остаток {position.size}. "
            f"Дальше цель <code>{position.tp}</code>",
            position.symbol,
        )
        if not position.be_done:
            direction = 1 if position.side == "Buy" else -1
            price = position.mark or position.entry
            await self._move_to_breakeven(position, price, direction)
        self._save()

    async def _finalize(self, position: Position) -> None:
        records: list[dict] = []
        for attempt in range(8):
            await asyncio.sleep(1 + attempt)
            try:
                records = await self.client.closed_pnl(position.symbol, position.opened_ms - 5000)
            except Exception as exc:
                log.warning("%s: closed-pnl недоступен: %s", position.symbol, exc)
                continue
            closed_size = sum(float(r.get("closedSize") or 0) for r in records)
            target = float(position.init_size or position.size)
            if closed_size >= target * 0.999:
                break
        if not records:
            await self._say(f"ℹ️ <b>{position.symbol}</b> закрыта, PnL получить не удалось")
            return

        pnl = sum(float(r.get("closedPnl") or 0) for r in records)
        await self._roll_day()
        self.day.pnl += pnl
        tiny = float(position.size) * position.entry * 0.001
        if position.be_done and abs(pnl) <= tiny:
            self.day.breakeven += 1
            icon, reason = "⚪", "breakeven"
        elif pnl > 0:
            self.day.wins += 1
            self.day.loss_streak = 0
            icon, reason = "🟢", "win"
        else:
            self.day.losses += 1
            self.day.loss_streak += 1
            icon, reason = "🔴", "loss"
        r_multiple = pnl / position.risk_usdt if position.risk_usdt > 0 else None
        self.journal.close_trade(
            position.journal_id,
            closed_ms=self.client.now_ms(),
            pnl=pnl,
            r_multiple=r_multiple,
            mae_r=position.mae_r,
            mfe_r=position.mfe_r,
            reason=reason,
        )
        self._save()
        r_text = f" | {r_multiple:+.2f}R" if r_multiple is not None else ""
        await self._say(
            f"{icon} <b>{position.symbol}</b> закрыта. PnL: <b>{pnl:+.2f} USDT</b>{r_text}"
        )

        if self.day.loss_streak >= self.cfg.max_consecutive_losses and not self.day.halted:
            await self._halt("streak", f"{self.day.loss_streak} убыточных сделки подряд")
        await self._check_drawdown()

    # ---------- Daily Kill-Switch ----------

    async def _roll_day(self) -> None:
        today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        if self.day.day == today:
            return
        equity = (await self.client.wallet())["equity"]
        if self.day.day == today:
            return
        streak_halt = self.day.halted == "streak"
        self.day = DayStats(
            day=today,
            start_equity=equity,
            loss_streak=self.day.loss_streak if streak_halt else 0,
            halted="streak" if streak_halt else "",
        )
        self._save()

    async def _check_drawdown(self) -> None:
        if self.day.halted == "drawdown" or self.day.start_equity <= 0:
            return
        equity = (await self.client.wallet())["equity"]
        drawdown = (self.day.start_equity - equity) / self.day.start_equity * 100
        if drawdown >= self.cfg.max_daily_loss_pct:
            await self._halt("drawdown", f"дневная просадка {drawdown:.2f}%")

    async def _halt(self, kind: str, reason: str) -> None:
        self.day.halted = kind
        self._save()
        await self._say(f"🛑 <b>Kill-Switch</b>: {reason}. Новые входы остановлены.")

    # ---------- управление из Telegram ----------

    def pause(self) -> None:
        self.paused = True
        self._save()

    def resume(self) -> str:
        if self.day.halted == "drawdown":
            return "Достигнут дневной лимит убытка: входы заблокированы до 00:00 UTC."
        self.paused = False
        self.day.halted, self.day.loss_streak = "", 0
        self._save()
        return "Торговля включена."

    def radar(self) -> list[dict]:
        rows = [
            {
                "symbol": s.symbol, "phase": s.phase.value, "side": s.side,
                "low": s.range_low, "high": s.range_high, "price": s.last_price,
                "candles": s.sweep_count,
            }
            for s in self.states.values()
            if s.symbol in self.watchlist and s.phase in (Phase.RANGE_LOCKED, Phase.SWEEP_DETECTED)
        ]
        return sorted(rows, key=lambda r: (r["phase"] != Phase.SWEEP_DETECTED.value, r["symbol"]))

    async def open_positions(self) -> list[dict]:
        await self.reconcile()
        return [asdict(p) for p in self.positions.values()]

    async def stats(self) -> dict:
        await self._roll_day()
        wallet = await self.client.wallet()
        decided = self.day.wins + self.day.losses
        journal = self.journal.summary()
        return {
            **wallet,
            "trades": self.day.trades,
            "wins": self.day.wins,
            "losses": self.day.losses,
            "breakeven": self.day.breakeven,
            "winrate": self.day.wins / decided * 100 if decided else 0.0,
            "pnl": self.day.pnl,
            "paused": self.paused,
            "halted": self.day.halted,
            "journal_closed": journal["closed"],
            "journal_pnl": journal["pnl"],
            "journal_avg_r": journal["avg_r"],
        }

    async def close_position(self, symbol: str) -> bool:
        async with self._trade_lock:
            actual = next((p for p in await self.client.positions() if p["symbol"] == symbol), None)
            if actual is None:
                return False
            await self.client.cancel_all(symbol)
            await self.client.close_position(symbol, actual["side"], actual["size"])
        self._spawn(self.reconcile())
        return True

    async def panic_close(self) -> tuple[int, list[str]]:
        self.pause()
        sent, errors = 0, []
        async with self._trade_lock:
            for p in await self.client.positions():
                try:
                    await self.client.cancel_all(p["symbol"])
                    await self.client.close_position(p["symbol"], p["side"], p["size"])
                    sent += 1
                except Exception as exc:
                    log.error("PANIC %s: %s", p["symbol"], exc)
                    errors.append(f"{p['symbol']}: {exc}")
        self._spawn(self.reconcile())
        return sent, errors
