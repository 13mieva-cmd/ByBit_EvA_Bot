"""Главный оркестратор: WS-потоки, детектор аномалий, ордера, позиции, Kill-Switch, Telegram."""
import asyncio
import uuid
import math
import hashlib
import hmac
import html
import json
import logging
import os
import sys
import time
from collections import deque
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import websockets

import backtest
import config
from bybit_api import BybitClient, BybitError
from chart_builder import build_chart
from context_analyzer import analyze, fp
from orderbook_tracker import OrderBook, exec_check
from telegram_api import MAIN_KEYBOARD, Telegram

log = logging.getLogger("scanner")

STABLES = {"USDC", "USDE", "FDUSD", "TUSD", "DAI", "USDD", "USDP", "PYUSD", "BUSD", "USD1", "USDG", "RLUSD"}
DEAD = ("Cancelled", "Rejected", "Deactivated", "PartiallyFilledCanceled")


def utc_day():
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


def money(x):
    return f"{x:+.2f}"


def usd(x):
    return f"{x/1e6:.1f}M" if abs(x) >= 1e6 else f"{x/1e3:.0f}k" if abs(x) >= 1e3 else f"{x:.0f}"


def funding_quiet(ts):
    s = ts % 86400
    return any(abs(s - h * 3600) <= config.FUNDING_QUIET_SEC for h in (0, 8, 16, 24))


MSK = timezone(timedelta(hours=config.LOCAL_TZ_HOURS))
UNSET = object()   # «не менять» для кнопок карточки (None означает «убрать кнопки»)


def hms():
    return datetime.now(MSK).strftime("%H:%M:%S")


def esc(s):
    return html.escape(str(s), quote=False)


class Card:
    """Карточка сигнала в Telegram: статичные блоки 1–3, блок 4 «Решение бота» и живой журнал событий.
    Лимит подписи к фото — 1024 символа, поэтому подробная карточка — текстовое сообщение под графиком
    (до 4096 символов); редактируется editMessageText."""

    def __init__(self, res, sid):
        self.res, self.sid, self.symbol, self.ts = res, sid, res["symbol"], res["ts"]
        self.body, self.decision = "", ""
        self.journal = []
        self.markup = UNSET
        self.chat_id, self.msg_id = config.TG_CHAT_ID, None
        self.done = False
        self.lock = asyncio.Lock()

    def render(self):
        parts = [self.body]
        if self.decision:
            parts.append(self.decision)
        if self.journal:
            parts.append(f"📜 <b>Журнал сделки</b> <i>(время Минск, UTC+{config.LOCAL_TZ_HOURS})</i>\n"
                         + "\n".join(self.journal[-14:]))
        return "\n\n".join(parts)[:4000]


class Flow:
    """Потоки сделок по монете: 5-минутный буфер (по секундам), 4-секундное окно и счётчик принтов (TPS)."""
    __slots__ = ("d300", "d4", "d3", "sum300", "cnt300", "buy4", "sell4", "last", "since", "received")

    def __init__(self):
        self.reset()

    def reset(self):
        self.d300, self.d4, self.d3 = deque(), deque(), deque()
        self.sum300 = self.buy4 = self.sell4 = 0.0
        self.cnt300 = 0
        self.last = 0.0
        self.received = 0.0
        self.since = time.time()

    def add(self, t, price, notional, is_buy):
        sec = int(t)
        if self.d300 and self.d300[-1][0] == sec:
            self.d300[-1][1] += notional
            self.d300[-1][2] += 1
        else:
            self.d300.append([sec, notional, 1])
        self.sum300 += notional
        self.cnt300 += 1
        self.d3.append(t)
        self.d4.append((t, price, notional, is_buy))
        if is_buy:
            self.buy4 += notional
        else:
            self.sell4 += notional
        self.last = price

    def trim(self, now):
        d = self.d300
        lim = int(now) - config.BASE_WINDOW_SEC
        while d and d[0][0] < lim:
            e = d.popleft()
            self.sum300 -= e[1]
            self.cnt300 -= e[2]
        d3 = self.d3
        while d3 and d3[0] < now - config.TPS_WINDOW:
            d3.popleft()
        d4 = self.d4
        while d4 and d4[0][0] < now - config.WINDOW_SEC:
            _, _, n, b = d4.popleft()
            if b:
                self.buy4 -= n
            else:
                self.sell4 -= n
        if not d4:
            self.buy4 = self.sell4 = 0.0
        if not d:
            self.sum300, self.cnt300 = 0.0, 0

    def tps_stats(self):
        """(принтов/сек за 3с, средний принтов/сек за 5 мин без последних 3с, ускорение x)."""
        c3 = len(self.d3)
        avg = max((self.cnt300 - c3) / (config.BASE_WINDOW_SEC - config.TPS_WINDOW), config.TPS_AVG_FLOOR)
        t3 = c3 / config.TPS_WINDOW
        return t3, avg, t3 / avg


class Pending:
    def __init__(self, res, order_id, qty, auto, sig_price):
        self.res, self.symbol, self.side = res, res["symbol"], res["side"]
        self.order_id, self.qty, self.auto, self.sig_price = order_id, qty, auto, sig_price
        self.status, self.cum_qty, self.avg_price = "New", 0.0, 0.0
        self.cancel_requested, self.cancel_reason = False, ""
        self.created = time.time()
        self.task = None
        self.card, self.market = None, False


class Bot:
    def __init__(self):
        self.mode = config.MODE
        self.armed = self.mode == "DEMO"
        self.session_id = uuid.uuid4().hex[:12]
        self.started = time.time()
        self.last_tickers = 0
        self.control_generation = 0
        self.exiting = set()
        self.storage_ok = True
        self.audit_problem = "ожидание сверки"
        self.entry_lock = asyncio.Lock()
        self.closing = set()
        self.api = BybitClient(self.mode)
        self.tg = Telegram(config.TG_TOKEN, config.TG_CHAT_ID)
        self.state = self.load_state()
        self.flows, self.tickers, self.symbols = {}, {}, []
        self.btc_hist = deque()
        self.btc_local = 0.0
        self.symbol_state, self.inflight = {}, set()   # symbol_state[sym] = {phase: idle|signal|pending|open, until: ts}
        self.books = {}   # orderbook.50 по монетам
        self.pending, self.cards, self.active = {}, {}, {}   # active[sym] = Card монеты в работе
        self.private_task = None
        self.private_ok = False
        self.private_authenticated = False
        self.public_up = 0
        self.shards = 0
        self.streams = {}
        self.bt_running = False
        self._bg = set()

    # ---------- состояние ----------
    @property
    def positions(self):
        return self.state["positions"].setdefault(self.mode, {})

    def load_state(self):
        try:
            with open(config.STATE_FILE, "r", encoding="utf-8") as f:
                st = json.load(f)
                if st is None:
                    raise ValueError("Пустое состояние")
        except FileNotFoundError:
            st = None
        if st is not None and (not isinstance(st,dict) or st.get("profile") != self.mode or st.get("version") != 2 or not {"positions","intents","trades","settling","acct"} <= st.keys()):
            raise ValueError("Неизвестный формат или профиль состояния")
        st = st or {}
        st.update(version=2, profile=self.mode, auto=False)
        st.setdefault("intents", {})
        st.setdefault("signals", [])
        st.setdefault("settling", {})
        st.setdefault("trades", [])
        st.setdefault("acct", {})
        st.setdefault("positions", {})
        return st

    def save_state(self):
        try:
            path = config.STATE_FILE
            os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
            tmp = path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(self.state, f, ensure_ascii=False, allow_nan=False)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, path)
            return self.storage_ok
        except Exception:
            self.storage_ok = False
            self.state["auto"] = False
            log.error("Ошибка записи состояния. Входы заблокированы до перезапуска")
            return False

    def acct(self):
        a = self.state["acct"].setdefault(self.mode, {"day": utc_day(), "pnl": 0.0, "stops": 0, "kill": False, "reason": ""})
        if a["day"] != utc_day():  # новый день UTC — дневные счётчики и Kill-Switch сбрасываются
            a.update({"day": utc_day(), "pnl": 0.0, "stops": 0, "kill": False, "reason": ""})
        return a

    def spawn(self, coro):
        t = asyncio.create_task(coro)
        self._bg.add(t)
        def finished(task):
            self._bg.discard(task)
            if not task.cancelled() and task.exception() is not None:
                self.state["auto"] = False
                self.control_generation += 1
                log.error("Фоновая задача %s остановлена (%s). Автовход отключён",
                          task.get_coro().__name__, type(task.exception()).__name__)
        t.add_done_callback(finished)
        return t

    # ---------- запуск ----------
    async def run(self):
        await self.api.start()
        await self.tg.start()
        try:
            await self.api.load_instruments()
            await self.refresh_tickers()
            self.select_symbols()
            self.restore_orders()
            await self.audit_account()
            await self.tg.set_commands()
            self.private_task = self.spawn(self.private_ws())
            await self.subscribe_market()
            for coro in (self.ticker_loop(), self.position_loop(), self.reconcile_loop(), self.tg_loop()):
                self.spawn(coro)
            for s_ in self.positions:
                self.set_phase(s_, "open")
            restored = len(self.positions)
            await self.tg.send(
                f"🚀 <b>Бот запущен</b> | режим <b>{self.mode_label()}</b>\n"
                f"Монет в мониторинге: {len(self.symbols)} (оборот 24ч ≥ ${usd(config.MIN_24H_TURNOVER_USDT)}, стакан orderbook.50)\n"
                f"Авто-торговля: <b>{'ВКЛ' if self.state['auto'] else 'ВЫКЛ'}</b>"
                + (f"\n♻️ Восстановлено позиций: {restored}" if restored else ""), MAIN_KEYBOARD)
            await asyncio.Event().wait()
        finally:
            self.armed = self.state["auto"] = False
            self.control_generation += 1
            self.save_state()
            monitors = []
            for pending in self.pending.values():
                pending.cancel_requested = True
                if pending.task:
                    monitors.append(pending.task)
            if monitors:
                await asyncio.wait(monitors, timeout=8)
            if self.state["intents"]:
                log.warning("Остановка с неподтверждёнными заявками. Проверьте счёт.")
            tasks = list(self._bg)
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks,return_exceptions=True)
            await self.api.close()
            await self.tg.close()

    def mode_label(self):
        return "DEMO" if self.mode == "DEMO" else "MAINNET (LIVE)"

    async def refresh_tickers(self):
        res = await self.api.tickers()
        if not res.get("list"):
            raise ValueError("Нет тикеров")
        self.tickers = {}
        self.last_tickers = time.time()
        for t in res["list"]:
            try:
                self.tickers[t["symbol"]] = {
                    "turn": float(t.get("turnover24h") or 0),
                    "funding": float(t.get("fundingRate") or 0),
                    "pct24": float(t.get("price24hPcnt") or 0) * 100,
                    "last": float(t.get("lastPrice") or 0),
                }
            except (ValueError, KeyError):
                continue

    def select_symbols(self):
        cand = [s for s, i in self.api.instruments.items()
                if s.endswith("USDT") and i["quote"] == "USDT" and i["base"] not in STABLES and s != "BTCUSDT"
                and self.tickers.get(s, {}).get("turn", 0) >= config.MIN_TURNOVER]
        cand.sort(key=lambda s: -self.tickers[s]["turn"])
        self.symbols = list(dict.fromkeys(cand + list(self.positions) + list(self.state["intents"])))
        for s in self.symbols:
            self.flows.setdefault(s, Flow())
            self.books.setdefault(s, OrderBook(s))
        log.info("Отобрано монет: %d", len(cand))

    async def subscribe_market(self):
        # Keep healthy shards and their five-minute history on turnover changes.
        wanted = set(self.symbols)
        stopped = []
        for group, task in list(self.streams.items()):
            if task.done() or any(sym not in wanted for sym in group if sym!="BTCUSDT"):
                task.cancel()
                stopped.append(task)
                self.streams.pop(group)
        if stopped:
            await asyncio.gather(*stopped,return_exceptions=True)
        if ("BTCUSDT",) not in self.streams:
            self.streams[("BTCUSDT",)] = self.spawn(self.public_ws(0,["BTCUSDT"]))
        covered = {sym for group in self.streams for sym in group}
        add = [sym for sym in self.symbols if sym not in covered]
        n = config.WS_SHARD_SIZE
        for i in range(0,len(add),n):
            group = tuple(add[i:i+n])
            self.streams[group] = self.spawn(self.public_ws(len(self.streams),list(group)))
        self.shards = len(self.streams)

    async def ticker_loop(self):
        while True:
            await asyncio.sleep(config.TICKER_REFRESH_SEC)
            try:
                await self.refresh_tickers()
                previous = set(self.symbols)
                self.select_symbols()
                if previous != set(self.symbols):
                    await self.subscribe_market()
            except Exception as e:  # noqa: BLE001
                log.warning("refresh_tickers: %s", e)

    # ---------- WebSocket ----------
    async def _pinger(self, ws):
        while True:
            await asyncio.sleep(20)
            await ws.send(json.dumps({"op": "ping"}))

    async def public_ws(self, idx, symbols):
        topics = [f"publicTrade.{s}" for s in symbols] + [f"orderbook.{config.OB_DEPTH}.{s}" for s in symbols if s != "BTCUSDT"]
        url = config.ENDPOINTS[self.mode]["public_ws"]
        while True:
            pinger = None
            try:
                async with websockets.connect(url, ping_interval=20, ping_timeout=20, proxy=None, max_size=2 ** 23) as ws:
                    for i in range(0, len(topics), 10):
                        await ws.send(json.dumps({"op": "subscribe", "args": topics[i:i + 10]}))
                    for s in symbols:
                        if s in self.flows:
                            self.flows[s].reset()  # после разрыва буфер недостоверен
                        if s in self.books:
                            self.books[s].reset()  # стакан придёт новым snapshot
                    self.public_up += 1
                    pinger = asyncio.create_task(self._pinger(ws))
                    log.info("Public WS #%d подключён (%d тем)", idx, len(topics))
                    async for raw in ws:
                        if self.on_public(raw) is False:
                            raise ValueError("Требуется новый снимок стакана")
            except asyncio.CancelledError:
                raise
            except Exception as e:  # noqa: BLE001
                log.warning("Public WS #%d: %s", idx, e)
            finally:
                if pinger:
                    pinger.cancel()
                    self.public_up = max(0, self.public_up - 1)
                for sym in symbols:
                    if sym in self.books:
                        self.books[sym].reset()
                    if sym in self.flows:
                        self.flows[sym].reset()
                    if sym == "BTCUSDT":
                        self.btc_local = 0
                        self.btc_hist.clear()
            await asyncio.sleep(3)

    def on_public(self, raw):
        try:
            msg = json.loads(raw)
            topic = msg.get("topic") or ""
            if msg.get("success") is False:
                return False
            if topic.startswith("orderbook."):   # самый частый поток — обрабатываем первым и максимально дёшево
                bk = self.books.get(topic.rsplit(".", 1)[1])
                if bk is not None:
                    d, now_l = msg["data"], time.time()
                    if abs(now_l - float(msg.get("ts",0))/1000)>3:
                        bk.reset()
                        return False
                    bk.apply(msg.get("type") == "snapshot" or d.get("u") == 1, d.get("b", ()), d.get("a", ()), now_l)
                    bk.scan(now_l)
                return
            if not topic.startswith("publicTrade."):
                return
            sym, data = topic[12:], msg["data"]
            if sym == "BTCUSDT":
                for tr in data:
                    sec = int(tr["T"] / 1000)
                    p = float(tr["p"])
                    if self.btc_hist and self.btc_hist[-1][0] == sec:
                        self.btc_hist[-1][1] = p
                    else:
                        self.btc_hist.append([sec, p])
                while self.btc_hist and self.btc_hist[0][0] < sec - 200:
                    self.btc_hist.popleft()
                self.btc_local = min(time.time(), float(data[-1]["T"])/1000)
                return
            fl = self.flows.get(sym)
            if fl is None:
                return
            now = 0.0
            bk, now_l = self.books.get(sym), time.time()
            for tr in data:
                t = tr["T"] / 1000
                p = float(tr["p"])
                v = float(tr["v"])
                fl.add(t, p, p * v, tr["S"] == "Buy")
                if bk is not None:
                    bk.on_trade(now_l, p, v, tr["S"] == "Buy")
                now = t
            fl.received = time.time()
            fl.trim(now)
            self.check_signal(sym, fl)
        except Exception:  # noqa: BLE001
            log.exception("on_public")

    def btc_change(self, window):
        if not self.btc_hist:
            return 0.0
        last_t, last_p = self.btc_hist[-1]
        target = last_t - window
        base = self.btc_hist[0][1]
        for t, p in reversed(self.btc_hist):
            if t <= target:
                base = p
                break
        return (last_p / base - 1) * 100

    def btc_against(self, side):
        ch = self.btc_change(config.BTC_GUARD_WINDOW)
        return (side == "LONG" and ch < -config.BTC_GUARD_PCT) or (side == "SHORT" and ch > config.BTC_GUARD_PCT)

    # ---------- Уровень 1: детектор ----------
    def check_signal(self, sym, fl):
        vol4 = fl.buy4 + fl.sell4
        if vol4 < config.MIN_VOL_USD:
            return
        nowl = time.time()
        st = self.symbol_state.get(sym)
        if st and (st["phase"] != "idle" or nowl < st["until"]):   # в работе или на паузе
            return
        if sym in self.inflight or sym in self.positions or sym in self.pending:
            return
        if nowl - fl.since < config.WARMUP_SEC or funding_quiet(nowl):
            return
        avg4 = max((fl.sum300 - vol4) / (config.BASE_WINDOW_SEC / config.WINDOW_SEC - 1), 1.0)
        ratio = vol4 / avg4
        if ratio < config.VOL_SPIKE_X:
            return
        share = fl.buy4 / vol4
        if share >= config.DELTA_MIN:
            side, delta = "LONG", share
        elif 1 - share >= config.DELTA_MIN:
            side, delta = "SHORT", 1 - share
        else:
            return
        prices = [x[1] for x in fl.d4]
        if len(prices) < 3:
            return
        if side == "LONG":
            i = min(range(len(prices)), key=prices.__getitem__)
            start, peak = prices[i], max(prices[i:])
            move = (peak - start) / start * 100
        else:
            i = max(range(len(prices)), key=prices.__getitem__)
            start, peak = prices[i], min(prices[i:])
            move = (start - peak) / start * 100
        if not (config.MOVE_MIN <= move <= config.MOVE_MAX):
            return

        # дальше — кандидат; при отказе блокируем монету на 10 с, чтобы не спамить проверками
        def reject(why):
            self.st(sym)["until"] = nowl + 10
            log.info("L1 отказ %s %s: %s", sym, side, why)

        if nowl - self.btc_local > 10 or not self.btc_hist:
            return reject("нет свежих данных BTC")
        ch2 = self.btc_change(config.BTC_GUARD_WINDOW)
        if (side == "LONG" and ch2 < -config.BTC_GUARD_PCT) or (side == "SHORT" and ch2 > config.BTC_GUARD_PCT):
            return reject(f"BTC Guard ({ch2:+.2f}% за 2м)")
        d = 1 if side == "LONG" else -1
        alpha = move - self.btc_change(config.WINDOW_SEC) * d
        if alpha < config.BTC_ALPHA_MIN:
            return reject(f"альфа к BTC {alpha:.2f}% < {config.BTC_ALPHA_MIN}%")
        tk = self.tickers.get(sym, {})
        pct24, funding = tk.get("pct24", 0.0), tk.get("funding", 0.0)
        if side == "SHORT" and pct24 > config.MAX_24H_PUMP_FOR_SHORT:
            return reject(f"SHORT против 24ч-роста {pct24:+.1f}%")
        if side == "LONG" and pct24 < config.MAX_24H_DUMP_FOR_LONG:
            return reject(f"LONG против 24ч-падения {pct24:+.1f}%")
        if (side == "LONG" and funding > config.FUNDING_MAX) or (side == "SHORT" and funding < -config.FUNDING_MAX):
            return reject(f"перегретый фандинг {funding*100:+.3f}%")

        self.st(sym)["until"] = nowl + config.COOLDOWN_SEC
        self.inflight.add(sym)
        tps, tps_avg, tps_x = fl.tps_stats()
        sig = {"symbol": sym, "side": side, "start": start, "peak": peak, "price": fl.last, "ratio": ratio,
               "vol4": vol4, "delta": delta, "move": move, "alpha": alpha, "ch24": pct24, "funding": funding, "btc2": ch2,
               "tps": tps, "tps_avg": tps_avg, "tps_x": tps_x}
        log.info("L1 кандидат %s %s x%.1f Δ%.0f%% +%.2f%% α%.2f TPS x%.1f", sym, side, ratio, delta * 100, move, alpha, tps_x)
        self.spawn(self.process_signal(sig))

    # ---------- состояние монеты (symbol_state) ----------
    def st(self, sym):
        return self.symbol_state.setdefault(sym, {"phase": "idle", "until": 0.0})

    def set_phase(self, sym, phase, cooldown=0):
        s = self.st(sym)
        s["phase"] = phase
        if cooldown:
            s["until"] = time.time() + cooldown

    def release_symbol(self, sym, cooldown):
        """Монета свободна, но на паузе: CANCEL_COOLDOWN_SEC после отмены, TRADE_COOLDOWN_SEC после сделки."""
        self.set_phase(sym, "idle", cooldown)
        self.active.pop(sym, None)

    def purge_cards(self):
        now = time.time()
        for sid in [s for s, c in self.cards.items() if c.done and now - c.ts > 3600]:
            self.cards.pop(sid, None)

    # ---------- Уровень 2 + карточка ----------
    async def safe_chart(self, candles, res):
        try:
            return await build_chart(candles, res)
        except Exception:  # noqa: BLE001
            log.exception("build_chart")
            return None

    async def process_signal(self, sig):
        sym, card = sig["symbol"], None
        try:
            bk = self.books.get(sym)
            if bk is not None and bk.fresh(time.time()):   # живой стакан из WS — REST-запрос не нужен
                candles = await self.api.klines(sym, "1", config.KLINES_LIMIT)
                book = bk.lists(25)
            else:
                candles, book = await asyncio.gather(
                    self.api.klines(sym, "1", config.KLINES_LIMIT), self.api.orderbook(sym, 25))
            if bk is not None:  # разъедание: ask-плотность съедают покупатели (LONG), bid-плотность — продавцы (SHORT)
                wall_side, now_t = ("a" if sig["side"] == "LONG" else "b"), time.time()
                sig["erosion"] = bk.recent_event("WALL_EROSION", wall_side, now_t)
                sig["spoof"] = bk.recent_event("SPOOFING", wall_side, now_t)
            sig["cur_price"] = self.flows[sym].last
            res, why = analyze(sig, candles, book, self.tickers.get(sym))
            if not res:
                log.info("L2 отказ %s %s: %s", sym, sig["side"], why)
                return
            res["ts"] = time.time()
            sid = uuid.uuid4().hex
            self.state["signals"].append({k: res[k] for k in
                ("symbol","side","ts","limit","tp_price","sl_price","score","raw_score","phase","gate_ok","min_score")})
            self.state["signals"] = self.state["signals"][-500:]
            self.save_state()
            res["sid"] = sid
            card = Card(res, sid)
            card.body = f"<b>{self.mode_label()}</b>\n" + self.format_card(res)
            self.cards[sid] = card
            self.active[sym] = card
            self.set_phase(sym, "signal")      # с этого момента монета заблокирована для новых сигналов
            self.purge_cards()
            a = self.acct()
            auto = self.state["auto"] and res["score"] >= res["min_score"] and res["gate_ok"] and not a["kill"]
            if auto:  # ордер и график готовятся параллельно — не теряем секунды на отрисовке
                png, ent = await asyncio.gather(self.safe_chart(candles, res), self.place_entry(res, True, card),
                                                return_exceptions=True)
                if isinstance(ent, Exception):
                    log.error("auto place_entry %s: %r", sym, ent)
                    ok, msg = False, "внутренняя ошибка при выставлении ордера"
                else:
                    ok, msg = ent
                if isinstance(png, Exception):
                    png = None
            else:
                png = await self.safe_chart(candles, res)
                ok, msg = False, self.manual_reason(res, a)
            if not ok:
                card.decision = self.decision_skip(msg, res)
                if card.markup is UNSET:
                    card.markup = self.enter_skip_markup(sid)
            await self.send_card(card, png)
            if not ok and not card.done and self.active.get(sym) is card:
                self.spawn(self.expire_signal(card))
        except Exception:  # noqa: BLE001
            log.exception("process_signal %s", sym)
            if card is not None and card.msg_id is None and sym not in self.pending and sym not in self.positions:
                self.release_symbol(sym, config.CANCEL_COOLDOWN_SEC)
        finally:
            self.inflight.discard(sym)

    async def send_card(self, card, png):
        """Фото с графиком + текстовая карточка (она редактируется по ходу сделки)."""
        r = card.res
        async with card.lock:
            if card.markup is UNSET:
                card.markup = None
            photo = None
            if png:
                cap = (f"<b>{r['symbol']}</b> · {r['side']} {'🟢' if r['side'] == 'LONG' else '🔴'} · "
                       f"🏆 {r['score']}/100\n🎯 {fp(r['limit'])} · ✅ {fp(r['tp_price'])} · 🛑 {fp(r['sl_price'])}")
                photo = await self.tg.send_photo(png, cap)
            res = await self.tg.send(card.render(), card.markup,
                                     reply_to=photo.get("message_id") if isinstance(photo, dict) else None)
            card.msg_id = res.get("message_id") if isinstance(res, dict) else None
            if card.msg_id is None:
                log.warning("Карточка %s не отправлена — журнал в Telegram вестись не будет", card.symbol)

    async def card_update(self, card, emoji=None, text=None, markup=UNSET, decision=None, done=False):
        """Добавляет строку в журнал карточки и редактирует сообщение (editMessageText)."""
        if card is None:
            return
        async with card.lock:
            if text:
                card.journal.append(f"{emoji} [{hms()}] {esc(text)}")
            if markup is not UNSET:
                card.markup = markup
            if decision is not None:
                card.decision = decision
            if done:
                card.done, card.markup = True, None
            if card.msg_id is None:      # карточка ещё не отправлена — send_card отрисует всё сам
                return
            await self.tg.edit_text(card.chat_id, card.msg_id, card.render(), card.markup)

    async def notify(self, sym, emoji, text, **kw):
        card = self.active.get(sym)
        if card:
            await self.card_update(card, emoji, text, **kw)
        else:   # позиция восстановлена после перезапуска — карточки в памяти нет
            await self.tg.send(f"{emoji} <b>{sym}</b>: {esc(text)}")

    async def expire_signal(self, card):
        await asyncio.sleep(max(0.0, card.ts + config.SIGNAL_MAX_AGE_SEC - time.time()))
        if card.done or self.active.get(card.symbol) is not card or self.st(card.symbol)["phase"] != "signal":
            return
        self.release_symbol(card.symbol, config.CANCEL_COOLDOWN_SEC)
        await self.card_update(card, "⌛", f"СИГНАЛ УСТАРЕЛ: нет решения за {config.SIGNAL_MAX_AGE_SEC}с, "
                                          f"пауза по монете {config.CANCEL_COOLDOWN_SEC // 60} мин", done=True)

    # ---------- кнопки ----------
    @staticmethod
    def enter_skip_markup(sid):
        return {"inline_keyboard": [[{"text": "✅ ВОЙТИ В СДЕЛКУ", "callback_data": f"enter:{sid}"},
                                     {"text": "⏭ ПРОПУСК", "callback_data": f"skip:{sid}"}]]}

    @staticmethod
    def skip_markup(sid):
        return {"inline_keyboard": [[{"text": "⏭ ПРОПУСК (снять лимитку)", "callback_data": f"skip:{sid}"}]]}

    def exit_id(self, sym):
        obj = self.pending.get(sym)
        return obj.link if obj else self.positions.get(sym,{}).get("link","")

    def exit_markup(self, sym):
        return {"inline_keyboard": [[{"text": "🛑 ВЫЙТИ ИЗ СДЕЛКИ (Рынок)", "callback_data": f"x:{self.exit_id(sym)}"}]]}

    # ---------- тексты карточки ----------
    def manual_reason(self, res, a):
        if a["kill"]:
            return f"Активен Kill-Switch ({a['reason']})"
        if not self.state["auto"]:
            return "Авто-торговля выключена (/auto_off)"
        if not res["gate_ok"]:
            return (f"Фаза ФЛЭТ (ADX {res['adx']:.0f}): авто-вход только при разъедании плотности и ленте x{config.TPS_X_STRONG:g}+ "
                    f"(сейчас: разъедание {'есть' if res['erosion'] else 'нет'}, лента x{res['tps_x']:.1f})")
        if res["score"] < res["min_score"]:
            return (f"Скоринг {res['score']}/100 ниже порога авто-входа {res['min_score']} "
                    f"(фаза {'ТРЕНД' if res['phase'] == 'TREND' else 'ФЛЭТ'})")
        return "решение за трейдером"

    @staticmethod
    def influence(r):
        """Как фаза рынка, стакан и лента повлияли на балл, порог и размер тейк-профита."""
        trend = r["phase"] == "TREND"
        out = []
        if trend:
            out.append(f"• Фаза ТРЕНД (ADX {r['adx']:.0f}): порог авто-входа {r['min_score']}, TP = {r['tp_ratio']:g}×SL (+{r['tp_pct']:.2f}%), "
                       f"безубыток с {r['be_x']:g}×SL")
        else:
            out.append(f"• Фаза ФЛЭТ (ADX {r['adx']:.0f}): порог ужесточён до {r['min_score']}, TP урезан до {r['tp_ratio']:g}×SL "
                       f"(+{r['tp_pct']:.2f}% вместо +{r['sl_pct'] * config.TP_RATIO:.2f}%), безубыток раньше — с {r['be_x']:g}×SL; "
                       f"авто только при разъедании и ленте x{config.TPS_X_STRONG:g}+")
        e = r.get("erosion")
        if e:
            out.append(f"• Стакан: WALL_EROSION ${usd(e['usd'])} на {fp(e['price'])} → +{r['parts']['erosion']} б.")
        elif r.get("spoof"):
            out.append("• Стакан: плотность снята без сделок (SPOOFING) — проигнорирована, +0 б.")
        else:
            out.append("• Стакан: разъедания плотностей нет, +0 б.")
        out.append(f"• Лента: x{r['tps_x']:.1f} к средней частоте сделок → +{r['parts']['tps']}/{config.TPS_MAX_PTS} б.")
        if r["raw_score"] > 100:
            out.append(f"• Сумма баллов {r['raw_score']} ограничена до 100")
        return "\n".join(out)

    def decision_skip(self, why, r=None):
        txt = f"⏸ <b>РЕШЕНИЕ БОТА: ВХОД ПРОПУЩЕН (ожидание решения)</b>\nПричина: {esc(str(why).rstrip('.'))}."
        return txt + ("\n" + self.influence(r) if r else "")

    def decision_ok(self, r, auto, market):
        act = "ВХОД РЫНКОМ (цена уже в зоне отката)" if market else "ВЫСТАВЛЕНА ЛИМИТКА НА ОТКАТ"
        if not auto:
            head = (f"👤 <b>РЕШЕНИЕ ТРЕЙДЕРА: {act}</b>\n"
                    f"Скоринг {r['score']}/100 (порог авто-входа {r['min_score']}).")
        else:
            book = "чистый стакан" if r["wall_ratio"] < 3 else f"стакан без блокирующих плит (x{r['wall_ratio']:.1f})"
            head = (f"🤖 <b>РЕШЕНИЕ БОТА: {act}</b>\n"
                    f"Причина: скоринг {r['score']}/100 ≥ порога {r['min_score']}, тренд подтверждён по EMA50/200, "
                    f"{book}, перекос дельты {r['delta'] * 100:.0f}%.")
        return head + "\n" + self.influence(r)

    @staticmethod
    def sl_basis(r):
        raw = max(r["vol_sl"], r["struct_sl"])
        if raw < config.MIN_SL_PCT:
            return f"минимум коридора {config.MIN_SL_PCT:g}%"
        if raw > config.MAX_SL_PCT:
            return f"максимум коридора {config.MAX_SL_PCT:g}%"
        return f"ATR×{config.ATR_MULT:g}" if r["vol_sl"] >= r["struct_sl"] else f"структура +{config.STRUCT_BUFFER_PCT:g}%"

    def format_card(self, r):
        """Блоки 0–3 + блок «Фаза рынка и лента» (статичные). «Решение бота» и журнал дописывает Card.render()."""
        up = r["side"] == "LONG"
        d = 1 if up else -1
        p = r["parts"]
        utc = datetime.now(timezone.utc)
        msk = utc.astimezone(MSK)
        notional = config.MARGIN_USDT * config.LEVERAGE
        fee = config.FEE_MAKER_PCT + config.FEE_TAKER_PCT
        profit = notional * (r["tp_pct"] - fee) / 100
        risk = notional * (r["sl_pct"] + fee) / 100
        be_trig = r["limit"] * (1 + d * r["sl_pct"] * r["be_x"] / 100)
        be_sl = r["limit"] * (1 + d * config.BE_OFFSET_PCT / 100)
        lvl = "4H High" if up else "4H Low"
        if r["reserve_broken"]:
            reserve = f"{lvl} {fp(r['reserve_level'])} уже пробит ✅"
        else:
            reserve = (f"{r['reserve_dist']:.2f}% до {lvl} ({fp(r['reserve_level'])}) "
                       f"{'✅' if r['reserve_dist'] >= 1.5 else '⚠️'}")
        w = r["wall_ratio"]
        book = "чисто (стенки не обнаружены)" if w < 3 else f"встречная плита x{w:.1f} (ниже порога x{config.WALL_X:g}) ⚠️"
        trend = "Цена &gt; EMA50 &gt; EMA200 (восходящий)" if up else "Цена &lt; EMA50 &lt; EMA200 (нисходящий)"
        phase = (f"📈 <b>ТРЕНД</b> (ADX: {r['adx']:.0f})" if r["phase"] == "TREND"
                 else f"↔️ <b>ФЛЭТ</b> (ADX: {r['adx']:.0f} — режим повышенного фильтра)")
        e = r.get("erosion")
        if e:
            ob = f"Разъедание плотности ${usd(e['usd'])} на {fp(e['price'])} 🔥"
        elif r.get("spoof"):
            ob = "плотность снята без сделок (спуфинг, проигнорировано)"
        else:
            ob = "чисто"
        tps = r["tps"]
        return "\n".join([
            f"⚡️ <b>СИГНАЛ: #{r['symbol']} — {r['side']} {'🟢' if up else '🔴'}</b>",
            f"🕒 {utc:%d.%m %H:%M:%S} UTC | {msk:%H:%M:%S} Минск (UTC+{config.LOCAL_TZ_HOURS})",
            "",
            "<b>1️⃣ Метрики аномалии</b>",
            f"• Импульс: <b>{r['move']:+.2f}%</b> за {config.WINDOW_SEC} сек (<code>{fp(r['start'])}</code> → <code>{fp(r['peak'])}</code>)",
            f"• Объём за {config.WINDOW_SEC}с: <b>${r['vol4']:,.0f}</b> (<b>x{r['ratio']:.1f}</b> от 5-минутной нормы)",
            f"• Агрессия ленты (дельта): <b>{r['delta'] * 100:.0f}%</b> {'покупок' if up else 'продаж'}",
            f"• Фон BTC (2м): {r.get('btc2', 0.0):+.2f}% | Чистая альфа монеты: <b>{r['alpha']:+.2f}%</b>",
            "",
            f"<b>2️⃣ Контекст и скоринг</b> — 🏆 <b>{r['score']}/100 баллов</b>"
            + (f" (сумма {r['raw_score']})" if r["raw_score"] > 100 else ""),
            f"• Объём {p['vol']}/25 · Дельта {p['delta']}/25 · Альфа {p['alpha']}/20 · Уровни {p['reserve']}/15 · Стакан {p['clean']}/15",
            f"• Лента {p['tps']}/{config.TPS_MAX_PTS} · Разъедание плотности +{p['erosion']}",
            f"• Тренд: {trend} | 15м: {r['ch15']:+.1f}%",
            f"• Изменение за 24ч: {r['ch24']:+.1f}% | Фандинг: {r['funding'] * 100:+.4f}%",
            f"• Запас хода: {reserve}",
            f"• Стакан: {book} | откат от пика: {r['retrace_pct']:.0f}% (макс. {config.MAX_RETRACE_FROM_PEAK * 100:.0f}%)",
            "",
            "<b>🧭 Фаза рынка, стакан и лента</b>",
            f"• Фаза: {phase}",
            f"• Скорость ленты: {tps:.0f} принта/сек (x{r['tps_x']:.1f}) | Спред: {r['spread_pct']:.2f}% | Стакан: {ob}"
            if tps >= 10 else
            f"• Скорость ленты: {tps:.1f} принта/сек (x{r['tps_x']:.1f}) | Спред: {r['spread_pct']:.2f}% | Стакан: {ob}",
            f"• Ликвидность 5 уровней: ${r['liq5']:,.0f} (требуется ≥ x{config.LIQ_MULT:g} позиции)",
            "",
            "<b>3️⃣ Торговый план</b>",
            f"• Пик импульса: <code>{fp(r['peak'])}</code>",
            f"• 🎯 <b>Лимитка входа (откат {int(config.PULLBACK_RETRACE_PCT * 100)}%):</b> <code>{fp(r['limit'])}</code> "
            f"(маржа ${config.MARGIN_USDT:g}, позиция ${notional:g}, плечо {config.LEVERAGE}x)",
            f"• ✅ <b>Take-Profit (+{r['tp_pct']:.2f}% = {r['tp_ratio']:g}×SL):</b> <code>{fp(r['tp_price'])}</code> (≈ +${profit:.2f} с комиссиями)",
            f"• 🛑 <b>Stop-Loss (-{r['sl_pct']:.2f}%):</b> <code>{fp(r['sl_price'])}</code> (≈ -${risk:.2f}; {self.sl_basis(r)})",
            f"• 🛡 Безубыток: при цене <code>{fp(be_trig)}</code> (+{r['sl_pct'] * r['be_x']:.2f}% = {r['be_x']:g}×SL) "
            f"стоп → <code>{fp(be_sl)}</code> (+{config.BE_OFFSET_PCT:.2f}%)",
        ])

    # ---------- Уровень 3: вход (лимит на откат или рынок, если цена уже в зоне отката) ----------
    def restore_orders(self):
        for sym, record in self.state["intents"].items():
            p = Pending(record["res"], record.get("id"), record["qty"], record["auto"], record["res"]["price"])
            p.link, p.market = record["link"], record["market"]
            p.cancel_requested, p.cancel_reason = True, "сверка после рестарта"
            self.pending[sym] = p
            self.set_phase(sym, "pending")
            p.task = self.spawn(self.monitor_pending(p))

    async def audit_account(self):
        self.audit_problem = "сверка не завершена"
        try:
            rows, orders = await self.api.audit()
            actual = [r for r in rows if float(r["size"]) > 0]
            if len(actual) != len(self.positions):
                raise ValueError
            for row in actual:
                sym = row["symbol"]
                pos = self.positions[sym]
                if (row["positionIdx"] != 0 or row["side"] != ("Buy" if pos["side"] == "LONG" else "Sell")
                    or Decimal(row["size"]) != Decimal(str(pos["qty"]))
                    or abs(float(row["avgPrice"]) - pos["entry"]) > float(self.api.instruments[sym]["tick"])
                    or not self.protected(sym, pos, row)):
                    raise ValueError
            for row in orders:
                sym = row["symbol"]
                if sym in self.positions and row.get("reduceOnly") is True:
                    continue
                if sym not in self.pending or row.get("orderLinkId") != self.pending[sym].link:
                    raise ValueError
            self.audit_problem = ""
            return True
        except Exception:
            self.audit_problem = "проверьте маржу, позиции, SL/TP и заявки счёта"
            return False

    def protected(self, sym, pos, row):
        return all(Decimal(row[field]) == Decimal(self.api.round_price(sym, pos[k])) and Decimal(row[field]) > 0
                   for field,k in (("stopLoss","sl_price"),("takeProfit","tp_price")))

    def blocked(self, res, auto, card):
        sym = res["symbol"]
        if not self.armed or self.mode != config.MODE or not self.storage_ok or self.state["settling"] or self.closing:
            return "ожидается сверка состояния"
        if self.mode == "MAINNET" and (not self.private_ok or not config.LIVE_ALLOWED):
            return "LIVE не подтверждён или приватный поток недоступен"
        if (time.time()-self.last_tickers > 2*config.TICKER_REFRESH_SEC):
            return "устарели тикеры"
        if sym not in self.symbols or self.tickers.get(sym, {}).get("turn",0) < config.MIN_TURNOVER:
            return "недостаточный оборот"
        if self.acct()["kill"] or (auto and not self.state["auto"]):
            return "торговля остановлена"
        if any(p.cancel_requested or not p.order_id for p in self.pending.values()):
            return "не подтверждено состояние заявки"
        if card is None or self.live_card(card.sid) is not card or time.time()-card.ts > config.SIGNAL_MAX_AGE_SEC:
            return "карточка неактивна"
        fl = self.flows.get(sym)
        bk = self.books.get(sym)
        now = time.time()
        if (not fl or not fl.d4 or not fl.last or now-getattr(fl,"received",0)>3
                or abs(now-fl.d4[-1][0])>3 or now-self.btc_local>10 or not self.btc_hist
                or self.btc_against(res["side"]) or funding_quiet(now)):
            return "нет свежей ленты или ограничение BTC/фандинга"
        if not bk or not bk.fresh(now):
            return "устарел стакан"
        ok, why, _, _ = exec_check(bk.lists(10), config.MARGIN_USDT * config.LEVERAGE)
        if not ok:
            return why
        if (fl.last-res["sl_price"])*(fl.last-res["tp_price"]) >= 0:
            return "цена вне защитных уровней"
        return ""

    async def place_entry(self, res, auto, card=None, market_zone=False):
        async with self.entry_lock:
            why = self.blocked(res, auto, card)
            if why:
                return False, why
            if not await self.audit_account():
                return False, self.audit_problem
            try:
                return await self._enter(res, auto, card, market_zone)
            except Exception:
                log.warning("Не удалось подготовить вход")
                return False, "ошибка подготовки заявки"

    async def _enter(self, res, auto, card, market_zone):
        sym, side = res["symbol"], res["side"]
        a = self.acct()
        if a["kill"]:
            return False, "Активен Kill-Switch"
        if sym in self.positions or sym in self.pending:
            return False, "по монете уже есть сделка или ордер"
        busy = len(self.positions) + len(self.pending)
        if busy >= config.MAX_OPEN_TRADES:
            return False, f"Достигнут лимит активных позиций ({busy}/{config.MAX_OPEN_TRADES})"
        inst = self.api.instruments.get(sym)
        if not inst:
            return False, "нет данных инструмента"
        why = self.blocked(res, auto, card)
        if why:
            return False, why
        await self.api.setup_symbol(sym, config.LEVERAGE)
        why = self.blocked(res, auto, card)
        if why:
            return False, why
        fl = self.flows.get(sym)
        now = fl.last if fl and fl.last else res["price_now"]
        use_market = False
        if market_zone:
            in_zone = now <= res["limit"] if side == "LONG" else now >= res["limit"]
            if in_zone:
                if (side == "LONG" and now <= res["sl_price"]) or (side == "SHORT" and now >= res["sl_price"]):
                    return False, "цена уже за уровнем Stop-Loss"
                use_market = True
        ref = now if use_market else res["limit"]
        qty = self.api.round_qty(sym, Decimal(str(config.MARGIN_USDT * config.LEVERAGE)) / Decimal(str(ref)))
        if qty < inst["min_qty"] or qty * Decimal(str(ref)) < inst["min_notional"]:
            return False, f"объём {qty} меньше минимума биржи"
        rounded = [Decimal(self.api.round_price(sym, res[k])) for k in ("sl_price","limit","tp_price")]
        sl, lim, tp = rounded
        if not (sl < lim < tp if side=="LONG" else tp < lim < sl) or sl <= 0 or tp <= 0:
            return False, "проверьте уровни после округления"
        def planned_risk(size, entry, stop):
            return float(size)*(abs(float(entry)-float(stop))+float(entry)*2*config.FEE_TAKER_PCT/100)
        risk = planned_risk(qty,ref,sl)
        risk += sum(planned_risk(v["qty"],v["entry"],v["sl_price"]) for v in self.positions.values())
        risk += sum(planned_risk(v.qty,v.res["limit"],v.res["sl_price"]) for v in self.pending.values())
        if not math.isfinite(risk) or risk > config.DAILY_LOSS_LIMIT + min(0,self.acct()["pnl"]):
            return False, "плановый риск превышает остаток дневного лимита"
        link = "eve" + uuid.uuid4().hex
        p = Pending(res, None, float(qty), auto, res["price"])
        p.link, p.card, p.market = link, card, use_market
        self.state["intents"][sym] = dict(res=res, qty=float(qty), auto=auto, market=use_market, link=link)
        if not self.save_state():
            self.state["intents"].pop(sym, None)
            return False, "невозможно сохранить заявку"
        self.pending[sym] = p
        self.set_phase(sym, "pending")
        try:
            if use_market:
                r = await self.api.place_market(sym, side, qty, res["sl_price"], res["tp_price"], link)
            else:
                r = await self.api.place_limit(sym, side, qty, res["limit"], res["sl_price"], res["tp_price"], link)
            p.order_id = r["orderId"]
            self.state["intents"][sym]["id"] = p.order_id
            self.save_state()
        except Exception:
            p.cancel_requested, p.cancel_reason = True, "ответ не подтверждён"
        p.task = self.spawn(self.monitor_pending(p))
        if not p.order_id:
            await self.card_update(card,"⚠️","Статус неизвестен. Сверяем по идентификатору, повторный вход запрещён.")
            return True, ""
        if use_market:
            line = ("⚡", f"Цена {fp(now)} уже в зоне отката — вход рынком, SL/TP запрошены")
        else:
            line = ("⏳", f"Лимитка выставлена @ {fp(res['limit'])}, ждем откат ({config.ORDER_TTL}с)...")
        await self.card_update(card, *line, markup=self.skip_markup(card.sid) if card else UNSET,
                               decision=self.decision_ok(res, auto, use_market))
        return True, ""

    async def refresh_order(self, p):
        o = await self.api.get_order(p.symbol, p.order_id, p.link)
        if not o or o.get("orderLinkId") != p.link or not o.get("orderId"):
            return False
        if p.order_id and o["orderId"] != p.order_id:
            return False
        p.order_id = o["orderId"]
        qty = float(o["cumExecQty"])
        avg = float(o.get("avgPrice") or 0)
        if not (p.cum_qty <= qty <= p.qty) or (qty and not (math.isfinite(avg) and avg > 0)):
            return False
        p.status, p.cum_qty, p.avg_price = o["orderStatus"], qty, avg
        return p.status in DEAD or (p.status == "Filled" and qty == p.qty)

    async def monitor_pending(self, p):
        sym = p.symbol
        while True:
            try:
                if await self.refresh_order(p):
                    break
                if (time.time()-p.created >= config.ORDER_TTL or self.btc_against(p.side) or self.acct()["kill"]
                    or time.time()-self.btc_local>10 or not self.storage_ok or not self.armed):
                    p.cancel_requested = True
                if p.cancel_requested and p.order_id:
                    await self.api.cancel_order(sym, p.order_id)
            except Exception:
                p.cancel_requested = True
                log.warning("Нет подтверждения статуса %s", sym)
                if p.order_id:
                    try:
                        await self.api.cancel_order(sym, p.order_id)
                    except Exception:
                        log.warning("Отмена не подтверждена %s", sym)
            if time.time()-p.created>60 and not getattr(p,"alerted",False):
                p.alerted=True
                self.spawn(self.tg.send(f"⚠️ {sym} заявка {p.link} ещё не подтверждена. Проверьте биржу."))
            await asyncio.sleep(2 if p.order_id else 5)
        self.pending.pop(sym, None)
        self.state["intents"].pop(sym, None)
        if p.cum_qty > 0:
            await self.on_entry_filled(p, partial=p.status != "Filled")
        else:
            self.save_state()
            self.release_symbol(sym, config.CANCEL_COOLDOWN_SEC)
            await self.card_update(p.card, "⚪", "Без исполнения. " + p.status, done=True)

    async def on_entry_filled(self, p, partial):
        r = p.res
        entry = p.avg_price or r["limit"]
        self.positions[p.symbol] = {
            "symbol": p.symbol, "side": p.side, "entry": entry, "qty": p.cum_qty,
            "sl_pct": abs(entry-r["sl_price"])/entry*100, "tp_pct": abs(entry-r["tp_price"])/entry*100, "sl_price": r["sl_price"], "tp_price": r["tp_price"],
            "phase": r["phase"], "score": r["score"], "raw_score": r.get("raw_score",r["score"]),
            "link": p.link, "order_id": p.order_id, "submitted": r["ts"],
            "be_done": False, "be_tries": 0, "be_x": r.get("be_x", config.BE_TRIGGER_X), "opened": time.time(), "auto": p.auto, "manual_close": False,
        }
        self.set_phase(p.symbol, "open")
        self.save_state()
        if not await self.audit_account():
            self.state["auto"] = False
            self.armed = False if self.mode=="MAINNET" else self.armed
            self.save_state()
            await self.tg.send(f"⚠️ {p.symbol} исполнен. Защита или состояние счёта не подтверждены. Проверьте биржу. Автовход отключён.")
        sgn = 1 if p.side == "LONG" else -1
        better = (p.sig_price - entry) / p.sig_price * 100 * sgn
        await self.card_update(
            p.card, "🟢",
            f"ВХОД ИСПОЛНЕН по {fp(entry)}! Сделка в работе. Qty {p.cum_qty:g}"
            f"{' (частично, остаток отменён)' if partial else ''}; на {abs(better):.2f}% "
            f"{'выгоднее' if better >= 0 else 'хуже'} цены сигнала.",
            markup=self.exit_markup(p.symbol))

    # ---------- сопровождение позиций ----------
    async def position_loop(self):
        while True:
            await asyncio.sleep(1)
            try:
                for sym, pos in list(self.positions.items()):
                    if pos.get("be_done") or pos.get("be_failed") or sym in self.state["settling"]:
                        continue
                    fl = self.flows.get(sym)
                    if not fl or not fl.last or time.time()-getattr(fl, "received", 0)>3:
                        continue
                    d = 1 if pos["side"] == "LONG" else -1
                    pnl = (fl.last - pos["entry"]) / pos["entry"] * 100 * d
                    if pnl >= pos["sl_pct"] * pos.get("be_x", config.BE_TRIGGER_X):
                        await self.move_breakeven(sym, pos)
            except Exception:  # noqa: BLE001
                log.exception("position_loop")

    async def move_breakeven(self, sym, pos):
        k = 1 + config.BE_OFFSET_PCT / 100 if pos["side"] == "LONG" else 1 - config.BE_OFFSET_PCT / 100
        new_sl = pos["entry"] * k
        try:
            await self.api.set_stop_loss(sym, new_sl)
            rows = await self.api.positions(sym)
            if len(rows) != 1 or not self.protected(sym, dict(pos, sl_price=new_sl), rows[0]):
                raise ValueError("SL не подтверждён")
        except Exception as e:
            pos["be_tries"] += 1
            log.warning("BE %s: %s", sym, e)
            if pos["be_tries"] >= 5:
                pos["be_failed"] = True
                self.save_state()
                await self.tg.send(f"⚠️ {sym}: перенос SL не подтверждён. Проверьте позицию.")
            return
        pos["be_done"], pos["sl_price"] = True, new_sl
        self.save_state()
        await self.notify(sym, "🛡", f"СТОП В БЕЗУБЫТКЕ ({fp(new_sl)}): профит ≥ +{pos['sl_pct']*pos.get('be_x', config.BE_TRIGGER_X):.2f}%, "
                                     f"стоп на +{config.BE_OFFSET_PCT:.2f}% от входа.")

    async def reconcile_loop(self):
        while True:
            await asyncio.sleep(15)
            verified = await self.audit_account()
            if not verified and self.state["auto"]:
                self.state["auto"] = False
                self.save_state()
                await self.tg.send("⚠️ Сверка не пройдена. Автовход остановлен. Проверьте позиции и SL/TP.")
            for sym, pos in list(self.positions.items()):
                if time.time() - pos["opened"] < 5:
                    continue
                try:
                    if sym in self.state["settling"] or not await self.api.positions(sym):
                        await self.handle_close(sym)
                except Exception as e:  # noqa: BLE001
                    log.warning("reconcile %s: %s", sym, e)

    async def handle_close(self, sym):
        if sym in self.closing or sym not in self.positions:
            return
        self.closing.add(sym)
        try:
            await self._settle(sym)
        except Exception:
            log.warning("Не завершена сверка закрытия %s",sym)
        finally:
            self.closing.discard(sym)

    async def _settle(self, sym):
        pos = self.positions[sym]
        if await self.api.positions(sym):
            return
        if sym not in self.state["settling"]:
            self.state["settling"][sym] = time.time()
            self.save_state()
        rows = [r for r in await self.api.closed_pnl(sym, 100)
                if int(r["createdTime"])/1000 >= pos["submitted"] - 1
                and r["symbol"] == sym and r["side"] == ("Sell" if pos["side"]=="LONG" else "Buy")]
        if (not rows or len({r["orderId"] for r in rows}) != len(rows)
            or any(abs(float(r["avgEntryPrice"])-pos["entry"]) > float(self.api.instruments[sym]["tick"]) for r in rows)
            or sum(Decimal(r["closedSize"]) for r in rows) != Decimal(str(pos["qty"]))):
            return
        pnl = sum(float(r["closedPnl"]) for r in rows)
        exit_p = sum(float(r["avgExitPrice"])*float(r["closedSize"]) for r in rows)/pos["qty"]
        if not math.isfinite(pnl) or not math.isfinite(exit_p):
            return
        known = {oid for t in self.state["trades"] for oid in t.get("ids",[])}
        if known.intersection(r["orderId"] for r in rows):
            return
        self.positions.pop(sym)
        self.state["settling"].pop(sym)
        tol = pos["entry"] * 0.0015
        if pos.get("manual_close"):
            reason = "закрыта вручную"
        elif exit_p and abs(exit_p - pos["tp_price"]) <= tol:
            reason = "Take-Profit"
        elif pos["be_done"] and exit_p and abs(exit_p - pos["sl_price"]) <= tol:
            reason = "Stop-Loss (безубыток)"
        elif pnl < 0 or (exit_p and abs(exit_p - pos["sl_price"]) <= tol):
            reason = "Stop-Loss"
        else:
            reason = "закрыта"
        a = self.acct()
        a["pnl"] += pnl
        if pnl > 0:
            a["stops"] = 0
        elif reason == "Stop-Loss" and pnl < 0:
            a["stops"] += 1
        self.state["trades"].append({"ts": int(time.time()), "symbol": sym, "side": pos["side"], "pnl": pnl,
                                     "phase":pos.get("phase"),"score":pos.get("score"),"raw_score":pos.get("raw_score"),
                                     "source":"closedPnl", "ids":[r["orderId"] for r in rows], "link":pos["link"],
                                     "reason": reason, "mode": self.mode, "entry": pos["entry"], "exit": exit_p,
                                     "auto": pos.get("auto", False)})
        await self.check_kill()
        self.save_state()
        card = self.active.get(sym)
        self.release_symbol(sym, config.TRADE_COOLDOWN_SEC)   # отработанный импульс — пауза по монете
        text = (f"СДЕЛКА ЗАКРЫТА ({reason}) | PnL: {money(pnl)} USDT "
                f"{'✅' if pnl > 0 else '❌'} | день: {money(a['pnl'])} USDT | стопов подряд: {a['stops']}")
        if card:
            await self.card_update(card, "🏁", text, done=True)
        else:
            await self.tg.send(f"🏁 <b>{sym}</b>: {esc(text)}")

    async def check_kill(self):
        a = self.acct()
        if a["kill"]:
            return
        why = ""
        if a["pnl"] <= -config.DAILY_LOSS_LIMIT:
            why = f"дневной убыток {money(a['pnl'])} USDT ≥ {config.DAILY_LOSS_LIMIT:g}"
        elif a["stops"] >= config.MAX_CONSECUTIVE_STOPS:
            why = f"{a['stops']} стоп-лосса подряд"
        if not why:
            return
        a["kill"], a["reason"] = True, why
        self.state["auto"] = False
        self.control_generation += 1
        if self.mode == "MAINNET":
            self.armed = False
        for p in self.pending.values():
            p.cancel_requested, p.cancel_reason = True, "Kill-Switch"
        self.save_state()
        await self.tg.send(f"🚨 <b>KILL-SWITCH</b>: {why}.\nНовые входы заблокированы, ожидающие лимитки снимаются. "
                           f"Проверьте защиту открытых позиций на бирже. Автовход выключен.")

    # ---------- Private WS ----------
    async def private_ws(self):
        while True:
            pinger = None
            try:
                key, secret = self.api.key, self.api.secret
                if not key:
                    log.warning("Нет API-ключей для %s — приватный поток не запущен", self.mode)
                    await asyncio.sleep(30)
                    continue
                async with websockets.connect(config.ENDPOINTS[self.mode]["private_ws"], ping_interval=20, ping_timeout=20, proxy=None,
                                              max_size=2 ** 22) as ws:
                    exp = int((time.time() + 10) * 1000)
                    sign = hmac.new(secret.encode(), f"GET/realtime{exp}".encode(), hashlib.sha256).hexdigest()
                    await ws.send(json.dumps({"op": "auth", "args": [key, exp, sign]}))
                    await ws.send(json.dumps({"op": "subscribe", "args": ["position", "execution", "order"]}))
                    pinger = asyncio.create_task(self._pinger(ws))
                    async for raw in ws:
                        packet = json.loads(raw)
                        if packet.get("success") is False:
                            raise ValueError("Приватная подписка не подтверждена")
                        self.on_private(packet)
            except asyncio.CancelledError:
                raise
            except Exception as e:  # noqa: BLE001
                log.warning("Private WS: %s", e)
            finally:
                self.private_ok = self.private_authenticated = False
                if self.mode == "MAINNET":
                    self.control_generation += 1
                    self.armed = self.state["auto"] = False
                    self.session_id = uuid.uuid4().hex[:12]
                    for pending in self.pending.values():
                        pending.cancel_requested = True
                if pinger:
                    pinger.cancel()
            await asyncio.sleep(5)

    def on_private(self, msg):
        try:
            if msg.get("op") == "auth":
                self.private_authenticated = msg.get("success") is True
                self.private_ok = False
                log.info("Private WS auth: %s", self.private_authenticated)
                return
            if msg.get("op") == "subscribe":
                self.private_ok = self.private_authenticated and msg.get("success") is True
                return
            topic, data = msg.get("topic"), msg.get("data") or []
            if topic == "position":
                for d in data:
                    if float(d.get("size") or 0) == 0 and d.get("symbol") in self.positions:
                        self.spawn(self.handle_close(d["symbol"]))
            elif topic == "order":
                for d in data:
                    p = self.pending.get(d.get("symbol"))
                    if p and d.get("orderId") == p.order_id:
                        p.status = d.get("orderStatus", p.status)
                        p.cum_qty = max(p.cum_qty, float(d.get("cumExecQty") or 0))
                        p.avg_price = float(d.get("avgPrice") or 0) or p.avg_price
        except Exception:  # noqa: BLE001
            log.exception("on_private")

    # ---------- Telegram ----------
    async def tg_loop(self):
        offset = None
        while True:
            ups = await self.tg.updates(offset)
            if ups is None:
                await asyncio.sleep(3)
                continue
            for u in ups:
                offset = u["update_id"] + 1
                self.spawn(self.handle_update(u))

    ROUTES = {
        "/start": "start", "/status": "status", "статус": "status",
        "/stats": "stats", "статистика": "stats", "/trades": "trades", "мои сделки": "trades",
        "/backtest": "backtest", "бэктест": "backtest",
        "/auto_on": "auto_on", "подключить авто-торговлю": "auto_on",
        "/auto_off": "auto_off", "отключить авто-торговлю": "auto_off",
        "/live_on": "live_on", "включить live trading": "live_on",
        "/live_off": "live_off", "выключить live trading": "live_off",
        "/exited": "exited", "я вышел": "exited",
        "/reset": "reset", "сброс": "reset", "/unlock": "unlock",
    }

    async def handle_update(self, u):
        try:
            if "callback_query" in u:
                await self.on_callback(u["callback_query"])
                return
            m = u.get("message")
            if not m or "text" not in m:
                return
            chat = str(m["chat"]["id"])
            if not config.TG_CHAT_ID:
                await self.tg.send(f"Ваш chat_id: <code>{chat}</code>\nУкажите его в TELEGRAM_CHAT_ID и перезапустите бота.", chat_id=chat)
                return
            if m.get("chat",{}).get("type") != "private" or str(m.get("from",{}).get("id")) != chat:
                return
            if m.get("date",0) < self.started or time.time()-m.get("date",0)>60:
                return
            if chat != config.TG_CHAT_ID:
                return
            text = m["text"].strip()
            key = text.split()[0].split("@")[0].lower() if text.startswith("/") else text.lower()
            name = self.ROUTES.get(key)
            if not name:
                return
            out = await getattr(self, "cmd_" + name)()
            if isinstance(out, tuple):
                await self.tg.send(out[0], out[1])
            elif out:
                await self.tg.send(out, MAIN_KEYBOARD if name == "start" else None)
        except Exception:  # noqa: BLE001
            log.exception("handle_update")

    async def on_callback(self, cb):
        msg = cb.get("message") or {}
        chat = str(msg.get("chat", {}).get("id", ""))
        if (chat != config.TG_CHAT_ID or msg.get("chat",{}).get("type") != "private"
                or str(cb.get("from",{}).get("id")) != chat):
            return
        data = cb.get("data", "")
        toast, alert = "", False
        try:
            if data == "arm:"+self.session_id and self.mode == "MAINNET" and config.LIVE_ALLOWED:
                if msg.get("date",0) >= time.time()-60 and self.private_ok and not self.acct()["kill"]:
                    self.armed = True
                    self.session_id = uuid.uuid4().hex[:12]
                    toast = "LIVE разрешён"
                else:
                    toast = "Нужно новое подтверждение"
            elif data.startswith("enter:"):
                toast, alert = await self.cb_enter(data[6:])
            elif data.startswith("skip:"):
                toast, alert = await self.cb_skip(data[5:])
            elif data.startswith("x:"):
                sym = next((s for s in set(self.pending)|set(self.positions)
                            if data[2:] and self.exit_id(s)==data[2:]),None)
                toast = await self.close_or_cancel(sym) if sym else "Сделка неактуальна"
            elif data == "live_yes":
                await self.tg.send(await self.switch_mode("MAINNET"))
            elif data == "live_no":
                await self.tg.send("Отменено, остаёмся в текущем режиме.")
        except Exception:  # noqa: BLE001
            log.exception("on_callback")
            toast, alert = "Ошибка, подробности в логах", True
        finally:
            await self.tg.answer_cb(cb["id"], toast[:190], alert)

    def live_card(self, sid):
        card = self.cards.get(sid)
        if not card or card.done or self.active.get(card.symbol) is not card:
            return None
        return card

    async def cb_enter(self, sid):
        card = self.live_card(sid)
        if not card:
            return "Карточка уже неактуальна", True
        sym = card.symbol
        if sym in self.positions:
            return "Сделка уже в работе", False
        if sym in self.pending:
            return "Ордер уже выставлен", False
        if time.time() - card.ts > config.SIGNAL_MAX_AGE_SEC:
            self.release_symbol(sym, config.CANCEL_COOLDOWN_SEC)
            await self.card_update(card, "⌛", f"СИГНАЛ УСТАРЕЛ (больше {config.SIGNAL_MAX_AGE_SEC}с), вход отменён", done=True)
            return "Сигнал устарел", True
        ok, why = await self.place_entry(card.res, False, card, market_zone=True)
        if not ok:
            await self.card_update(card, "⚠️", f"Вход не выставлен: {why}")
            return why[:150], True
        return "Запрос обработан. Проверьте статус заявки.", False

    async def cb_skip(self, sid):
        card = self.live_card(sid)
        if not card:
            return "Карточка уже неактуальна", True
        sym = card.symbol
        if sym in self.pending:    # лимитку снимет monitor_pending и допишет в журнал, пауза 5 минут
            p = self.pending[sym]
            p.cancel_requested, p.cancel_reason = True, "SKIP"
            return "Снимаю лимитку…", False
        if sym in self.positions:
            return "Позиция уже открыта — используйте «Выйти»", True
        self.release_symbol(sym, config.CANCEL_COOLDOWN_SEC)
        await self.card_update(card, "⏭", f"ПРОПУЩЕНО ПОЛЬЗОВАТЕЛЕМ (пауза по монете {config.CANCEL_COOLDOWN_SEC // 60} мин)", done=True)
        return "Пропущено", False

    async def close_or_cancel(self, sym):
        if sym in self.pending:
            p = self.pending[sym]
            p.cancel_requested, p.cancel_reason = True, "отмена вручную"
            return f"⏳ {sym}: снимаю лимитный ордер…"
        if sym in self.exiting:
            return "Закрытие уже отправляется"
        if sym in self.positions:
            pos = self.positions[sym]
            self.exiting.add(sym)
            try:
                ps = await self.api.positions(sym)
                if not ps:
                    await self.handle_close(sym)
                    return f"{sym}: позиция уже закрыта."
                if (self.positions.get(sym) is not pos or len(ps)!=1 or ps[0]["positionIdx"] != 0
                    or ps[0]["side"] != ("Buy" if pos["side"]=="LONG" else "Sell")
                    or Decimal(ps[0]["size"]) != Decimal(str(pos["qty"]))):
                    return "Расхождение позиции. Требуется сверка."
                pos["manual_close"] = True
                await self.api.close_market(sym, ps[0]["side"], ps[0]["size"])
                await self.card_update(self.active.get(sym), "🛑", "Закрытие по рынку отправлено (reduceOnly)…", markup=None)
                return f"🛑 {sym}: закрываю по рынку…"
            except BybitError as e:
                return f"⚠️ {sym}: не удалось закрыть — {e.msg} ({e.code})"
            finally:
                self.exiting.discard(sym)
        return f"По {sym} нет активной сделки или ордера."

    # ---------- команды ----------
    async def cmd_start(self):
        return "👋 Бот запущен. Меню — кнопки внизу. /status — текущее состояние."

    async def cmd_status(self):
        a = self.acct()
        await self.audit_account()
        lines = ["📊 <b>Статус</b>", f"Допуск профиля к входам: {self.armed}",
                 f"Режим: <b>{self.mode_label()}</b>",
                 f"Авто-торговля: <b>{'ВКЛ' if self.state['auto'] else 'ВЫКЛ'}</b> (скоринг ≥ {config.MIN_AUTO_SCORE}, маржа {config.MARGIN_USDT:g} USDT, плечо x{config.LEVERAGE})",
                 f"Сверка: {self.audit_problem or 'OK'} | ожидают PnL: {len(self.state['settling'])} | запись: {self.storage_ok}",
                 f"Kill-Switch: <b>{'🚨 АКТИВЕН — ' + a['reason'] if a['kill'] else 'выкл'}</b>",
                 f"Дневной PnL: <b>{money(a['pnl'])} USDT</b> (лимит -{config.DAILY_LOSS_LIMIT:g}) | стопов подряд: {a['stops']}/{config.MAX_CONSECUTIVE_STOPS}"]
        try:
            eq, av = await self.api.equity()
            lines.append(f"Баланс: equity {eq:.2f} USDT, доступно {av:.2f}")
        except Exception as e:  # noqa: BLE001
            lines.append(f"Баланс: недоступен ({str(e)[:60]})")
        lines.append(self.positions_text())
        lines.append(f"Ожидающих лимиток: {len(self.pending)}")
        lines.append(f"Мониторинг: {len(self.symbols)} монет | public WS {self.public_up}/{self.shards} | private WS {'✅' if self.private_ok else '❌'}")
        if funding_quiet(time.time()):
            lines.append("⏸ Сейчас окно тишины на клиринг фандинга")
        return "\n".join(lines)

    def positions_text(self):
        if not self.positions:
            return "Открытых позиций: 0"
        out = [f"Открытые позиции: {len(self.positions)}"]
        for sym, pos in self.positions.items():
            fl = self.flows.get(sym)
            if sym in self.state["settling"]:
                out.append(f"• {sym} закрыта, ждём подтверждения PnL")
                continue
            if pos.get("be_failed"):
                out.append(f"⚠️ {sym} перенос SL не подтверждён")
            last = fl.last if fl and fl.last else pos["entry"]
            d = 1 if pos["side"] == "LONG" else -1
            pct = (last - pos["entry"]) / pos["entry"] * 100 * d
            out.append(f"• {pos['side']} {sym} {pos['qty']:g} @ {fp(pos['entry'])} | {pct:+.2f}% (≈ {money(pct/100*pos['qty']*pos['entry'])} USDT)"
                       f"{' 🔒BE' if pos['be_done'] else ''}")
        return "\n".join(out)

    async def cmd_stats(self):
        tr = [t for t in self.state["trades"] if t.get("mode") == self.mode]
        if not tr:
            return f"📈 Пока нет закрытых сделок в режиме {self.mode_label()}."
        wins = [t["pnl"] for t in tr if t["pnl"] > 0]
        losses = [t["pnl"] for t in tr if t["pnl"] <= 0]
        total = sum(t["pnl"] for t in tr)
        pf = sum(wins) / abs(sum(losses)) if losses and sum(losses) != 0 else float("inf")
        week = sum(t["pnl"] for t in tr if time.time() - t["ts"] < 7 * 86400)
        by = {}
        for t in tr:
            by[t["reason"]] = by.get(t["reason"], 0) + 1
        equity = high = drawdown = 0.
        for t in tr:
            equity += t["pnl"]
            high = max(high,equity)
            drawdown = max(drawdown,high-equity)
        groups = []
        for field,values in (("phase",("TREND","RANGE")),("side",("LONG","SHORT")),("auto",(True,False))):
            for value in values:
                rows = [t["pnl"] for t in tr if t.get(field)==value]
                if rows:
                    label = ("авто" if value else "вручную") if field=="auto" else value
                    groups.append(f"{label} · {len(rows)} · {money(sum(rows))} USDT")
        best, worst = max(tr, key=lambda t: t["pnl"]), min(tr, key=lambda t: t["pnl"])
        return "\n".join([
            f"📈 <b>Статистика</b> ({self.mode_label()}, последние {len(tr)} сделок)",
            f"Винрейт: <b>{len(wins)/len(tr)*100:.0f}%</b> ({len(wins)} плюс / {len(losses)} минус/ноль)",
            f"Суммарный PnL: <b>{money(total)} USDT</b> | за 7 дней: {money(week)} | сегодня: {money(self.acct()['pnl'])}",
            f"Средняя сделка: {money(total/len(tr))} | Profit factor: {'∞' if pf == float('inf') else f'{pf:.2f}'}",
            f"Лучшая: {best['symbol']} {money(best['pnl'])} | худшая: {worst['symbol']} {money(worst['pnl'])}",
            f"Макс. просадка по закрытиям: {drawdown:.2f} USDT",
            *groups,
            "Причины закрытия: " + ", ".join(f"{k} — {v}" for k, v in by.items()),
        ])

    async def cmd_trades(self):
        lines = ["🧾 <b>Мои сделки</b>", self.positions_text()]
        for sym, p in self.pending.items():
            left = max(0, int(config.ORDER_TTL - (time.time() - p.created)))
            if p.cancel_requested or not p.order_id:
                lines.append(f"⚠️ {sym} сверка заявки {p.link}, статус не подтверждён")
                continue
            lines.append(f"⏳ {p.side} {sym}: лимитка @ {fp(p.res['limit'])} (ещё ~{left}с)")
        tr = [t for t in self.state["trades"] if t.get("mode") == self.mode][-10:][::-1]
        if tr:
            lines.append("\nПоследние закрытые:")
            for t in tr:
                dt = datetime.fromtimestamp(t["ts"], timezone.utc).strftime("%d.%m %H:%M")
                lines.append(f"{'✅' if t['pnl'] > 0 else '❌'} {t['symbol']} {t['side']} {money(t['pnl'])} USDT — {t['reason']} ({dt} UTC)")
        rows = [[{"text": f"🛑 {s}", "callback_data": f"x:{self.exit_id(s)}"}] for s in list(self.positions) + list(self.pending)]
        return "\n".join(lines), ({"inline_keyboard": rows} if rows else None)

    async def cmd_backtest(self):
        if self.bt_running:
            return "⏳ Бэктест уже выполняется."
        self.bt_running = True
        self.spawn(self._backtest_task())
        return "Считаю условный сценарий по последним сигналам."

    async def _backtest_task(self):
        try:
            report = await backtest.run_backtest(self.api, self.state["signals"][-50:])
            await self.tg.send(report)
        except Exception as e:  # noqa: BLE001
            log.exception("backtest")
            await self.tg.send("⚠️ Бэктест не удался. Проверьте наличие данных.")
        finally:
            self.bt_running = False

    async def cmd_auto_on(self):
        generation = self.control_generation
        if not self.api.key:
            return f"❌ Нет API-ключей для режима {self.mode_label()} — авто-торговля не включена."
        if not self.armed or not self.storage_ok or self.acct()["kill"] or self.state["settling"] or not await self.audit_account():
            return "Автовход заблокирован. Проверьте статус."
        if generation != self.control_generation or not self.armed or self.acct()["kill"]:
            return "Автовход отменён."
        self.state["auto"] = True
        if not self.save_state():
            return "Ошибка записи. Автовход выключен."
        warn = "\n⚠️ <b>РЕАЛЬНЫЕ ДЕНЬГИ</b>" if self.mode == "MAINNET" else ""
        return (f"🤖 Авто-торговля <b>ВКЛ</b> ({self.mode_label()}): скоринг ≥ {config.MIN_AUTO_SCORE}, "
                f"маржа {config.MARGIN_USDT:g} USDT, плечо x{config.LEVERAGE}.{warn}")

    async def cmd_auto_off(self):
        self.control_generation += 1
        self.state["auto"] = False
        for p in self.pending.values():
            if p.auto or not self.armed:
                p.cancel_requested = True
        self.save_state()
        return "🤖 Авто-торговля <b>ВЫКЛ</b>. Сигналы приходят карточками с кнопкой «ВОЙТИ»."

    async def cmd_live_on(self):
        if self.mode != "MAINNET":
            return "В DEMO переключение на MAINNET невозможно."
        if not self.private_ok or not await self.audit_account() or self.acct()["kill"]:
            return "LIVE заблокирован. Проверьте статус."
        return ("Подтвердите допуск новых входов на РЕАЛЬНОМ счёте. Автовход включается отдельно.",
                {"inline_keyboard":[[{"text":"Разрешить LIVE","callback_data":"arm:"+self.session_id}]]})

    async def cmd_live_off(self):
        self.armed = self.mode == "DEMO"
        self.session_id = uuid.uuid4().hex[:12]
        await self.cmd_auto_off()
        return "LIVE заблокирован. Открытые позиции продолжают сопровождаться."

    async def switch_mode(self, mode):
        return "Смена счёта заблокирована."

    async def cmd_exited(self):
        """«Я вышел» — позиция закрыта вручную на бирже: синхронизируем бота с реальностью (ничего не торгуя)."""
        lines = []
        for sym, p in list(self.pending.items()):
            p.cancel_requested, p.cancel_reason = True, "пользователь вышел вручную"
            lines.append(f"⏳ {sym}: снимаю ожидающую лимитку")
        for sym in list(self.positions):
            try:
                if await self.api.positions(sym):
                    lines.append(f"⚠️ {sym}: на бирже позиция ещё открыта — закройте её кнопкой «🛑 СНЯТЬ / ЗАКРЫТЬ» из «Мои сделки»")
                else:
                    self.positions[sym]["manual_close"] = True
                    await self.handle_close(sym)
                    lines.append(f"✅ {sym}: учтена как закрытая вручную")
            except Exception as e:  # noqa: BLE001
                lines.append(f"⚠️ {sym}: не удалось проверить ({str(e)[:60]})")
        return "\n".join(lines) if lines else "Нет отслеживаемых сделок — синхронизировать нечего."

    async def cmd_reset(self):
        if self.mode == "MAINNET":
            return "Сброс дневных лимитов LIVE запрещён."
        a = self.acct()
        a.update({"pnl": 0.0, "stops": 0, "kill": False, "reason": ""})
        self.save_state()
        return "♻️ Сброс выполнен: дневной PnL = 0.00, стопов подряд = 0, Kill-Switch снят."

    async def cmd_unlock(self):
        if self.mode == "MAINNET":
            return "Снятие дневной блокировки LIVE запрещено."
        a = self.acct()
        a.update({"kill": False, "reason": "", "stops": 0})
        self.save_state()
        return "🔓 Kill-Switch снят (счётчик стопов обнулён, дневной PnL сохранён)."


async def main():
    logging.basicConfig(level=logging.INFO, stream=sys.stdout,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    if not config.TG_TOKEN:
        log.error("Не задан TELEGRAM_BOT_TOKEN")
        sys.exit(1)
    import fcntl
    config.validate()
    if not config.TG_CHAT_ID.isdigit():
        raise SystemExit("Нужен личный Telegram ID")
    with open(config.STATE_FILE + ".lock", "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        import signal
        loop = asyncio.get_running_loop()
        task = asyncio.current_task()
        loop.add_signal_handler(signal.SIGTERM, task.cancel)
        await Bot().run()


if __name__ == "__main__":
    asyncio.run(main())
