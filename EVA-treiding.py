"""Главный оркестратор: WS-потоки, детектор аномалий, ордера, позиции, Kill-Switch, Telegram."""
import asyncio
import hashlib
import csv
import hmac
import html
import json
import logging
import math
import signal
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
from pullback_confirmation import PullbackConfirmation, fresh_trade
from persistent_state import load_state as read_state, save_state as write_state, verify_volume
from eva_execution import Execution
from eva_shadow import Journal, Shadow
from eva_ownership import position_matches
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


CSV_COLS = ["закрыта_UTC", "открыта_UTC", "длит_мин", "режим", "монета", "сторона", "авто", "PnL", "комиссии", "причина",
            "вход", "выход", "объём", "скоринг", "сумма_баллов", "фаза", "ADX", "лента_x", "лента_принтов_с", "разъедание",
            "разъедание_$", "спуфинг", "откат_%", "спред_%", "SL_%", "TP_%", "БЕ_x_SL",
            "дельта", "объём_x", "альфа_%", "импульс_%", "фандинг_%", "24ч_%", "плита_x", "verified"]


def trades_csv(trades):
    """CSV для Excel (разделитель «;», десятичная запятая, UTF-8 с BOM). У сделок до обновления контекста сигнала нет."""
    import io

    def n(x, d=4):
        if x is None or x == "":
            return ""
        v = round(float(x), d)
        return str(int(v)) if d == 0 else str(v).replace(".", ",")

    def t(ts):
        return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%d %H:%M:%S") if ts else ""

    buf = io.StringIO()
    w = csv.writer(buf, delimiter=";")
    w.writerow(CSV_COLS)
    for tr in trades:
        c = tr.get("ctx") or {}
        op = tr.get("opened")
        w.writerow([
            t(tr.get("ts")), t(op), n((tr["ts"] - op) / 60, 1) if op else "", tr.get("mode", ""), tr.get("symbol", ""),
            tr.get("side", ""), int(bool(tr.get("auto"))), n(tr.get("pnl")), n(tr.get("fees")), tr.get("reason", ""),
            n(tr.get("entry"), 8), n(tr.get("exit"), 8), n(tr.get("qty"), 6),
            n(c.get("score"), 0), n(c.get("raw"), 0), c.get("phase", ""), n(c.get("adx"), 1), n(c.get("tps_x"), 1),
            n(c.get("tps"), 1), int(bool(c["erosion"])) if "erosion" in c else "", n(c.get("erosion_usd"), 0),
            int(bool(c["spoof"])) if "spoof" in c else "",
            n(c["pullback"] * 100, 0) if "pullback" in c else "",
            n(c.get("spread"), 3), n(c.get("sl_pct"), 2), n(c.get("tp_pct"), 2), n(c.get("be_x"), 1),
            n(c["delta"] * 100, 0) if "delta" in c else "", n(c.get("ratio"), 1), n(c.get("alpha"), 2), n(c.get("move"), 2),
            n(c["funding"] * 100, 4) if "funding" in c else "", n(c.get("ch24"), 1), n(c.get("wall"), 1), int(bool(tr.get("verified")))])
    return ("\ufeff" + buf.getvalue()).encode("utf-8")


def signal_ctx(r, p):
    """Контекст сигнала для журнала сделок (сохраняется вместе с позицией)."""
    e = r.get("erosion")
    return {"score": r["score"], "raw": r["raw_score"], "phase": r["phase"], "adx": round(r["adx"], 1),
            "tps_x": round(r["tps_x"], 2), "tps": round(r["tps"], 2), "erosion": bool(e),
            "erosion_usd": round(e["usd"]) if e else 0, "spoof": bool(r.get("spoof")),
            "pullback": config.PULLBACK_RETRACE_PCT, "spread": round(r["spread_pct"], 4),
            "sl_pct": round(r["sl_pct"], 3), "tp_pct": round(r["tp_pct"], 3), "be_x": r["be_x"],
            "delta": round(r["delta"], 3), "ratio": round(r["ratio"], 2), "alpha": round(r["alpha"], 3),
            "move": round(r["move"], 3), "funding": r["funding"], "ch24": round(r["ch24"], 2),
            "wall": round(r["wall_ratio"], 2), "market": bool(p.market)}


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
    __slots__ = ("d300", "d4", "d3", "sum300", "cnt300", "buy4", "sell4", "last", "since")

    def __init__(self):
        self.reset()

    def reset(self):
        self.d300, self.d4, self.d3 = deque(), deque(), deque()
        self.sum300 = self.buy4 = self.sell4 = 0.0
        self.cnt300 = 0
        self.last = 0.0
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
        self.stage="watch";self.watch=None;self.flow_epoch=None


class Bot:
    def __init__(self):
        self.mode = "DEMO"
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
        self.public_up = 0
        self.shards = 0
        self.bt_running = False
        self._bg = set()
        self.stopping=False
        self.account_generation=0
        self.shutdown=asyncio.Event();self.wake=asyncio.Event()
        self.notices=asyncio.Queue(maxsize=30)
        self.execution=Execution(self)
        self.shadow=Shadow(Journal(os.path.join(os.path.dirname(config.STATE_FILE),"eva-shadow-v1.jsonl")),config.MAX_OPEN_TRADES) if config.SHADOW_ONLY else None
        for sym,intent in self.state["execution_pending"].items():
            p=Pending(intent["res"],intent.get("order_id"),float(intent["qty"]),intent["auto"],intent["res"]["price"])
            p.stage="intent";self.pending[sym]=p

    # ---------- состояние ----------
    @property
    def positions(self):
        return self.state["positions"].setdefault(self.mode, {})

    def load_state(self):
        return read_state(config.STATE_FILE)

    def save_state(self):
        try:write_state(config.STATE_FILE,self.state)
        except Exception:
            self.state["auto"]=False
            if hasattr(self,"execution"):self.execution.ready=False
            raise

    def stop(self):
        self.stopping=True
        self.state["auto"]=False
        self.execution.ready=False
        self.shutdown.set()

    def queue_notice(self,text):
        try:self.notices.put_nowait(text)
        except asyncio.QueueFull:log.warning("EVA notice dropped")

    async def notice_loop(self):
        while not self.stopping:
            text=await self.notices.get()
            try:await asyncio.wait_for(self.tg.send(text),3)
            except Exception:log.warning("EVA notice failed")

    def acct(self):
        a = self.state["acct"].setdefault(self.mode, {"day": utc_day(), "pnl": 0.0, "stops": 0, "kill": False, "reason": ""})
        if a["day"] != utc_day():  # новый день UTC — дневные счётчики и Kill-Switch сбрасываются
            a.update({"day": utc_day(), "pnl": 0.0, "stops": 0, "kill": False, "reason": "", "legacy_guard_pnl":0.0})
        return a

    def spawn(self, coro):
        t = asyncio.create_task(coro)
        self._bg.add(t)
        t.add_done_callback(self._bg.discard)
        return t

    # ---------- запуск ----------
    async def run(self):
        await self.api.start()
        await self.tg.start()
        try:
            await self.api.load_instruments()
            await self.refresh_tickers()
            self.select_symbols()
            if self.shadow is None:await self.execution.reconcile()
            elif self.positions or self.execution.durable:
                raise RuntimeError("Shadow requires no unresolved owned trade state")
            try:
                if config.TG_TOKEN:await asyncio.wait_for(self.tg.set_commands(),3)
            except Exception:log.warning("Telegram menu update delayed")
            if self.shadow is None:self.private_task = self.spawn(self.private_ws())
            chunks = [self.symbols[i:i + config.WS_SHARD_SIZE] for i in range(0, len(self.symbols), config.WS_SHARD_SIZE)] or [[]]
            self.shards = len(chunks)
            for idx, ch in enumerate(chunks):
                self.spawn(self.public_ws(idx, ch + (["BTCUSDT"] if idx == 0 else [])))
            loops=[self.ticker_loop(),self.reconcile_loop() if self.shadow is None else self.shadow_loop()]
            if config.TG_TOKEN:loops.extend((self.tg_loop(),self.notice_loop()))
            for coro in loops:
                self.spawn(coro)
            for s_ in self.positions:
                self.set_phase(s_, "open")
            restored = len(self.positions)
            if self.shadow:self.queue_notice("EVA SHADOW: A/B/C, только public data, ордеров нет.")
            else:self.queue_notice(f"EVA Demo запущен на паузе. Монет {len(self.symbols)}, восстановления {restored}, сверка {'OK' if self.execution.ready else 'BLOCK'}.")
            loop=asyncio.get_running_loop()
            for sig in (signal.SIGTERM,signal.SIGINT):
                loop.add_signal_handler(sig,self.stop)
            await self.shutdown.wait()
        finally:
            self.stop()
            if self.shadow:
                for sym in list(self.shadow.active):self.shadow.censor(sym,"worker_stop",time.time())
            tasks=list(self._bg)
            for task in tasks:task.cancel()
            await asyncio.gather(*tasks,return_exceptions=True)
            await self.api.close()
            await self.tg.close()

    def mode_label(self):
        return "DEMO" if self.mode == "DEMO" else "MAINNET (LIVE)"

    async def refresh_tickers(self):
        res = await self.api.tickers()
        for t in res.get("list", []):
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
        self.symbols = cand
        for s in cand:
            self.flows.setdefault(s, Flow())
            self.books.setdefault(s, OrderBook(s))
        log.info("Отобрано монет: %d", len(cand))

    async def ticker_loop(self):
        while True:
            await asyncio.sleep(config.TICKER_REFRESH_SEC)
            try:
                await self.refresh_tickers()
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
            pinger, counted = None, False
            try:
                async with websockets.connect(url, ping_interval=None, max_size=2 ** 23) as ws:
                    for i in range(0, len(topics), 10):
                        await ws.send(json.dumps({"op": "subscribe", "args": topics[i:i + 10]}))
                    for s in symbols:
                        if s in self.flows:
                            self.flows[s].reset()  # после разрыва буфер недостоверен
                        if s in self.books:
                            self.books[s].reset()  # стакан придёт новым snapshot
                    self.public_up += 1
                    counted = True
                    pinger = asyncio.create_task(self._pinger(ws))
                    log.info("Public WS #%d подключён (%d тем)", idx, len(topics))
                    async for raw in ws:
                        self.on_public(raw)
            except asyncio.CancelledError:
                raise
            except Exception as e:  # noqa: BLE001
                log.warning("Public WS #%d: %s", idx, e)
            finally:
                if pinger:
                    pinger.cancel()
                if counted:
                    self.public_up = max(0, self.public_up - 1)
                    for sym in symbols:
                        if self.shadow:self.shadow.censor(sym,"public_disconnect",time.time())
                        if sym in self.flows:self.flows[sym].reset()
                        if sym in self.books:self.books[sym].reset()
                        if sym=="BTCUSDT":self.btc_hist.clear();self.btc_local=0
            await asyncio.sleep(3)

    def on_public(self, raw):
        try:
            msg = json.loads(raw)
            topic = msg.get("topic") or ""
            if topic.startswith("orderbook."):   # самый частый поток — обрабатываем первым и максимально дёшево
                bk = self.books.get(topic.rsplit(".", 1)[1])
                if bk is not None:
                    d, now_l = msg["data"], time.time()
                    ts=msg.get("cts") or msg.get("ts")
                    if ts is None:bk.reset();return
                    if bk.apply(msg.get("type")=="snapshot" or d.get("u")==1,d.get("b",()),d.get("a",()),now_l,event_ts=float(ts)/1000,update_id=d.get("u"),seq=d.get("seq")):
                        bk.scan(now_l)
                        sym=topic.rsplit(".",1)[1]
                        if self.shadow and sym in self.shadow.active:
                            fl=self.flows.get(sym);book=bk.lists(25)
                            vol=(fl.buy4+fl.sell4) if fl else 0
                            self.shadow.book(sym,now_l,book,float(ts)/1000,{"signed_aggression":(fl.buy4-fl.sell4)/vol if vol else None,"erosion_bid":bool(bk.recent_event("WALL_EROSION","b",now_l)),"erosion_ask":bool(bk.recent_event("WALL_EROSION","a",now_l))})
                return
            if not topic.startswith("publicTrade."):
                return
            sym, data = topic[12:], msg["data"]
            if sym == "BTCUSDT":
                accepted_ts=0
                for tr in data:
                    t=float(tr["T"])/1000
                    if not fresh_trade(t,time.time()):continue
                    sec = int(t)
                    p = float(tr["p"])
                    if not math.isfinite(p) or p<=0 or (self.btc_hist and sec<self.btc_hist[-1][0]):continue
                    accepted_ts=t
                    if self.btc_hist and self.btc_hist[-1][0] == sec:
                        self.btc_hist[-1][1] = p
                    else:
                        self.btc_hist.append([sec, p])
                if not self.btc_hist or not accepted_ts:return
                sec=self.btc_hist[-1][0]
                while self.btc_hist and self.btc_hist[0][0] < sec - 200:
                    self.btc_hist.popleft()
                self.btc_local = accepted_ts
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
                if not fresh_trade(t,now_l,fl.d4[-1][0] if fl.d4 else None) or not math.isfinite(p) or not math.isfinite(v) or min(p,v)<=0:continue
                fl.add(t, p, p * v, tr["S"] == "Buy")
                if self.shadow:self.shadow.trade(sym,t,p)
                if bk is not None:
                    bk.on_trade(t,p,v,tr["S"]=="Buy",now=now_l)
                now = t
            fl.trim(time.time())
            if now and fl.d4 and fresh_trade(fl.d4[-1][0],time.time()):self.check_signal(sym, fl)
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
        if not self.btc_hist or time.time()-self.btc_local>2 or self.btc_hist[-1][0]-self.btc_hist[0][0]<config.BTC_GUARD_WINDOW:return True
        ch = self.btc_change(config.BTC_GUARD_WINDOW)
        return (side == "LONG" and ch < -config.BTC_GUARD_PCT) or (side == "SHORT" and ch > config.BTC_GUARD_PCT)

    # ---------- Уровень 1: детектор ----------
    def check_signal(self, sym, fl):
        if self.stopping or not fl.d4 or not fresh_trade(fl.d4[-1][0],time.time()):return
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
            if self.shadow:self.shadow.event("reject",ts=nowl,symbol=sym,side=side,stage="L1",reason=why)

        if nowl - self.btc_local > 2 or not self.btc_hist or self.btc_hist[-1][0]-self.btc_hist[0][0]<config.BTC_GUARD_WINDOW:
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
               "tps": tps, "tps_avg": tps_avg, "tps_x": tps_x,"event_ts":fl.d4[-1][0],"flow_epoch":fl.since}
        log.info("L1 кандидат %s %s x%.1f Δ%.0f%% +%.2f%% α%.2f TPS x%.1f", sym, side, ratio, delta * 100, move, alpha, tps_x)
        self.spawn(self.process_signal(sig))

    # ---------- состояние монеты (symbol_state) ----------
    def st(self, sym):
        return self.symbol_state.setdefault(sym, {"phase": "idle", "until": self.state["cooldowns"].get(sym,0.0)})

    def set_phase(self, sym, phase, cooldown=0):
        s = self.st(sym)
        s["phase"] = phase
        if cooldown:
            s["until"] = time.time() + cooldown
            self.state["cooldowns"][sym]=s["until"]

    def release_symbol(self, sym, cooldown):
        """Монета свободна, но на паузе: CANCEL_COOLDOWN_SEC после отмены, TRADE_COOLDOWN_SEC после сделки."""
        self.set_phase(sym, "idle", cooldown)
        self.active.pop(sym, None)
        self.save_state()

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
            if bk is None or not bk.fresh(time.time()):
                if self.shadow:self.shadow.event("reject",ts=time.time(),symbol=sym,side=sig["side"],stage="L2",reason="book_stale")
                return
            candles=await self.api.klines(sym,"1",config.KLINES_LIMIT)
            fl=self.flows[sym]
            if (not bk.fresh(time.time()) or fl.since!=sig["flow_epoch"] or not fl.d4
                    or fl.d4[0][0]>sig["event_ts"] or time.time()-sig["event_ts"]>4
                    or not fresh_trade(fl.d4[-1][0],time.time())):
                if self.shadow:self.shadow.event("reject",ts=time.time(),symbol=sym,side=sig["side"],stage="L2",reason="signal_stale_after_klines")
                return
            book=bk.lists(25)
            if bk is not None:  # разъедание: ask-плотность съедают покупатели (LONG), bid-плотность — продавцы (SHORT)
                wall_side, now_t = ("a" if sig["side"] == "LONG" else "b"), time.time()
                sig["erosion"] = bk.recent_event("WALL_EROSION", wall_side, now_t)
                sig["spoof"] = bk.recent_event("SPOOFING", wall_side, now_t)
            sig["cur_price"] = self.flows[sym].last
            res, why = analyze(sig, candles, book, self.tickers.get(sym))
            if not res:
                log.info("L2 отказ %s %s: %s", sym, sig["side"], why)
                if self.shadow:self.shadow.event("reject",ts=time.time(),symbol=sym,side=sig["side"],stage="L2",reason=why)
                return
            res["ts"] = sig["event_ts"]
            if self.shadow:
                if res["gate_ok"] and res["score"]>=res["min_score"]:
                    self.spawn(self.shadow_watch(res))
                else:self.shadow.event("reject",ts=time.time(),symbol=sym,side=res["side"],stage="score",reason="score_or_regime")
                return
            sid = str(int(res["ts"] * 1000) % 10 ** 9)
            res["sid"] = sid
            card = Card(res, sid)
            card.body = self.format_card(res)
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

    @staticmethod
    def exit_markup(sym):
        return {"inline_keyboard": [[{"text": "🛑 ВЫЙТИ ИЗ СДЕЛКИ (Рынок)", "callback_data": f"x:{sym}"}]]}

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
        return (f"Фаза {r['phase']}; ADX {r['adx']:.1f}, скоринг {r['score']}/100. "
                "После отката необходима свежая подтвержденная реакция; три цели рассчитываются по фактическому входу.")

    def decision_skip(self, why, r=None):
        txt = f"⏸ <b>РЕШЕНИЕ БОТА: ВХОД ПРОПУЩЕН (ожидание решения)</b>\nПричина: {esc(str(why).rstrip('.'))}."
        return txt + ("\n" + self.influence(r) if r else "")

    def decision_ok(self,r,auto,market=False):
        return "Наблюдение: после отката 40% необходимы свежие направленные принты и возврат зоны. Только ограниченный IOC."

    @staticmethod
    def sl_basis(r):
        raw = max(r["vol_sl"], r["struct_sl"])
        if raw < config.MIN_SL_PCT:
            return f"минимум коридора {config.MIN_SL_PCT:g}%"
        if raw > config.MAX_SL_PCT:
            return f"максимум коридора {config.MAX_SL_PCT:g}%"
        return f"ATR×{config.ATR_MULT:g}" if r["vol_sl"] >= r["struct_sl"] else f"структура +{config.STRUCT_BUFFER_PCT:g}%"

    def format_card(self,r):
        return (f"<b>{esc(r['symbol'])} {r['side']} — DEMO кандидат</b>\n"
                f"Импульс {r['move']:.2f}% / 4с, объём x{r['ratio']:.1f}, дельта {r['delta']*100:.0f}%. "
                f"Скоринг {r['score']}/100, {r['phase']}.\n"
                f"Зона отката 40% {fp(r['limit'])}; структурный SL {fp(r['sl_price'])}. "
                "Только после подтверждения продолжения; это не исполненная сделка. "
                "3 части с учетом комиссий; BE только после фактического полного TP1.")

    # ---------- Уровень 3: вход (лимит на откат или рынок, если цена уже в зоне отката) ----------
    async def shadow_loop(self):
        while not self.stopping:
            self.shadow.sweep(time.time())
            await asyncio.sleep(.5)

    async def shadow_watch(self,res):
        sym,side=res["symbol"],res["side"]
        if sym in self.pending or sym in self.shadow.active:return
        p=Pending(res,None,0,False,res["price"])
        p.flow_epoch=res["flow_epoch"]
        p.watch=PullbackConfirmation(side,res["start"],res["peak"],res["event_ts"],ttl=config.ORDER_TTL)
        self.pending[sym]=p;self.set_phase(sym,"pending")
        admitted=False
        try:
            while time.time()<=p.watch.deadline and not self.stopping:
                quote=self.execution._quote(p,shadow=True)
                if quote:
                    limit,plan=quote
                    meta={k:res.get(k) for k in ("phase","score","adx","delta","ratio","move","alpha","tps_x","spread_pct","liq5","event_ts")}
                    meta["signed_aggression"]=(2*res["delta"]-1)*(1 if side=="LONG" else -1)
                    meta["confirmation_ts"]=time.time()
                    bk=self.books[sym].lists(10)
                    meta["entry_quote"]=bk["a" if side=="LONG" else "b"][0][0]
                    admitted=self.shadow.start(sym,side,limit,plan,time.time(),meta)
                    break
                await asyncio.sleep(.1)
        finally:
            self.pending.pop(sym,None)
            self.st(sym).update(phase="idle",until=time.time()+(config.TRADE_COOLDOWN_SEC if admitted else config.CANCEL_COOLDOWN_SEC))
            if not admitted:self.shadow.event("reject",ts=time.time(),symbol=sym,side=side,stage="confirmation",reason="no_safe_quote_or_capacity")

    async def place_entry(self,res,auto,card=None,market_zone=False):
        if self.shadow:return False,"SHADOW: реальные ордера запрещены"
        sym,side=res["symbol"],res["side"]
        if (self.stopping or not self.execution.ready or self.acct()["kill"] or (auto and not self.state["auto"])
                or sym in self.positions or sym in self.pending or len(self.positions)+len(self.pending)>=config.MAX_OPEN_TRADES):
            return False,"защита счёта, пауза или лимит"
        f=self.flows.get(sym);bk=self.books.get(sym)
        born=res.get("event_ts",0)
        if (not f or not f.d4 or f.since!=res.get("flow_epoch") or f.d4[0][0]>born
                or time.time()-born>4 or not bk or not bk.fresh(time.time())):
            return False,"устаревший сигнал/стакан"
        if not res["gate_ok"] or res["score"]<res["min_score"]:
            return False,"фильтры не подтверждают вход"
        p=Pending(res,None,0,auto,res["price"])
        p.card=card;p.flow_epoch=f.since
        p.watch=PullbackConfirmation(side,res["start"],res["peak"],born,ttl=config.ORDER_TTL)
        p.res["ctx"]=signal_ctx(res,p)
        self.pending[sym]=p;self.set_phase(sym,"pending")
        if card:card.decision=self.decision_ok(res,auto)
        p.task=self.spawn(self.monitor_pending(p))
        return True,"Ожидаем фактический откат и подтверждение продолжения; ордер еще не выставлен"

    async def monitor_pending(self,p):
        sym=p.symbol
        try:
            while time.time()<=p.watch.deadline and not self.stopping and not p.cancel_requested:
                if p.auto and not self.state["auto"]:break
                if self.acct()["kill"] or not self.public_up or self.btc_against(p.side):break
                if not self.flows.get(sym) or self.flows[sym].since!=p.flow_epoch:break
                status=p.watch.update(self.flows[sym].d4,time.time())
                if status in ("invalid","expired"):break
                if status=="confirmed" and await self.execution.submit_watch(p):
                    self.wake.set()
                    return
                await asyncio.sleep(.2)
        except Exception as e:
            self.execution.ready=False
            log.warning("EVA watch error %s %s",sym,type(e).__name__)
        finally:
            if sym not in self.execution.durable and sym not in self.positions:
                self.pending.pop(sym,None);self.release_symbol(sym,config.CANCEL_COOLDOWN_SEC)
                self.queue_notice(f"{sym}: подтвержденный вход не выполнен; нового ордера нет.")

    async def reconcile_loop(self):
        while not self.stopping:
            await self.execution.reconcile()
            try:await asyncio.wait_for(self.wake.wait(),config.PENDING_POLL_SEC if self.execution.durable else 1)
            except asyncio.TimeoutError:pass
            self.wake.clear()
            await asyncio.sleep(.1)

    async def handle_close(self,sym):
        await self.execution.reconcile()

    async def check_kill(self):
        # Global/account daily risk is checked authoritatively before any new IOC.
        a=self.acct()
        if a["pnl"]<=-config.DAILY_LOSS_LIMIT or a["stops"]>=config.MAX_CONSECUTIVE_STOPS:
            a["kill"]=True;a["reason"]="лимит риска";self.state["auto"]=False;self.save_state()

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
                async with websockets.connect(config.ENDPOINTS[self.mode]["private_ws"], ping_interval=None,
                                              max_size=2 ** 22) as ws:
                    exp = int((time.time() + 10) * 1000)
                    sign = hmac.new(secret.encode(), f"GET/realtime{exp}".encode(), hashlib.sha256).hexdigest()
                    await ws.send(json.dumps({"op":"auth","args":[key,exp,sign]}))
                    auth=json.loads(await asyncio.wait_for(ws.recv(),10))
                    if not auth.get("success"):raise RuntimeError("private auth rejected")
                    self.private_ok=True
                    log.info("Private WS auth: True")
                    await ws.send(json.dumps({"op":"subscribe","args":["position","execution","order"]}))
                    pinger = asyncio.create_task(self._pinger(ws))
                    async for raw in ws:
                        self.on_private(json.loads(raw))
            except asyncio.CancelledError:
                raise
            except Exception as e:  # noqa: BLE001
                log.warning("Private WS: %s", e)
            finally:
                self.private_ok = False
                self.account_generation+=1
                if pinger:
                    pinger.cancel()
            await asyncio.sleep(5)

    def on_private(self,msg):
        if msg.get("op")=="auth":
            self.private_ok=bool(msg.get("success"))
            log.info("Private WS auth: %s",self.private_ok)
        if msg.get("topic") in ("order","position","execution"):
            self.account_generation+=1
            self.wake.set()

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
        "/reset": "reset", "сброс": "reset", "/unlock": "unlock", "/export": "export", "экспорт": "export",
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
        if chat != config.TG_CHAT_ID:
            return
        data = cb.get("data", "")
        toast, alert = "", False
        try:
            if data.startswith("enter:"):
                toast, alert = await self.cb_enter(data[6:])
            elif data.startswith("skip:"):
                toast, alert = await self.cb_skip(data[5:])
            elif data.startswith("x:"):
                toast = await self.close_or_cancel(data[2:])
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
        return "Наблюдаем подтверждение отката; ордера ещё нет", False

    async def cb_skip(self, sid):
        card = self.live_card(sid)
        if not card:
            return "Карточка уже неактуальна", True
        sym = card.symbol
        if sym in self.execution.durable:
            return "IOC уже сверяется; дубликаты и слепая отмена запрещены", True
        if sym in self.pending:
            p = self.pending[sym]
            p.cancel_requested, p.cancel_reason = True, "SKIP"
            return "Наблюдение отменено", False
        if sym in self.positions:
            return "Позиция уже открыта — используйте «Выйти»", True
        self.release_symbol(sym, config.CANCEL_COOLDOWN_SEC)
        await self.card_update(card, "⏭", f"ПРОПУЩЕНО ПОЛЬЗОВАТЕЛЕМ (пауза по монете {config.CANCEL_COOLDOWN_SEC // 60} мин)", done=True)
        return "Пропущено", False

    async def close_or_cancel(self,sym):
        if self.shadow:return "SHADOW: ордера запрещены."
        if sym in self.pending and sym not in self.execution.durable:
            self.pending[sym].cancel_requested=True
            return f"{sym}: наблюдение отменено."
        if sym in self.execution.durable:
            return f"{sym}: IOC сверяется; неизвестный ордер не отменяется повторно вслепую."
        async with self.execution.lock:
            await self.execution.reconcile_locked()
            owner=self.positions.get(sym)
            if not owner or not owner.get("link"):
                return "Нет подтвержденной собственной позиции."
            pos,orders,_=await self.execution.snapshot();p=pos.get(sym)
            if not p or any(r.get("symbol")==sym and not self.execution._owner_order(r,sym,owner) for r in orders):
                return "Закрытие заблокировано: неизвестная позиция/ордер."
            fills,_,_,_,unknown=await self.execution._exit_fills(sym,owner)
            i=self.api.instruments.get(sym)
            if unknown or not i or not position_matches(p,sym,owner["side"],Decimal(owner["qty_exact"])-fills,owner["entry_exact"],i["tick"]):
                return "Закрытие заблокировано: количество не подтверждено."
            await self.execution.request_close(sym,owner,p,"manual_owned_close")
            return "Запрошено reduce-only закрытие; исполнение проверяется."

    # ---------- команды ----------
    async def cmd_start(self):
        return "👋 Бот запущен. Меню — кнопки внизу. /status — текущее состояние."

    async def cmd_status(self):
        if self.shadow:return f"SHADOW A/B/C — только публичные данные, без ордеров. Монет {len(self.symbols)}, public WS {self.public_up}/{self.shards}, эпизодов {len(self.shadow.active)}, журнал {self.shadow.journal.size} байт, запись {'BLOCK' if self.shadow.journal.failed else 'OK'}. Состояние биржевого счёта не проверялось."
        a = self.acct()
        lines = ["📊 <b>Статус</b>",
                 f"Режим: <b>{self.mode_label()}</b>",
                 f"Авто-торговля: <b>{'ВКЛ' if self.state['auto'] else 'ВЫКЛ'}</b> (скоринг ≥ {config.MIN_AUTO_SCORE} в тренде / ≥ {config.RANGE_MIN_AUTO_SCORE} во флэте, маржа {config.MARGIN_USDT:g} USDT, плечо x{config.LEVERAGE})",
                 f"Kill-Switch: <b>{'🚨 АКТИВЕН — ' + a['reason'] if a['kill'] else 'выкл'}</b>",
                 f"Дневной PnL новых подтвержденных сделок: <b>{money(a['pnl'])} USDT</b> (лимит -{config.DAILY_LOSS_LIMIT:g}) | стопов подряд: {a['stops']}/{config.MAX_CONSECUTIVE_STOPS}"]
        try:
            b = await self.api.balance()
            lines.append(f"Баланс USDT: кошелёк <b>{b['wallet']:.2f}</b> | доступно <b>{b['avail']:.2f}</b> | "
                         f"в марже {b['margin_used']:.2f} | нереализ. PnL {money(b['upnl'])}")
            if b["equity_all"] - b["wallet"] - b["upnl"] > max(5.0, b["wallet"] * 0.05):
                lines.append(f"Весь счёт со всеми активами ≈ {b['equity_all']:.2f} USD (на демо-счёте есть и другие монеты)")
        except Exception as e:  # noqa: BLE001
            lines.append(f"Баланс: недоступен ({str(e)[:60]})")
        lines.append(self.positions_text())
        lines.append(f"Наблюдений/IOC: {len(self.pending)}; сверка {'OK' if self.execution.ready else 'BLOCK'}")
        if self.execution.blockers:lines.append("Причина: "+esc(", ".join(self.execution.blockers)))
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
            last = fl.last if fl and fl.last else pos["entry"]
            d = 1 if pos["side"] == "LONG" else -1
            pct = (last - pos["entry"]) / pos["entry"] * 100 * d
            out.append(f"• {pos['side']} {sym} {pos['qty']:g} @ {fp(pos['entry'])} | {pct:+.2f}% (нереализ. оценка {money(pct/100*pos['qty']*pos['entry'])} USDT)"
                       f"{' 🔒BE' if pos.get('be_done') and pos.get('link') else ''}{' [legacy — не сверено]' if not pos.get('link') else ''}")
        return "\n".join(out)

    async def cmd_stats(self):
        if self.shadow:
            from eva_shadow_report import report
            if not self.shadow.journal.path.exists():return "SHADOW: пока нет данных."
            r=await asyncio.to_thread(report,self.shadow.journal.path)
            lines=[f"SHADOW: {r['paired']} парных модельных исходов, цель 100–200+, пропущено {r['censored']}, незавершено {r['incomplete']}. Не биржевой PnL."]
            for v,x in r["groups"].get("all",{}).items():lines.append(f"{v}: net {x['net']:+.4f}, exp {x['expectancy']}, PF {x['pf']}, DD {x['drawdown']}, fee {x['fees']}")
            return "\n".join(lines)
        legacy=[t for t in self.state["trades"] if t.get("mode")==self.mode and not t.get("verified")]
        tr=[t for t in self.state["trades"] if t.get("mode")==self.mode and t.get("verified")]
        if not tr:
            return f"Новых подтвержденных сделок нет; сохранено прежних записей: {len(legacy)} (не сверены новой логикой)."
        wins = [t["pnl"] for t in tr if t["pnl"] > 0]
        losses = [t["pnl"] for t in tr if t["pnl"] <= 0]
        total = sum(t["pnl"] for t in tr)
        pf = sum(wins) / abs(sum(losses)) if losses and sum(losses) != 0 else float("inf")
        week = sum(t["pnl"] for t in tr if time.time() - t["ts"] < 7 * 86400)
        by = {}
        for t in tr:
            by[t["reason"]] = by.get(t["reason"], 0) + 1
        best, worst = max(tr, key=lambda t: t["pnl"]), min(tr, key=lambda t: t["pnl"])
        return "\n".join([
            f"📈 <b>Подтверждённые сделки</b> ({self.mode_label()}, {len(tr)}; legacy {len(legacy)} отдельно)",
            f"Винрейт: <b>{len(wins)/len(tr)*100:.0f}%</b> ({len(wins)} плюс / {len(losses)} минус/ноль)",
            f"Суммарный PnL: <b>{money(total)} USDT</b> | за 7 дней: {money(week)} | сегодня: {money(self.acct()['pnl'])}",
            f"Средняя сделка: {money(total/len(tr))} | Profit factor: {'∞' if pf == float('inf') else f'{pf:.2f}'}",
            f"Лучшая: {best['symbol']} {money(best['pnl'])} | худшая: {worst['symbol']} {money(worst['pnl'])}",
            "Причины закрытия: " + ", ".join(f"{k} — {v}" for k, v in by.items()),
        ] + ([f"Комиссии (уже учтены в PnL): -{sum(t['fees'] for t in tr if t.get('fees')):.2f} USDT"]
             if any(t.get("fees") for t in tr) else []))

    async def cmd_trades(self):
        lines = ["🧾 <b>Мои сделки</b>", self.positions_text()]
        for sym, p in self.pending.items():
            left = max(0, int(config.ORDER_TTL - (time.time() - p.created)))
            lines.append(f"⏳ {p.side} {sym}: лимитка @ {fp(p.res['limit'])} (ещё ~{left}с)")
        tr = [t for t in self.state["trades"] if t.get("mode") == self.mode][-10:][::-1]
        if tr:
            lines.append("\nПоследние закрытые:")
            for t in tr:
                dt = datetime.fromtimestamp(t["ts"], timezone.utc).strftime("%d.%m %H:%M")
                lines.append(f"{'✅' if t['pnl'] > 0 else '❌'} {t['symbol']} {t['side']} {money(t['pnl'])} USDT — {t['reason']} ({dt} UTC){' [legacy — не сверено]' if not t.get('verified') else ''}")
        rows = [[{"text": f"🛑 {s}", "callback_data": f"x:{s}"}] for s in list(self.positions) + list(self.pending)]
        return "\n".join(lines), ({"inline_keyboard": rows} if rows else None)

    async def cmd_backtest(self):
        if self.shadow:return await self.cmd_stats()
        return "Старый минутный бэктест не воспроизводит 4с ленту, откат и исполнение. Используйте отдельный частичный replay V2; прибыльность не подтверждена."

    async def cmd_auto_on(self):
        if self.shadow:return "SHADOW: A/B/C активен, торговые ордера запрещены."
        if not self.execution.ready or self.acct()["kill"]:
            return "Входы заблокированы до подтвержденной сверки и отсутствия лимита риска."
        if not self.api.key:
            return f"❌ Нет API-ключей для режима {self.mode_label()} — авто-торговля не включена."
        self.state["auto"] = True
        self.save_state()
        warn = "\n⚠️ <b>РЕАЛЬНЫЕ ДЕНЬГИ</b>" if self.mode == "MAINNET" else ""
        return (f"🤖 Авто-торговля <b>ВКЛ</b> ({self.mode_label()}): скоринг ≥ {config.MIN_AUTO_SCORE}, "
                f"маржа {config.MARGIN_USDT:g} USDT, плечо x{config.LEVERAGE}.{warn}")

    async def cmd_auto_off(self):
        if self.shadow:return "SHADOW: биржевая торговля уже запрещена."
        self.state["auto"] = False
        self.save_state()
        return "🤖 Авто-торговля <b>ВЫКЛ</b>. Сигналы приходят карточками с кнопкой «ВОЙТИ»."

    async def cmd_live_on(self):
        return "EVA работает только на DEMO; LIVE отключён."

    async def cmd_live_off(self):
        return "Только DEMO."

    async def switch_mode(self,mode):
        return "Переключение LIVE отключено."

    async def cmd_exited(self):
        if self.shadow:return "SHADOW: биржевой счёт не сверяется."
        await self.execution.reconcile()
        return "Сверка выполнена; неизвестные позиции/ордера не присваиваются и не отменяются."

    async def cmd_export(self):
        """Выгрузка журнала: CSV для Excel + полный state.json (без API-ключей)."""
        tr = self.state["trades"]
        if not tr:
            return "Пока нет сделок для выгрузки."
        with_ctx = sum(1 for t in tr if t.get("ctx"))
        await self.tg.send_document(trades_csv(tr), f"trades_{utc_day()}.csv",
                                    f"Сделок: {len(tr)} (с контекстом сигнала: {with_ctx}). Разделитель «;», десятичная запятая. "
                                    f"Старая история сохранена; полe verified отличает новые сверенные сделки.")
        await self.tg.send_document(json.dumps(self.state, ensure_ascii=False, indent=1).encode("utf-8"),
                                    "state.json", "Полное состояние бота (ключей API в нём нет)")
        return None

    async def cmd_reset(self):
        return "Подтвержденный дневной PnL и лимиты риска не сбрасываются вручную; журнал сохранен."

    async def cmd_unlock(self):
        if self.acct()["kill"]:return "Лимит риска действует до следующего UTC дня."
        return "Лимит риска не активен."

async def main():
    verify_volume()
    if os.getenv("RAILWAY_SERVICE_ID") and os.path.realpath(config.STATE_FILE)!="/data/state.json":raise RuntimeError("EVA state path mismatch")
    logging.basicConfig(level=logging.INFO, stream=sys.stdout,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    log.info("EVA Demo config margin=%s leverage=%s max=%s day=%s risk=%s legacy aliases ignored=%s",config.MARGIN_USDT,config.LEVERAGE,config.MAX_OPEN_TRADES,config.DAILY_LOSS_LIMIT,config.RISK_BUDGET_USDT,config.LEGACY_IGNORED)
    if not config.TG_TOKEN and not config.SHADOW_ONLY:
        log.error("Не задан TELEGRAM_BOT_TOKEN")
        sys.exit(1)
    await Bot().run()


if __name__ == "__main__":
    asyncio.run(main())
