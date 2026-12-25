"""Локальный стакан (Bybit orderbook.50) в памяти + детектор «разъедания» плотностей.

Лёгкость: на каждую дельту — только обновление двух словарей (O(число изменённых уровней)).
Тяжёлый анализ (топ-20, поиск плотностей) — не чаще OB_SCAN_SEC на монету. Хранится максимум ~OB_DEPTH уровней.
"""
import heapq
import math
import time
from collections import deque

import config


def exec_check(book, notional):
    """Проверка спреда и реальной ликвидности перед входом.
    book = {"b": [(price, size), ...] от лучшей, "a": [...]}. Возвращает (ok, причина, спред_%, ликвидность_USD)."""
    bids, asks = book.get("b") or [], book.get("a") or []
    if not bids or not asks:
        return False, "пустой стакан", 0.0, 0.0
    try:
        if any(not math.isfinite(p) or not math.isfinite(q) or p<=0 or q<=0
               for p,q in bids[:5]+asks[:5]):
            raise ValueError
        if bids[0][0]>=asks[0][0]:
            raise ValueError
        if any(bids[i][0]<=bids[i+1][0] for i in range(min(len(bids),5)-1)) or any(asks[i][0]>=asks[i+1][0] for i in range(min(len(asks),5)-1)):
            raise ValueError
    except (TypeError,ValueError,IndexError):
        return False, "невалидный или пересечённый стакан", 0.0, 0.0
    spread = (asks[0][0] - bids[0][0]) / bids[0][0] * 100
    liq = min(sum(p * s for p, s in bids[:5]), sum(p * s for p, s in asks[:5]))
    if spread > config.MAX_SPREAD_PCT:
        return False, f"спред {spread:.3f}% > {config.MAX_SPREAD_PCT:g}%", spread, liq
    need = notional * config.LIQ_MULT
    if liq < need:
        return False, f"ликвидность 5 уровней ${liq:,.0f} < x{config.LIQ_MULT:g} позиции (${need:,.0f})", spread, liq
    return True, "", spread, liq


class Wall:
    __slots__ = ("hist", "seen")

    def __init__(self):
        self.hist = deque()   # (t, размер) за последние WALL_TRACK_SEC
        self.seen = 0.0       # когда последний раз проходила критерии плотности


class OrderBook:
    def __init__(self, symbol):
        self.symbol = symbol
        self.trades = deque()   # (t, price, size, is_buy) за ~6 секунд — для сверки с лентой
        self.events = deque(maxlen=30)
        self.reset()

    def reset(self):
        self.bids, self.asks = {}, {}
        self.walls = {}
        self.trades.clear()
        self.events.clear()
        self.ready, self.upd, self.last_scan = False, 0.0, 0.0
        self.event_ts = 0.0
        self.update_id = self.seq = None

    # ---------- поток ----------
    def apply(self, snapshot, b, a, now, *, event_ts=None, update_id=None, seq=None):
        """Apply exchange snapshot/delta. Timestamps are epoch seconds; sequence IDs must be integers.
        Duplicate/older deltas never renew freshness. A malformed/crossed update
        invalidates the book until a new snapshot. Sequence numbers need not be
        consecutive; Bybit does not promise +1 for this topic.
        """
        if not snapshot and not self.ready:
            return False
        try:
            if (not isinstance(update_id,int) or isinstance(update_id,bool) or update_id<=0
                or not isinstance(seq,int) or isinstance(seq,bool) or seq<=0
                or not math.isfinite(event_ts) or not -.5<=now-event_ts<=2):
                raise ValueError
        except (TypeError,ValueError):
            self.reset()
            return False
        if self.ready and event_ts<self.event_ts:
            return False
        # Service reset u=1/snapshot replaces the whole book. Ignore exact
        # duplicate snapshot; never refresh freshness from repeated sequence.
        if self.ready and not snapshot:
            if update_id<=self.update_id and seq<=self.seq:
                return False
            if update_id<=self.update_id or seq<=self.seq:
                self.reset()
                return False
        if (self.ready and snapshot and update_id==self.update_id and seq==self.seq
                and event_ts<=self.event_ts):
            return False
        try:
            rows=[]
            for side in (b,a):
                parsed=[]
                for p,q in side:
                    p,q=float(p),float(q)
                    if not math.isfinite(p) or not math.isfinite(q) or p<=0 or q<0:
                        raise ValueError
                    parsed.append((p,q))
                if len({p for p,_ in parsed})!=len(parsed):
                    raise ValueError
                rows.append(parsed)
        except (TypeError,ValueError,OverflowError):
            self.reset()
            return False
        if snapshot:
            self.reset()
        for book, side in ((self.bids,rows[0]),(self.asks,rows[1])):
            for p,sz in side:
                if sz==0:
                    book.pop(p,None)
                else:
                    book[p]=sz
        keep=config.OB_DEPTH
        if len(self.bids)>keep+15:
            self.bids=dict(heapq.nlargest(keep,self.bids.items()))
        if len(self.asks)>keep+15:
            self.asks=dict(heapq.nsmallest(keep,self.asks.items()))
        if not self.bids or not self.asks or max(self.bids)>=min(self.asks):
            self.reset()
            return False
        self.ready,self.upd,self.event_ts=True,now,event_ts
        self.update_id,self.seq=update_id,seq
        return True

    def on_trade(self, event_ts, price, size, is_buy, now=None):
        now=time.time() if now is None else now
        if (not all(math.isfinite(x) for x in (event_ts,price,size))
            or not -.5<=now-event_ts<=2 or price<=0 or size<=0
            or (self.trades and event_ts<self.trades[-1][0])):
            return False
        tr=self.trades
        tr.append((event_ts,price,size,is_buy))
        lim=event_ts-config.WALL_TRACK_SEC-1
        while tr and tr[0][0]<lim:
            tr.popleft()
        return True

    def fresh(self, now, ttl=3.0):
        return (self.ready and bool(self.bids) and bool(self.asks)
                and max(self.bids)<min(self.asks)
                and 0<=now-self.upd<=ttl and -.5<=now-self.event_ts<=min(ttl,2))

    def lists(self, n=25):
        """Стакан в формате REST-клиента: списки (цена, объём) от лучшей цены."""
        return {"b": heapq.nlargest(n, self.bids.items()), "a": heapq.nsmallest(n, self.asks.items())}

    # ---------- детектор плотностей ----------
    def _executed(self, side, price, since):
        """Объём (в монетах) рыночных сделок по цене плотности: покупки съедают ask-плотность, продажи — bid."""
        tol = price * 0.0002
        tot = 0.0
        for t, p, s, buy in self.trades:
            if t < since:
                continue
            if side == "a" and buy and p >= price - tol:
                tot += s
            elif side == "b" and not buy and p <= price + tol:
                tot += s
        return tot

    def scan(self, now):
        if not self.fresh(now) or now - self.last_scan < config.OB_SCAN_SEC:
            return
        self.last_scan = now
        mid = (max(self.bids) + min(self.asks)) / 2
        lo, hi = mid * (1 - config.WALL_RANGE_PCT / 100), mid * (1 + config.WALL_RANGE_PCT / 100)
        for side, lvls in (("b", heapq.nlargest(20, self.bids.items())), ("a", heapq.nsmallest(20, self.asks.items()))):
            if len(lvls) < 5:
                continue
            thr = config.WALL_ORDER_X * sum(s for _, s in lvls) / len(lvls)
            for p, s in lvls:
                if s >= thr and lo <= p <= hi:
                    w = self.walls.get((side, p))
                    if w is None:
                        w = self.walls[(side, p)] = Wall()
                    w.hist.append((now, s))
                    w.seen = now
        keep_ratio = 1 - config.WALL_DROP_PCT / 100
        for key, w in list(self.walls.items()):
            side, p = key
            cur = (self.bids if side == "b" else self.asks).get(p, 0.0)
            if w.seen != now:
                w.hist.append((now, cur))
            while w.hist and now - w.hist[0][0] > config.WALL_TRACK_SEC:
                w.hist.popleft()
            peak = max(s for _, s in w.hist) if w.hist else 0.0
            if peak > 0 and cur <= keep_ratio * peak:      # плотность сократилась > 60%
                gone = peak - cur
                done = self._executed(side, p, now - config.WALL_TRACK_SEC)
                kind = "WALL_EROSION" if done >= config.EROSION_TRADE_RATIO * gone else "SPOOFING"
                self.events.append({"t": now, "kind": kind, "side": side, "price": p,
                                    "usd": gone * p, "exec_usd": done * p})
                del self.walls[key]
            elif now - w.seen > config.WALL_TRACK_SEC:   # перестала быть плотностью, но не пропала — забываем
                del self.walls[key]

    def recent_event(self, kind, wall_side, now, ttl=None):
        if not self.fresh(now):
            return None
        ttl = config.EROSION_EVENT_TTL if ttl is None else ttl
        for ev in reversed(self.events):
            if now - ev["t"] > ttl:
                break
            if ev["kind"] == kind and ev["side"] == wall_side:
                return ev
        return None
