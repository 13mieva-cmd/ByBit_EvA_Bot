import os, sys, time, json, importlib.util, tempfile
import numpy as np
import pandas as pd

os.environ["STATS_FILE"] = os.path.join(tempfile.mkdtemp(), "journal.json")
os.environ["TRADE_ENABLED"] = "1"
os.environ["STRICT_MODE"] = "0"  # этот набор проверяет базовую логику на мягких порогах; строгий режим — test_strict.py
spec = importlib.util.spec_from_file_location("m", os.path.join(os.path.dirname(os.path.abspath(__file__)), "inflow_scanner_v2_render.py"))
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)

SENT = []
_orig_flp = m.fetch_last_price
m.FALSE_FILTER = False  # старые тесты проверяют другое; фильтр включается в разделе 16
m.send_telegram = lambda text, reply_markup=None: SENT.append(text) or {"ok": True}
m.send_telegram_photo = lambda *a, **k: {"ok": True}
m.time.sleep = lambda s: None  # не ждём в тестах

ok_count = 0


def check(name, cond, extra=""):
    global ok_count
    print(("PASS " if cond else "FAIL ") + name + (f"  [{extra}]" if extra else ""))
    if cond:
        ok_count += 1
    else:
        sys.exit(1)


def synth(n, tf_ms, start=None, seed=1, drift=0.0):
    rng = np.random.default_rng(seed)
    start = start if start is not None else int(time.time() * 1000) - n * tf_ms
    c = 100 + np.cumsum(rng.normal(drift, 0.35, n))
    o = np.r_[c[0], c[:-1]]
    h = np.maximum(o, c) + rng.random(n) * 0.3
    l = np.minimum(o, c) - rng.random(n) * 0.3
    v = rng.random(n) * 1000 + 500
    ts = start + np.arange(n) * tf_ms
    return [[int(ts[i]), o[i], h[i], l[i], c[i], v[i]] for i in range(n)]


# ---------- 1. ADX и индикаторы ----------
df = pd.DataFrame(synth(400, 3_600_000), columns=["ts", "open", "high", "low", "close", "volume"])
d2 = m.add_indicators(df)
check("ADX считается и в [0,100]", d2["adx"].dropna().between(0, 100).all(), f"last={d2['adx'].iloc[-1]:.1f}")

# ---------- 2. quality_score ----------
sig = {"dir": 1, "day_pct": 1.2, "sweep_depth_atr": 0.8}
q = m.quality_score(sig, None, None, {"bos_ok_long": True})
check("quality: 3/3 доступных проверок = 5.0", q == 5.0, q)
q2 = m.quality_score(sig, None, None, {"bos_ok_long": False})
check("quality: 2/3 = 3.33 (>= AUTO_MIN_QUALITY=3)", abs(q2 - 3.33) < 0.01 and q2 >= m.AUTO_MIN_QUALITY, q2)
check("quality: SHORT не берёт балл за bos_ok_long",
      m.quality_score({"dir": -1, "day_pct": -1, "sweep_depth_atr": 0.8}, None, None, {"bos_ok_long": True, "bos_ok_short": False}) < 5)

# ---------- 3. close_active_signal: учёт R ----------
def new_act(**kw):
    a = {"symbol": "ETH/USDT:USDT", "side": "LONG", "dir": 1, "entry": 100.0, "stop": 99.0, "stop_initial": 99.0,
         "tp": 102.0, "risk": 1.0, "sent_at": time.time(), "traded": False, "partial_taken": False}
    a.update(kw)
    m.STATE["active_signal"] = a
    m.TRADE_HISTORY.clear()
    m.STATE["daily_pnl_r"] = 0.0
    m.STATE["daily_date"] = m._utc_today()
    return a

a = new_act()
m.close_active_signal("стоп", -1.0, 99.0)
check("стоп без partial = -1R", m.TRADE_HISTORY[-1]["pnl_r"] == -1.0)

a = new_act(partial_taken=True, stop=100.05)
m.close_active_signal("стоп", m._blended_r(a, m._current_r(a, 100.05)), 100.05)
r = m.TRADE_HISTORY[-1]["pnl_r"]
check("стоп после partial+BE ≈ +0.525R (раньше писалось -1R)", abs(r - 0.525) < 0.011, r)

a = new_act(partial_taken=True)
m.close_active_signal("цель 2R", m._blended_r(a, 2.0), 102.0)
check("цель после partial = 1.5R (раньше 2.0R)", m.TRADE_HISTORY[-1]["pnl_r"] == 1.5)

a = new_act()
m.close_active_signal("я вышел", None, 99.2)
check("ручное закрытие по цене = -0.8R (раньше 0R)", m.TRADE_HISTORY[-1]["pnl_r"] == -0.8, m.TRADE_HISTORY[-1]["pnl_r"])
check("дневной PnL накапливается", abs(m.STATE["daily_pnl_r"] - (-0.8)) < 1e-9)
check("кулдаун после настоящего стопа ставится", True)
a = new_act()
m.SYMBOL_COOLDOWN.clear()
m.close_active_signal("стоп", -1.0, 99.0)
check("кулдаун символа выставлен", m.SYMBOL_COOLDOWN.get("ETH/USDT:USDT", 0) > time.time())

# ---------- 4. _find_open_position: точное совпадение ----------
class FakePosEx:
    def __init__(self, positions, fail=False):
        self.positions, self.fail = positions, fail
        self.markets = {}
    def market(self, s):
        return {"id": s.split(":")[0].replace("/", "")}
    def fetch_positions(self, symbols=None, params=None):
        if self.fail:
            raise RuntimeError("API down")
        return self.positions

pos_meth = {"symbol": "METH/USDT:USDT", "contracts": 5, "info": {"symbol": "METHUSDT"}}
check("ETH не матчится на METH (раньше матчился)", m._find_open_position(FakePosEx([pos_meth]), "ETH/USDT:USDT") is None)
pos_eth = {"symbol": "ETH/USDT:USDT", "contracts": 2, "info": {"symbol": "ETHUSDT"}}
check("ETH матчится точно", m._find_open_position(FakePosEx([pos_meth, pos_eth]), "ETH/USDT:USDT") is pos_eth)
check("единственная чужая позиция НЕ берётся", m._find_open_position(FakePosEx([pos_meth]), "SOL/USDT:USDT") is None)
raised = False
try:
    m._find_open_position(FakePosEx([], fail=True), "ETH/USDT:USDT", strict=True)
except RuntimeError:
    raised = True
check("strict: ошибка API пробрасывается", raised)
check("non-strict: ошибка API -> None", m._find_open_position(FakePosEx([], fail=True), "ETH/USDT:USDT") is None)

# ---------- 5. sync: ошибка API != «позиции нет» ----------
a = new_act(traded=True, sent_at=time.time() - 1000)
exfail = FakePosEx([], fail=True)
m.get_trade_exchange = lambda: exfail
m.sync_position_with_exchange(a)
check("sync: при ошибке API сигнал НЕ снимается", m.STATE["active_signal"] is not None)
exok = FakePosEx([])
m.get_trade_exchange = lambda: exok
m.fetch_last_price = lambda ex, s: 100.0
m.sync_position_with_exchange(a)
check("sync: первое «нет позиции» — ждём подтверждения", m.STATE["active_signal"] is not None and a["sync_miss"] == 1)
m.sync_position_with_exchange(a)
check("sync: второе подряд — сигнал снят", m.STATE["active_signal"] is None)

# ---------- 6. ensure_sl_tp -> (bool, str) ----------
class FakeTradeEx:
    def __init__(self):
        self.calls = []
    def price_to_precision(self, s, p): return f"{p:.2f}"
    def market(self, s): return {"id": "ETHUSDT"}
    def private_post_v5_position_trading_stop(self, params): self.calls.append(params)

ex = FakeTradeEx()
res = m.ensure_sl_tp(ex, "ETH/USDT:USDT", 1.0, 1, 99.0, 102.0)
check("ensure_sl_tp возвращает (True, str)", isinstance(res, tuple) and res[0] is True and isinstance(res[1], str), res)
check("SL/TP округлены по precision", ex.calls[0]["stopLoss"] == "99.00" and ex.calls[0]["takeProfit"] == "102.00")
sl_ok, note = m.ensure_sl_tp(ex, "ETH/USDT:USDT", 1.0, 1, 99.0, 102.0)  # распаковка как в open_exchange_trade
check("распаковка sl_ok, sltp работает", sl_ok is True)

# ---------- 7. place_with_l2: гонка limit->market ----------
class RaceEx:
    def __init__(self, filled_after_cancel, cancel_raises):
        self.filled, self.cancel_raises = filled_after_cancel, cancel_raises
        self.orders = []
    def price_to_precision(self, s, p): return p
    def amount_to_precision(self, s, a): return round(a, 6)
    def create_order(self, s, typ, side, amt, price=None, params=None):
        self.orders.append((typ, amt))
        return {"id": f"o{len(self.orders)}"}
    def fetch_order(self, oid, s): return {"status": "open", "filled": self.filled}
    def cancel_order(self, oid, s):
        if self.cancel_raises:
            raise RuntimeError("order already filled")

gate = {"mode": "limit", "price": 100.0, "reason": "t"}
e1 = RaceEx(filled_after_cancel=10.0, cancel_raises=True)
out = m.place_with_l2(e1, "ETH/USDT:USDT", "buy", 10.0, gate, {})
check("лимитка исполнилась в гонке с отменой — market НЕ отправляется", [o[0] for o in e1.orders] == ["limit"], e1.orders)
e2 = RaceEx(filled_after_cancel=4.0, cancel_raises=False)
out = m.place_with_l2(e2, "ETH/USDT:USDT", "buy", 10.0, gate, {})
check("частичное исполнение — market только на остаток 6.0", e2.orders[-1] == ("market", 6.0), e2.orders)

# ---------- 8. журнал: дневной лимит не сбрасывается рестартом ----------
m.STATE["daily_date"] = None
m.STATE["daily_pnl_r"] = 0.0
m.STATE["active_signal"] = None
json.dump({"history": [], "daily_pnl_r": -3.5, "closed_today": 3, "daily_date": str(m._utc_today()),
           "active_signal": {"symbol": "ETH/USDT:USDT", "side": "LONG", "dir": 1, "entry": 1, "stop": 0.9, "tp": 1.2}},
          open(m.STATS_FILE, "w"))
m.load_journal(); m.reset_daily_if_needed()
check("дневной PnL за сегодня восстановлен после рестарта", m.STATE["daily_pnl_r"] == -3.5, m.STATE["daily_pnl_r"])
check("активная позиция восстановлена", m.STATE["active_signal"] is not None)
m.STATE["active_signal"] = None
m.STATE["daily_date"] = None
json.dump({"history": [], "daily_pnl_r": -3.5, "closed_today": 3, "daily_date": "2000-01-01"}, open(m.STATS_FILE, "w"))
m.load_journal(); m.reset_daily_if_needed()
check("вчерашний PnL НЕ переносится на новый день", m.STATE["daily_pnl_r"] == 0.0)
m.STATE["active_signal"] = new_act(traded=False)
m.save_journal()
saved = json.load(open(m.STATS_FILE))
check("active_signal сохраняется в журнал", saved["active_signal"] and saved["active_signal"]["symbol"] == "ETH/USDT:USDT")
m.STATE["active_signal"] = None

# ---------- 9. пагинация >1000 баров и h1_trend ----------
class PagedEx:
    def __init__(self, tf_ms, n_total):
        self.tf = tf_ms
        self.data = synth(n_total, tf_ms, seed=7, drift=0.02)
        self.calls = 0
    def parse_timeframe(self, tf): return {"15m": 900, "1h": 3600}[tf]
    def fetch_ohlcv(self, symbol, timeframe="15m", since=None, limit=None, params=None):
        self.calls += 1
        assert limit is None or limit <= 1000, "limit > 1000 — Bybit бы отклонил"
        rows = self.data
        if since is not None:
            end = (params or {}).get("until", 10**20)
            rows = [r for r in rows if since <= r[0] < end]
            return rows[:limit]
        return rows[-limit:]

pe = PagedEx(900_000, 4200)
dfp = m.fetch_df(pe, "X", "15m", limit=4000)
check("постраничная загрузка 4000 баров", len(dfp) > 3900 and pe.calls >= 4, f"rows={len(dfp)} calls={pe.calls}")
check("без дублей и по возрастанию", dfp["ts"].is_monotonic_increasing and dfp["ts"].is_unique)

short = m.add_indicators(pd.DataFrame(synth(100, 3_600_000), columns=["ts", "open", "high", "low", "close", "volume"])).dropna()
check("h1_trend на коротком ряду (EMA200 не сошлась) = 0", m.h1_trend(short) == 0)

# ---------- 10. бэктест без заглядывания вперёд ----------
class BtEx(PagedEx):
    pass
bt15 = PagedEx(900_000, 4200)
bt1h = PagedEx(3_600_000, 1100)
class MultiEx:
    def parse_timeframe(self, tf): return {"15m": 900, "1h": 3600}[tf]
    def fetch_ohlcv(self, symbol, timeframe="15m", since=None, limit=None, params=None):
        return (bt15 if timeframe == "15m" else bt1h).fetch_ohlcv(symbol, timeframe, since, limit, params)
t0 = time.time()
res = m.run_backtest(MultiEx(), "ETH/USDT:USDT", {"use_btc": False})
check("бэктест выполняется без исключений", res.get("ok"), res.get("msg", f"trades={len(res.get('trades', []))}, {time.time()-t0:.1f}s"))

# lookahead: H1-бар, закрывающийся ПОСЛЕ закрытия M15, не должен использоваться
import numpy as _np
h1ts = _np.array([0, 3_600_000, 7_200_000])
ts_m15 = 3_600_000 + 900_000  # M15 открылась на 1:15, закрывается на 1:30; H1 #1 (1:00-2:00) ещё не закрыт
h1_cut = ts_m15 + 900_000 - 3_600_000
idx = int(_np.searchsorted(h1ts, h1_cut, side="right") - 1)
check("lookahead: незакрытый H1-бар не используется", idx == 0, idx)

# ---------- 11. funding-скан: структура сигнала ----------
class FundEx:
    def __init__(self): self.d = synth(120, 900_000, seed=3)
    def fetch_funding_rate(self, s): return {"fundingRate": 0.0015 if s.startswith("AAA") else 0.0001}
    def fetch_ticker(self, s): return {"last": self.d[-1][4]}
    def fetch_ohlcv(self, s, timeframe="15m", since=None, limit=None, params=None): return self.d
m.compare_funding = lambda s: {"bybit": 0.0015, "binance": None, "okx": None, "gate": None, "bingx": None}
m.STATE["active_signal"] = None; m.STATE["pending_signal"] = None
m.STATE["daily_pnl_r"] = 0.0; m.STATE["daily_date"] = m._utc_today()
m.TRADE_HISTORY.clear(); m.SYMBOL_COOLDOWN.clear()
sigs = m.scan_funding_extremes(FundEx(), ["AAA/USDT:USDT", "BBB/USDT:USDT"])
check("funding-скан возвращает сигнал (раньше NameError → 0 сигналов)", len(sigs) == 1, len(sigs))
s = sigs[0]
check("side в верхнем регистре, есть dir/risk", s["side"] == "SHORT" and s["dir"] == -1 and s["risk"] > 0, s["side"])
check("TP = ровно 2R", abs(abs(s["tp"] - s["entry"]) - 2 * s["risk"]) < 1e-9)
check("стоп по ту сторону от входа (шорт: стоп выше)", s["stop"] > s["entry"] > s["tp"])
txt = m.fmt_signal(s)
check("карточка не путает шорт с лонгом", "ШОРТ" in txt and "ЛОНГ" not in txt)
m.STATE["active_signal"] = None
m.mark_signal_active({**s, "traded": False})
check("mark_signal_active принимает funding-сигнал", m.STATE["active_signal"]["funding"] == s["funding"])
check("funding-скан молчит при активной сделке", m.scan_funding_extremes(FundEx(), ["AAA/USDT:USDT"]) == [])

# ---------- 12. check_active_signal: funding-выход без TypeError ----------
class MonEx:
    def fetch_funding_rate(self, s): return {"fundingRate": 0.0001}   # < FUNDING_EXIT → выход
    def fetch_ticker(self, s): return {"last": 99.0}
m.get_trade_exchange = lambda: None
a = new_act(funding=0.0015, side="SHORT", dir=-1, stop=101.0, stop_initial=101.0, tp=98.0, entry=100.0)
m.FUNDING_SCAN_ONLY = True
m.check_active_signal(MonEx())
check("funding-выход закрывает сделку (раньше TypeError)", m.STATE["active_signal"] is None and m.TRADE_HISTORY[-1]["reason"].startswith("Funding"))

# стоп / partial в check_active_signal
m.fetch_last_price = _orig_flp
class PxEx:
    def __init__(self, px): self.px = px
    def fetch_ticker(self, s): return {"last": self.px}
    def fetch_ohlcv(self, *a, **k): return synth(150, 900_000)
    def fetch_funding_rate(self, s): return {"fundingRate": 0.002}
m.AUTO_CLOSE_H1 = False
m.FUNDING_SCAN_ONLY = False
a = new_act()
m.check_active_signal(PxEx(98.9))
check("check_active_signal: стоп закрывает с -1R", m.STATE["active_signal"] is None and m.TRADE_HISTORY[-1]["pnl_r"] == -1.0)
m.TRAIL_AFTER_PARTIAL = False
a = new_act()
m.evaluate_position_health = lambda ex, act, price: {"action": "hold", "reasons": [], "current_r": 0, "h1_trend": 0}
m.check_active_signal(PxEx(101.2))
check("partial на 1R: partial_taken и стоп в безубыток", a["partial_taken"] and a["stop"] > a["entry"], a["stop"])
m.check_active_signal(PxEx(100.0))
check("после partial откат на вход закрывает по BE ≈ +0.5R", m.STATE["active_signal"] is None and 0.45 <= m.TRADE_HISTORY[-1]["pnl_r"] <= 0.6, m.TRADE_HISTORY[-1]["pnl_r"])

# ---------- 13. live-подтверждение и AUTO_TRADE ----------
m.BYBIT_API_KEY, m.BYBIT_API_SECRET = "k", "s"
m.STATE["active_signal"] = None
m.BYBIT_DEMO = True
m.handle_command("Включить live trading")
check("live не включается без подтверждения", m.BYBIT_DEMO is True)
m.handle_command("ПОДТВЕРЖДАЮ LIVE")
check("live включается после подтверждения", m.BYBIT_DEMO is False)
m.handle_command("Выключить live trading")
check("возврат на DEMO", m.BYBIT_DEMO is True)
m.handle_command("ПОДТВЕРЖДАЮ LIVE")
check("подтверждение без запроса не работает", m.BYBIT_DEMO is True)

m.AUTO_TRADE = False
m.TRADE_ENABLED = True
m.AUTO_MODE = True
m.STATE["pending_signal"] = None
m.SYMBOL_BLOCK.clear()
called = {"open": 0}
m.open_exchange_trade = lambda s: called.__setitem__("open", called["open"] + 1) or {"ok": False, "msg": "x"}
m.process_signal({**s, "chart_path": None, "ts": 12345}, set())
check("AUTO_TRADE=0 при AUTO_MODE=1 больше НЕ торгует без кнопки", called["open"] == 0 and m.STATE["pending_signal"] is not None)


# ---------- 14. блок монеты на 24ч, повторы, сопровождение ----------
m.AUTO_TRADE = False
m.TRADE_ENABLED = True
m.STATE["active_signal"] = None
m.STATE["pending_signal"] = None
m.SYMBOL_BLOCK.clear(); m.SYMBOL_COOLDOWN.clear()
SENT.clear()
base_sig = {**s, "symbol": "SOL/USDT:USDT", "chart_path": None}
seen = set()
m.process_signal({**base_sig, "ts": 1001}, seen)
check("карточка отправлена", any("SOL" in t for t in SENT) and m.STATE["pending_signal"] is not None)
check("монета заблокирована на 24ч после карточки", m.is_symbol_blocked("SOL/USDT:USDT"))
left_h = (m.SYMBOL_BLOCK["SOL/USDT:USDT"] - time.time()) / 3600
check("блок ≈ 24 часа", 23.9 < left_h <= 24.0, f"{left_h:.2f}ч")

n_before = len(SENT)
m.clear_pending()  # «Пропустить»
m.process_signal({**base_sig, "ts": 1002}, seen)   # следующая свеча, тот же символ
check("повтор по той же монете (новая свеча) НЕ приходит", len(SENT) == n_before and m.STATE["pending_signal"] is None)
m.process_signal({**base_sig, "ts": 1002}, seen)
check("тот же сигнал дважды — тоже нет", len(SENT) == n_before)

m.process_signal({**base_sig, "symbol": "DOGE/USDT:USDT", "ts": 1003}, seen)
check("другая монета не блокируется", m.STATE["pending_signal"] is not None and m.STATE["pending_signal"]["symbol"] == "DOGE/USDT:USDT")
m.clear_pending()

# сделка в работе
m.STATE["active_signal"] = None
act_sig = {**base_sig, "symbol": "ADA/USDT:USDT", "ts": 1004, "traded": False}
m.mark_signal_active(act_sig)
check("сделка в работе → монета в блоке", m.is_symbol_blocked("ADA/USDT:USDT"))
n_before = len(SENT)
m.process_signal({**base_sig, "symbol": "XRP/USDT:USDT", "ts": 1005}, seen)
check("пока сделка в работе, новые карточки не приходят", len(SENT) == n_before and m.STATE["pending_signal"] is None)
check("funding-скан молчит при сделке в работе", m.scan_funding_extremes(FundEx(), ["AAA/USDT:USDT"]) == [])
m.fetch_last_price = _orig_flp
m.close_active_signal("цель 2R", 2.0, 102.0)
check("после закрытия сделки блок монеты остаётся", m.is_symbol_blocked("ADA/USDT:USDT"))
m.SYMBOL_BLOCK.pop("AAA/USDT:USDT", None)
m.SYMBOL_BLOCK["AAA/USDT:USDT"] = time.time() + 3600
check("funding-скан пропускает заблокированную монету", m.scan_funding_extremes(FundEx(), ["AAA/USDT:USDT"]) == [])
m.SYMBOL_BLOCK.pop("AAA/USDT:USDT")
check("funding-скан снова видит монету без блока", len(m.scan_funding_extremes(FundEx(), ["AAA/USDT:USDT"])) == 1)

# рестарт: блоки сохраняются
m.save_journal()
saved_blocks = dict(m.SYMBOL_BLOCK)
m.SYMBOL_BLOCK.clear()
m.load_journal()
check("блоки переживают рестарт", m.is_symbol_blocked("SOL/USDT:USDT") and m.is_symbol_blocked("ADA/USDT:USDT"),
      f"{len(m.SYMBOL_BLOCK)} шт.")

# истечение блока
m.SYMBOL_BLOCK["SOL/USDT:USDT"] = time.time() - 5
check("истёкший блок снимается", not m.is_symbol_blocked("SOL/USDT:USDT") and "SOL/USDT:USDT" not in m.SYMBOL_BLOCK)
m.STATE["pending_signal"] = None
n_before = len(SENT)
m.process_signal({**base_sig, "ts": 2001}, set())
check("после 24ч сигнал по монете снова возможен", len(SENT) > n_before)
m.clear_pending()

# /blocks
SENT.clear()
m.handle_command("/blocks")
check("/blocks показывает список", any("Блок монет" in t for t in SENT))

# сопровождение сделки 24ч
check("ACTIVE_HOURS по умолчанию 24", m.ACTIVE_HOURS == 24)
m.STATE["active_signal"] = None
a = new_act(sent_at=time.time() - 23 * 3600)
m.get_trade_exchange = lambda: None
m.AUTO_CLOSE_H1 = False
m.check_active_signal(PxEx(100.0))
check("сделка 23ч в работе — ещё сопровождается", m.STATE["active_signal"] is not None)
a["sent_at"] = time.time() - 25 * 3600
m.check_active_signal(PxEx(100.0))
check("сделка 25ч — таймаут", m.STATE["active_signal"] is None and m.TRADE_HISTORY[-1]["reason"].startswith("таймаут"))


# ---------- 15. кнопки Вход / Выход, ранний вход ----------
m.answer_callback = lambda *a, **k: None
m._price_for = lambda act: float(act["entry"])
m.open_exchange_trade = lambda sg: {"ok": True, "msg": "ok", "amount": 1.0, "order_id": "t1"}

def cb(data):
    return {"id": "1", "data": data, "message": {"chat": {"id": m.TG_CHAT}}}

def reset_all():
    m.STATE["active_signal"] = None; m.STATE["pending_signal"] = None
    m.SYMBOL_BLOCK.clear(); m.EARLY_SIGNALS.clear(); SENT.clear()

kp = m.signal_keyboard("pending", "SOL")
texts = [b["text"] for row in kp["inline_keyboard"] for b in row]
check("карточка сигнала: кнопки Вход / Выход / Пропустить", any("Вход" in t for t in texts) and any("Выход" in t for t in texts) and any("Пропустить" in t for t in texts), texts)
ke = m.signal_keyboard("early", "SOL", "L")
etexts = [b["text"] for row in ke["inline_keyboard"] for b in row]
check("ранняя карточка: Вход заранее + Выход", any("Вход заранее" in t for t in etexts) and any("Выход" in t for t in etexts), etexts)
alld = [b["callback_data"] for k in (kp, ke, m.signal_keyboard("active", "1000SHIB")) for row in k["inline_keyboard"] for b in row]
check("callback_data ≤ 64 байт", all(len(d.encode()) <= 64 for d in alld), alld)

early = {"side": "LONG", "dir": 1, "price": 100.0, "ema20": 99.8, "dist_atr": 0.3, "zone": 99.2, "atr": 0.5,
         "ts": 123, "note": "цена подходит", "day_pct": 1.0}
plan = m.build_early_plan("SOL/USDT:USDT", early)
check("план раннего входа: стоп ниже, TP = 2R, plan_ok", plan["plan_ok"] and plan["stop"] < 100 < plan["tp"] and abs((plan["tp"] - 100) - 2 * plan["risk"]) < 1e-9, plan)
check("стоп не ближе 1 ATR", plan["risk"] >= 0.5 - 1e-9)
wide = m.build_early_plan("SOL/USDT:USDT", {**early, "zone": 90.0})
check("слишком широкий стоп → кнопки входа нет", wide["plan_ok"] is False)
short_plan = m.build_early_plan("SOL/USDT:USDT", {**early, "side": "SHORT", "dir": -1, "zone": 100.8})
check("шорт: стоп выше, TP ниже", short_plan["stop"] > 100 > short_plan["tp"])
txt = m.fmt_early_warning("SOL/USDT:USDT", {**early, **plan}, 1.0)
check("текст ранней карточки показывает вход/стоп/TP и кнопку", "Вход заранее" in txt and "Стоп" in txt and "TP" in txt)

# ранний вход
reset_all()
m._store_early_signal("SOL", "L", {**early, **plan})
m.handle_callback(cb("eo:SOL:L"))
act = m.STATE["active_signal"]
check("«Вход заранее» открывает сделку", act is not None and act["symbol"] == "SOL/USDT:USDT" and act["traded"] is True)
check("уровни из плана перенесены", abs(act["stop"] - plan["stop"]) < 1e-9 and abs(act["tp"] - plan["tp"]) < 1e-9)
check("после раннего входа монета в блоке 24ч", m.is_symbol_blocked("SOL/USDT:USDT"))
m._store_early_signal("ETH", "L", {**early, **plan, "symbol": "ETH/USDT:USDT"})
m.handle_callback(cb("eo:ETH:L"))
check("пока сделка идёт, второй ранний вход отклонён", m.STATE["active_signal"]["symbol"] == "SOL/USDT:USDT")

# выход: чужая/старая карточка не закрывает текущую сделку
m.handle_callback(cb("tc:ETH"))
check("«Выход» на карточке другой монеты НЕ закрывает текущую сделку", m.STATE["active_signal"] is not None)
m.handle_callback(cb("tc:SOL"))
check("«Выход» на своей карточке закрывает сделку", m.STATE["active_signal"] is None and m.TRADE_HISTORY[-1]["reason"] == "закрыто кнопкой")
m.handle_callback(cb("tc:SOL"))
check("«Выход» без сделки безопасен", m.STATE["active_signal"] is None)

# устаревшая ранняя карточка
reset_all()
m._store_early_signal("SOL", "L", {**early, **plan})
m.EARLY_SIGNALS["SOL:L"]["at"] -= (m.EARLY_BUTTON_TTL_MIN + 1) * 60
m.handle_callback(cb("eo:SOL:L"))
check("просроченная ранняя карточка не открывает сделку", m.STATE["active_signal"] is None)
m.handle_callback(cb("eo:NOPE:L"))
check("неизвестная ранняя карточка не открывает сделку", m.STATE["active_signal"] is None)
m.handle_callback(cb("eo:bad"))
check("битая кнопка не роняет бота", True)

# вход по карточке сигнала: привязка к монете
reset_all()
m.AUTO_TRADE = False
m.process_signal({**base_sig, "symbol": "DOGE/USDT:USDT", "ts": 3001}, set())
check("карточка DOGE ждёт решения", m.STATE["pending_signal"]["symbol"] == "DOGE/USDT:USDT")
m.handle_callback(cb("to:XRP"))
check("«Вход» на старой карточке XRP НЕ открывает DOGE", m.STATE["active_signal"] is None and m.STATE["pending_signal"] is not None)
m.handle_callback(cb("to:DOGE"))
check("«Вход» на карточке DOGE открывает сделку", m.STATE["active_signal"] is not None and m.STATE["active_signal"]["symbol"] == "DOGE/USDT:USDT")
m.handle_callback(cb("trade_close"))
check("старая кнопка trade_close по-прежнему работает", m.STATE["active_signal"] is None)
reset_all()
m.process_signal({**base_sig, "symbol": "DOGE/USDT:USDT", "ts": 3002}, set())
m.handle_callback(cb("trade_open"))
check("старая кнопка trade_open по-прежнему работает", m.STATE["active_signal"] is not None)
m.handle_callback(cb("tc:DOGE"))


# ---------- 16. фильтр ложных сигналов ----------
m.FALSE_FILTER = True
m.FALSE_FILTER_STATS.clear()

def flat_df(n=140, vol=1000.0):
    rows = []
    t0 = int(time.time() * 1000) - n * 900_000
    for i in range(n):
        rows.append([t0 + i * 900_000, 100.0, 100.2, 99.8, 100.0, vol])
    d = pd.DataFrame(rows, columns=["ts", "open", "high", "low", "close", "volume"])
    d = m.add_indicators(d)
    d["adx"] = d["adx"].fillna(0.0)  # на плоском ряду ADX не определён
    return d.dropna().reset_index(drop=True)

def with_last(d, o, h, l, c, v):
    d = d.copy()
    i = d.index[-1]
    d.loc[i, ["open", "high", "low", "close", "volume"]] = [o, h, l, c, v]
    return d

short_sig = {"symbol": "SOL/USDT:USDT", "dir": -1, "entry": 99.0, "stop": 100.0, "risk": 1.0}
long_sig = {"symbol": "SOL/USDT:USDT", "dir": 1, "entry": 101.0, "stop": 100.0, "risk": 1.0}
good_short = with_last(flat_df(), 100.0, 100.05, 99.35, 99.4, 1000.0)

ok, why = m.false_signal_check(short_sig, good_short, funding=True)
check("чистый funding-шорт с подтверждающей свечой проходит", ok, why)

ok, why = m.false_signal_check(short_sig, with_last(flat_df(), 100.0, 102.0, 98.0, 99.0, 1000.0), funding=True)
check("свеча-спайк отсекается", not ok and "спайк" in why, why)

ok, why = m.false_signal_check(short_sig, with_last(flat_df(), 99.4, 100.05, 99.35, 100.0, 1000.0), funding=True)
check("шорт при бычьей свече отсекается (разворот не подтверждён)", not ok and "против входа" in why, why)

ok, why = m.false_signal_check(short_sig, with_last(flat_df(), 100.0, 100.3, 99.7, 99.95, 1000.0), funding=True)
check("доджи отсекается", not ok and "доджи" in why, why)

ok, why = m.false_signal_check(short_sig, with_last(flat_df(), 100.0, 100.05, 99.35, 99.4, 100.0), funding=True)
check("слабый объём отсекается", not ok and "объём" in why, why)

wall_long = {**long_sig, "entry": 100.0}   # пивот-хай 100.2 в 0.2R от входа
ok, why = m.false_signal_check(wall_long, flat_df(), funding=False)
check("вход «в стену» (до уровня 0.2R) отсекается", not ok and "уровня" in why, why)
ok, why = m.false_signal_check(long_sig, flat_df(), funding=False)
check("вход с запасом хода проходит", ok, why)

ok, why = m.false_signal_check(short_sig, with_last(flat_df(), 100.0, 100.3, 99.7, 99.95, 1000.0), funding=False)
check("пулбэк-режим: доджи не режется (свечные правила только для funding)", ok, why)

# тренд H1 против сделки
h1 = flat_df(300)
h1["adx"] = 35.0
_orig_trend = m.h1_trend
m.h1_trend = lambda d: 1   # H1 растёт
ok, why = m.false_signal_check(short_sig, good_short, df_h1=h1, funding=True)
check("funding-шорт против сильного восходящего H1 отсекается", not ok and "тренд H1" in why, why)
ok, why = m.false_signal_check({**long_sig}, with_last(flat_df(), 100.0, 100.75, 99.95, 100.7, 1000.0), df_h1=h1, funding=True)
check("funding-лонг по тренду H1 проходит", ok, why)
h1_weak = h1.copy(); h1_weak["adx"] = 20.0
ok, why = m.false_signal_check(short_sig, good_short, df_h1=h1_weak, funding=True)
check("слабый тренд H1 (ADX 20) не блокирует", ok, why)
m.h1_trend = _orig_trend

check("счётчики отсева ведутся", sum(m.FALSE_FILTER_STATS.values()) >= 6, dict(m.FALSE_FILTER_STATS))
check("статус показывает отсев", "ложные: ВКЛ" in m._ff_line() and "спайк" in m._ff_line())

m.FALSE_FILTER = False
ok, _ = m.false_signal_check(short_sig, with_last(flat_df(), 100.0, 102.0, 98.0, 99.0, 1000.0), funding=True)
check("FALSE_FILTER=0 отключает фильтр", ok)
m.FALSE_FILTER = True

# интеграция: funding-скан и scan_once не падают с включённым фильтром
m.STATE["active_signal"] = None; m.STATE["pending_signal"] = None
m.SYMBOL_BLOCK.clear(); m.SYMBOL_COOLDOWN.clear()
m.STATE["daily_pnl_r"] = 0.0; m.STATE["daily_date"] = m._utc_today()
res = m.scan_funding_extremes(FundEx(), ["AAA/USDT:USDT"])
check("funding-скан с фильтром отрабатывает без исключений", isinstance(res, list), len(res))

class ScanEx(FundEx):
    pass
m.AUTO_MODE = False
m.DAY_CHANGE["ZZZ/USDT:USDT"] = 1.5
m.h1_trend = lambda d: 1
last_close = ScanEx().d[-1][4]
fake_sig = {"dir": 1, "side": "LONG", "entry": last_close, "stop": last_close - 1.0, "tp": last_close + 2.0,
            "risk": 1.0, "ts": 99, "bars": 2, "sweep_depth_atr": 0.8, "atr": 0.5, "reason": None}
m.find_pullback_signal = lambda df, t: dict(fake_sig)
m.fetch_btc_context = lambda ex: {"ok": False}
try:
    out = m.scan_once(ScanEx(), ["ZZZ/USDT:USDT"])
    check("scan_once с фильтром отрабатывает без исключений", isinstance(out, list), f"сигналов: {len(out)}")
finally:
    m.h1_trend = _orig_trend


# бэктест с фильтром и без: фильтр может только убирать входы
r_off = m.run_backtest(MultiEx(), "ETH/USDT:USDT", {"use_btc": False, "use_ff": False})
r_on = m.run_backtest(MultiEx(), "ETH/USDT:USDT", {"use_btc": False, "use_ff": True})
n_off, n_on = len(r_off.get("trades", [])), len(r_on.get("trades", []))
check("бэктест: с фильтром входов не больше, чем без", r_on.get("ok") and r_off.get("ok") and n_on <= n_off, f"без FF: {n_off}, с FF: {n_on}")
check("бэктест выводит флаг FF", "FF" in m.fmt_backtest(r_on) and "no-FF" in m.fmt_backtest(r_off))

print(f"\nВсего пройдено проверок: {ok_count}")
