import os, sys, time, tempfile, subprocess, importlib.util
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
SRC = os.path.join(HERE, "inflow_scanner_v2_render.py")
os.environ["STATS_FILE"] = os.path.join(tempfile.mkdtemp(), "j.json")
os.environ.pop("STRICT_MODE", None)   # проверяем дефолт: строгий режим включён
spec = importlib.util.spec_from_file_location("ms", SRC)
m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m)
SENT = []
m.send_telegram = lambda text, reply_markup=None: SENT.append(text) or {"ok": True}
m.send_telegram_photo = lambda *a, **k: {"ok": True}

n_ok = 0
def check(name, cond, extra=""):
    global n_ok
    print(("PASS " if cond else "FAIL ") + name + (f"  [{extra}]" if extra else ""))
    if not cond: sys.exit(1)
    n_ok += 1

def consts(env):
    code = ("import importlib.util,os,sys,tempfile;os.environ['STATS_FILE']=os.path.join(tempfile.mkdtemp(),'j');"
            f"s=importlib.util.spec_from_file_location('x',{SRC!r});x=importlib.util.module_from_spec(s);s.loader.exec_module(x);"
            "print(x.STRICT_MODE,x.ROOM_MIN_R,x.SPIKE_ATR_MULT,x.SMC_REQUIRE_BOS,x.TAKER_GATE_ENABLED,x.AUTO_MIN_QUALITY,x.ADX_MIN,x.FUNDING_EXTREME,x.PERSIST_SCANS,x.L2_MAX_SPREAD_BPS)")
    e = {**os.environ, **env}
    e.pop("STRICT_MODE", None) if "STRICT_MODE" not in env else None
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, env=e).stdout.strip().splitlines()[-1]
    return out.split()

# ---------- 1. дефолты ----------
strict = consts({})
check("по умолчанию строгий режим", strict[0] == "True", strict)
check("строгие пороги: запас 1.5R, спайк 2.0 ATR, BOS и taker обязательны, качество 3.7, ADX 22, funding 0.15%, подтверждение 2 скана, спред 5 bps",
      strict[1:] == ["1.5", "2.0", "True", "True", "3.7", "22.0", "0.0015", "2", "5.0"], strict)
normal = consts({"STRICT_MODE": "0"})
check("STRICT_MODE=0 возвращает прежние значения", normal == ["False", "1.0", "2.5", "False", "False", "3.0", "18.0", "0.001", "1", "8.0"], normal)
over = consts({"ROOM_MIN_R": "2.2", "PERSIST_SCANS": "3"})
check("явный env перекрывает строгий дефолт", over[1] == "2.2" and over[8] == "3", over)

# ---------- 2. фильтр строже на пограничных входах ----------
def flat_df(n=140):
    t0 = int(time.time() * 1000) - n * 900_000
    d = pd.DataFrame([[t0 + i * 900_000, 100.0, 100.2, 99.8, 100.0, 1000.0] for i in range(n)],
                     columns=["ts", "open", "high", "low", "close", "volume"])
    d = m.add_indicators(d); d["adx"] = d["adx"].fillna(0.0)
    return d.dropna().reset_index(drop=True)

border = {"symbol": "SOL/USDT:USDT", "dir": 1, "entry": 100.0, "stop": 99.85, "risk": 0.15}  # до пивота 100.2 = 1.33R
ok_strict, why = m.false_signal_check(border, flat_df(), funding=False)
check("запас 1.33R: строгий режим отсекает", not ok_strict and "уровня" in why, why)
ok_norm, _ = m.false_signal_check(border, flat_df(), funding=False, enabled=True) if False else (True, "")
m.ROOM_MIN_R = 1.0
ok_norm, why = m.false_signal_check(border, flat_df(), funding=False)
check("тот же вход при мягком пороге 1.0R проходит", ok_norm, why)
m.ROOM_MIN_R = 1.5

# ---------- 3. качество ----------
m.AUTO_PAUSED = False
check("качество 3 из 3 проходит строгий порог", m.quality_score({"dir": 1, "day_pct": 1.0, "sweep_depth_atr": 0.8}, None, None, {"bos_ok_long": True}) == 5.0
      and m.auto_allows_entry(5.0))
q23 = m.quality_score({"dir": 1, "day_pct": 1.0, "sweep_depth_atr": 0.8}, None, None, {"bos_ok_long": False})
check("качество 2 из 3 (3.33) строгий порог 3.7 не пропускает", q23 < m.AUTO_MIN_QUALITY and not m.auto_allows_entry(q23), q23)
q34 = m.quality_score({"dir": 1, "day_pct": 1.0, "sweep_depth_atr": 0.8}, None, 0.60, {"bos_ok_long": False})
check("3 из 4 (с taker) = 3.75 проходит", q34 >= m.AUTO_MIN_QUALITY, q34)

# ---------- 4. funding-порог ----------
class FEx:
    def __init__(self, rate): self.rate = rate
    def fetch_funding_rate(self, s): return {"fundingRate": self.rate}
    def fetch_ticker(self, s): return {"last": 100.0}
    def fetch_ohlcv(self, *a, **k): raise RuntimeError("не должно дойти до свечей")
m.STATE["active_signal"] = None; m.STATE["pending_signal"] = None
m.STATE["daily_date"] = m._utc_today(); m.STATE["daily_pnl_r"] = 0.0
m.SYMBOL_BLOCK.clear(); m.SYMBOL_COOLDOWN.clear()
check("funding 0.12% при строгом пороге 0.15% игнорируется", m.scan_funding_extremes(FEx(0.0012), ["AAA/USDT:USDT"]) == [])

# ---------- 5. подтверждение несколькими сканами ----------
m.AUTO_TRADE = False; m.TRADE_ENABLED = True
sig = {"symbol": "SOL/USDT:USDT", "side": "LONG", "dir": 1, "entry": 100.0, "stop": 99.0, "tp": 102.0, "risk": 1.0,
       "ts": 500, "bars": 2, "atr": 0.5, "day_pct": 1.0, "quality": 5, "swing_high": 101, "swing_low": 99,
       "sweep_depth_atr": 0.8, "chart_path": None}
def reset():
    m.STATE["active_signal"] = None; m.STATE["pending_signal"] = None
    m.SYMBOL_BLOCK.clear(); m.SIGNAL_CANDIDATES.clear(); SENT.clear()
reset()
seen = set()
m.process_signal(dict(sig), seen)
check("первое появление сигнала: карточка НЕ отправляется", not SENT and m.STATE["pending_signal"] is None)
m.SIGNAL_CANDIDATES[("SOL/USDT:USDT", "LONG")]["last"] -= 120   # прошёл следующий скан
m.process_signal(dict(sig), seen)
check("второй скан подряд: карточка отправлена", any("SOL" in t for t in SENT) and m.STATE["pending_signal"] is not None)

reset()
seen = set()
m.process_signal(dict(sig), seen)
m.SIGNAL_CANDIDATES[("SOL/USDT:USDT", "LONG")]["last"] -= (2 * m.SCAN_EVERY_SEC + 120)   # пропал на несколько сканов
m.process_signal(dict(sig, ts=501), seen)
check("вспышка, пропавшая на несколько сканов, счёт начинает заново", not SENT and m.SIGNAL_CANDIDATES[("SOL/USDT:USDT", "LONG")]["count"] == 1)

reset()
seen = set()
m.process_signal(dict(sig), seen)
m.process_signal(dict(sig, side="SHORT", dir=-1, stop=101.0, tp=98.0), seen)
check("другая сторона по той же монете счёт не наследует", not SENT)

m.PERSIST_SCANS = 1
reset()
m.process_signal(dict(sig, ts=900), set())
check("PERSIST_SCANS=1 отправляет сразу", bool(SENT))
m.PERSIST_SCANS = 2

# ---------- 6. автопауза больше не навсегда ----------
m.AUTO_MODE = True
m.TRADE_HISTORY.clear()
for i in range(m.AUTO_PAUSE_WINDOW):
    m.TRADE_HISTORY.append({"pnl_r": -1.0, "ts": time.time() - 100 + i})
m.AUTO_PAUSED = False; m.AUTO_RESUME_TS = 0.0
check("серия убытков включает паузу", m.auto_should_pause() is True and m.AUTO_PAUSED)
check("пока пауза не истекла — остаётся", m.auto_should_pause() is True)
m.AUTO_PAUSED_AT = time.time() - (m.AUTO_PAUSE_HOURS * 3600 + 5)
check("после AUTO_PAUSE_HOURS бот возобновляется (раньше — никогда)", m.auto_should_pause() is False and not m.AUTO_PAUSED)
check("и не уходит в паузу снова по старым убыткам", m.auto_should_pause() is False)
now_t = time.time()
for i in range(m.AUTO_PAUSE_WINDOW):
    m.TRADE_HISTORY.append({"pnl_r": -1.0, "ts": now_t + 1 + i})
check("новая серия убытков после возобновления снова даёт паузу", m.auto_should_pause() is True)

check("статус показывает режим", "СТРОГИЙ" in m._ff_line())
print(f"\nСтрогий режим: пройдено проверок: {n_ok}")
