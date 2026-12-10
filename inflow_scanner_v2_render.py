"""
inflow_scanner_v3_render.py
Сканер крипто-фьючерсов (Bybit USDT-перпетуалы): тренд на 1ч + вход на 15м.
Отправляет сигналы в Telegram. Рассчитан на запуск на Render (и локально).

Настройки берутся из переменных окружения (Environment на Render):
  TG_TOKEN         токен бота от @BotFather            (обязательно)
  TG_CHAT          ваш chat_id                          (обязательно)
  EXCHANGE         по умолчанию bybit
  TOP_N            сколько ликвидных пар сканировать    (по умолчанию 40)
  MIN_VOLUME       мин. суточный объём в USDT           (по умолчанию 50000000)
  MIN_SCORE        мин. балл сигнала 1-5                (по умолчанию 4)
  RISK_PCT         риск на сделку, % депозита           (по умолчанию 1)
  BALANCE          депозит в USDT для расчёта объёма    (по умолчанию 1000)
  HEARTBEAT_HOURS  как часто слать "я жив", часы (0=выкл) (по умолчанию 6)
  USE_REGIME       1 = блокировать откат/пробой, когда рынок во флэте   (по умолчанию 0)
  USE_FUNDING      1 = блокировать лонг при высоком +фандинге, шорт при низком (по умолчанию 0)
  USE_OI           1 = пробои только при росте открытого интереса за 4ч (по умолчанию 0)
  FUND_THR         порог фандинга, доля (0.0004 = 0.04%)                (по умолчанию 0.0004)
  REQUIRE_TREND    1 = сигнал только по тренду 1ч, против тренда не торгуем (по умолчанию 1)
  COOLDOWN_HOURS   пауза по монете после сигнала; за это время противоположные и
                   повторные сигналы по ней не приходят                (по умолчанию 4)
  STORM_MULT       пауза всех сигналов при шторме BTC: средний диапазон 15м свечи за
                   2ч в N раз больше нормы; 0 = выключено               (по умолчанию 2.0)
  STOP_MULT        стоп в ATR                                           (по умолчанию 1.5)
  MIN_STOP_PCT     не брать сигналы, где стоп уже N% цены; 0 = выкл     (по умолчанию 0)
  EXCLUDE_NONCRYPTO 1 = исключать золото/акции/ETF из списка пар        (по умолчанию 1)
  EXCLUDE_BASES    свои исключения через запятую, например DOGE,PEPE
  POSITIONS_FILE   файл, где хранятся ваши позиции (по умолчанию positions.json)
  POS_EXIT_DAYS    канал выхода для подсказок по позициям, дней   (по умолчанию 10)
  POS_EMA_DAYS     дневная EMA тренда для подсказок, дней         (по умолчанию 100)
  POS_DIGEST_HOUR  час UTC ежедневной сводки по позициям          (по умолчанию 7)
  SCAN_TOP         сколько монет «в игре» сканировать максимум          (по умолчанию 300)
  SCAN_MIN_VOLUME  мин. суточный оборот монеты для скана, USDT          (по умолчанию 5000000)
  MIN_DAY_RANGE    монета «в игре»: диапазон за 24ч не меньше, %; 0=выкл (по умолчанию 2.0)
  DAY_FILTER       1 = лонг только если монета не в минусе с 00:00 UTC, шорт только если не в плюсе (по умолчанию 1)
  DAY_LONG_MIN / DAY_SHORT_MAX  пороги этого фильтра, %                (по умолчанию 0 и 0)
  MAX_PER_SCAN / MAX_SAME_DIR   не больше сигналов за скан / в одну сторону (по умолчанию 5 и 3)
  SCAN_TIME_BUDGET лимит времени одного скана, секунд                  (по умолчанию 780)
  PORT             Render задаёт сам

Режим, фандинг и OI ВСЕГДА показываются в сообщении как справка. Фильтры по ним
включайте только если backtest_v3.py показал улучшение на OOS.

Это инструмент поиска идей, а не гарантия прибыли и не инвестсовет.
"""
import json
import os
import secrets
import threading
import time
import traceback
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer

import ccxt
import numpy as np
import pandas as pd
import requests

# ----------------------------- настройки -----------------------------
TG_TOKEN = os.getenv("TG_TOKEN", "").strip()
TG_CHAT = os.getenv("TG_CHAT", "").strip()
EXCHANGE = os.getenv("EXCHANGE", "bybit").strip()
TOP_N = int(os.getenv("TOP_N", "40"))
MIN_VOLUME = float(os.getenv("MIN_VOLUME", "50000000"))
MIN_SCORE = int(os.getenv("MIN_SCORE", "4"))
RISK_PCT = float(os.getenv("RISK_PCT", "1"))
BALANCE = float(os.getenv("BALANCE", "1000"))
HEARTBEAT_HOURS = float(os.getenv("HEARTBEAT_HOURS", "6"))
PORT = int(os.getenv("PORT", "10000"))
BTC_SYMBOL = "BTC/USDT:USDT"
USE_REGIME = os.getenv("USE_REGIME", "0").strip() == "1"
USE_FUNDING = os.getenv("USE_FUNDING", "0").strip() == "1"
USE_OI = os.getenv("USE_OI", "0").strip() == "1"
FUND_THR = float(os.getenv("FUND_THR", "0.0004"))
REQUIRE_TREND = os.getenv("REQUIRE_TREND", "1").strip() == "1"
COOLDOWN_HOURS = float(os.getenv("COOLDOWN_HOURS", "4"))
STORM_MULT = float(os.getenv("STORM_MULT", "2.0"))
LAST_SIGNAL = {}  # symbol -> (направление, время), для паузы по монете
STOP_MULT = float(os.getenv("STOP_MULT", "1.5"))  # стоп в ATR
MIN_STOP_PCT = float(os.getenv("MIN_STOP_PCT", "0"))  # не брать сигналы с более узким стопом (% цены), 0 = выкл
# Не-крипто активы на бирже (золото, акции, ETF): у них другая динамика, в диагностике они дали основной убыток
DEFAULT_EXCLUDE = {"XAU", "XAUT", "XAG", "NVDA", "TSLA", "AAPL", "MSFT", "GOOGL", "AMZN", "NFLX",
                   "QQQ", "SPY", "SOXL", "TQQQ", "SQQQ", "MSTR", "COIN", "HOOD", "PLTR"}
EXCLUDE_ON = os.getenv("EXCLUDE_NONCRYPTO", "1").strip() == "1"
EXCLUDE_EXTRA = {x.strip().upper() for x in os.getenv("EXCLUDE_BASES", "").split(",") if x.strip()}
LAST_EXCLUDED = []  # какие активы были исключены при последней сборке списка
DATA_CACHE = {}  # данные последнего бэктеста, чтобы повторные /exp шли быстро
TREND_SETUPS = ("Откат к EMA20", "Пробой диапазона")  # трендовые сетапы: блокируются во флэте
OI_SETUPS = ("Пробой диапазона", "Пробой после сжатия")  # пробои: нужен рост OI
# Дневной контекст монеты и «монета в игре»
DAY_FILTER = os.getenv("DAY_FILTER", "1").strip() == "1"       # лонг только у растущих сегодня монет, шорт у падающих
DAY_LONG_MIN = float(os.getenv("DAY_LONG_MIN", "0"))           # лонг, если изменение с 00:00 UTC не ниже, %
DAY_SHORT_MAX = float(os.getenv("DAY_SHORT_MAX", "0"))         # шорт, если изменение не выше, %
MIN_DAY_RANGE = float(os.getenv("MIN_DAY_RANGE", "2.0"))       # монета «в игре»: диапазон 24ч не меньше, % (0 = выкл)
SCAN_TOP = int(os.getenv("SCAN_TOP", "300"))                   # сколько монет «в игре» сканировать максимум
SCAN_MIN_VOLUME = float(os.getenv("SCAN_MIN_VOLUME", "5000000"))  # мин. суточный оборот для скана, USDT
MAX_PER_SCAN = int(os.getenv("MAX_PER_SCAN", "5"))             # не больше сигналов за один скан
MAX_SAME_DIR = int(os.getenv("MAX_SAME_DIR", "3"))             # не больше сигналов в одну сторону за скан
SCAN_TIME_BUDGET = int(os.getenv("SCAN_TIME_BUDGET", "780"))   # лимит времени одного скана, секунд
DF_CACHE = {}  # часовые свечи на текущий час, чтобы не перезапрашивать каждые 15 минут

STATE = {
    "started": time.time(),
    "last_scan": None,
    "scans": 0,
    "signals_sent": 0,
    "pairs": 0,
    "last_error": "",
}


def log(*a):
    print(datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"), *a, flush=True)


# ----------------------------- Telegram -----------------------------
def send_telegram(text, buttons=None):
    """buttons: список рядов [(подпись, callback_data), ...] - кнопки под сообщением."""
    if not TG_TOKEN or not TG_CHAT:
        log("TG_TOKEN/TG_CHAT не заданы, сообщение не отправлено:\n" + text)
        return False
    data = {"chat_id": TG_CHAT, "text": text[:4000]}
    if buttons:
        data["reply_markup"] = json.dumps(
            {"inline_keyboard": [[{"text": t, "callback_data": d} for t, d in row] for row in buttons]}
        )
    for attempt in range(3):
        try:
            r = requests.post(f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage", data=data, timeout=15)
            if r.status_code == 200:
                return True
            log("Telegram ответ:", r.status_code, r.text[:200])
        except Exception as e:
            log("Telegram ошибка:", e)
        time.sleep(2 * (attempt + 1))
    return False


# ----------------------------- индикаторы -----------------------------
def ema(s, n):
    return s.ewm(span=n, adjust=False).mean()


def rsi(s, n=14):
    d = s.diff()
    up = d.clip(lower=0).ewm(alpha=1 / n, adjust=False).mean()
    dn = (-d.clip(upper=0)).ewm(alpha=1 / n, adjust=False).mean()
    return 100 - 100 / (1 + up / dn.replace(0, np.nan))


def true_range(df):
    pc = df["close"].shift()
    return pd.concat(
        [df["high"] - df["low"], (df["high"] - pc).abs(), (df["low"] - pc).abs()], axis=1
    ).max(axis=1)


def atr(df, n=14):
    return true_range(df).ewm(alpha=1 / n, adjust=False).mean()


def adx(df, n=14):
    up = df["high"].diff()
    dn = -df["low"].diff()
    plus = pd.Series(np.where((up > dn) & (up > 0), up, 0.0), index=df.index)
    minus = pd.Series(np.where((dn > up) & (dn > 0), dn, 0.0), index=df.index)
    tr = true_range(df).ewm(alpha=1 / n, adjust=False).mean()
    pdi = 100 * plus.ewm(alpha=1 / n, adjust=False).mean() / tr
    mdi = 100 * minus.ewm(alpha=1 / n, adjust=False).mean() / tr
    dx = 100 * (pdi - mdi).abs() / (pdi + mdi).replace(0, np.nan)
    return dx.ewm(alpha=1 / n, adjust=False).mean()


def add_indicators(df):
    df = df.copy()
    df["ema20"] = ema(df["close"], 20)
    df["ema50"] = ema(df["close"], 50)
    df["ema200"] = ema(df["close"], 200)
    df["rsi"] = rsi(df["close"])
    df["atr"] = atr(df)
    df["adx"] = adx(df)
    df["vol_ma"] = df["volume"].rolling(20).mean()
    ma = df["close"].rolling(20).mean()
    sd = df["close"].rolling(20).std()
    df["bb_up"] = ma + 2 * sd
    df["bb_lo"] = ma - 2 * sd
    df["bb_w"] = (df["bb_up"] - df["bb_lo"]) / ma
    df["squeeze"] = df["bb_w"] < df["bb_w"].rolling(100).quantile(0.2)
    df["hh20"] = df["high"].rolling(20).max().shift(1)
    df["ll20"] = df["low"].rolling(20).min().shift(1)
    # коэффициент эффективности Кауфмана: 1 = чистый тренд, 0 = шум/флэт
    path = df["close"].diff().abs().rolling(20).sum()
    df["er"] = (df["close"] - df["close"].shift(20)).abs() / path.replace(0, np.nan)
    # дневной контекст (для 15м): изменение с 00:00 UTC, за 24ч и диапазон 24ч
    day = df["ts"] // 86_400_000
    day_open = df.groupby(day)["open"].transform("first")
    df["day_chg"] = (df["close"] / day_open - 1) * 100
    df["chg24"] = (df["close"] / df["close"].shift(96) - 1) * 100
    hour = (df["ts"] // 3_600_000) % 24
    # в первые 2 часа суток изменение «с начала дня» шумное, берём изменение за 24ч
    df["day_ref"] = np.where(hour >= 2, df["day_chg"], df["chg24"])
    df["range24"] = (df["high"].rolling(96).max() - df["low"].rolling(96).min()) / df["close"] * 100
    return df


# ----------------------------- данные -----------------------------
def fetch_df(ex, symbol, tf, limit=300):
    hour = int(time.time() // 3600)
    if tf == "1h":  # часовые свечи меняются раз в час, повторно не запрашиваем
        c = DF_CACHE.get(symbol)
        if c and c[0] == hour:
            return c[1]
    raw = ex.fetch_ohlcv(symbol, timeframe=tf, limit=limit)
    df = pd.DataFrame(raw, columns=["ts", "open", "high", "low", "close", "volume"])
    df = df.iloc[:-1]  # убираем незакрытую свечу (нет look-ahead)
    df = add_indicators(df).dropna().reset_index(drop=True)
    if tf == "1h":
        if len(DF_CACHE) > 1500:
            DF_CACHE.clear()
        DF_CACHE[symbol] = (hour, df)
    return df


def get_universe(ex, top_n, min_volume, exclude=None):
    """Топ ликвидных USDT-перпетуалов. exclude: множество базовых активов (None = по умолчанию)."""
    if exclude is None:
        exclude = _excluded(EXCLUDE_ON)
    ex.load_markets()
    tickers = ex.fetch_tickers()
    rows = []
    for sym, t in tickers.items():
        m = ex.markets.get(sym)
        if not m or not m.get("swap") or m.get("quote") != "USDT" or not m.get("active", True):
            continue
        vol = t.get("quoteVolume") or 0
        if vol >= min_volume:
            rows.append((sym, vol, str(m.get("base", "")).upper()))
    rows.sort(key=lambda x: x[1], reverse=True)
    out, skipped = [], []
    for sym, _, base in rows:
        if len(out) >= top_n:
            break
        if base in exclude:
            skipped.append(base)
            continue
        out.append(sym)
    LAST_EXCLUDED[:] = skipped
    return out


def regime_now(df1h):
    """1 = рынок трендовый (ADX > 20 и ER > 0.30 на 1ч), 0 = флэт/шум."""
    r = df1h.iloc[-1]
    return int(r.adx > 20 and r.er > 0.30)


def get_funding(ex, symbol):
    """Текущая ставка фандинга (доля за период) или None, если недоступна."""
    try:
        v = ex.fetch_funding_rate(symbol).get("fundingRate")
        return float(v) if v is not None else None
    except Exception as e:
        log(f"фандинг {symbol} недоступен: {str(e)[:80]}")
        return None


def get_oi_change(ex, symbol, hours=4):
    """Изменение открытого интереса за N часов (доля) или None."""
    try:
        rows = ex.fetch_open_interest_history(symbol, "1h", limit=hours + 2)
        vals = []
        for x in rows:
            v = x.get("openInterestValue") or x.get("openInterestAmount")
            if v is not None:
                vals.append(float(v))
        if len(vals) < hours + 1 or vals[-1 - hours] == 0:
            return None
        return vals[-1] / vals[-1 - hours] - 1
    except Exception as e:
        log(f"OI {symbol} недоступен: {str(e)[:80]}")
        return None


def passes_filters(strategy, side, regime, funding, oi_chg, use_regime, use_funding, use_oi, fund_thr=FUND_THR):
    """side: +1 лонг, -1 шорт. Если данных нет (None), фильтр пропускает сигнал."""
    if use_regime and strategy in TREND_SETUPS and regime == 0:
        return False
    if use_funding and funding is not None:
        if side == 1 and funding > fund_thr:
            return False
        if side == -1 and funding < -fund_thr:
            return False
    if use_oi and oi_chg is not None and strategy in OI_SETUPS and oi_chg <= 0:
        return False
    return True


def htf_trend(df):
    """+1 лонг-тренд, -1 шорт-тренд, 0 нет тренда (по закрытой 1ч свече)."""
    r = df.iloc[-1]
    if r.ema50 > r.ema200 and r.close > r.ema50 and r.adx > 20:
        return 1
    if r.ema50 < r.ema200 and r.close < r.ema50 and r.adx > 20:
        return -1
    return 0


# ----------------------------- сигналы -----------------------------
def check_signals(df15, trend1h, btc_trend, side, require_trend=None, require_day=None, min_range=None):
    if require_trend is None:
        require_trend = REQUIRE_TREND
    if require_day is None:
        require_day = DAY_FILTER
    if min_range is None:
        min_range = MIN_DAY_RANGE
    if require_trend and trend1h != side:
        return []  # против тренда 1ч или без тренда не торгуем
    r = df15.iloc[-1]
    if require_day:  # монету сливают сегодня: лонга нет, даже если на малых ТФ рисуется отскок (и наоборот)
        if side == 1 and r.day_ref < DAY_LONG_MIN:
            return []
        if side == -1 and r.day_ref > DAY_SHORT_MAX:
            return []
    if min_range > 0 and r.range24 < min_range:
        return []  # монета стоит на месте, не «в игре»
    prev = df15.iloc[-4:-1]
    out = []
    vol_ratio = r.volume / r.vol_ma if r.vol_ma else 0

    def bonus():
        score, why = 0, []
        if trend1h == side:
            score += 1
            why.append("тренд 1ч совпадает")
        if vol_ratio >= 1.2:
            score += 1
            why.append(f"объём x{vol_ratio:.1f}")
        if r.adx > 20:
            score += 1
            why.append(f"ADX {r.adx:.0f}")
        if btc_trend != -side:
            score += 1
            why.append("BTC не против")
        return score, why

    if side == 1:
        trend15 = r.ema20 > r.ema50
        pullback = trend15 and r.low <= r.ema20 * 1.001 and r.close > r.ema20 and 40 <= r.rsi <= 60
        breakout = r.close > r.hh20 and vol_ratio >= 1.5
        sq_break = prev["squeeze"].any() and r.close > r.bb_up and vol_ratio >= 1.3
    else:
        trend15 = r.ema20 < r.ema50
        pullback = trend15 and r.high >= r.ema20 * 0.999 and r.close < r.ema20 and 40 <= r.rsi <= 60
        breakout = r.close < r.ll20 and vol_ratio >= 1.5
        sq_break = prev["squeeze"].any() and r.close < r.bb_lo and vol_ratio >= 1.3

    for name, cond in (
        ("Откат к EMA20", pullback),
        ("Пробой диапазона", breakout),
        ("Пробой после сжатия", sq_break),
    ):
        if cond:
            b, why = bonus()
            out.append((name, 1 + b, why))
    return out


def build_signal(symbol, side, name, score, why, r, reg):
    entry = r.close
    stop_dist = STOP_MULT * r.atr
    return {
        "symbol": symbol,
        "dir": side,
        "regime": reg,
        "funding": None,
        "oi_chg": None,
        "side": "LONG" if side == 1 else "SHORT",
        "strategy": name,
        "score": score,
        "why": ", ".join(why),
        "entry": entry,
        "stop": entry - side * stop_dist,
        "tp1": entry + side * 2 * stop_dist,
        "tp2": entry + side * 3 * stop_dist,
        "qty": (BALANCE * RISK_PCT / 100) / stop_dist,
        "ts": int(r.ts),
        "rvol": float(r.volume / r.vol_ma) if r.vol_ma else 0.0,
        "day_ref": float(r.day_ref),
        "range24": float(r.range24),
    }


def info_line(s):
    parts = ["режим 1ч: " + ("тренд" if s["regime"] else "флэт")]
    if s.get("funding") is not None:
        parts.append(f"фандинг {s['funding'] * 100:+.3f}%")
    if s.get("oi_chg") is not None:
        parts.append(f"OI 4ч {s['oi_chg'] * 100:+.1f}%")
    return "Контекст: " + " | ".join(parts)


def enrich_and_filter(ex, found):
    """Для найденных сигналов (их мало) подгружаем фандинг и OI, применяем включённые фильтры."""
    out, blocked = [], 0
    for s in found:
        s["funding"] = get_funding(ex, s["symbol"])
        s["oi_chg"] = get_oi_change(ex, s["symbol"])
        if passes_filters(s["strategy"], s["dir"], s["regime"], s["funding"], s["oi_chg"], USE_REGIME, USE_FUNDING, USE_OI):
            out.append(s)
        else:
            blocked += 1
            log(f"Сигнал {s['symbol']} {s['side']} ({s['strategy']}) отфильтрован")
    return out


def fmt(sig):
    base = sig["symbol"].split("/")[0]
    return (
        f"{'🟢' if sig['side'] == 'LONG' else '🔴'} {base}USDT  {sig['side']}  | балл {sig['score']}/5\n"
        f"Стратегия: {sig['strategy']}\n"
        f"Причины: {sig['why']}\n"
        f"{info_line(sig)}\n"
        f"Сегодня: {sig['day_ref']:+.1f}% | диапазон 24ч {sig['range24']:.1f}% | объём x{sig['rvol']:.1f}\n"
        f"Вход ~ {sig['entry']:.6g}\n"
        f"Стоп: {sig['stop']:.6g}\n"
        f"Цели: {sig['tp1']:.6g} (2R) | {sig['tp2']:.6g} (3R)\n"
        f"Объём при риске {RISK_PCT:g}% от {BALANCE:g} USDT: {sig['qty']:.6g} {base} (без плеча)\n"
        f"⚠️ Идея для проверки, не гарантия. Ставьте стоп."
    )


# ----------------------------- сканирование -----------------------------
def get_scan_universe(ex):
    """Динамический список «монет в игре»: все USDT-перпетуалы с достаточным оборотом и заметным
    диапазоном за 24ч (стоящие на месте не сканируем). Обновляется на каждом скане одним запросом."""
    ex.load_markets()
    tickers = ex.fetch_tickers()
    exclude = _excluded(EXCLUDE_ON)
    total = vol_ok = 0
    rows = []
    for sym, t in tickers.items():
        m = ex.markets.get(sym)
        if not m or not m.get("swap") or m.get("quote") != "USDT" or not m.get("active", True):
            continue
        if str(m.get("base", "")).upper() in exclude:
            continue
        total += 1
        vol = t.get("quoteVolume") or 0
        if vol < SCAN_MIN_VOLUME:
            continue
        vol_ok += 1
        hi, lo, last = t.get("high"), t.get("low"), t.get("last")
        if MIN_DAY_RANGE > 0 and hi and lo and last and last > 0 and (hi - lo) / last * 100 < MIN_DAY_RANGE:
            continue  # монета стоит на месте
        rows.append((sym, vol))
    rows.sort(key=lambda x: -x[1])
    symbols = [s for s, _ in rows[:SCAN_TOP]]
    return symbols, {"all": total, "volume": vol_ok, "in_play": len(symbols)}


def scan_once(ex, symbols, seen, deadline=None):
    try:
        btc_trend = htf_trend(fetch_df(ex, BTC_SYMBOL, "1h"))
    except Exception as e:
        log("BTC тренд недоступен:", e)
        btc_trend = 0

    if STORM_MULT > 0:
        try:
            ratio = btc_storm_ratio(fetch_df(ex, BTC_SYMBOL, "15m"))
        except Exception as e:
            log("Шторм BTC: не удалось оценить:", e)
            ratio = 0.0
        storm = ratio > STORM_MULT
        STATE["btc_ratio"] = round(ratio, 2)
        if storm != STATE.get("storm", False):
            STATE["storm"] = storm
            send_telegram(
                f"🌪 BTC штормит (волатильность x{ratio:.1f} от нормы). Сигналы приостановлены до успокоения."
                if storm else
                f"✅ Волатильность BTC вернулась в норму (x{ratio:.1f}). Сигналы возобновлены."
            )
        if storm:
            log(f"Шторм BTC x{ratio:.1f}: скан пропущен")
            return [], 0

    found, errors, scanned = [], 0, 0
    for sym in symbols:
        if deadline and time.time() > deadline:
            log(f"Лимит времени скана: проверено {scanned} из {len(symbols)}")
            break
        scanned += 1
        try:
            df1h = fetch_df(ex, sym, "1h")
            df15 = fetch_df(ex, sym, "15m")
        except ccxt.BaseError as e:
            errors += 1
            STATE["last_error"] = f"{sym}: {str(e)[:200]}"
            continue
        t1h = htf_trend(df1h)
        reg = regime_now(df1h)
        r = df15.iloc[-1]
        for side in (1, -1):
            for name, score, why in check_signals(df15, t1h, btc_trend, side):
                if score < MIN_SCORE:
                    continue
                if MIN_STOP_PCT > 0 and 100 * STOP_MULT * r.atr / r.close < MIN_STOP_PCT:
                    continue  # стоп слишком узкий: комиссии съедают сделку
                key = (sym, name, side, int(r.ts))
                if key in seen:
                    continue
                seen.add(key)
                found.append(build_signal(sym, side, name, score, why, r, reg))
    STATE["scanned"] = scanned
    found.sort(key=lambda s: (s["score"], s["rvol"]), reverse=True)  # сильнее и активнее первыми
    found = enrich_and_filter(ex, found)
    found = apply_cooldown(found)
    return found, errors


def btc_storm_ratio(df15):
    """Средний диапазон последних 8 свечей 15м (2ч) относительно нормы (средний ATR за 96 свечей)."""
    base = df15["atr"].rolling(96).mean().iloc[-1]
    if not base or np.isnan(base) or base <= 0:
        return 0.0
    return float(true_range(df15).tail(8).mean() / base)


def apply_cooldown(found):
    """Одна монета - одно направление в течение COOLDOWN_HOURS, не больше MAX_PER_SCAN сигналов
    за скан и MAX_SAME_DIR в одну сторону (в сильном движении BTC альты дают одинаковые сигналы)."""
    out, now = [], time.time()
    n_dir = {1: 0, -1: 0}
    for s in found:  # found уже отсортирован, побеждает самый сильный
        prev = LAST_SIGNAL.get(s["symbol"])
        if prev and now - prev[1] < COOLDOWN_HOURS * 3600:
            kind = "противоположный" if prev[0] != s["dir"] else "повторный"
            log(f"Сигнал {s['symbol']} {s['side']} подавлен ({kind}, пауза {COOLDOWN_HOURS:g}ч)")
            continue
        if len(out) >= MAX_PER_SCAN or n_dir[s["dir"]] >= MAX_SAME_DIR:
            log(f"Сигнал {s['symbol']} {s['side']} не отправлен: лимит {MAX_PER_SCAN} за скан / {MAX_SAME_DIR} в одну сторону")
            continue
        LAST_SIGNAL[s["symbol"]] = (s["dir"], now)
        n_dir[s["dir"]] += 1
        out.append(s)
    return out


def seconds_to_next_close(period=900, delay=8):
    return period - (time.time() % period) + delay


# ----------------------------- сигналы с кнопками -----------------------------
SIGNALS = {}  # id сигнала -> данные, чтобы кнопка «Открыл» знала вход и стоп


def register_signal(s):
    sid = secrets.token_hex(3)
    SIGNALS[sid] = dict(s, created=time.time())
    if len(SIGNALS) > 400:
        for k in sorted(SIGNALS, key=lambda k: SIGNALS[k]["created"])[:100]:
            SIGNALS.pop(k, None)
    return sid


def signal_buttons(sid):
    return [[("✅ Открыл", f"o|{sid}"), ("🚫 Пропустить", f"x|{sid}")]]


def scanner_loop():
    ex = getattr(ccxt, EXCHANGE)({"enableRateLimit": True, "options": {"defaultType": "swap"}})
    seen = set()
    last_heartbeat = time.time()
    last_alert = 0
    send_telegram(
        f"✅ inflow_scanner_v3 запущен\nБиржа: {EXCHANGE} | сканирую «монеты в игре» (до {SCAN_TOP}, оборот ≥ "
        f"{SCAN_MIN_VOLUME / 1e6:g} млн USDT, диапазон 24ч ≥ {MIN_DAY_RANGE:g}%) | Мин. балл: {MIN_SCORE}\n"
        f"Таймфреймы: тренд 1ч, вход 15м. Под каждым сигналом кнопки: «Открыл» (слежу за позицией) и «Пропустить».\n"
        f"Фильтры: режим {'ВКЛ' if USE_REGIME else 'выкл'}, фандинг {'ВКЛ' if USE_FUNDING else 'выкл'}, "
        f"OI {'ВКЛ' if USE_OI else 'выкл'} (контекст показывается всегда)\n"
        f"Правила: только по тренду 1ч {'ДА' if REQUIRE_TREND else 'нет'}; по дню: лонг только если монета "
        f"≥ {DAY_LONG_MIN:g}% с 00:00 UTC, шорт только если ≤ {DAY_SHORT_MAX:g}% ({'ВКЛ' if DAY_FILTER else 'выкл'}); "
        f"пауза по монете {COOLDOWN_HOURS:g}ч; не больше {MAX_PER_SCAN} сигналов за скан и {MAX_SAME_DIR} в одну сторону; "
        f"фильтр шторма BTC {'x' + format(STORM_MULT, 'g') if STORM_MULT > 0 else 'выкл'}\n"
        f"Не-крипто активы исключены: {'да' if EXCLUDE_ON else 'нет'}, мин. стоп {MIN_STOP_PCT:g}%, стоп {STOP_MULT:g} ATR\n"
        f"Позиций под наблюдением: {len(POSITIONS)}\n"
        f"Команды: /open, /pos, /backtest, /diag, /exp, /exp4h, /status, /help"
    )

    while True:
        started = time.time()
        try:
            symbols, ustats = get_scan_universe(ex)
            STATE["pairs"] = len(symbols)
            STATE["universe"] = ustats
            if not symbols:
                raise RuntimeError("Нет монет «в игре» (биржа не отдала данные или фильтры слишком строгие)")

            signals, errors = scan_once(ex, symbols, seen, deadline=started + SCAN_TIME_BUDGET)
            STATE["scans"] += 1
            STATE["last_scan"] = datetime.now(timezone.utc).strftime("%H:%M:%S UTC")
            log(f"Скан #{STATE['scans']}: в игре {len(symbols)} из {ustats['all']}, проверено {STATE.get('scanned', 0)}, "
                f"{time.time() - started:.0f} с, сигналов {len(signals)}, ошибок данных {errors}")

            for s in signals:
                sid = register_signal(s)
                if send_telegram(fmt(s), buttons=signal_buttons(sid)):
                    STATE["signals_sent"] += 1
                time.sleep(0.5)

            if errors > max(len(symbols), 1) * 0.5 and time.time() - last_alert > 3600:
                send_telegram(
                    f"⚠️ Сканер не получает данные по {errors} из {len(symbols)} пар.\n"
                    f"Последняя ошибка: {STATE['last_error']}\n"
                    f"Если там 403/доступ запрещён, смените регион сервиса на Render (Frankfurt/Singapore)."
                )
                last_alert = time.time()

            if HEARTBEAT_HOURS > 0 and time.time() - last_heartbeat > HEARTBEAT_HOURS * 3600:
                send_telegram(
                    f"💓 Сканер работает. Сканов: {STATE['scans']}, сигналов отправлено: {STATE['signals_sent']}, "
                    f"монет в игре: {len(symbols)} из {ustats['all']}. Последний скан: {STATE['last_scan']}"
                )
                last_heartbeat = time.time()

            if len(seen) > 20000:
                seen.clear()
        except Exception as e:
            STATE["last_error"] = str(e)[:300]
            log("Ошибка цикла:", e)
            traceback.print_exc()
            if time.time() - last_alert > 3600:
                send_telegram(f"⚠️ Ошибка сканера: {str(e)[:300]}\nПробую снова на следующей свече.")
                last_alert = time.time()

        time.sleep(seconds_to_next_close())


# ----------------------------- команды Telegram (/backtest, /status, /help) -----------------------------
BT_LOCK = threading.Lock()
HELP_TEXT = (
    "Команды:\n"
    "/backtest - бэктест (90 дней, топ-20 пар, мин. балл из MIN_SCORE)\n"
    "/backtest 180 30 4 - дни, число пар, мин. балл (дни до 180, пар до 30)\n"
    "/diag - диагностика стратегии: откуда убыток (издержки, сетапы, стоп, монеты)\n"
    "/exp - быстрый эксперимент: база и +режим рынка, с проверкой критериев OOS\n"
    "Параметры для /backtest /diag /exp: дни пар балл, затем через пробел:\n"
    "  stop=2.5 (стоп в ATR), rr=2 (цель в R), minstop=0.6 (мин. стоп, % цены),\n"
    "  maxbars=96, fee=0.02 (комиссия, % за сторону), slip=0.02, trend=0/1, excl=0/1,\n"
    "  day=0/1 (фильтр: лонг только у растущих сегодня монет), range=2 (мин. диапазон 24ч, % - монета «в игре»)\n"
    "  пример: /exp 90 20 4 stop=2.5 minstop=0.6\n"
    "/open ETH long 3200 3050 [tp=3600] [qty=0.5] - взять вашу позицию под наблюдение\n"
    "  (1R = расстояние от входа до стопа; результат считается в R, при qty ещё и в USDT)\n"
    "/pos - состояние всех позиций с рекомендацией держать/закрывать\n"
    "/setstop ETH 3100 - обновить стоп после переноса\n"
    "/close ETH (или /close all) - убрать позицию из наблюдения\n"
    "/exp4h - тест трендовой стратегии на 4ч/дневном ТФ (по умолчанию 2 года, 30 пар, до 5 лет, до 100 пар)\n"
    "  параметры: годы пар, затем ch=20 (канал входа, дни) exit=10 stop=3 ema=100 shorts=1/0\n"
    "  fee=0.055 slip=0.05 fund=0.01 (проценты) hold=120 grid=1 (сетка соседних параметров) excl=1/0\n"
    "  minvol=10 (мин. суточный объём, млн USDT; снижайте, чтобы взять больше монет)\n"
    "  пример: /exp4h 3 60 minvol=10 grid=1\n"
    "Под сигналами и уведомлениями по позициям есть кнопки: ✅ Открыл / 🚫 Пропустить, 🔒 Закрыл / 🔕 Тишина 4ч.\n"
    "/status - состояние сканера\n"
    "/help - эта справка"
)


def format_backtest(table, days, top, min_score, rr):
    lines = [
        f"📊 Бэктест: {days} дн., топ-{top} пар, мин. балл {min_score}, цель {rr:g}R",
        "IS = обучающая часть, OOS = проверочная. Решает OOS.",
        "",
    ]
    base_oos = None
    for label in table["вариант"].unique():
        sub = table[table["вариант"] == label]
        lines.append(label)
        for _, r in sub.iterrows():
            lines.append(
                f"  {r['часть']}: сделок {int(r['сделок'])}, WR {r['winrate%']}%, "
                f"ср.R {r['средн.R']:+.3f}±{r['±SE']:.3f}, PF {r['PF']}, "
                f"ΣR {r['сумма R']:+.1f}, DD {r['макс.просадка R']}"
            )
        oos = sub[sub["часть"] == "OOS"].iloc[0]
        if base_oos is None:
            base_oos = oos
        elif int(oos["сделок"]) > 0 and int(base_oos["сделок"]) > 0:
            diff = oos["средн.R"] - base_oos["средн.R"]
            noise = 2 * max(oos["±SE"], base_oos["±SE"])
            verdict = "в пределах шума" if abs(diff) < noise else ("лучше базы" if diff > 0 else "хуже базы")
            lines.append(f"  → OOS vs база: {diff:+.3f}R ({verdict}); сделок {int(oos['сделок'])} против {int(base_oos['сделок'])}")
        lines.append("")
    lines += list(table.attrs.get("notes", []))
    lines.append(
        "\nФильтр стоит включать (Render → Environment → USE_REGIME / USE_FUNDING / USE_OI = 1) только если "
        "он улучшает OOS вне шума и оставляет достаточно сделок. Это не гарантия прибыли."
    )
    return "\n".join(lines)


def _excluded(exclude_on):
    return (DEFAULT_EXCLUDE if exclude_on else set()) | EXCLUDE_EXTRA


def _load_backtest_data(bt, days, top, exclude_on=True):
    """Скачивает историю или берёт из памяти (если те же days/top/excl загружались менее 3 часов назад).
    Возвращает (data, btc1h, excluded, from_cache)."""
    key = (days, top, exclude_on)
    c = DATA_CACHE.get("v")
    if c and c["key"] == key and time.time() - c["ts"] < 3 * 3600:
        return c["data"], c["btc"], c["excluded"], True
    bt.CACHE_DIR = "/tmp/inflow_cache"
    ex = getattr(ccxt, EXCHANGE)({"enableRateLimit": True, "options": {"defaultType": "swap"}})
    symbols = get_universe(ex, top, MIN_VOLUME, _excluded(exclude_on))
    excluded = list(LAST_EXCLUDED)
    if not symbols:
        raise RuntimeError("биржа не отдала список пар")
    btc1h = bt.fetch_ohlcv_history(ex, BTC_SYMBOL, "1h", days, True)
    data = {}
    for n, s in enumerate(symbols, 1):
        try:
            data[s] = (
                bt.fetch_ohlcv_history(ex, s, "15m", days, True),
                bt.fetch_ohlcv_history(ex, s, "1h", days, True),
                bt.fetch_funding_history(ex, s, days, True),
                bt.fetch_oi_history(ex, s, days, True),
            )
        except Exception as e:
            log(f"бэктест: {s} не загружен: {str(e)[:100]}")
        if n % 10 == 0 and n < len(symbols):
            send_telegram(f"Загружено {n}/{len(symbols)} пар...")
    DATA_CACHE["v"] = {"key": key, "ts": time.time(), "data": data, "btc": btc1h, "excluded": excluded}
    return data, btc1h, excluded, False


def _send_blocks(blocks, limit=3800):
    """Отправляет блоки текста, склеивая их в сообщения не длиннее лимита Telegram."""
    buf = ""
    for b in blocks:
        if buf and len(buf) + len(b) + 2 > limit:
            send_telegram(buf)
            buf = ""
        buf = (buf + "\n\n" + b) if buf else b
    if buf:
        send_telegram(buf)


def _bt_namespace(days, top, min_score, opts=None):
    import argparse

    ns = argparse.Namespace(
        days=days, min_score=min_score, rr=2.0, max_bars=96, fee=0.00055, slip=0.0002,
        fund_thr=FUND_THR, top=top, stop_mult=STOP_MULT, min_stop_pct=MIN_STOP_PCT,
        require_trend=REQUIRE_TREND, one_position=True, require_day=DAY_FILTER, min_range=MIN_DAY_RANGE,
    )
    for k, v in (opts or {}).items():
        setattr(ns, k, v)
    return ns


def _params_text(a):
    return (
        f"Параметры: стоп {a.stop_mult:g} ATR, цель {a.rr:g}R, мин. стоп {a.min_stop_pct:g}%, "
        f"комиссия {a.fee * 100:.3f}%/сторону, проскальзывание {a.slip * 100:.3f}%/сторону, "
        f"тренд 1ч {'обязателен' if a.require_trend else 'не обязателен'}, фильтр дня "
        f"{'вкл' if a.require_day else 'выкл'} (лонг ≥{DAY_LONG_MIN:g}%, шорт ≤{DAY_SHORT_MAX:g}%), "
        f"мин. диапазон 24ч {a.min_range:g}%, макс. {a.max_bars} свечей в сделке"
    )


def format_experiment(table, a, days, top, min_score):
    lines = [f"🧪 Эксперимент: {days} дн., топ-{top} пар, балл ≥{min_score}", _params_text(a), ""]
    for label in list(table["вариант"].unique())[:2]:  # база и «+режим рынка»
        sub = table[table["вариант"] == label]
        lines.append(label)
        for _, r in sub.iterrows():
            lines.append(
                f"  {r['часть']}: сделок {int(r['сделок'])}, WR {r['winrate%']}%, "
                f"ср.R {r['средн.R']:+.3f}±{r['±SE']:.3f}, PF {r['PF']}, ΣR {r['сумма R']:+.1f}, DD {r['макс.просадка R']}"
            )
        is_, oos = sub[sub["часть"] == "IS"].iloc[0], sub[sub["часть"] == "OOS"].iloc[0]
        fails, n = [], int(oos["сделок"])
        if n < 150:
            fails.append(f"мало сделок на OOS ({n} < 150)")
        if oos["средн.R"] < 0.10:
            fails.append(f"ср.R {oos['средн.R']:+.3f} < +0.10")
        if oos["PF"] < 1.3:
            fails.append(f"PF {oos['PF']} < 1.3")
        if oos["средн.R"] - 2 * oos["±SE"] <= 0:
            fails.append("прибыль не отличима от нуля (ср.R − 2·SE ≤ 0)")
        lines.append("  ✅ критерии OOS пройдены" if not fails else "  ❌ не пройдено: " + "; ".join(fails))
        if n and abs(is_["средн.R"] - oos["средн.R"]) > 0.15:
            lines.append("  ⚠️ IS и OOS сильно различаются: результат нестабилен между периодами")
        lines.append("")
    lines.append(
        "Критерии OOS: не менее 150 сделок, ср.R ≥ +0.10, PF ≥ 1.3 и ср.R − 2·SE > 0. Даже при успехе повторите на "
        "180 днях и других монетах, это не гарантия прибыли. Остальные фильтры: /backtest с теми же параметрами."
    )
    return "\n".join(lines)


OPT_LIMITS = {
    "stop": ("stop_mult", 0.5, 6.0),
    "rr": ("rr", 0.5, 6.0),
    "minstop": ("min_stop_pct", 0.0, 5.0),
    "maxbars": ("max_bars", 8, 400),
    "range": ("min_range", 0.0, 15.0),  # мин. диапазон 24ч, % («монета в игре»)
    "fee": ("fee", 0.0, 0.2),  # вводится в процентах за сторону, например fee=0.02
    "slip": ("slip", 0.0, 0.2),
}


def parse_cmd_args(args):
    """'90 20 4 stop=2.5 minstop=0.6 trend=0' -> ([90, 20, 4], {...}). ValueError при ошибке."""
    nums, opts = [], {}
    off = ("0", "off", "нет", "no", "false")
    for x in args:
        if "=" in x:
            k, v = x.split("=", 1)
            k = k.lower()
            if k in OPT_LIMITS:
                name, lo, hi = OPT_LIMITS[k]
                val = min(max(float(v.replace(",", ".")), lo), hi)
                if k in ("fee", "slip"):
                    val /= 100
                opts[name] = int(val) if name == "max_bars" else val
            elif k == "trend":
                opts["require_trend"] = v.lower() not in off
            elif k == "day":
                opts["require_day"] = v.lower() not in off
            elif k == "excl":
                opts["exclude_on"] = v.lower() not in off
            else:
                raise ValueError(f"неизвестный параметр {k}")
        else:
            nums.append(int(x))
    return nums, opts


def run_backtest_job(days, top, min_score, mode="backtest", opts=None):
    if not BT_LOCK.acquire(blocking=False):
        send_telegram("⏳ Бэктест или диагностика уже выполняется, дождитесь результата.")
        return
    try:
        try:
            import backtest_v3 as bt
        except ImportError as e:
            files = ", ".join(sorted(f for f in os.listdir(".") if f.endswith(".py")))
            send_telegram(
                f"❌ Не удалось подключить backtest_v3.\nПричина Python: {e}\n"
                f"Python-файлы рядом со сканером: {files}\n"
                f"Нужен файл backtest_v3.py (точно такое имя, маленькими буквами) в корне репозитория."
            )
            return
        opts = dict(opts or {})
        exclude_on = opts.pop("exclude_on", EXCLUDE_ON)
        a = _bt_namespace(days, top, min_score, opts)
        title = {"diag": "Диагностика", "exp": "Эксперимент"}.get(mode, "Бэктест")
        send_telegram(
            f"⏳ {title} запущен: {days} дн., топ-{top} пар, мин. балл {min_score}.\n{_params_text(a)}\n"
            f"Если те же дни/пары уже загружались недавно, данные берутся из памяти (быстро), иначе 5-15 минут."
        )
        data, btc1h, excluded, cached = _load_backtest_data(bt, days, top, exclude_on)
        if excluded:
            send_telegram("Исключены из списка как не-крипто (золото, акции, ETF): " + ", ".join(excluded))
        elif not exclude_on:
            send_telegram("⚠️ Исключение не-крипто активов выключено (excl=0).")
        if mode == "diag":
            if not hasattr(bt, "run_diagnostics"):
                send_telegram("❌ В backtest_v3.py нет диагностики: загрузите свежую версию файла в GitHub.")
                return
            _send_blocks(bt.run_diagnostics(data, btc1h, a))
            return
        table = bt.run_backtest(data, btc1h, a)
        if table is None or table.empty:
            send_telegram("Результатов нет (мало данных). Попробуйте больше дней или пар.")
        elif mode == "exp":
            send_telegram(format_experiment(table, a, days, top, min_score))
        else:
            send_telegram(format_backtest(table, days, top, min_score, a.rr))
    except Exception as e:
        log("Ошибка бэктеста:", e)
        traceback.print_exc()
        send_telegram(f"❌ Ошибка: {str(e)[:300]}")
    finally:
        BT_LOCK.release()


HTF_OPT = {  # ключ: (поле, мин, макс); fee/slip/fund вводятся в процентах, minvol в млн USDT
    "ch": ("entry_n", 3, 120),
    "exit": ("exit_n", 2, 60),
    "stop": ("stop_mult", 0.5, 10.0),
    "ema": ("trend_n", 20, 300),
    "hold": ("max_hold_days", 5, 365),
    "fee": ("fee", 0.0, 0.2),
    "slip": ("slip", 0.0, 0.5),
    "fund": ("fund", -0.1, 0.1),
    "minvol": ("min_volume", 0.0, 2000.0),
}


def parse_htf_args(args):
    """'2 60 ch=20 stop=3 shorts=0 grid=1 minvol=10' -> ([2.0, 60.0], {...}). ValueError при ошибке."""
    nums, opts = [], {}
    off = ("0", "off", "нет", "no", "false")
    for x in args:
        if "=" in x:
            k, v = x.split("=", 1)
            k = k.lower()
            if k in HTF_OPT:
                name, lo, hi = HTF_OPT[k]
                val = min(max(float(v.replace(",", ".")), lo), hi)
                if k in ("fee", "slip", "fund"):
                    val /= 100
                if k == "minvol":
                    val *= 1e6
                opts[name] = int(val) if name in ("entry_n", "exit_n", "trend_n", "max_hold_days") else val
            elif k in ("shorts", "grid", "excl"):
                opts[{"shorts": "shorts", "grid": "grid", "excl": "exclude_on"}[k]] = v.lower() not in off
            else:
                raise ValueError(f"неизвестный параметр {k}")
        else:
            nums.append(float(x.replace(",", ".")))
    return nums, opts


HTF_CACHE = {}


def run_htf_job(years, top, opts):
    if not BT_LOCK.acquire(blocking=False):
        send_telegram("⏳ Бэктест или диагностика уже выполняется, дождитесь результата.")
        return
    try:
        try:
            import backtest_htf as bh
        except ImportError as e:
            files = ", ".join(sorted(f for f in os.listdir(".") if f.endswith(".py")))
            send_telegram(
                f"❌ Не удалось подключить backtest_htf.\nПричина Python: {e}\n"
                f"Python-файлы рядом со сканером: {files}\n"
                f"Нужен файл backtest_htf.py (точно такое имя) в корне репозитория."
            )
            return
        opts = dict(opts or {})
        exclude_on = opts.pop("exclude_on", EXCLUDE_ON)
        grid = opts.pop("grid", False)
        min_vol = opts.pop("min_volume", MIN_VOLUME)
        p = bh.default_params(years, top)
        for k, v in opts.items():
            setattr(p, k, v)
        send_telegram(
            f"⏳ Тест на старших таймфреймах запущен: {years:g} г., топ-{top} пар, объём ≥ {min_vol / 1e6:g} млн USDT.\n"
            f"{bh.params_text(p)}\n"
            f"Если те же параметры списка уже загружались недавно, данные берутся из памяти, иначе "
            f"{'10-25' if top > 40 else '3-10'} минут."
        )
        key = (years, top, exclude_on, min_vol)
        c = HTF_CACHE.get("v")
        if c and c["key"] == key and time.time() - c["ts"] < 3 * 3600:
            data, meta = c["data"], c["meta"]
        else:
            ex = getattr(ccxt, EXCHANGE)({"enableRateLimit": True, "options": {"defaultType": "swap"}})
            symbols = get_universe(ex, top, min_vol, _excluded(exclude_on))
            excluded = list(LAST_EXCLUDED)
            if not symbols:
                raise RuntimeError("биржа не отдала список пар (возможно, слишком высокий порог объёма)")
            data = bh.load_data(ex, symbols, years, progress=send_telegram)
            meta = {"requested": top, "listed": len(symbols), "loaded": len(data), "min_volume": min_vol,
                    "missing": [s for s in symbols if s not in data], "excluded": excluded}
            HTF_CACHE["v"] = {"key": key, "ts": time.time(), "data": data, "meta": meta}
        _send_blocks(bh.run_htf(data, p, grid=grid, meta=meta))
    except Exception as e:
        log("Ошибка теста старших ТФ:", e)
        traceback.print_exc()
        send_telegram(f"❌ Ошибка: {str(e)[:300]}")
    finally:
        BT_LOCK.release()


# ----------------------------- слежение за вашими позициями -----------------------------
POSITIONS_FILE = os.getenv("POSITIONS_FILE", "positions.json")
EXIT_CH_DAYS = int(os.getenv("POS_EXIT_DAYS", "10"))   # канал выхода (как в протестированной 4ч-стратегии)
TREND_EMA_DAYS = int(os.getenv("POS_EMA_DAYS", "100"))  # дневная EMA тренда
NEAR_STOP_R = 0.3                                      # «близко к стопу», доля риска
DIGEST_HOUR_UTC = int(os.getenv("POS_DIGEST_HOUR", "7"))  # ежедневная сводка по позициям, час UTC
POSITIONS = {}
POS_LOCK = threading.Lock()
MON_LOCK = threading.Lock()
MON_EX = None
CANDLE_CACHE = {}
STATUS_LABEL = {
    "hold": ("🟢", "ДЕРЖАТЬ"),
    "warn": ("🟡", "ВНИМАНИЕ"),
    "tp": ("🎯", "ЦЕЛЬ ДОСТИГНУТА: рассмотрите фиксацию"),
    "exit": ("🔴", "ЗАКРЫВАТЬ: сработало правило выхода"),
    "stop": ("⛔", "ЗАКРЫВАТЬ: цена у стопа"),
}


def pos_save():
    try:
        tmp = POSITIONS_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(POSITIONS, f, ensure_ascii=False)
        os.replace(tmp, POSITIONS_FILE)
    except Exception as e:
        log("Не удалось сохранить позиции:", e)


def pos_load():
    try:
        with open(POSITIONS_FILE, encoding="utf-8") as f:
            POSITIONS.update(json.load(f))
    except FileNotFoundError:
        pass
    except Exception as e:
        log("Не удалось прочитать позиции:", e)


def norm_symbol(text):
    t = text.upper().replace(" ", "").split("/")[0]
    if t.endswith("USDT") and len(t) > 4:
        t = t[:-4]
    return f"{t}/USDT:USDT"


def get_mon_ex():
    global MON_EX
    if MON_EX is None:
        MON_EX = getattr(ccxt, EXCHANGE)({"enableRateLimit": True, "options": {"defaultType": "swap"}})
    return MON_EX


def fetch_closed_raw(ex, symbol, tf, limit, ttl=300):
    """Закрытые свечи (последняя, возможно незакрытая, отбрасывается), с короткой памятью."""
    key = (symbol, tf)
    c = CANDLE_CACHE.get(key)
    if c and time.time() - c[0] < ttl and c[2] >= limit:
        return c[1]
    raw = ex.fetch_ohlcv(symbol, timeframe=tf, limit=limit)
    df = pd.DataFrame(raw, columns=["ts", "open", "high", "low", "close", "volume"]).iloc[:-1].reset_index(drop=True)
    CANDLE_CACHE[key] = (time.time(), df, limit)
    return df


def daily_trend(ex, symbol):
    d1 = fetch_closed_raw(ex, symbol, "1d", 260)
    if len(d1) < 30:
        return None
    ema = d1["close"].ewm(span=TREND_EMA_DAYS, adjust=False).mean()
    return 1 if d1["close"].iloc[-1] > ema.iloc[-1] else -1


def evaluate_position(ex, pos):
    """Оценка позиции по формальным правилам. Возвращает словарь со статусом и причинами."""
    sym, side = pos["symbol"], pos["side"]
    price = float(ex.fetch_ticker(sym)["last"])
    risk = pos["risk_dist"]
    r_now = side * (price - pos["entry"]) / risk
    pct = 100 * side * (price - pos["entry"]) / pos["entry"]
    stop = pos["stop"]
    status, reasons, advice = "hold", [], []
    rank = {"hold": 0, "warn": 1, "tp": 2, "exit": 3, "stop": 4}

    def raise_to(new):
        nonlocal status
        if rank[new] > rank[status]:
            status = new

    if (side == 1 and price <= stop) or (side == -1 and price >= stop):
        raise_to("stop")
        reasons.append(f"цена ({price:g}) дошла до стопа {stop:g}: закройте позицию, если стоп-ордер не сработал")
    dist_stop_r = side * (price - stop) / risk
    if 0 < dist_stop_r < NEAR_STOP_R:
        raise_to("warn")
        reasons.append(f"цена близко к стопу: осталось {dist_stop_r:.2f}R до {stop:g}")
    tp = pos.get("tp")
    if tp and ((side == 1 and price >= tp) or (side == -1 and price <= tp)):
        raise_to("tp")
        reasons.append(f"цена достигла цели {tp:g}")

    trail = None
    M = EXIT_CH_DAYS * 6
    d4 = fetch_closed_raw(ex, sym, "4h", min(max(120, M + 10), 1000))
    if len(d4) > M + 1:
        last_close = float(d4["close"].iloc[-1])
        if side == 1:
            xl = float(d4["low"].iloc[-1 - M:-1].min())
            trail = float(d4["low"].iloc[-M:].min())
            if last_close < xl:
                raise_to("exit")
                reasons.append(f"4ч свеча закрылась ({last_close:g}) ниже минимума последних {EXIT_CH_DAYS} дн. ({xl:g})")
            if trail > stop and trail < price:
                advice.append(f"ориентир для трейлинга: {trail:g} (минимум {EXIT_CH_DAYS} дн.), стоп сейчас {stop:g}")
        else:
            xh = float(d4["high"].iloc[-1 - M:-1].max())
            trail = float(d4["high"].iloc[-M:].max())
            if last_close > xh:
                raise_to("exit")
                reasons.append(f"4ч свеча закрылась ({last_close:g}) выше максимума последних {EXIT_CH_DAYS} дн. ({xh:g})")
            if trail < stop and trail > price:
                advice.append(f"ориентир для трейлинга: {trail:g} (максимум {EXIT_CH_DAYS} дн.), стоп сейчас {stop:g}")
    tr = daily_trend(ex, sym)
    if tr is not None and tr != side:
        if pos.get("trend_open") == side:
            raise_to("warn")
            reasons.append(f"дневной тренд (цена против EMA{TREND_EMA_DAYS}) развернулся против позиции")
        else:
            advice.append("позиция открыта против дневного тренда (так было с самого начала)")
    if STATE.get("storm"):
        advice.append("BTC сейчас штормит: возможны сильные движения и проскальзывание")
    pnl = side * (price - pos["entry"]) * pos["qty"] if pos.get("qty") else None
    return {"price": price, "r": r_now, "pct": pct, "status": status, "reasons": reasons,
            "advice": advice, "pnl": pnl, "trail": trail}


def format_position(pos, ev, alert=False):
    icon, label = STATUS_LABEL[ev["status"]]
    base = pos["symbol"].split("/")[0]
    side = "LONG" if pos["side"] == 1 else "SHORT"
    held_h = (time.time() - pos["opened_ts"]) / 3600
    held = f"{held_h / 24:.1f} дн." if held_h >= 24 else f"{held_h:.1f} ч."
    pnl = f", {ev['pnl']:+.2f} USDT" if ev.get("pnl") is not None else ""
    lines = [
        f"{'🔔 ' if alert else ''}{icon} {base} {side}: {label}",
        f"Вход {pos['entry']:g} | стоп {pos['stop']:g}" + (f" | цель {pos['tp']:g}" if pos.get("tp") else "")
        + f" | сейчас {ev['price']:g}",
        f"Результат: {ev['r']:+.2f}R ({ev['pct']:+.2f}%){pnl} | держите {held}",
    ]
    lines += [f"• {x}" for x in ev["reasons"]]
    lines += [f"→ {x}" for x in ev["advice"]]
    if ev["status"] == "hold" and not ev["reasons"]:
        lines.append("Правила выхода не сработали.")
    if alert:
        lines.append("Подсказка по формальным правилам (стоп, выход по каналу 4ч, дневной тренд), не совет и не прогноз. "
                     "Стоп-ордер на бирже должен стоять всегда.")
    return "\n".join(lines)


def handle_alert(pos, ev):
    """Шлёт сообщение при смене статуса, а при статусах «закрывать» повторяет раз в 2 часа до /close."""
    if time.time() < pos.get("snooze_until", 0):
        return False  # пользователь попросил тишину: статус не меняем, чтобы сообщить после окончания паузы
    prev, now = pos.get("status", "hold"), ev["status"]
    send = False
    if now != prev:
        send = True
    elif now in ("stop", "exit") and time.time() - pos.get("alert_ts", 0) > 7200:
        send = True
    if send:
        text = format_position(pos, ev, alert=True)
        if now == "hold" and prev != "hold":
            text = f"✅ Ситуация по {pos['symbol'].split('/')[0]} нормализовалась.\n" + text
        send_telegram(text, buttons=position_buttons(pos))
        pos["alert_ts"] = time.time()
    pos["status"] = now
    return send


def monitor_loop():
    last_digest = None
    while True:
        try:
            with POS_LOCK:
                items = list(POSITIONS.values())
            for pos in items:
                try:
                    with MON_LOCK:
                        ev = evaluate_position(get_mon_ex(), pos)
                except Exception as e:
                    log(f"Позиция {pos['symbol']}: ошибка оценки: {str(e)[:100]}")
                    continue
                with POS_LOCK:
                    if pos["symbol"] in POSITIONS:  # могли закрыть за это время
                        if handle_alert(pos, ev):
                            pos_save()
                        elif POSITIONS[pos["symbol"]].get("status") != ev["status"]:
                            pos_save()
            g = time.gmtime()
            day = (g.tm_year, g.tm_yday)
            if items and g.tm_hour == DIGEST_HOUR_UTC and last_digest != day:
                last_digest = day
                send_positions_report("🗓 Ежедневная сводка по позициям")
        except Exception as e:
            log("Ошибка мониторинга позиций:", str(e)[:150])
        time.sleep(60)


def send_positions_report(title="📋 Позиции"):
    with POS_LOCK:
        items = list(POSITIONS.values())
    if not items:
        send_telegram("Нет позиций под наблюдением. Они появляются по кнопке «Открыл» под сигналом или командой /open.")
        return
    send_telegram(f"{title}: {len(items)}")
    restore = []
    for pos in items:
        try:
            with MON_LOCK:
                ev = evaluate_position(get_mon_ex(), pos)
            send_telegram(format_position(pos, ev), buttons=position_buttons(pos))
        except Exception as e:
            send_telegram(f"{pos['symbol']}: не удалось оценить ({str(e)[:80]})")
        base = pos["symbol"].split("/")[0]
        restore.append(f"/open {base} {'long' if pos['side'] == 1 else 'short'} {pos['entry']:g} {pos['stop']:g}"
                       + (f" tp={pos['tp']:g}" if pos.get("tp") else "") + (f" qty={pos['qty']:g}" if pos.get("qty") else "")
                       + f" risk={pos['risk_dist']:g}")
    send_telegram("Если сервис перезапустится и список обнулится (на Render файлы не сохраняются между деплоями), "
                  "повторите команды:\n" + "\n".join(restore))


def _parse_side(x):
    x = x.lower()
    if x in ("long", "лонг", "l", "buy", "лонг."):
        return 1
    if x in ("short", "шорт", "s", "sell"):
        return -1
    raise ValueError("направление: long или short")


def cmd_open(args):
    usage = ("Формат: /open ETH long 3200 3050 [tp=3600] [qty=0.5]\n"
             "(монета, long/short, цена входа, стоп; tp - цель, qty - объём в монетах для расчёта USDT)")
    try:
        if len(args) < 4:
            raise ValueError("мало параметров")
        sym = norm_symbol(args[0])
        side = _parse_side(args[1])
        entry, stop = float(args[2].replace(",", ".")), float(args[3].replace(",", "."))
        tp = qty = risk_override = None
        for x in args[4:]:
            k, _, v = x.partition("=")
            if k.lower() == "tp":
                tp = float(v.replace(",", "."))
            elif k.lower() == "risk":  # исходный размер 1R в цене (для восстановления после перезапуска)
                risk_override = float(v.replace(",", "."))
            elif k.lower() == "qty":
                qty = float(v.replace(",", "."))
            else:
                raise ValueError(f"неизвестный параметр {k}")
        if entry <= 0 or stop <= 0:
            raise ValueError("цены должны быть положительными")
        if (side == 1 and stop >= entry) or (side == -1 and stop <= entry):
            raise ValueError("для long стоп должен быть ниже входа, для short выше")
        if tp is not None and ((side == 1 and tp <= entry) or (side == -1 and tp >= entry)):
            raise ValueError("цель должна быть в сторону прибыли")
    except ValueError as e:
        send_telegram(f"❌ {e}\n{usage}")
        return
    try:
        with MON_LOCK:
            ex = get_mon_ex()
            if not ex.markets:
                ex.load_markets()
            if sym not in ex.markets:
                send_telegram(f"❌ Не нашёл {sym.split('/')[0]} среди USDT-перпетуалов {EXCHANGE}. Пример: /open ETH long 3200 3050")
                return
            trend_open = daily_trend(ex, sym)
    except Exception as e:
        send_telegram(f"❌ Не удалось связаться с биржей: {str(e)[:150]}")
        return
    with POS_LOCK:
        if len(POSITIONS) >= 20 and sym not in POSITIONS:
            send_telegram("❌ Не больше 20 позиций под наблюдением.")
            return
        POSITIONS[sym] = {
            "symbol": sym, "side": side, "entry": entry, "stop": stop,
            "risk_dist": risk_override if risk_override and risk_override > 0 else abs(entry - stop),
            "tp": tp, "qty": qty, "opened_ts": time.time(), "trend_open": trend_open,
            "status": "hold", "alert_ts": 0,
        }
        pos = POSITIONS[sym]
        pos_save()
    send_telegram(
        f"📌 Слежу за {sym.split('/')[0]} {'LONG' if side == 1 else 'SHORT'}: вход {entry:g}, стоп {stop:g} "
        f"(1R = {100 * abs(entry - stop) / entry:.2f}% цены). Проверяю цену каждую минуту, правила выхода по 4ч и "
        f"дневному графику тоже. Присылаю сообщение при смене статуса.\n"
        f"Важно: реальный стоп-ордер на бирже должен стоять всегда, бот только подсказывает."
    )
    try:
        with MON_LOCK:
            ev = evaluate_position(get_mon_ex(), pos)
        with POS_LOCK:
            pos["status"] = ev["status"]
            pos_save()
        send_telegram(format_position(pos, ev))
    except Exception as e:
        log("оценка после /open:", e)


def cmd_setstop(args):
    try:
        sym = norm_symbol(args[0])
        new = float(args[1].replace(",", "."))
    except (IndexError, ValueError):
        send_telegram("Формат: /setstop ETH 3100 (новый стоп после переноса)")
        return
    with POS_LOCK:
        pos = POSITIONS.get(sym)
        if not pos:
            send_telegram(f"Позиции {sym.split('/')[0]} нет под наблюдением.")
            return
        pos["stop"], pos["status"], pos["alert_ts"] = new, "hold", 0
        pos_save()
    send_telegram(f"Стоп по {sym.split('/')[0]} обновлён: {new:g}. Не забудьте изменить стоп-ордер на бирже.")


def cmd_close(args):
    if not args:
        send_telegram("Формат: /close ETH или /close all")
        return
    if args[0].lower() == "all":
        with POS_LOCK:
            n = len(POSITIONS)
            POSITIONS.clear()
            pos_save()
        send_telegram(f"Все позиции ({n}) убраны из наблюдения.")
        return
    send_telegram(close_position(norm_symbol(args[0])))


# ----------------------------- кнопки в уведомлениях -----------------------------
def tg_api(method, payload):
    if not TG_TOKEN:
        return
    try:
        requests.post(f"https://api.telegram.org/bot{TG_TOKEN}/{method}", json=payload, timeout=15)
    except Exception as e:
        log(f"Telegram {method}:", str(e)[:100])


def position_buttons(pos):
    base = pos["symbol"].split("/")[0]
    return [[("🔒 Закрыл позицию", f"c|{base}"), ("🔕 Тишина 4ч", f"h|{base}")]]


def open_from_signal(sig):
    """Кнопка «Открыл»: берём вход, стоп и цель из сигнала. Если вы вошли по другой цене, пересоздайте через /open."""
    sym, side = sig["symbol"], sig["dir"]
    try:
        with MON_LOCK:
            trend_open = daily_trend(get_mon_ex(), sym)
    except Exception:
        trend_open = None
    with POS_LOCK:
        if len(POSITIONS) >= 20 and sym not in POSITIONS:
            send_telegram("❌ Не больше 20 позиций под наблюдением.")
            return
        POSITIONS[sym] = {
            "symbol": sym, "side": side, "entry": sig["entry"], "stop": sig["stop"],
            "risk_dist": abs(sig["entry"] - sig["stop"]), "tp": sig["tp1"], "qty": sig["qty"],
            "opened_ts": time.time(), "trend_open": trend_open, "status": "hold", "alert_ts": 0, "snooze_until": 0,
        }
        pos = POSITIONS[sym]
        pos_save()
    send_telegram(
        f"📌 Слежу за {sym.split('/')[0]} {'LONG' if side == 1 else 'SHORT'}: вход {sig['entry']:.6g}, стоп {sig['stop']:.6g}, "
        f"цель {sig['tp1']:.6g}. Присылаю сообщение только при смене статуса. Если вы вошли по другой цене, "
        f"пересоздайте через /open. Стоп-ордер на бирже обязателен."
    )
    try:
        with MON_LOCK:
            ev = evaluate_position(get_mon_ex(), pos)
        with POS_LOCK:
            pos["status"] = ev["status"]
            pos_save()
        send_telegram(format_position(pos, ev), buttons=position_buttons(pos))
    except Exception as e:
        log("оценка после кнопки Открыл:", e)


def close_position(sym):
    with POS_LOCK:
        pos = POSITIONS.get(sym)
    base = sym.split("/")[0]
    if not pos:
        return f"Позиции {base} нет под наблюдением."
    tail = ""
    try:
        with MON_LOCK:
            ev = evaluate_position(get_mon_ex(), pos)
        tail = f" Последняя оценка: {ev['r']:+.2f}R ({ev['pct']:+.2f}%) по цене {ev['price']:g}."
    except Exception:
        pass
    with POS_LOCK:
        POSITIONS.pop(sym, None)
        pos_save()
    return f"Позиция {base} убрана из наблюдения.{tail}"


def snooze_position(sym, hours=4):
    with POS_LOCK:
        pos = POSITIONS.get(sym)
        if not pos:
            return f"Позиции {sym.split('/')[0]} нет под наблюдением."
        pos["snooze_until"] = time.time() + hours * 3600
        pos_save()
    return f"Не беспокою по {sym.split('/')[0]} {hours} ч. Стоп-ордер на бирже должен стоять."


def handle_callback(cb):
    msg = cb.get("message") or {}
    if str((msg.get("chat") or {}).get("id")) != TG_CHAT:
        return  # кнопки принимаем только от владельца
    kind, _, arg = (cb.get("data") or "").partition("|")
    toast = "Принято"
    if kind == "x":
        toast = "Пропущено"
    elif kind == "h":
        toast = snooze_position(norm_symbol(arg))
    tg_api("answerCallbackQuery", {"callback_query_id": cb.get("id"), "text": toast[:190]})
    if msg.get("message_id"):  # убираем кнопки, чтобы не нажать дважды
        tg_api("editMessageReplyMarkup", {"chat_id": TG_CHAT, "message_id": msg["message_id"],
                                          "reply_markup": {"inline_keyboard": []}})
    if kind == "o":
        sig = SIGNALS.get(arg)
        if sig:
            threading.Thread(target=open_from_signal, args=(sig,), daemon=True).start()
        else:
            send_telegram("Сигнал устарел (после перезапуска бот его не помнит). Добавьте позицию командой /open.")
    elif kind == "c":
        threading.Thread(target=lambda: send_telegram(close_position(norm_symbol(arg))), daemon=True).start()


def handle_command(text):
    parts = text.strip().split()
    if not parts:
        return
    cmd = parts[0].split("@")[0].lower()
    args = parts[1:]
    if cmd in ("/start", "/help"):
        send_telegram(HELP_TEXT)
    elif cmd == "/status":
        up = int((time.time() - STATE["started"]) / 60)
        send_telegram(
            f"Сканер работает {up} мин. Сканов: {STATE['scans']}, сигналов отправлено: {STATE['signals_sent']}, "
            f"пар: {STATE['pairs']}. Последний скан: {STATE['last_scan']}. Мин. балл: {MIN_SCORE}. "
            f"Фильтры: режим {'ВКЛ' if USE_REGIME else 'выкл'}, фандинг {'ВКЛ' if USE_FUNDING else 'выкл'}, "
            f"OI {'ВКЛ' if USE_OI else 'выкл'}. Мин. стоп {MIN_STOP_PCT:g}%. "
            f"Монет в игре: {STATE.get('universe', {}).get('in_play', '?')} из {STATE.get('universe', {}).get('all', '?')}, "
            f"проверено в последнем скане: {STATE.get('scanned', '?')}. Фильтр дня: {'ВКЛ' if DAY_FILTER else 'выкл'}. "
            f"Не-крипто исключены: {'да' if EXCLUDE_ON else 'нет'}. Шторм BTC: {'ДА' if STATE.get('storm') else 'нет'} "
            f"(x{STATE.get('btc_ratio', '?')})."
        )
    elif cmd == "/exp4h":
        try:
            nums, opts = parse_htf_args(args)
        except ValueError as e:
            send_telegram(f"Не понял параметры ({e}).\n" + HELP_TEXT)
            return
        years = min(max(nums[0], 1.0), 5.0) if len(nums) > 0 else 2.0
        top = int(min(max(nums[1], 5), 100)) if len(nums) > 1 else 30
        threading.Thread(target=run_htf_job, args=(years, top, opts), daemon=True).start()
    elif cmd == "/open":
        threading.Thread(target=cmd_open, args=(args,), daemon=True).start()
    elif cmd == "/setstop":
        threading.Thread(target=cmd_setstop, args=(args,), daemon=True).start()
    elif cmd == "/close":
        threading.Thread(target=cmd_close, args=(args,), daemon=True).start()
    elif cmd == "/pos":
        threading.Thread(target=send_positions_report, daemon=True).start()
    elif cmd in ("/backtest", "/diag", "/exp"):
        try:
            nums, opts = parse_cmd_args(args)
        except ValueError as e:
            send_telegram(f"Не понял параметры ({e}).\n" + HELP_TEXT)
            return
        days = min(max(nums[0], 30), 180) if len(nums) > 0 else 90
        top = min(max(nums[1], 5), 30) if len(nums) > 1 else 20
        min_score = min(max(nums[2], 1), 5) if len(nums) > 2 else min(MIN_SCORE, 5)
        mode = {"/diag": "diag", "/exp": "exp"}.get(cmd, "backtest")
        threading.Thread(target=run_backtest_job, args=(days, top, min_score, mode, opts), daemon=True).start()
    else:
        send_telegram("Не знаю такую команду.\n" + HELP_TEXT)


def telegram_commands_loop():
    if not TG_TOKEN or not TG_CHAT:
        return
    base = f"https://api.telegram.org/bot{TG_TOKEN}"
    try:
        requests.post(
            f"{base}/setMyCommands",
            json={"commands": [
                {"command": "backtest", "description": "Запустить бэктест"},
                {"command": "diag", "description": "Диагностика стратегии"},
                {"command": "exp", "description": "Эксперимент с параметрами"},
                {"command": "exp4h", "description": "Тест на старших таймфреймах"},
                {"command": "open", "description": "Взять позицию под наблюдение"},
                {"command": "pos", "description": "Мои позиции: держать или закрывать"},
                {"command": "setstop", "description": "Обновить стоп позиции"},
                {"command": "close", "description": "Убрать позицию из наблюдения"},
                {"command": "status", "description": "Состояние сканера"},
                {"command": "help", "description": "Справка"},
            ]},
            timeout=15,
        )
    except Exception as e:
        log("setMyCommands:", e)
    offset = None
    try:  # пропускаем старые сообщения, чтобы не запустить давно отправленные команды
        r = requests.get(f"{base}/getUpdates", params={"offset": -1}, timeout=15).json()
        if r.get("result"):
            offset = r["result"][-1]["update_id"] + 1
    except Exception as e:
        log("getUpdates init:", e)
    while True:
        try:
            params = {"timeout": 30, "allowed_updates": json.dumps(["message", "callback_query"])}
            if offset is not None:
                params["offset"] = offset
            resp = requests.get(f"{base}/getUpdates", params=params, timeout=45)
            if resp.status_code == 409:
                log("getUpdates 409: этот токен уже опрашивает другая копия бота")
                time.sleep(30)
                continue
            for upd in resp.json().get("result", []):
                offset = upd["update_id"] + 1
                if upd.get("callback_query"):
                    handle_callback(upd["callback_query"])
                    continue
                msg = upd.get("message") or {}
                if str(msg.get("chat", {}).get("id")) != TG_CHAT:
                    continue  # команды принимаем только от владельца
                if msg.get("text"):
                    handle_command(msg["text"])
        except Exception as e:
            log("Ошибка опроса Telegram:", str(e)[:120])
            time.sleep(5)


# ----------------------------- HTTP (для Render Web Service) -----------------------------
class Health(BaseHTTPRequestHandler):
    def _reply(self, head_only=False):
        up = int((time.time() - STATE["started"]) / 60)
        body = (
            f"inflow_scanner_v3 OK\nuptime_min={up}\nscans={STATE['scans']}\n"
            f"signals_sent={STATE['signals_sent']}\npairs={STATE['pairs']}\n"
            f"last_scan={STATE['last_scan']}\nlast_error={STATE['last_error']}\n"
        ).encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if not head_only:
            self.wfile.write(body)

    def do_GET(self):
        self._reply()

    def do_HEAD(self):
        self._reply(head_only=True)

    def log_message(self, *args):
        pass


def start_http():
    srv = HTTPServer(("0.0.0.0", PORT), Health)
    log(f"HTTP сервер на порту {PORT}")
    srv.serve_forever()


if __name__ == "__main__":
    if not TG_TOKEN or not TG_CHAT:
        log("ВНИМАНИЕ: не заданы TG_TOKEN и/или TG_CHAT, уведомления в Telegram не будут отправляться")
    pos_load()  # позиции читаем до запуска потоков, чтобы стартовое сообщение показало верное число
    threading.Thread(target=scanner_loop, daemon=True).start()
    threading.Thread(target=telegram_commands_loop, daemon=True).start()
    threading.Thread(target=monitor_loop, daemon=True).start()
    start_http()  # держит процесс живым и отвечает на проверки Render / пингеры
