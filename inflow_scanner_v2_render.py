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
  SWEEP            1 = входы по снятию ликвидности (прокол уровня стопов и возврат)  (по умолчанию 1)
  SWEEP_MIN_DEPTH / SWEEP_MAX_DEPTH  глубина прокола в ATR(15м)  (по умолчанию 0.1 и 2.0)
  SWEEP_VOL        объём сигнальной свечи не меньше N x среднего (по умолчанию 1.3)
  SWEEP_MIN_STOP_PCT  не брать узкие стопы, % цены                (по умолчанию 0.6)
  SWEEP_DAY_FILTER 1 = лонг только если монета не в минусе сегодня (по умолчанию 1)
  RADAR            1 = радар уровней; RADAR_ATR (0.8), RADAR_MAX_PER_SCAN (3), RADAR_COOLDOWN_H (6)
  MICRO            1 = снимок стакана (OBI) и потока сделок в карточках, журнал в MICRO_LOG
  USE_OBI          1 = отклонять сигналы, против которых стакан (не проверено; по умолчанию 0)
  CHARTS           1 = карточки с графиком (нужен matplotlib)      (по умолчанию 1)
  SMC / SWING_W / STRUCT_W  структура 1ч в карточке и окна свингов (по умолчанию 1, 3, 5)
  SWEEP_REQUIRE_STRUCT / SWEEP_REQUIRE_OTE  снятие только по структуре 1ч / из зоны OTE (не проверено, 0)
  FEE_BPS / EXEC_MAX_SLIP_R / EXEC_SKIP  комиссия, допустимое проскальзывание в R, пропуск дорогого исполнения
  PAPER / PAPER_LOG  бумажное исполнение и путь к журналу (по умолчанию 1 и paper_log.jsonl)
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
from types import SimpleNamespace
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
# Радар уровней (скопления стопов и стены в стакане)
RADAR_ON = os.getenv("RADAR", "1").strip() == "1"
RADAR_ATR = float(os.getenv("RADAR_ATR", "0.8"))               # «подходит»: до уровня не дальше N ATR(1ч)
RADAR_MAX_PER_SCAN = int(os.getenv("RADAR_MAX_PER_SCAN", "3"))
RADAR_COOLDOWN_H = float(os.getenv("RADAR_COOLDOWN_H", "6"))    # не повторять монету N часов
WALL_MULT = float(os.getenv("WALL_MULT", "6"))                 # «стена»: корзина заявок в N раз больше медианной
WALL_MIN_USDT = float(os.getenv("WALL_MIN_USDT", "100000"))    # и не меньше этой суммы
BOOK_RANGE_PCT = float(os.getenv("BOOK_RANGE_PCT", "1.0"))     # смотреть стакан в пределах ±N% от цены
RADAR_CANDS = []   # кандидаты текущего скана
RADAR_SENT = {}    # symbol -> время последней отправки
MUTED = {}         # монета -> до какого времени не показывать
# Вход по снятию ликвидности, микроструктура, графики
SWEEP_ON = os.getenv("SWEEP", "1").strip() == "1"
SWEEP_MIN_DEPTH = float(os.getenv("SWEEP_MIN_DEPTH", "0.1"))   # прокол уровня не меньше N ATR(15м)
SWEEP_MAX_DEPTH = float(os.getenv("SWEEP_MAX_DEPTH", "2.0"))   # глубже это уже пробой, а не снятие
SWEEP_VOL = float(os.getenv("SWEEP_VOL", "1.3"))               # объём свечи не меньше N x среднего
SWEEP_STOP_BUF = float(os.getenv("SWEEP_STOP_BUF", "0.15"))    # запас стопа за хвостом, ATR(15м)
SWEEP_MAX_DIST = float(os.getenv("SWEEP_MAX_DIST", "2.5"))     # уровень не дальше N ATR(1ч) от цены
SWEEP_MIN_STOP_PCT = float(os.getenv("SWEEP_MIN_STOP_PCT", "0.6"))  # узкие стопы съедают комиссии
SWEEP_DAY_FILTER = os.getenv("SWEEP_DAY_FILTER", "1").strip() == "1"  # лонг только у не падающих сегодня монет
SWEEP_MIN_SCORE = int(os.getenv("SWEEP_MIN_SCORE", "2"))
MICRO_ON = os.getenv("MICRO", "1").strip() == "1"              # снимок стакана и потока сделок для карточек
MICRO_LOG = os.getenv("MICRO_LOG", "micro_log.jsonl")
USE_OBI = os.getenv("USE_OBI", "0").strip() == "1"             # отсеивать сигналы, против которых стакан (не проверено)
OBI_MIN = float(os.getenv("OBI_MIN", "0"))
CHARTS = os.getenv("CHARTS", "1").strip() == "1"
# Рыночная структура и исполнение по стакану
SMC_ON = os.getenv("SMC", "1").strip() == "1"                  # BOS/CHoCH, OTE, FVG, ордер-блоки в карточке
SWING_W = int(os.getenv("SWING_W", "3"))                       # окно свинга для уровней ликвидности (баров слева/справа)
STRUCT_W = int(os.getenv("STRUCT_W", "5"))                     # окно свинга для рыночной структуры на 1ч
SWEEP_REQUIRE_STRUCT = os.getenv("SWEEP_REQUIRE_STRUCT", "0").strip() == "1"  # снятие только по структуре 1ч (не проверено)
SWEEP_REQUIRE_OTE = os.getenv("SWEEP_REQUIRE_OTE", "0").strip() == "1"        # снятие только из зоны OTE (не проверено)
FEE_BPS = float(os.getenv("FEE_BPS", "5.5"))                   # комиссия taker за сторону, б.п.
EXEC_MAX_SLIP_R = float(os.getenv("EXEC_MAX_SLIP_R", "0.10"))  # допустимое проскальзывание входа+стопа, в R
EXEC_SKIP = os.getenv("EXEC_SKIP", "0").strip() == "1"         # 1 = не слать сигналы, где исполнение по стакану слишком дорого
PAPER_ON = os.getenv("PAPER", "1").strip() == "1"              # бумажное исполнение: журнал сигналов с исходами
PAPER_LOG = os.getenv("PAPER_LOG", "paper_log.jsonl")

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
        "stop_pct": 100 * stop_dist / entry,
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
# ----------------------------- радар уровней: скопления стопов и стены в стакане -----------------------------
def swing_flags(high, low, w=3):
    """Локальные максимумы/минимумы: бар выше (ниже) w баров слева и не ниже (не выше) w баров справа.
    Подтверждаются только через w баров после формирования (без заглядывания вперёд)."""
    n = len(high)
    sh, sl = np.zeros(n, dtype=bool), np.zeros(n, dtype=bool)
    for k in range(w, n - w):
        if high[k] > high[k - w:k].max() and high[k] >= high[k + 1:k + w + 1].max():
            sh[k] = True
        if low[k] < low[k - w:k].min() and low[k] <= low[k + 1:k + w + 1].min():
            sl[k] = True
    return sh, sl


def _merge_levels(levels, tol, side):
    lv = sorted([x for x in levels if x["side"] == side], key=lambda x: x["price"], reverse=(side == "down"))
    out = []
    for L in lv:
        if out and abs(L["price"] - out[-1]["price"]) <= tol:
            m = out[-1]
            m["kinds"] = m["kinds"] | L["kinds"]
            m["touches"] = max(m["touches"], L["touches"])
            m["price"] = max(m["price"], L["price"]) if side == "up" else min(m["price"], L["price"])
        else:
            out.append(dict(L))
    return out


def find_levels(high, low, ts, i, atr_i, price, flags=None, w=3, lookback=168, tol_atr=0.3):
    """Где вероятно скопились стопы (по ЗАКРЫТЫМ часовым свечам до индекса i включительно):
    равные максимумы/минимумы (>= 2 касаний), максимум/минимум прошлых суток UTC, 7-дневный максимум/минимум.
    Возвращает только «живые» уровни: цена после их формирования их ещё не пробивала."""
    lo = max(0, i - lookback + 1)
    tol = max(tol_atr * atr_i, price * 0.001)
    sh, sl = flags if flags is not None else swing_flags(high, low, w)
    levels = []
    for side, arr, flag in (("up", high, sh), ("down", low, sl)):
        idx = np.nonzero(flag[lo + w:max(i - w + 1, lo + w)])[0] + lo + w
        pts = sorted(((arr[k], k) for k in idx), key=lambda x: x[0])
        groups, cur = [], []
        for p, k in pts:
            if cur and abs(p - cur[0][0]) <= tol:
                cur.append((p, k))
            else:
                if cur:
                    groups.append(cur)
                cur = [(p, k)]
        if cur:
            groups.append(cur)
        for g in groups:
            if len(g) < 2:
                continue
            lvl = max(p for p, _ in g) if side == "up" else min(p for p, _ in g)
            levels.append({"side": side, "price": float(lvl), "kinds": {"eq"}, "touches": len(g),
                           "last_k": max(k for _, k in g)})
    # прошлые сутки UTC и неделя
    day = int(ts[i] // 86_400_000)
    dts = ts[lo:i + 1] // 86_400_000
    hh, ll = high[lo:i + 1], low[lo:i + 1]
    prev, today = dts == day - 1, dts == day
    if prev.any():
        pdh, pdl = float(hh[prev].max()), float(ll[prev].min())
        levels.append({"side": "up", "price": pdh, "kinds": {"pd"}, "touches": 1, "last_k": lo})
        levels.append({"side": "down", "price": pdl, "kinds": {"pd"}, "touches": 1, "last_k": lo})
    if i - lo >= 24:
        levels.append({"side": "up", "price": float(high[lo:i].max()), "kinds": {"w7"}, "touches": 1, "last_k": lo})
        levels.append({"side": "down", "price": float(low[lo:i].min()), "kinds": {"w7"}, "touches": 1, "last_k": lo})
    live = []
    for L in levels:  # уровень жив, только если цена его не пробивала с момента формирования
        seg_h, seg_l = high[L["last_k"] + 1:i + 1], low[L["last_k"] + 1:i + 1]
        if L["kinds"] == {"pd"}:
            seg_h, seg_l = hh[today], ll[today]
        if L["side"] == "up":
            if price >= L["price"] or (len(seg_h) and seg_h.max() >= L["price"]):
                continue
        else:
            if price <= L["price"] or (len(seg_l) and seg_l.min() <= L["price"]):
                continue
        live.append(L)
    return _merge_levels(live, tol, "up") + _merge_levels(live, tol, "down")


def level_label(L):
    up = L["side"] == "up"
    parts = []
    if "eq" in L["kinds"]:
        parts.append(f"равные {'максимумы' if up else 'минимумы'} ×{L['touches']}")
    if "pd" in L["kinds"]:
        parts.append("максимум прошлых суток" if up else "минимум прошлых суток")
    if "w7" in L["kinds"]:
        parts.append("недельный максимум" if up else "недельный минимум")
    return " + ".join(parts)


def level_bucket(L):
    """Группа уровня для статистики."""
    if "eq" in L["kinds"] and L["touches"] >= 3:
        return "равные ×3+"
    if "eq" in L["kinds"]:
        return "равные ×2"
    return "суточный" if "pd" in L["kinds"] else "недельный"


def nearest_levels(levels, price, atr_i):
    """Ближайший живой уровень сверху и снизу с расстоянием."""
    out = {}
    for side in ("up", "down"):
        cand = [x for x in levels if x["side"] == side]
        if not cand:
            out[side] = None
            continue
        L = min(cand, key=lambda x: abs(x["price"] - price))
        out[side] = dict(L, dist=abs(L["price"] - price), dist_pct=abs(L["price"] / price - 1) * 100,
                         dist_atr=abs(L["price"] - price) / atr_i if atr_i > 0 else 9e9)
    return out


def radar_candidate(sym, df1h, df15):
    """Монета, цена которой приближается к живому уровню (двигаясь в его сторону)."""
    if len(df1h) < 60:
        return None
    i = len(df1h) - 1
    h, l, ts = df1h["high"].values, df1h["low"].values, df1h["ts"].values
    a1 = float(df1h["atr"].iloc[-1])
    price = float(df15["close"].iloc[-1])
    if a1 <= 0 or len(df15) < 6:
        return None
    near = nearest_levels(find_levels(h, l, ts, i, a1, price, w=SWING_W), price, a1)
    mom = price - float(df15["close"].iloc[-5])  # движение за последний час
    out = []
    if near["up"] and near["up"]["dist_atr"] <= RADAR_ATR and mom > 0:
        out.append(near["up"])
    if near["down"] and near["down"]["dist_atr"] <= RADAR_ATR and mom < 0:
        out.append(near["down"])
    if not out:
        return None
    r = df15.iloc[-1]
    strength = max(L["touches"] + 2 * (len(L["kinds"]) - 1) for L in out)
    return {"symbol": sym, "price": price, "levels": out, "strength": strength,
            "dist_atr": min(L["dist_atr"] for L in out), "day_ref": float(r["day_ref"]), "range24": float(r["range24"]),
            "atr1h_pct": a1 / price * 100, "_ctx": {"df15": df15.tail(110).copy(), "df1h": df1h}}


def analyze_book(book, mid, range_pct=None):
    """Стены в стакане в пределах range_pct от цены: самая крупная «корзина» заявок и во сколько раз она
    больше обычной. API отдаёт ограниченную глубину (у BTC/ETH это доли процента), поэтому диапазон
    сужается до реально покрытого."""
    range_pct = range_pct or BOOK_RANGE_PCT
    bids, asks = book.get("bids") or [], book.get("asks") or []
    if not bids or not asks or mid <= 0:
        return None
    cov = min((mid - min(b[0] for b in bids)) / mid * 100, (max(a[0] for a in asks) - mid) / mid * 100)
    rng = min(range_pct, cov)
    out = {"covered_pct": cov, "range_pct": rng, "walls": {}}
    if rng < 0.1:
        return out  # глубины стакана недостаточно
    width = mid * rng / 100 / 20  # 20 корзин
    for side, rows, sgn in (("bid", bids, -1), ("ask", asks, 1)):
        edge = mid * (1 + sgn * rng / 100)
        near_edge = min(mid, edge) if sgn == 1 else edge
        buckets, total = {}, 0.0
        for row in rows:
            p, a = row[0], row[1]
            if (sgn == 1 and not mid <= p <= edge) or (sgn == -1 and not edge <= p <= mid):
                continue
            k = int(abs(p - mid) / width)
            buckets[k] = buckets.get(k, 0.0) + p * a
            total += p * a
        out[side + "_total"] = total
        if len(buckets) < 5:
            continue
        vals = sorted(buckets.values())
        med = vals[len(vals) // 2]
        kmax = max(buckets, key=buckets.get)
        price = mid + sgn * (kmax + 0.5) * width
        out["walls"][side] = {"price": price, "notional": buckets[kmax], "mult": buckets[kmax] / med if med > 0 else 0.0,
                              "dist_pct": abs(price / mid - 1) * 100}
    return out


def _fmt_usd(x):
    return f"{x / 1e6:.1f} млн" if x >= 1e6 else f"{x / 1e3:.0f} тыс"


# ----------------------------- график в карточке -----------------------------
def depth_profile(book, mid, rng_pct, buckets=20):
    """Заявки стакана по ценовым корзинам для боковой панели графика."""
    if not book or rng_pct <= 0 or mid <= 0:
        return []
    width = mid * rng_pct / 100 / buckets
    out = []
    for side, rows, sgn in (("bid", book.get("bids") or [], -1), ("ask", book.get("asks") or [], 1)):
        acc = {}
        for row in rows:
            p, a = row[0], row[1]
            d = (p - mid) * sgn
            if d < 0 or d > mid * rng_pct / 100:
                continue
            k = int(d / width)
            acc[k] = acc.get(k, 0.0) + p * a
        for k, v in acc.items():
            out.append((mid + sgn * (k + 0.5) * width, v, side))
    return out


def make_chart(sym, df, levels=(), entry=None, stop=None, tps=(), sweep=None, profile=None, walls=None, title="", zones=()):
    """PNG с 15м свечами за сутки, уровнями ликвидности, входом/стопом/целями, меткой снятия и профилем стакана.
    Возвращает bytes или None (если matplotlib недоступен или произошла ошибка)."""
    try:
        import io

        import matplotlib

        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        from matplotlib.patches import Rectangle
    except Exception as e:
        log("график недоступен (нет matplotlib):", str(e)[:80])
        return None
    fig = None
    try:
        d = df.tail(96).reset_index(drop=True)
        n = len(d)
        bg, fg, upc, dnc = "#0f1419", "#d7dde4", "#26a69a", "#ef5350"
        fig = plt.figure(figsize=(9.6, 6.0), dpi=100, facecolor=bg)
        has_prof = bool(profile)
        gs = fig.add_gridspec(1, 2 if has_prof else 1, width_ratios=[5, 1] if has_prof else [1], wspace=0.02)
        ax = fig.add_subplot(gs[0])
        ax2 = fig.add_subplot(gs[1], sharey=ax) if has_prof else None
        for a_ in (ax, ax2):
            if a_ is not None:
                a_.set_facecolor(bg)
                for sp in a_.spines.values():
                    sp.set_color("#2a323c")
                a_.tick_params(colors=fg, labelsize=8)
        for x in range(n):
            o, h, l, c = (float(d[k].iloc[x]) for k in ("open", "high", "low", "close"))
            col = upc if c >= o else dnc
            ax.vlines(x, l, h, color=col, linewidth=1)
            ax.add_patch(Rectangle((x - 0.32, min(o, c)), 0.64, max(abs(c - o), (h - l) * 0.02, 1e-12), color=col))
        ys = [float(d["low"].min()), float(d["high"].max())]
        for L in levels:
            up = L["side"] == "up"
            col = "#ff8a80" if up else "#69f0ae"
            ax.axhline(L["price"], color=col, linestyle="--", linewidth=1.1, alpha=0.9)
            ax.text(n - 0.5, L["price"], f" {level_label(L)}  {L['price']:.6g}", color=col, fontsize=8,
                    ha="right", va="bottom", bbox=dict(facecolor=bg, edgecolor="none", alpha=0.7, pad=1))
            ys.append(L["price"])
        zcol = {"OTE": "#ffd54f", "FVG": "#4fc3f7", "OB": "#ce93d8"}
        for z in zones:
            col = zcol.get(z["kind"], "#b0bec5")
            ax.axhspan(z["bottom"], z["top"], color=col, alpha=0.14, linewidth=0)
            ax.text(n + 0.5, (z["top"] + z["bottom"]) / 2, f"{z['kind']}", color=col, fontsize=8, ha="right", va="center")
            ys += [z["top"], z["bottom"]]
        if entry is not None:
            ax.axhline(entry, color="#ffffff", linewidth=1.2)
            ax.text(0.2, entry, f" вход {entry:.6g}", color="#ffffff", fontsize=8, va="bottom")
            ys.append(entry)
        if stop is not None:
            ax.axhline(stop, color="#ff5252", linewidth=1.2)
            ax.text(0.2, stop, f" стоп {stop:.6g}", color="#ff5252", fontsize=8, va="top")
            ys.append(stop)
            if entry is not None:
                ax.axhspan(min(entry, stop), max(entry, stop), color="#ff5252", alpha=0.10)
        for k, tp in enumerate(tps, 1):
            ax.axhline(tp, color="#00e676", linewidth=1.0, linestyle=":")
            ax.text(0.2, tp, f" цель {k}: {tp:.6g}", color="#00e676", fontsize=8, va="bottom")
            ys.append(tp)
        if sweep:
            xs, ex_ = n - 1, sweep["extreme"]
            off = (max(ys) - min(ys)) * 0.08 * (1 if sweep["dir"] == -1 else -1)
            ax.annotate("снятие ликвидности", xy=(xs, ex_), xytext=(max(xs - 20, 1), ex_ + off), color="#ffd740", fontsize=9,
                        arrowprops=dict(arrowstyle="->", color="#ffd740"), ha="center")
            ys.append(ex_ + off)
        pad = (max(ys) - min(ys)) * 0.06
        ax.set_ylim(min(ys) - pad, max(ys) + pad)
        ax.set_xlim(-1, n + 1)
        step = 12
        ticks = list(range(0, n, step))
        ax.set_xticks(ticks)
        ax.set_xticklabels([time.strftime("%H:%M", time.gmtime(int(d["ts"].iloc[t]) / 1000)) for t in ticks])
        ax.grid(color="#1d252e", linewidth=0.6)
        ax.set_title(title or f"{sym.split('/')[0]}/USDT, 15м (UTC)", color=fg, fontsize=11, loc="left")
        if has_prof:
            mx = max(v for _, v, _ in profile) or 1.0
            wid = abs(profile[0][0] - profile[1][0]) if len(profile) > 1 else 1.0
            for p, v, side in profile:
                ax2.barh(p, v, height=min(abs(p - q) for q, _, _ in profile if q != p) * 0.9 if len(profile) > 1 else wid,
                         color=upc if side == "bid" else dnc, alpha=0.75)
            for side, w in (walls or {}).items():
                ax2.text(mx * 0.98, w["price"], f"{_fmt_usd(w['notional'])}", color="#ffd740", fontsize=7, ha="right", va="center")
            ax2.set_xlim(0, mx * 1.05)
            ax2.set_xticks([])
            ax2.tick_params(labelleft=False)
            ax2.set_title("стакан", color=fg, fontsize=9)
        buf = io.BytesIO()
        fig.savefig(buf, format="png", facecolor=bg, bbox_inches="tight")
        return buf.getvalue()
    except Exception as e:
        log("график не построен:", str(e)[:120])
        return None
    finally:
        if fig is not None:
            plt.close(fig)


def send_photo(png, caption, buttons=None):
    if not TG_TOKEN or not TG_CHAT or not png:
        return False
    data = {"chat_id": TG_CHAT, "caption": caption[:1024]}
    if buttons:
        data["reply_markup"] = json.dumps(
            {"inline_keyboard": [[{"text": t, "callback_data": d} for t, d in row] for row in buttons]}
        )
    try:
        r = requests.post(f"https://api.telegram.org/bot{TG_TOKEN}/sendPhoto", data=data,
                          files={"photo": ("chart.png", png, "image/png")}, timeout=40)
        if r.status_code == 200:
            return True
        log("Telegram sendPhoto:", r.status_code, r.text[:150])
    except Exception as e:
        log("Telegram sendPhoto ошибка:", str(e)[:100])
    return False


def send_card(text, png=None, buttons=None):
    """Карточка: график с подписью (до 1024 символов), а если не вышло, то обычный текст."""
    if png and CHARTS and len(text) <= 1024 and send_photo(png, text, buttons):
        return True
    return send_telegram(text, buttons=buttons)


# ----------------------------- снятие ликвидности (вход по снятию стопов) -----------------------------
SWEEP_P = SimpleNamespace(min_depth=SWEEP_MIN_DEPTH, max_depth=SWEEP_MAX_DEPTH, vol_min=SWEEP_VOL)


def sweep_on_bar(h, l, c, v, vol_ma, atr15, prev_close, levels, fresh_hi, fresh_lo, p):
    """Проверка одной ЗАКРЫТОЙ 15м свечи на снятие ликвидности: свеча проколола живой уровень, но закрылась
    обратно по свою сторону уровня, с отвергающим хвостом и повышенным объёмом.
    fresh_hi/fresh_lo: максимум/минимум 15м свечей после закрытия последней часовой и до этой (уровень не должен
    быть снят раньше). Возвращает лучшего кандидата или None."""
    if atr15 <= 0 or h <= l:
        return None
    rng = h - l
    vr = v / vol_ma if vol_ma else 0.0
    if vr < p.vol_min:
        return None
    best = None
    for L in levels:
        P = L["price"]
        if L["side"] == "up":  # сняли стопы над уровнем: цена вернулась под него -> шорт
            depth = (h - P) / atr15
            ok = c < P and prev_close < P and fresh_hi < P and (h - c) / rng >= 0.5
            d, extreme = -1, h
        else:                  # сняли стопы под уровнем: цена вернулась над него -> лонг
            depth = (P - l) / atr15
            ok = c > P and prev_close > P and fresh_lo > P and (c - l) / rng >= 0.5
            d, extreme = 1, l
        if not ok or not (p.min_depth <= depth <= p.max_depth):
            continue
        strength = L["touches"] + 2 * (len(L["kinds"]) - 1)
        cand = {"dir": d, "level": L, "depth_atr": float(depth), "extreme": float(extreme), "rvol": float(vr),
                "strength": strength}
        if best is None or (strength, -depth) > (best["strength"], -best["depth_atr"]):
            best = cand
    return best


def sweep_signal(sym, df1h, df15, t1h, reg=0):
    """Живой сигнал: последняя закрытая 15м свеча сняла ликвидность на уровне, найденном по часовым свечам."""
    if len(df1h) < 60 or len(df15) < 12:
        return None
    i1 = len(df1h) - 1
    h1, l1, ts1 = df1h["high"].values, df1h["low"].values, df1h["ts"].values
    a1 = float(df1h["atr"].iloc[-1])
    r, prev = df15.iloc[-1], df15.iloc[-2]
    atr15, prev_close = float(r["atr"]), float(prev["close"])
    if a1 <= 0 or atr15 <= 0:
        return None
    levels = [L for L in find_levels(h1, l1, ts1, i1, a1, prev_close, w=SWING_W) if abs(L["price"] - prev_close) / a1 <= SWEEP_MAX_DIST]
    if not levels:
        return None
    since = ts1[i1] + 3_600_000
    mid = df15[(df15["ts"] >= since) & (df15["ts"] < r["ts"])]
    fresh_hi = float(mid["high"].max()) if len(mid) else -1e18
    fresh_lo = float(mid["low"].min()) if len(mid) else 1e18
    cand = sweep_on_bar(float(r["high"]), float(r["low"]), float(r["close"]), float(r["volume"]), float(r["vol_ma"]),
                        atr15, prev_close, levels, fresh_hi, fresh_lo, SWEEP_P)
    if not cand:
        return None
    d = cand["dir"]
    if SWEEP_DAY_FILTER and ((d == 1 and r["day_ref"] < DAY_LONG_MIN) or (d == -1 and r["day_ref"] > DAY_SHORT_MAX)):
        return None
    if MIN_DAY_RANGE > 0 and r["range24"] < MIN_DAY_RANGE:
        return None
    entry = float(r["close"])
    stop = cand["extreme"] - d * SWEEP_STOP_BUF * atr15
    dist = abs(entry - stop)
    if dist <= 0 or (d == 1 and stop >= entry) or (d == -1 and stop <= entry):
        return None
    stop_pct = 100 * dist / entry
    if SWEEP_MIN_STOP_PCT > 0 and stop_pct < SWEEP_MIN_STOP_PCT:
        return None
    smc = None
    if SMC_ON:
        try:
            c1v, o1v = df1h["close"].values, df1h["open"].values
            ms = market_structure(h1, l1, c1v, STRUCT_W)
            smc = smc_flags(o1v, h1, l1, c1v, ms, i1, a1, df15["open"].values, df15["high"].values, df15["low"].values,
                            df15["close"].values, len(df15) - 1, atr15, d, entry)
        except Exception as e:
            log(f"структура {sym}: {str(e)[:80]}")
    if smc and ((SWEEP_REQUIRE_STRUCT and not smc["struct"]) or (SWEEP_REQUIRE_OTE and not smc["in_ote"])):
        return None
    L = cand["level"]
    score, why = 1, [f"снят уровень {L['price']:.6g} ({level_label(L)}): прокол {cand['depth_atr']:.1f} ATR, "
                     f"свеча закрылась обратно {'под' if d == -1 else 'над'} уровнем"]
    if t1h == d:
        score += 1
        why.append("по тренду 1ч")
    if cand["rvol"] >= 2.0:
        score += 1
        why.append(f"объём x{cand['rvol']:.1f}")
    if cand["strength"] >= 3:
        score += 1
        why.append("сильный уровень")
    if score < SWEEP_MIN_SCORE:
        return None
    return {
        "symbol": sym, "dir": d, "regime": reg, "funding": None, "oi_chg": None,
        "side": "LONG" if d == 1 else "SHORT", "strategy": "Снятие ликвидности", "kind": "sweep",
        "score": score, "why": "; ".join(why), "entry": entry, "stop": stop,
        "tp1": entry + d * 2 * dist, "tp2": entry + d * 3 * dist, "qty": (BALANCE * RISK_PCT / 100) / dist,
        "ts": int(r["ts"]), "rvol": cand["rvol"], "day_ref": float(r["day_ref"]), "range24": float(r["range24"]),
        "stop_pct": stop_pct, "extreme": cand["extreme"], "level": L, "depth_atr": cand["depth_atr"], "smc": smc,
    }


# ----------------------------- микроструктура: стакан и поток сделок -----------------------------
def book_features(book, mid):
    """OBI (перекос заявок), спред и «микроцена» по снимку стакана. Это снимок, а не история: на нём нельзя
    сделать бэктест, поэтому пока он только показывается и пишется в журнал для проверки."""
    bids, asks = book.get("bids") or [], book.get("asks") or []
    if not bids or not asks or mid <= 0:
        return {}
    bb, ba = bids[0], asks[0]
    cov = min((mid - min(b[0] for b in bids)) / mid * 100, (max(a[0] for a in asks) - mid) / mid * 100)
    band = min(0.5, cov)
    B = sum(p * a for p, a, *_ in bids if p >= mid * (1 - band / 100))
    A = sum(p * a for p, a, *_ in asks if p <= mid * (1 + band / 100))
    t5b, t5a = sum(p * a for p, a, *_ in bids[:5]), sum(p * a for p, a, *_ in asks[:5])
    micro = (ba[0] * bb[1] + bb[0] * ba[1]) / (bb[1] + ba[1]) if bb[1] + ba[1] > 0 else mid
    return {
        "spread_bps": (ba[0] - bb[0]) / mid * 1e4, "micro_bps": (micro / mid - 1) * 1e4,
        "band": band, "covered_pct": cov,
        "obi": (B - A) / (B + A) if B + A > 0 else None,
        "obi_top5": (t5b - t5a) / (t5b + t5a) if t5b + t5a > 0 else None,
        "bid_depth": B, "ask_depth": A,
    }


def trade_flow(trades):
    """Доля покупок по агрессору (тейкеру) среди последних сделок."""
    if not trades:
        return {}
    buy = sell = 0.0
    for t in trades:
        cost = t.get("cost") or (t["price"] * t["amount"])
        if t.get("side") == "buy":
            buy += cost
        else:
            sell += cost
    tot = buy + sell
    ts = [t["timestamp"] for t in trades if t.get("timestamp")]
    return {"buy_share": buy / tot if tot > 0 else None, "n_trades": len(trades),
            "window_s": (max(ts) - min(ts)) / 1000 if ts else 0.0}


def micro_snapshot(ex, symbol):
    sn = {}
    try:
        book = ex.fetch_order_book(symbol, 200)
        if book.get("bids") and book.get("asks"):
            mid = (book["bids"][0][0] + book["asks"][0][0]) / 2
            sn.update(book_features(book, mid))
            sn["book"], sn["raw"], sn["mid"] = analyze_book(book, mid), book, mid
    except Exception as e:
        log(f"стакан {symbol} недоступен: {str(e)[:80]}")
    try:
        sn.update(trade_flow(ex.fetch_trades(symbol, limit=500)))
    except Exception as e:
        log(f"сделки {symbol} недоступны: {str(e)[:80]}")
    return sn


def micro_line(sn):
    if not sn:
        return ""
    parts = []
    if sn.get("obi") is not None:
        o = sn["obi"]
        lab = "покупатели" if o >= 0.1 else "продавцы" if o <= -0.1 else "баланс"
        parts.append(f"OBI ±{sn['band']:.2f}% {o:+.2f} ({lab})")
    if sn.get("spread_bps") is not None:
        parts.append(f"спред {sn['spread_bps']:.1f} бп")
    if sn.get("micro_bps") is not None:
        parts.append(f"микроцена {sn['micro_bps']:+.1f} бп")
    if sn.get("buy_share") is not None:
        parts.append(f"поток: {sn['buy_share'] * 100:.0f}% покупок ({sn['n_trades']} сделок, {sn['window_s']:.0f} с)")
    return "Стакан и поток: " + " | ".join(parts) if parts else ""


def obi_supports(sn, d):
    """True/False/None: поддерживает ли стакан направление d (+1 лонг, -1 шорт)."""
    if not sn or sn.get("obi") is None:
        return None
    return d * sn["obi"] >= OBI_MIN


# ----------------------------- журнал микроструктуры (для будущей проверки) -----------------------------
MICRO_LOCK = threading.Lock()


def micro_log_event(s, sn):
    if not MICRO_ON or not sn or sn.get("obi") is None:
        return
    rec = {"id": secrets.token_hex(4), "ts": int(time.time()), "symbol": s["symbol"], "dir": s["dir"],
           "kind": s.get("kind", "setup"), "price": s["entry"], "obi": sn.get("obi"), "obi_top5": sn.get("obi_top5"),
           "band": sn.get("band"), "spread_bps": sn.get("spread_bps"), "micro_bps": sn.get("micro_bps"),
           "buy_share": sn.get("buy_share"), "r1h": None, "r4h": None}
    try:
        with MICRO_LOCK, open(MICRO_LOG, "a", encoding="utf-8") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    except Exception as e:
        log("журнал микроструктуры:", str(e)[:80])


def micro_load():
    try:
        with MICRO_LOCK, open(MICRO_LOG, encoding="utf-8") as f:
            return [json.loads(x) for x in f if x.strip()]
    except FileNotFoundError:
        return []
    except Exception as e:
        log("журнал микроструктуры:", str(e)[:80])
        return []


def micro_resolve(ex):
    """Дописывает исходы (доходность по направлению сигнала через 1 и 4 часа) в журнал."""
    recs = micro_load()
    now, changed, prices = time.time(), False, {}
    for rec in recs:
        for key, secs in (("r1h", 3600), ("r4h", 4 * 3600)):
            if rec.get(key) is None and now - rec["ts"] >= secs:
                try:
                    if rec["symbol"] not in prices:
                        prices[rec["symbol"]] = float(ex.fetch_ticker(rec["symbol"])["last"])
                    rec[key] = rec["dir"] * (prices[rec["symbol"]] / rec["price"] - 1) * 100
                    changed = True
                except Exception:
                    pass
    if changed:
        try:
            tmp = MICRO_LOG + ".tmp"
            with MICRO_LOCK, open(tmp, "w", encoding="utf-8") as f:
                for rec in recs:
                    f.write(json.dumps(rec, ensure_ascii=False) + "\n")
                os.replace(tmp, MICRO_LOG)
        except Exception as e:
            log("журнал микроструктуры (запись):", str(e)[:80])


def micro_stats_text():
    recs = [x for x in micro_load() if x.get("obi") is not None]
    done = [x for x in recs if x.get("r4h") is not None]
    head = [f"📊 Журнал микроструктуры: событий {len(recs)}, с исходом через 4 ч: {len(done)}"]
    if len(done) < 30:
        head.append("Слишком мало для выводов (нужно хотя бы 100 событий с исходом). Журнал пополняется сам с каждым "
                    "сигналом. Внимание: на Render файл стирается при деплое, для накопления нужен постоянный диск "
                    "(переменная MICRO_LOG=/data/micro_log.jsonl).")
        return "\n".join(head)

    def row(name, grp):
        if len(grp) < 5:
            return f"{name}: n={len(grp)} (мало)"
        r1 = [x["r1h"] for x in grp if x.get("r1h") is not None]
        r4 = np.array([x["r4h"] for x in grp])
        se = r4.std(ddof=1) / np.sqrt(len(r4))
        return (f"{name}: n={len(grp)}, через 4ч {r4.mean():+.2f}%±{se:.2f}, в плюсе {100 * (r4 > 0).mean():.0f}%"
                + (f", через 1ч {np.mean(r1):+.2f}%" if r1 else ""))

    out = head + ["Доходность в направлении сигнала (без комиссий):"]
    out.append(row("OBI за сигнал (≥ +0.10)", [x for x in done if x["dir"] * x["obi"] >= 0.10]))
    out.append(row("OBI нейтральный", [x for x in done if abs(x["obi"]) < 0.10]))
    out.append(row("OBI против сигнала (≤ −0.10)", [x for x in done if x["dir"] * x["obi"] <= -0.10]))
    bs = [x for x in done if x.get("buy_share") is not None]
    if len(bs) >= 20:
        out.append(row("поток за сигнал", [x for x in bs if (x["buy_share"] - 0.5) * x["dir"] >= 0.05]))
        out.append(row("поток против сигнала", [x for x in bs if (x["buy_share"] - 0.5) * x["dir"] <= -0.05]))
    out.append("Разница между строками меньше 2 погрешностей это шум. Фильтр USE_OBI=1 имеет смысл включать только "
               "если «за сигнал» заметно лучше «против» при достаточном числе событий.")
    return "\n".join(out)


# ----------------------------- рыночная структура (BOS/CHoCH), OTE, FVG, ордер-блоки -----------------------------
def market_structure(high, low, close, w=5):
    """Структура рынка по закрытым свечам БЕЗ заглядывания вперёд: свинг подтверждается через w баров после
    формирования, пробой засчитывается по ЗАКРЫТИЮ свечи за последним подтверждённым свингом. Пробой по тренду
    это BOS, против прежнего тренда это CHoCH. Для каждого бара: trend (+1/-1/0), последнее событие и
    «внешний диапазон» (последний ход тренда) с долей отката frac (0 = у конца хода, 1 = вернулись в его начало)."""
    n = len(close)
    sh, sl = swing_flags(high, low, w)
    out = {"trend": np.zeros(n, dtype=int), "ev_dir": np.zeros(n, dtype=int), "ev_kind": np.zeros(n, dtype=int),
           "ev_bar": np.full(n, -1), "frac": np.full(n, np.nan), "rng_lo": np.full(n, np.nan),
           "rng_hi": np.full(n, np.nan), "events": []}
    swings, last_h, last_l = [], None, None
    cur, ev = 0, (0, 0, -1)
    for k in range(n):
        s = k - w
        if s >= w:
            if sh[s]:
                swings.append((s, "h", float(high[s])))
                last_h = (float(high[s]), s)
            if sl[s]:
                swings.append((s, "l", float(low[s])))
                last_l = (float(low[s]), s)
        if last_h is not None and close[k] > last_h[0]:
            kind = 2 if cur == -1 else 1
            starts = [x for x in swings[-40:] if x[1] == "l" and x[0] < last_h[1]]
            out["events"].append({"bar": k, "dir": 1, "kind": kind, "swing_idx": last_h[1],
                                  "leg_start": starts[-1][0] if starts else None})
            cur, ev, last_h = 1, (1, kind, k), None
        elif last_l is not None and close[k] < last_l[0]:
            kind = 2 if cur == 1 else 1
            starts = [x for x in swings[-40:] if x[1] == "h" and x[0] < last_l[1]]
            out["events"].append({"bar": k, "dir": -1, "kind": kind, "swing_idx": last_l[1],
                                  "leg_start": starts[-1][0] if starts else None})
            cur, ev, last_l = -1, (-1, kind, k), None
        out["trend"][k] = cur
        out["ev_dir"][k], out["ev_kind"][k], out["ev_bar"][k] = ev
        recent = swings[-40:]
        if cur == -1:
            lows = [x for x in recent if x[1] == "l"]
            if lows:
                hs = [x for x in recent if x[1] == "h" and x[0] < lows[-1][0]]
                if hs and hs[-1][2] > lows[-1][2]:
                    lo_, hi_ = lows[-1][2], hs[-1][2]
                    out["rng_lo"][k], out["rng_hi"][k] = lo_, hi_
                    out["frac"][k] = (close[k] - lo_) / (hi_ - lo_)
        elif cur == 1:
            highs = [x for x in recent if x[1] == "h"]
            if highs:
                ls = [x for x in recent if x[1] == "l" and x[0] < highs[-1][0]]
                if ls and highs[-1][2] > ls[-1][2]:
                    lo_, hi_ = ls[-1][2], highs[-1][2]
                    out["rng_lo"][k], out["rng_hi"][k] = lo_, hi_
                    out["frac"][k] = (hi_ - close[k]) / (hi_ - lo_)
    return out


def ote_zone(ms, i, d, f1=0.55, f2=0.79):
    """Цены зоны OTE (откат 55-79% внешнего хода) для направления сделки d, если структура по сделке."""
    if ms["trend"][i] != d or np.isnan(ms["rng_lo"][i]):
        return None
    lo, hi = float(ms["rng_lo"][i]), float(ms["rng_hi"][i])
    if d == 1:
        return {"top": hi - f1 * (hi - lo), "bottom": hi - f2 * (hi - lo)}
    return {"top": lo + f2 * (hi - lo), "bottom": lo + f1 * (hi - lo)}


def fvg_zones(o, h, l, c, i, atr_i, lookback=96, min_gap_atr=0.1):
    """Неотработанные ценовые разрывы (дисбаланс из трёх свечей): цена в них ещё не возвращалась."""
    zones = []
    for k in range(max(0, i - lookback), i - 1):
        if l[k + 2] > h[k] and l[k + 2] - h[k] >= min_gap_atr * atr_i and c[k + 1] > o[k + 1]:
            top, bot = float(l[k + 2]), float(h[k])
            if k + 3 > i or l[k + 3:i + 1].min() > top:
                zones.append({"dir": 1, "top": top, "bottom": bot, "idx": k + 2})
        elif h[k + 2] < l[k] and l[k] - h[k + 2] >= min_gap_atr * atr_i and c[k + 1] < o[k + 1]:
            top, bot = float(l[k]), float(h[k + 2])
            if k + 3 > i or h[k + 3:i + 1].max() < bot:
                zones.append({"dir": -1, "top": top, "bottom": bot, "idx": k + 2})
    return zones


def order_blocks(o, h, l, c, ms, i, lookback=200):
    """Упрощённые ордер-блоки (эвристика): последняя встречная свеча перед ходом, который пробил структуру.
    Для роста это медвежья свеча у начала хода, для падения бычья. Блок жив, пока свеча не закрылась за его краем."""
    out = []
    for e in ms["events"]:
        if e["bar"] > i or e["bar"] < i - lookback or e["leg_start"] is None:
            continue
        s0 = e["leg_start"]
        cand = None
        for k in range(min(s0 + 1, e["bar"]), max(s0 - 4, -1), -1):
            if (e["dir"] == 1 and c[k] < o[k]) or (e["dir"] == -1 and c[k] > o[k]):
                cand = k
                break
        if cand is None:
            continue
        top, bot = float(h[cand]), float(l[cand])
        after = c[e["bar"] + 1:i + 1]
        if len(after) and ((e["dir"] == 1 and after.min() < bot) or (e["dir"] == -1 and after.max() > top)):
            continue  # блок пробит
        out.append({"dir": e["dir"], "top": top, "bottom": bot, "idx": cand, "kind": "BOS" if e["kind"] == 1 else "CHoCH"})
    return out


def _nearest_zone(zones, d, price, tol):
    """Ближайшая зона, поддерживающая сделку d: для лонга зона того же направления не выше цены более чем на tol
    (и не дальше tol под ней), для шорта наоборот."""
    best = None
    for z in zones:
        if z["dir"] != d:
            continue
        gap = (price - z["top"]) if d == 1 else (z["bottom"] - price)  # >0: зона за ценой в нужную сторону
        if -tol * 0.3 <= gap <= tol:
            if best is None or gap < best[0]:
                best = (gap, z)
    return best[1] if best else None


def smc_flags(o1, h1, l1, c1, ms, j, a1, o15, h15, l15, c15, i, a15, d, price, near_atr=1.0):
    """Контекст рыночной структуры для сделки d на 15м баре i (1ч индекс j закрыт). Чистая функция:
    одинаково работает в живом сканере и в бэктесте."""
    tol = near_atr * a1
    trend = int(ms["trend"][j])
    frac = float(ms["frac"][j]) if not np.isnan(ms["frac"][j]) else None
    ote = ote_zone(ms, j, d)
    in_ote = bool(ote and frac is not None and 0.55 <= frac <= 0.79)
    fz = _nearest_zone(fvg_zones(o15, h15, l15, c15, i, a15), d, price, tol)
    ob = _nearest_zone(order_blocks(o1, h1, l1, c1, ms, j), d, price, tol)
    ev_bars = (j - int(ms["ev_bar"][j])) if ms["ev_bar"][j] >= 0 else None
    return {"trend": trend, "struct": trend == d, "frac": frac, "in_ote": in_ote, "ote": ote, "fvg": fz, "ob": ob,
            "event": ("CHoCH" if ms["ev_kind"][j] == 2 else "BOS") if ms["ev_bar"][j] >= 0 else None,
            "event_dir": int(ms["ev_dir"][j]), "event_bars_ago": ev_bars}


def smc_line(f):
    if not f:
        return ""
    tr = {1: "бычья", -1: "медвежья", 0: "не определена"}[f["trend"]]
    parts = [f"структура 1ч {tr}" + (f" ({f['event']} {f['event_bars_ago']} ч назад)" if f["event"] and f["event_bars_ago"] is not None else "")]
    if f["struct"] and f["frac"] is not None:
        parts.append(f"откат {f['frac'] * 100:.0f}%" + (" (в OTE)" if f["in_ote"] else ""))
    if f["fvg"]:
        parts.append(f"FVG {f['fvg']['bottom']:.6g}-{f['fvg']['top']:.6g}")
    if f["ob"]:
        parts.append(f"ордер-блок {f['ob']['bottom']:.6g}-{f['ob']['top']:.6g}")
    return "Структура: " + " | ".join(parts)


def smc_zones_for_chart(f):
    z = []
    if f and f.get("ote"):
        z.append({"kind": "OTE", "top": f["ote"]["top"], "bottom": f["ote"]["bottom"], "dir": f["trend"]})
    if f and f.get("fvg"):
        z.append({"kind": "FVG", **{k: f["fvg"][k] for k in ("top", "bottom", "dir")}})
    if f and f.get("ob"):
        z.append({"kind": "OB", **{k: f["ob"][k] for k in ("top", "bottom", "dir")}})
    return z


# ----------------------------- исполнение по стакану (L2): оценка и бумажная торговля -----------------------------
def walk_book(rows, notional):
    """Съедаем стакан со стороны, которую «берём» (asks для покупки, bids для продажи), от лучшей цены.
    Возвращает средневзвешенную цену, исполненную сумму и долю исполнения."""
    remaining, base, spent, used = float(notional), 0.0, 0.0, 0
    for row in rows:
        p, a = row[0], row[1]
        take = min(p * a, remaining)
        if take <= 0:
            continue
        base += take / p
        spent += take
        remaining -= take
        used += 1
        if remaining <= 1e-9:
            break
    return {"vwap": spent / base if base > 0 else None, "filled": spent,
            "fill_frac": spent / notional if notional > 0 else 1.0, "levels": used}


def _slip_bps(vwap, mid, d, entry=True):
    """Потери относительно середины стакана в б.п. (положительное значение = хуже)."""
    if not vwap or mid <= 0:
        return None
    return d * (vwap / mid - 1) * 1e4 if entry else d * (1 - vwap / mid) * 1e4


def execution_plan(s, sn, notional=None):
    """Что даст рыночный вход и выход (по стопу) на заданный объём по живому снимку стакана."""
    raw = (sn or {}).get("raw")
    if not raw or not raw.get("bids") or not raw.get("asks"):
        return None
    mid, d = sn["mid"], s["dir"]
    notional = notional or s["qty"] * s["entry"]
    entry_rows, exit_rows = (raw["asks"], raw["bids"]) if d == 1 else (raw["bids"], raw["asks"])
    e, x = walk_book(entry_rows, notional), walk_book(exit_rows, notional)
    stop_pct = s.get("stop_pct") or (100 * abs(s["entry"] - s["stop"]) / s["entry"])
    stop_bps = stop_pct * 100
    slip_e, slip_x = _slip_bps(e["vwap"], mid, d, True), _slip_bps(x["vwap"], mid, d, False)
    plan = {"notional": notional, "mid": mid, "slip_e_bps": slip_e, "slip_x_bps": slip_x, "fill_frac": min(e["fill_frac"], x["fill_frac"]),
            "entry_vwap": e["vwap"], "exit_vwap": x["vwap"], "spread_bps": sn.get("spread_bps"), "stop_bps": stop_bps,
            "fee_r": 2 * FEE_BPS / stop_bps if stop_bps > 0 else None}
    if slip_e is None or slip_x is None or stop_bps <= 0:
        plan["verdict"], plan["slip_r"] = "нет данных", None
        return plan
    plan["slip_r"] = (slip_e + slip_x) / stop_bps
    if plan["fill_frac"] < 0.999:
        plan["verdict"] = "объём больше видимой глубины стакана: уменьшите"
    elif plan["slip_r"] <= EXEC_MAX_SLIP_R:
        plan["verdict"] = "рыночный вход допустим"
    else:
        plan["verdict"] = "рынок дорог: лучше лимитный вход или меньший объём"
    # максимальный объём, при котором проскальзывание не выше порога
    lo, hi = 0.0, notional
    for _ in range(18):
        mid_n = (lo + hi) / 2
        ee, xx = walk_book(entry_rows, mid_n), walk_book(exit_rows, mid_n)
        se, sx = _slip_bps(ee["vwap"], mid, d, True), _slip_bps(xx["vwap"], mid, d, False)
        ok = se is not None and sx is not None and ee["fill_frac"] > 0.999 and xx["fill_frac"] > 0.999 and (se + sx) / stop_bps <= EXEC_MAX_SLIP_R
        lo, hi = (mid_n, hi) if ok else (lo, mid_n)
    plan["max_notional"] = lo
    return plan


def exec_line(plan):
    if not plan:
        return ""
    if plan.get("slip_r") is None:
        return "Исполнение по стакану: нет данных."
    txt = (f"Исполнение по стакану (рынок на {plan['notional']:,.0f} USDT): вход ~{plan['slip_e_bps']:.1f} бп, выход по стопу "
           f"~{plan['slip_x_bps']:.1f} бп = {plan['slip_r']:.2f}R + комиссии {plan['fee_r']:.2f}R → {plan['verdict']}")
    if plan["verdict"] != "рыночный вход допустим" and plan.get("max_notional"):
        txt += f"; макс. объём ≈ {plan['max_notional']:,.0f} USDT"
    return txt


# ----------------------------- бумажное исполнение: журнал и исходы -----------------------------
PAPER_LOCK = threading.Lock()


def paper_log_signal(s, sn, plan):
    """Записываем сигнал с исполнимой ценой. Исходы дописывает paper_resolve по свечам."""
    if not PAPER_ON or not plan or plan.get("entry_vwap") is None:
        return
    rec = {"id": secrets.token_hex(4), "ts": int(time.time()), "bar_ts": s.get("ts"), "symbol": s["symbol"], "dir": s["dir"],
           "kind": s.get("kind", "setup"), "entry": s["entry"], "stop": s["stop"], "tp1": s["tp1"],
           "entry_exec": plan["entry_vwap"], "slip_e_bps": plan["slip_e_bps"], "slip_x_bps": plan["slip_x_bps"],
           "fill_frac": plan["fill_frac"], "spread_bps": plan.get("spread_bps"), "notional": plan["notional"],
           "reason": None, "r_sig": None, "r_exec": None}
    try:
        with PAPER_LOCK, open(PAPER_LOG, "a", encoding="utf-8") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    except Exception as e:
        log("бумажный журнал:", str(e)[:80])


def paper_load():
    try:
        with PAPER_LOCK, open(PAPER_LOG, encoding="utf-8") as f:
            return [json.loads(x) for x in f if x.strip()]
    except FileNotFoundError:
        return []
    except Exception as e:
        log("бумажный журнал:", str(e)[:80])
        return []


def paper_outcome(rec, bars):
    """Исход по свечам после сигнала: стоп приоритетнее цели (консервативно), горизонт 24 часа.
    r_sig: по цене сигнала; r_exec: по исполнимой цене стакана с проскальзыванием на выходе по стопу и комиссиями."""
    d, entry, stop, tp = rec["dir"], rec["entry"], rec["stop"], rec["tp1"]
    dist = abs(entry - stop)
    if dist <= 0:
        return None
    reason, exit_px = None, None
    for ts, o, h, l, c in bars[:96]:
        if (d == 1 and l <= stop) or (d == -1 and h >= stop):
            reason, exit_px = "стоп", stop
            break
        if (d == 1 and h >= tp) or (d == -1 and l <= tp):
            reason, exit_px = "цель", tp
            break
    if reason is None:
        if len(bars) < 96:
            return None  # ещё не прошло 24 часа
        reason, exit_px = "время", bars[95][4]
    r_sig = d * (exit_px - entry) / dist
    ex_adj = exit_px * (1 - d * rec["slip_x_bps"] / 1e4) if reason == "стоп" else exit_px  # стоп-маркет платит проскальзывание
    dist_e = abs(rec["entry_exec"] - stop)
    r_exec = d * (ex_adj - rec["entry_exec"]) / dist_e - FEE_BPS / 1e4 * (rec["entry_exec"] + ex_adj) / dist_e if dist_e > 0 else None
    return {"reason": reason, "r_sig": r_sig, "r_exec": r_exec}


def paper_resolve(ex):
    recs = paper_load()
    changed, now = False, time.time()
    for rec in recs:
        if rec.get("r_exec") is not None or now - rec["ts"] < 900:
            continue
        try:
            raw = ex.fetch_ohlcv(rec["symbol"], timeframe="15m", since=int((rec["bar_ts"] or rec["ts"] * 1000) + 900_000), limit=100)
            bars = [(b[0], b[1], b[2], b[3], b[4]) for b in raw[:-1]] if raw else []  # последняя свеча может быть незакрытой
            res = paper_outcome(rec, bars) if bars else None
        except Exception:
            res = None
        if res:
            rec.update(res)
            changed = True
    if changed:
        try:
            tmp = PAPER_LOG + ".tmp"
            with PAPER_LOCK, open(tmp, "w", encoding="utf-8") as f:
                for rec in recs:
                    f.write(json.dumps(rec, ensure_ascii=False) + "\n")
                os.replace(tmp, PAPER_LOG)
        except Exception as e:
            log("бумажный журнал (запись):", str(e)[:80])


def paper_stats_text():
    recs = paper_load()
    done = [x for x in recs if x.get("r_exec") is not None]
    head = [f"📒 Бумажное исполнение: сигналов в журнале {len(recs)}, с исходом {len(done)}"]
    if recs:
        sl = [x["slip_e_bps"] + x["slip_x_bps"] for x in recs if x.get("slip_e_bps") is not None]
        full = [x["fill_frac"] for x in recs if x.get("fill_frac") is not None]
        if sl:
            head.append(f"Проскальзывание рыночным входом+стопом: медиана {np.median(sl):.1f} бп, 90-й процентиль {np.percentile(sl, 90):.1f} бп "
                        f"(в бэктесте заложено {4:.0f} бп на круг). Объём исполняется полностью в {100 * np.mean([f > 0.999 for f in full]):.0f}% случаев.")
    if len(done) < 20:
        head.append("Для выводов нужно хотя бы 50-100 сигналов с исходом (24 ч на каждый). Журнал пополняется сам. На Render "
                    "файл стирается при деплое: для накопления нужен постоянный диск (PAPER_LOG=/data/paper_log.jsonl).")
        return "\n".join(head)
    out = head + ["Исход по цели 2R за 24 ч, стоп приоритетнее цели:"]
    for name, grp in (("все", done), ("снятие ликвидности", [x for x in done if x["kind"] == "sweep"]),
                      ("остальные сетапы", [x for x in done if x["kind"] != "sweep"])):
        if len(grp) < 5:
            out.append(f"{name}: n={len(grp)} (мало)")
            continue
        rs, re_ = np.array([x["r_sig"] for x in grp]), np.array([x["r_exec"] for x in grp])
        se = re_.std(ddof=1) / np.sqrt(len(re_))
        wr = np.mean([x["reason"] == "цель" for x in grp]) * 100
        out.append(f"{name}: n={len(grp)}, цель {wr:.0f}%, ср.R по цене сигнала {rs.mean():+.3f}, по исполнимой цене {re_.mean():+.3f}±{se:.3f}")
    out.append("Разница между «по цене сигнала» и «по исполнимой цене» это реальная стоимость исполнения. Погрешность по сделкам "
               "без поправки на корреляцию (сигналы в одно время связаны): читайте осторожно. Это не гарантия прибыли.")
    return "\n".join(out)


def cmd_exec(args):
    """/exec ETH 5000 - сколько стоит исполнить объём в USDT по живому стакану (покупка и продажа)."""
    try:
        sym = norm_symbol(args[0])
        notional = float(args[1].replace(",", ".")) if len(args) > 1 else 5000.0
    except (IndexError, ValueError):
        send_telegram("Формат: /exec ETH 5000 (монета и объём в USDT)")
        return
    try:
        with MON_LOCK:
            ex = get_mon_ex()
            if not ex.markets:
                ex.load_markets()
            if sym not in ex.markets:
                send_telegram(f"Не нашёл {sym.split('/')[0]} среди USDT-перпетуалов.")
                return
            sn = micro_snapshot(ex, sym)
    except Exception as e:
        send_telegram(f"❌ Не удалось получить стакан: {str(e)[:150]}")
        return
    if not sn.get("raw"):
        send_telegram("Стакан недоступен.")
        return
    mid, raw = sn["mid"], sn["raw"]
    buy, sell = walk_book(raw["asks"], notional), walk_book(raw["bids"], notional)
    lines = [f"🔎 {sym.split('/')[0]}: исполнение {notional:,.0f} USDT по живому стакану (середина {mid:.6g})"]
    for name, w, d, entry in (("Покупка рынком", buy, 1, True), ("Продажа рынком", sell, -1, True)):
        sl = _slip_bps(w["vwap"], mid, d, True)
        lines.append(f"{name}: средняя цена {w['vwap']:.6g}, проскальзывание {sl:.1f} бп, исполнено {w['fill_frac'] * 100:.0f}%, уровней {w['levels']}"
                     if w["vwap"] else f"{name}: стакан пуст")
    lines.append(f"Спред {sn.get('spread_bps', 0):.1f} бп | глубина стакана в API покрывает ±{sn.get('covered_pct', 0):.2f}% от цены | комиссия taker ~{FEE_BPS:.1f} бп за сторону")
    ml = micro_line(sn)
    if ml:
        lines.append(ml)
    lines.append("Для стопа 1% (100 бп) каждые 10 бп проскальзывания это 0.1R. Снимок стакана, а не гарантия исполнения.")
    send_telegram("\n".join(lines))


# ----------------------------- карточки: подписи и графики -----------------------------
def fit_caption(lines, limit=1000):
    """Подпись к фото не длиннее лимита Telegram: по одной выбрасываем наименее важные строки
    (больший приоритет = менее важно; при равенстве сначала последние)."""
    lines = list(lines)
    while len("\n".join(l for l, _ in lines)) > limit:
        cands = [(p, idx) for idx, (_, p) in enumerate(lines) if p > 0]
        if not cands:
            break
        lines.pop(max(cands)[1])
    return "\n".join(l for l, _ in lines)[:limit]


def caption_sweep(s, sn=None, plan=None):
    base = s["symbol"].split("/")[0]
    lines = [
        (f"{'🟢' if s['dir'] == 1 else '🔴'} {base} {s['side']}: снятие ликвидности | балл {s['score']}/4", 0),
        (s["why"], 1),
        (f"Вход ~{s['entry']:.6g} | стоп {s['stop']:.6g} ({s['stop_pct']:.2f}%)", 0),
        (f"Цели: {s['tp1']:.6g} (2R), {s['tp2']:.6g} (3R) | объём при риске {RISK_PCT:g}%: {s['qty']:.6g} {base}", 0),
        (f"Сегодня {s['day_ref']:+.1f}% | диапазон 24ч {s['range24']:.1f}% | объём свечи x{s['rvol']:.1f}", 2),
    ]
    sl = smc_line(s.get("smc"))
    if sl:
        lines.append((sl, 2))
    ml = micro_line(sn)
    if ml:
        sup = obi_supports(sn, s["dir"])
        lines.append((ml + ("" if sup is None else (". Стакан поддерживает направление." if sup else ". Стакан НЕ поддерживает направление.")), 1))
    el = exec_line(plan)
    if el:
        lines.append((el, 1))
    lines.append(("⚠️ Не подтверждено бэктестом (/sweep). Стоп-ордер на бирже обязателен.", 0))
    return fit_caption(lines)


def caption_signal(s, sn=None, plan=None):
    lines = [(l, 0) for l in fmt(s).split("\n")]
    for t, p in ((micro_line(sn), 1), (exec_line(plan), 1)):
        if t:
            lines.insert(len(lines) - 1, (t, p))
    return fit_caption(lines)


def chart_levels_from(df1h, price, extra=None, k=2):
    i = len(df1h) - 1
    a1 = float(df1h["atr"].iloc[-1])
    lv = find_levels(df1h["high"].values, df1h["low"].values, df1h["ts"].values, i, a1, price, w=SWING_W)
    near = []
    for side in ("up", "down"):
        near += sorted([x for x in lv if x["side"] == side], key=lambda x: abs(x["price"] - price))[:k]
    if extra is not None and all(abs(extra["price"] - x["price"]) > 1e-12 for x in near):
        near.append(extra)
    return near


def build_signal_chart(s, ctx, sn):
    book = (sn or {}).get("book")
    prof = None
    if book and book.get("range_pct", 0) >= 0.1:
        prof = depth_profile(sn["raw"], sn["mid"], book["range_pct"])
    levels = chart_levels_from(ctx["df1h"], s["entry"], s.get("level"))
    sweep = {"extreme": s["extreme"], "dir": s["dir"]} if s.get("kind") == "sweep" else None
    base = s["symbol"].split("/")[0]
    title = f"{base}/USDT 15м (UTC) | сегодня {s['day_ref']:+.1f}%" + (
        f" | OBI {sn['obi']:+.2f}" if sn and sn.get("obi") is not None else "")
    return make_chart(s["symbol"], ctx["df15"], levels, s["entry"], s["stop"], [s["tp1"], s["tp2"]], sweep, prof,
                      (book or {}).get("walls"), title, zones=smc_zones_for_chart(s.get("smc")))


def format_radar(c, sn=None):
    base = c["symbol"].split("/")[0]
    lines = [f"📡 {base}: цена подходит к скоплению стопов",
             f"Цена {c['price']:.6g} | сегодня {c['day_ref']:+.1f}% | диапазон 24ч {c['range24']:.1f}%"]
    for L in c["levels"]:
        up = L["side"] == "up"
        lines.append(f"{'↑ Выше' if up else '↓ Ниже'}: {L['price']:.6g} ({'+' if up else '-'}{L['dist_pct']:.2f}%, "
                     f"{L['dist_atr']:.1f} ATR 1ч): {level_label(L)}")
    book = (sn or {}).get("book")
    if book:
        if not book["walls"]:
            lines.append(f"Стакан: глубины API хватает на ±{book['covered_pct']:.2f}% от цены, стен не видно.")
        else:
            for side, w in book["walls"].items():
                flag = "СТЕНА" if w["mult"] >= WALL_MULT and w["notional"] >= WALL_MIN_USDT else "крупнейшие заявки"
                lines.append(f"{'BID' if side == 'bid' else 'ASK'} {flag}: {w['price']:.6g} ({'+' if side == 'ask' else '-'}{w['dist_pct']:.2f}%), "
                             f"≈{_fmt_usd(w['notional'])} USDT, x{w['mult']:.1f} от обычного")
    ml = micro_line(sn)
    if ml:
        lines.append(ml)
    lines.append("Над верхним уровнем обычно стоят стопы шортов, под нижним стопы лонгов. Это контекст, а не сигнал: "
                 "у уровня цену могут развернуть или пробить, стены часто снимают. Вход по снятию: см. /sweep.")
    return "\n".join(lines)[:1000]


def build_radar_chart(c, sn):
    book = (sn or {}).get("book")
    prof = None
    if book and book.get("range_pct", 0) >= 0.1:
        prof = depth_profile(sn["raw"], sn["mid"], book["range_pct"])
    ctx = c["_ctx"]
    levels = chart_levels_from(ctx["df1h"], c["price"], None)
    base = c["symbol"].split("/")[0]
    title = f"{base}/USDT 15м (UTC) | сегодня {c['day_ref']:+.1f}%" + (
        f" | OBI {sn['obi']:+.2f}" if sn and sn.get("obi") is not None else "")
    return make_chart(c["symbol"], ctx["df15"], levels, None, None, (), None, prof, (book or {}).get("walls"), title)


def send_radar(ex):
    if not RADAR_ON or not RADAR_CANDS:
        return
    now = time.time()
    picks = []
    for c in sorted(RADAR_CANDS, key=lambda c: (-c["strength"], c["dist_atr"])):
        base = c["symbol"].split("/")[0]
        if MUTED.get(base, 0) > now or now - RADAR_SENT.get(c["symbol"], 0) < RADAR_COOLDOWN_H * 3600:
            continue
        ls = LAST_SIGNAL.get(c["symbol"])
        if ls and now - ls[1] < 3600:
            continue  # по монете только что был сигнал
        picks.append(c)
        if len(picks) >= RADAR_MAX_PER_SCAN:
            break
    for c in picks:
        sn = micro_snapshot(ex, c["symbol"]) if MICRO_ON else {}
        RADAR_SENT[c["symbol"]] = now
        base = c["symbol"].split("/")[0]
        png = build_radar_chart(c, sn) if CHARTS else None
        send_card(format_radar(c, sn), png, [[(f"🔕 Не показывать {base} 24ч", f"m|{base}")]])
        time.sleep(0.5)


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
    RADAR_CANDS.clear()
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
        if RADAR_ON:
            try:
                cand = radar_candidate(sym, df1h, df15)
                if cand:
                    RADAR_CANDS.append(cand)
            except Exception as e:
                log(f"радар {sym}: {str(e)[:80]}")
        if SWEEP_ON:
            try:
                sw = sweep_signal(sym, df1h, df15, t1h, reg)
                if sw:
                    key = (sym, "sweep", sw["dir"], int(r.ts))
                    if key not in seen:
                        seen.add(key)
                        sw["_ctx"] = {"df15": df15.tail(110).copy(), "df1h": df1h}
                        found.append(sw)
            except Exception as e:
                log(f"снятие ликвидности {sym}: {str(e)[:80]}")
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
                sig = build_signal(sym, side, name, score, why, r, reg)
                sig["_ctx"] = {"df15": df15.tail(110).copy(), "df1h": df1h}
                found.append(sig)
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


def send_signal_card(ex, s):
    """Карточка сигнала: микроструктура, план исполнения по стакану, график, кнопки, журналы."""
    ctx = s.pop("_ctx", None)
    sn = micro_snapshot(ex, s["symbol"]) if MICRO_ON else {}
    if USE_OBI and obi_supports(sn, s["dir"]) is False:
        log(f"Сигнал {s['symbol']} {s['side']} отклонён: стакан против (OBI {sn.get('obi', 0):+.2f})")
        return
    plan = execution_plan(s, sn) if sn and sn.get("raw") else None
    if EXEC_SKIP and plan and plan.get("slip_r") is not None and plan["verdict"] != "рыночный вход допустим":
        log(f"Сигнал {s['symbol']} {s['side']} пропущен: исполнение по стакану дорого ({plan['verdict']})")
        return
    sid = register_signal(s)
    text = caption_sweep(s, sn, plan) if s.get("kind") == "sweep" else caption_signal(s, sn, plan)
    png = build_signal_chart(s, ctx, sn) if (CHARTS and ctx is not None) else None
    if send_card(text, png, signal_buttons(sid)):
        STATE["signals_sent"] += 1
    micro_log_event(s, sn)
    paper_log_signal(s, sn, plan)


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
        f"Вход по снятию ликвидности: {'ВКЛ' if SWEEP_ON else 'выкл'} (прокол уровня стопов и возврат за него; "
        f"не подтверждено бэктестом, проверьте /sweep). Карточки с графиком: {'ВКЛ' if CHARTS else 'выкл'}; "
        f"стакан/OBI и поток сделок в карточках: {'ВКЛ' if MICRO_ON else 'выкл'}\n"
        f"Радар уровней: {'ВКЛ' if RADAR_ON else 'выкл'} (до {RADAR_MAX_PER_SCAN} монет за скан, подход ≤ {RADAR_ATR:g} ATR 1ч)\n"
        f"Позиций под наблюдением: {len(POSITIONS)}\n"
        f"Структура 1ч (BOS/CHoCH, OTE, FVG, ордер-блоки) в карточках: {'ВКЛ' if SMC_ON else 'выкл'}; окно свингов {SWING_W}/{STRUCT_W}. "
        f"Исполнение по стакану: оценка проскальзывания в карточке, бумажный журнал {'ВКЛ' if PAPER_ON else 'выкл'} (реальные ордера бот НЕ отправляет)\n"
        f"Команды: /open, /pos, /radar, /sweep, /obi, /exec, /paper, /backtest, /diag, /exp, /exp4h, /status, /help"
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
                try:
                    send_signal_card(ex, s)
                except Exception as e:
                    log(f"Ошибка карточки {s.get('symbol')}: {e}")
                    traceback.print_exc()
                    try:  # запасной вариант: простой текст, чтобы сигнал не пропал
                        sid = register_signal(s)
                        if send_telegram(fmt(s), buttons=signal_buttons(sid)):
                            STATE["signals_sent"] += 1
                    except Exception as e2:
                        log("Запасная отправка не удалась:", e2)
                time.sleep(0.5)

            try:
                send_radar(ex)
            except Exception as e:
                log("радар:", str(e)[:100])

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
    "/sweep - бэктест входов на снятии ликвидности (прокол уровня и возврат): /sweep 120 30 [depth=0.1 vol=1.3 buf=0.15 minstop=0.6 rr=2 day=0/1 range=2]\n"
    "/radar [on|off] - радар: монеты, к которым подходит цена у скоплений стопов (с графиком и стаканом)\n"
    "/obi - статистика журнала микроструктуры: помогает ли стакан (OBI) и поток сделок\n"
    "/exec ETH 5000 - во сколько обойдётся исполнить объём (USDT) по живому стакану: проскальзывание, спред, глубина\n"
    "/paper - бумажное исполнение: исходы сигналов за 24ч по цене сигнала и по исполнимой цене стакана\n"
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
    last_resolve = 0
    while True:
        try:
            if MICRO_ON and time.time() - last_resolve > 600:
                last_resolve = time.time()
                with MON_LOCK:
                    micro_resolve(get_mon_ex())
                    if PAPER_ON:
                        paper_resolve(get_mon_ex())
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
    elif kind == "m":
        MUTED[arg.upper()] = time.time() + 24 * 3600
        toast = f"Не показываю {arg.upper()} 24 ч"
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


SWEEP_OPT = {  # ключ: (поле, мин, макс); fee/slip в процентах
    "depth": ("min_depth", 0.0, 3.0),
    "maxdepth": ("max_depth", 0.2, 6.0),
    "vol": ("vol_min", 0.0, 10.0),
    "buf": ("stop_buf", 0.0, 2.0),
    "dist": ("max_dist", 0.3, 10.0),
    "minstop": ("min_stop_pct", 0.0, 5.0),
    "rr": ("rr", 0.5, 6.0),
    "maxbars": ("max_bars", 8, 400),
    "range": ("min_range", 0.0, 15.0),
    "fee": ("fee", 0.0, 0.2),
    "slip": ("slip", 0.0, 0.5),
    "sw": ("swing_w", 2, 30),        # окно свинга для уровней ликвидности
    "sws": ("struct_w", 3, 30),      # окно свинга для рыночной структуры (BOS/CHoCH) на 1ч
}


def parse_sweep_args(args):
    """'180 30 depth=0.2 vol=1.5 day=0' -> ([180, 30], {...}). ValueError при ошибке."""
    nums, opts = [], {}
    off = ("0", "off", "нет", "no", "false")
    for x in args:
        if "=" in x:
            k, v = x.split("=", 1)
            k = k.lower()
            if k in SWEEP_OPT:
                name, lo, hi = SWEEP_OPT[k]
                val = min(max(float(v.replace(",", ".")), lo), hi)
                if k in ("fee", "slip"):
                    val /= 100
                opts[name] = int(val) if name in ("max_bars", "swing_w", "struct_w") else val
            elif k in ("day", "excl"):
                opts["day" if k == "day" else "exclude_on"] = v.lower() not in off
            else:
                raise ValueError(f"неизвестный параметр {k}")
        else:
            nums.append(int(x))
    return nums, opts


def run_sweep_job(days, top, opts):
    if not BT_LOCK.acquire(blocking=False):
        send_telegram("⏳ Бэктест или диагностика уже выполняется, дождитесь результата.")
        return
    try:
        try:
            import backtest_sweep as bs
            import backtest_v3 as bt
        except ImportError as e:
            files = ", ".join(sorted(f for f in os.listdir(".") if f.endswith(".py")))
            send_telegram(
                f"❌ Не удалось подключить backtest_sweep или backtest_v3.\nПричина Python: {e}\n"
                f"Python-файлы рядом со сканером: {files}\nНужен файл backtest_sweep.py в корне репозитория."
            )
            return
        opts = dict(opts or {})
        exclude_on = opts.pop("exclude_on", EXCLUDE_ON)
        a = bs.default_args(days, top)
        for k, v in opts.items():
            setattr(a, k, v)
        send_telegram(f"⏳ Тест входов по снятию ликвидности: {days} дн., топ-{top} пар.\n{bs.params_text(a)}\n"
                      f"Если те же дни/пары уже загружались недавно, данные берутся из памяти, иначе 5-15 минут.")
        data, btc1h, excluded, cached = _load_backtest_data(bt, days, top, exclude_on)
        if excluded:
            send_telegram("Исключены из списка как не-крипто (золото, акции, ETF): " + ", ".join(excluded))
        _send_blocks(bs.run_sweep_backtest(data, a))
    except Exception as e:
        log("Ошибка теста снятия ликвидности:", e)
        traceback.print_exc()
        send_telegram(f"❌ Ошибка: {str(e)[:300]}")
    finally:
        BT_LOCK.release()


def radar_command(args):
    global RADAR_ON
    if args and args[0].lower() in ("on", "вкл", "1"):
        RADAR_ON = True
    elif args and args[0].lower() in ("off", "выкл", "0"):
        RADAR_ON = False
    muted = sorted(k for k, v in MUTED.items() if v > time.time())
    send_telegram(
        f"Радар уровней: {'ВКЛ' if RADAR_ON else 'выкл'} (до {RADAR_MAX_PER_SCAN} монет за скан, подход ≤ {RADAR_ATR:g} ATR 1ч, "
        f"повтор по монете не чаще раза в {RADAR_COOLDOWN_H:g} ч). Скрыто на 24 ч: {', '.join(muted) or 'нет'}.\n"
        f"Вход по снятию ликвидности: {'ВКЛ' if SWEEP_ON else 'выкл'}. Графики: {'ВКЛ' if CHARTS else 'выкл'}. "
        f"Фильтр по стакану (USE_OBI): {'ВКЛ' if USE_OBI else 'выкл'}.\nУправление: /radar on или /radar off."
    )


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
    elif cmd == "/radar":
        radar_command(args)
    elif cmd == "/exec":
        threading.Thread(target=cmd_exec, args=(args,), daemon=True).start()
    elif cmd == "/paper":
        threading.Thread(target=lambda: send_telegram(paper_stats_text()), daemon=True).start()
    elif cmd == "/obi":
        threading.Thread(target=lambda: send_telegram(micro_stats_text()), daemon=True).start()
    elif cmd == "/sweep":
        try:
            nums, opts = parse_sweep_args(args)
        except ValueError as e:
            send_telegram(f"Не понял параметры ({e}).\n" + HELP_TEXT)
            return
        days = min(max(nums[0], 30), 180) if len(nums) > 0 else 120
        top = min(max(nums[1], 5), 60) if len(nums) > 1 else 30
        threading.Thread(target=run_sweep_job, args=(days, top, opts), daemon=True).start()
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
                {"command": "sweep", "description": "Тест входов на снятии ликвидности"},
                {"command": "radar", "description": "Радар уровней и стопов"},
                {"command": "obi", "description": "Статистика стакана (OBI)"},
                {"command": "exec", "description": "Стоимость исполнения по стакану"},
                {"command": "paper", "description": "Бумажное исполнение: итоги"},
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
