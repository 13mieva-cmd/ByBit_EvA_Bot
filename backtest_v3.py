"""
backtest_v3.py - сравнение вариантов сканера на ОДНИХ И ТЕХ ЖЕ сигналах:
  A: база (как v2)            B: + фильтр режима рынка
  C: + фильтр фандинга        D: + фильтр открытого интереса (OI)
  E: все три фильтра

Правила честности те же, что в backtest.py: вход по открытию следующей свечи,
тренд 1ч и все новые данные берутся только после их закрытия/публикации,
комиссии + проскальзывание, стоп приоритетнее цели в одной свече,
деление по времени на IS (70%) и OOS (30%).

Важно: историю фандинга и OI скрипт качает через ccxt/Bybit. Эти запросы я не мог
проверить на живой бирже. Если загрузка не удалась, скрипт сообщит об этом и
вариант с этими данными будет совпадать с базой (фильтр пропускает сигнал без данных).

Запуск:
    python backtest_v3.py --top 20 --days 90
    python backtest_v3.py --top 30 --days 180 --min-score 4 --refresh
Файлы должны лежать в одной папке со сканером (inflow_scanner_v3_render.py или inflow_scanner_v2_render.py).
"""
import argparse
import os

import ccxt
import numpy as np
import pandas as pd

try:  # сканер может называться inflow_scanner_v3_render.py или inflow_scanner_v2_render.py
    from inflow_scanner_v3_render import (
        FUND_THR,
        add_indicators,
        check_signals,
        get_universe,
        passes_filters,
    )
except ImportError:
    from inflow_scanner_v2_render import (
        FUND_THR,
        add_indicators,
        check_signals,
        get_universe,
        passes_filters,
    )

MS = {"15m": 900_000, "1h": 3_600_000}
WARM_BARS = 300
CACHE_DIR = "data_cache"

VARIANTS = {
    "A: база (как v2)": (False, False, False),
    "B: + режим рынка": (True, False, False),
    "C: + фандинг": (False, True, False),
    "D: + открытый интерес": (False, False, True),
    "E: все фильтры": (True, True, True),
}


# ----------------------------- загрузка данных -----------------------------
def _cache_path(symbol, kind, tf, days):
    os.makedirs(CACHE_DIR, exist_ok=True)
    name = symbol.replace("/", "_").replace(":", "_")
    return os.path.join(CACHE_DIR, f"{name}_{kind}_{tf}_{days}d.csv")


def fetch_ohlcv_history(ex, symbol, tf, days, refresh=False):
    path = _cache_path(symbol, "ohlcv", tf, days)
    if os.path.exists(path) and not refresh:
        return pd.read_csv(path)
    ms = MS[tf]
    since = ex.milliseconds() - days * 86_400_000 - WARM_BARS * ms
    rows, prev_last = [], None
    while True:
        batch = ex.fetch_ohlcv(symbol, tf, since=since, limit=1000)
        if not batch:
            break
        rows += batch
        last = batch[-1][0]
        if prev_last is not None and last <= prev_last:
            break
        prev_last = last
        if last + ms >= ex.milliseconds():
            break
        since = last + ms
    df = pd.DataFrame(rows, columns=["ts", "open", "high", "low", "close", "volume"])
    df = df.drop_duplicates("ts").sort_values("ts").reset_index(drop=True)
    df.to_csv(path, index=False)
    return df


def _backward_pages(fetch, since, until):
    """Листает историю от свежих данных к старым. fetch(since, until) -> список dict с 'timestamp'."""
    rows, cur_end = [], until
    for _ in range(80):
        batch = fetch(since, cur_end)
        if not batch:
            break
        rows += batch
        oldest = min(x["timestamp"] for x in batch)
        if oldest <= since or oldest >= cur_end:
            break
        cur_end = oldest - 1
    return rows


def fetch_funding_history(ex, symbol, days, refresh=False):
    """DataFrame [ts, rate]; пустой, если загрузка не удалась."""
    path = _cache_path(symbol, "funding", "hist", days)
    if os.path.exists(path) and not refresh:
        return pd.read_csv(path)
    end = ex.milliseconds()
    since = end - (days + 15) * 86_400_000
    try:
        rows = _backward_pages(
            lambda s, u: ex.fetch_funding_rate_history(symbol, since=s, limit=200, params={"until": u}),
            since,
            end,
        )
        df = pd.DataFrame(
            [{"ts": x["timestamp"], "rate": x["fundingRate"]} for x in rows if x.get("fundingRate") is not None]
        )
        if df.empty:
            raise RuntimeError("пустой ответ")
        df = df.drop_duplicates("ts").sort_values("ts").reset_index(drop=True)
    except Exception as e:
        print(f"  {symbol}: история фандинга недоступна ({str(e)[:90]})")
        df = pd.DataFrame(columns=["ts", "rate"])
    df.to_csv(path, index=False)
    return df


def fetch_oi_history(ex, symbol, days, refresh=False):
    """DataFrame [ts, oi] с шагом 1ч; пустой, если загрузка не удалась."""
    path = _cache_path(symbol, "oi", "1h", days)
    if os.path.exists(path) and not refresh:
        return pd.read_csv(path)
    end = ex.milliseconds()
    since = end - (days + 15) * 86_400_000
    try:
        rows = _backward_pages(
            lambda s, u: ex.fetch_open_interest_history(symbol, "1h", since=s, limit=200, params={"until": u}),
            since,
            end,
        )
        out = []
        for x in rows:
            v = x.get("openInterestValue") or x.get("openInterestAmount")
            if v is not None:
                out.append({"ts": x["timestamp"], "oi": float(v)})
        df = pd.DataFrame(out)
        if df.empty:
            raise RuntimeError("пустой ответ")
        df = df.drop_duplicates("ts").sort_values("ts").reset_index(drop=True)
    except Exception as e:
        print(f"  {symbol}: история OI недоступна ({str(e)[:90]})")
        df = pd.DataFrame(columns=["ts", "oi"])
    df.to_csv(path, index=False)
    return df


# ----------------------------- признаки -----------------------------
def prepare(df):
    df = df.iloc[:-1]  # последняя свеча может быть незакрытой
    return add_indicators(df).dropna().reset_index(drop=True)


def trend_series(d):
    up = (d.ema50 > d.ema200) & (d.close > d.ema50) & (d.adx > 20)
    dn = (d.ema50 < d.ema200) & (d.close < d.ema50) & (d.adx > 20)
    return np.select([up, dn], [1, -1], 0).astype(float)


def regime_series(d):
    return ((d.adx > 20) & (d.er > 0.30)).astype(float).values


def attach(df15, avail_ts, values):
    """Последнее значение, доступное на момент ЗАКРЫТИЯ 15м свечи (без look-ahead)."""
    if len(avail_ts) == 0:
        return np.full(len(df15), np.nan)
    h = pd.DataFrame({"avail": np.asarray(avail_ts), "v": np.asarray(values, dtype=float)})
    h = h.dropna().sort_values("avail")
    left = pd.DataFrame({"close_t": df15["ts"] + MS["15m"]})
    m = pd.merge_asof(left, h, left_on="close_t", right_on="avail", direction="backward")
    return m["v"].values


# ----------------------------- сигналы и сделки -----------------------------
def collect_signals(df15, trend, regime, btc, funding, oi_chg, start_ts, min_score):
    """Список (i, side, strategy, score, regime, funding, oi_chg). Предфильтр использует только
    необходимые условия сетапов, поэтому результат равен полному перебору, но быстрее."""
    c, lo, hi = df15["close"].values, df15["low"].values, df15["high"].values
    cand = (
        (lo <= df15["ema20"].values * 1.001) | (c > df15["hh20"].values) | (c > df15["bb_up"].values)
        | (hi >= df15["ema20"].values * 0.999) | (c < df15["ll20"].values) | (c < df15["bb_lo"].values)
    )
    ts = df15["ts"].values
    out = []
    nz = lambda x: None if x is None or np.isnan(x) else float(x)
    for i in np.where(cand)[0]:
        if i < 3 or ts[i] < start_ts or i >= len(df15) - 2:
            continue
        w = df15.iloc[i - 3 : i + 1]
        t1h = 0 if np.isnan(trend[i]) else int(trend[i])
        bt = 0 if np.isnan(btc[i]) else int(btc[i])
        rg = 0 if np.isnan(regime[i]) else int(regime[i])
        for side in (1, -1):
            for name, score, _ in check_signals(w, t1h, bt, side):
                if score >= min_score:
                    out.append((i, side, name, score, rg, nz(funding[i]), nz(oi_chg[i])))
    return out


def simulate(sym, df15, signals, flags, a):
    use_r, use_f, use_o = flags
    o, h, l, c = (df15[k].values for k in ("open", "high", "low", "close"))
    atr_v, ts = df15["atr"].values, df15["ts"].values
    n = len(df15)
    busy, trades = {}, []
    for i, side, name, score, rg, fund, oi in signals:
        if not passes_filters(name, side, rg, fund, oi, use_r, use_f, use_o, a.fund_thr):
            continue
        if busy.get(name, -1) >= i:
            continue
        j = i + 1
        dist = 1.5 * atr_v[i]
        if dist <= 0:
            continue
        entry = o[j] * (1 + side * a.slip)
        stop = entry - side * dist
        tp = entry + side * a.rr * dist
        exit_px, exit_k = None, None
        for k in range(j, min(j + a.max_bars, n - 1) + 1):
            stop_hit = l[k] <= stop if side == 1 else h[k] >= stop
            tp_hit = h[k] >= tp if side == 1 else l[k] <= tp
            if stop_hit:
                exit_px, exit_k = stop * (1 - side * a.slip), k
                break
            if tp_hit:
                exit_px, exit_k = tp, k
                break
        if exit_px is None:
            exit_k = min(j + a.max_bars, n - 1)
            exit_px = c[exit_k]
        gross = side * (exit_px - entry) / dist
        cost = a.fee * (entry + exit_px) / dist
        busy[name] = exit_k
        trades.append(
            {"symbol": sym, "strategy": name, "side": side, "entry_ts": int(ts[j]),
             "exit_ts": int(ts[exit_k]), "r": gross - cost}
        )
    return trades


# ----------------------------- статистика -----------------------------
def stats_row(label, part, r):
    r = np.asarray(r, dtype=float)
    n = len(r)
    if n == 0:
        return {"вариант": label, "часть": part, "сделок": 0, "winrate%": 0, "средн.R": 0, "±SE": 0,
                "PF": 0, "сумма R": 0, "макс.просадка R": 0}
    wins, losses = r[r > 0].sum(), -r[r <= 0].sum()
    eq = np.cumsum(r)
    return {
        "вариант": label,
        "часть": part,
        "сделок": n,
        "winrate%": round(100 * (r > 0).mean(), 1),
        "средн.R": round(r.mean(), 3),
        "±SE": round(r.std(ddof=1) / np.sqrt(n), 3) if n > 1 else 0,
        "PF": round(wins / losses, 2) if losses > 0 else float("inf"),
        "сумма R": round(r.sum(), 1),
        "макс.просадка R": round((np.maximum.accumulate(eq) - eq).max(), 1),
    }


def run_backtest(data, btc1h_raw, a):
    """data: {symbol: (df15_raw, df1h_raw, funding_df, oi_df)}."""
    btc1h = prepare(btc1h_raw)
    per_symbol, starts, ends = {}, [], []
    cov = {"funding": [0, 0], "oi": [0, 0]}
    notes = []
    for sym, (r15, r1h, fdf, odf) in data.items():
        df15, df1h = prepare(r15), prepare(r1h)
        if len(df15) < 500:
            print(f"{sym}: мало данных, пропуск")
            continue
        start_ts = df15["ts"].iloc[-1] - a.days * 86_400_000
        avail1h = df1h["ts"] + MS["1h"]
        trend = attach(df15, avail1h, trend_series(df1h))
        regime = attach(df15, avail1h, regime_series(df1h))
        btc = attach(df15, btc1h["ts"] + MS["1h"], trend_series(btc1h))
        funding = attach(df15, fdf["ts"], fdf["rate"]) if len(fdf) else np.full(len(df15), np.nan)
        if len(odf):
            oi_s = odf["oi"].astype(float)
            oi_chg = attach(df15, odf["ts"] + MS["1h"], (oi_s / oi_s.shift(4) - 1).values)
        else:
            oi_chg = np.full(len(df15), np.nan)
        sigs = collect_signals(df15, trend, regime, btc, funding, oi_chg, start_ts, a.min_score)
        for s in sigs:
            cov["funding"][0] += s[5] is not None
            cov["oi"][0] += s[6] is not None
            cov["funding"][1] += 1
            cov["oi"][1] += 1
        per_symbol[sym] = (df15, sigs)
        starts.append(max(start_ts, df15["ts"].iloc[0]))
        ends.append(df15["ts"].iloc[-1])
        print(f"{sym}: сигналов {len(sigs)}")
    if not per_symbol:
        print("Нет данных.")
        return pd.DataFrame()

    for k, (have, tot) in cov.items():
        pct = 100 * have / tot if tot else 0
        note = "" if pct > 90 else "  <-- данных мало, вариант с этим фильтром почти совпадёт с базой"
        line = f"Покрытие данных '{k}' в сигналах: {pct:.0f}%{note}"
        print(line)
        notes.append(line)

    split_ts = min(starts) + 0.7 * (max(ends) - min(starts))
    rows, all_trades = [], []
    for label, flags in VARIANTS.items():
        tr = []
        for sym, (df15, sigs) in per_symbol.items():
            tr += simulate(sym, df15, sigs, flags, a)
        df = pd.DataFrame(tr)
        if df.empty:
            rows += [stats_row(label, "IS", []), stats_row(label, "OOS", [])]
            continue
        df = df.sort_values("exit_ts")
        df["variant"] = label
        all_trades.append(df)
        rows.append(stats_row(label, "IS", df[df.entry_ts < split_ts].r))
        rows.append(stats_row(label, "OOS", df[df.entry_ts >= split_ts].r))
    table = pd.DataFrame(rows)
    table.attrs["notes"] = notes
    print(f"\n=== Сравнение вариантов (мин. балл {a.min_score}, цель {a.rr}R) ===")
    print(table.to_string(index=False))
    if all_trades:
        pd.concat(all_trades).to_csv("backtest_v3_trades.csv", index=False)
    return table


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--exchange", default="bybit")
    p.add_argument("--top", type=int, default=20)
    p.add_argument("--min-volume", type=float, default=50_000_000)
    p.add_argument("--days", type=int, default=90)
    p.add_argument("--min-score", type=int, default=4)
    p.add_argument("--rr", type=float, default=2.0)
    p.add_argument("--max-bars", type=int, default=96)
    p.add_argument("--fee", type=float, default=0.00055)
    p.add_argument("--slip", type=float, default=0.0002)
    p.add_argument("--fund-thr", type=float, default=FUND_THR, help="порог фандинга (доля), 0.0004 = 0.04%%")
    p.add_argument("--refresh", action="store_true")
    a = p.parse_args()

    ex = getattr(ccxt, a.exchange)({"enableRateLimit": True, "options": {"defaultType": "swap"}})
    symbols = get_universe(ex, a.top, a.min_volume)
    print(f"Скачиваю историю {a.days} дн. (свечи, фандинг, OI) для {len(symbols)} пар...")
    btc1h = fetch_ohlcv_history(ex, "BTC/USDT:USDT", "1h", a.days, a.refresh)
    data = {}
    for s in symbols:
        try:
            data[s] = (
                fetch_ohlcv_history(ex, s, "15m", a.days, a.refresh),
                fetch_ohlcv_history(ex, s, "1h", a.days, a.refresh),
                fetch_funding_history(ex, s, a.days, a.refresh),
                fetch_oi_history(ex, s, a.days, a.refresh),
            )
        except Exception as e:
            print(f"{s}: ошибка загрузки ({e})")
    run_backtest(data, btc1h, a)
    print(
        "\nКак читать: сравнивайте строки OOS. Фильтр стоит включать, только если он улучшает OOS "
        "(средн.R и PF) и не режет сделки до совсем малого числа. Разница меньше 2 x SE между "
        "вариантами - это шум, а не улучшение. Не подбирайте пороги под таблицу, это переобучение."
    )


if __name__ == "__main__":
    main()
