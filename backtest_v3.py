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
import copy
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
def collect_signals(df15, trend, regime, btc, funding, oi_chg, start_ts, min_score, require_trend=True,
                    require_day=None, min_range=None):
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
            for name, score, _ in check_signals(w, t1h, bt, side, require_trend, require_day, min_range):
                if score >= min_score:
                    out.append((i, side, name, score, rg, nz(funding[i]), nz(oi_chg[i])))
    return out


def simulate(sym, df15, signals, flags, a):
    use_r, use_f, use_o = flags
    stop_mult = getattr(a, "stop_mult", 1.5)
    o, h, l, c = (df15[k].values for k in ("open", "high", "low", "close"))
    atr_v, ts = df15["atr"].values, df15["ts"].values
    n = len(df15)
    busy, trades = {}, []
    one_pos = getattr(a, "one_position", True)  # одна позиция на монету, как в сканере
    for i, side, name, score, rg, fund, oi in signals:
        if not passes_filters(name, side, rg, fund, oi, use_r, use_f, use_o, a.fund_thr):
            continue
        key = "*" if one_pos else name
        if busy.get(key, -1) >= i:
            continue
        j = i + 1
        dist = stop_mult * atr_v[i]
        if dist <= 0:
            continue
        if 100 * dist / o[j] < getattr(a, "min_stop_pct", 0.0):
            continue  # стоп слишком узкий: комиссии съедают сделку
        entry = o[j] * (1 + side * a.slip)
        stop = entry - side * dist
        tp = entry + side * a.rr * dist
        exit_px, exit_k, reason = None, None, "time"
        mfe, mae = 0.0, 0.0  # максимальный ход в нашу сторону / против, в R
        for k in range(j, min(j + a.max_bars, n - 1) + 1):
            if side == 1:
                stop_hit, tp_hit = l[k] <= stop, h[k] >= tp
                fav, adv = (h[k] - entry) / dist, (entry - l[k]) / dist
            else:
                stop_hit, tp_hit = h[k] >= stop, l[k] <= tp
                fav, adv = (entry - l[k]) / dist, (h[k] - entry) / dist
            if stop_hit:  # в свече со стопом выгодный ход не засчитываем (консервативно)
                mae = max(mae, adv)
                exit_px, exit_k, reason = stop * (1 - side * a.slip), k, "stop"
                break
            if tp_hit:
                mfe = max(mfe, fav)
                exit_px, exit_k, reason = tp, k, "tp"
                break
            mfe, mae = max(mfe, fav), max(mae, adv)
        if exit_px is None:
            exit_k = min(j + a.max_bars, n - 1)
            exit_px = c[exit_k]
        gross = side * (exit_px - entry) / dist
        cost = a.fee * (entry + exit_px) / dist
        busy[key] = exit_k
        trades.append(
            {"symbol": sym, "strategy": name, "side": side, "score": score,
             "entry_ts": int(ts[j]), "exit_ts": int(ts[exit_k]),
             "r": gross - cost, "gross": gross, "cost": cost,
             "stop_pct": 100 * dist / entry, "reason": reason, "bars": exit_k - j + 1,
             "mfe": mfe, "mae": mae, "hour": int((ts[j] // 3_600_000) % 24)}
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


def prepare_all(data, btc1h_raw, a, min_score):
    """Признаки + сигналы. Возвращает (per_symbol, split_ts, notes)."""
    btc1h = prepare(btc1h_raw)
    per_symbol, starts, ends, notes = {}, [], [], []
    cov = {"funding": [0, 0], "oi": [0, 0]}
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
        sigs = collect_signals(df15, trend, regime, btc, funding, oi_chg, start_ts, min_score,
                               getattr(a, "require_trend", True), getattr(a, "require_day", None),
                               getattr(a, "min_range", None))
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
        return {}, None, notes
    for k, (have, tot) in cov.items():
        pct = 100 * have / tot if tot else 0
        note = "" if pct > 90 else "  <-- данных мало, вариант с этим фильтром почти совпадёт с базой"
        line = f"Покрытие данных '{k}' в сигналах: {pct:.0f}%{note}"
        print(line)
        notes.append(line)
    split_ts = min(starts) + 0.7 * (max(ends) - min(starts))
    return per_symbol, split_ts, notes


def run_backtest(data, btc1h_raw, a):
    """data: {symbol: (df15_raw, df1h_raw, funding_df, oi_df)}."""
    per_symbol, split_ts, notes = prepare_all(data, btc1h_raw, a, a.min_score)
    if not per_symbol:
        return pd.DataFrame()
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


# ----------------------------- ДИАГНОСТИКА (этап 1) -----------------------------
def _sim_all(per_symbol, a, score_filter):
    out = []
    for sym, (df15, sigs) in per_symbol.items():
        out += simulate(sym, df15, [s for s in sigs if score_filter(s[3])], (False, False, False), a)
    return pd.DataFrame(out)


def _pf(r):
    wins, losses = r[r > 0].sum(), -r[r <= 0].sum()
    return wins / losses if losses > 0 else float("inf")


def _line(df):
    if df is None or len(df) == 0:
        return "нет сделок"
    r = df["r"].values
    n = len(r)
    se = r.std(ddof=1) / np.sqrt(n) if n > 1 else 0.0
    return (f"n={n}, WR {100 * (r > 0).mean():.1f}%, чистая {r.mean():+.3f}±{se:.3f}R, "
            f"до комиссии {df['gross'].mean():+.3f}R, PF {_pf(r):.2f}")


def run_diagnostics(data, btc1h_raw, a):
    """Возвращает список текстовых блоков (каждый влезает в одно сообщение Telegram)."""
    per_symbol, split_ts, notes = prepare_all(data, btc1h_raw, a, min(3, a.min_score))
    if not per_symbol:
        return ["Нет данных для диагностики."]
    ok = lambda s: s >= a.min_score
    base = _sim_all(per_symbol, a, ok)
    if base.empty:
        return ["Сделок нет: снизьте минимальный балл или увеличьте число дней/пар."]
    stop_mult = getattr(a, "stop_mult", 1.5)
    out = [
        f"🔬 Диагностика: {a.days} дн., балл ≥{a.min_score}, цель {a.rr:g}R, стоп {stop_mult:g} ATR\n"
        f"Комиссия {a.fee * 100:.3f}%/сторону, проскальзывание {a.slip * 100:.3f}%/сторону. Сделок: {len(base)}\n"
        f"(\"до комиссии\" = результат без комиссии, но с проскальзыванием)"
    ]

    # 1) издержки
    a0 = copy.copy(a)
    a0.fee, a0.slip = 0.0, 0.0
    free = _sim_all(per_symbol, a0, ok)
    se_free = free["r"].std(ddof=1) / np.sqrt(len(free)) if len(free) > 1 else 0.0
    m_free = free["r"].mean()
    if m_free - 2 * se_free > 0.05:
        verdict = ("ДО издержек есть положительное преимущество, главная проблема в издержках. "
                   "Следующий шаг: этап 2 (H1-H5), цель - сократить долю издержек в риске.")
    elif m_free + 2 * se_free < -0.02:
        verdict = ("Даже БЕЗ издержек результат отрицательный: у сигналов нет преимущества, одними издержками "
                   "это не объяснить. Нужны другие сетапы или таймфрейм (этап 3, при неудаче смена идеи).")
    else:
        verdict = ("ДО издержек результат около нуля: сигналы не лучше случайных, издержки превращают ноль в минус. "
                   "Нужно либо резко снизить издержки (старший таймфрейм, меньше сделок), либо искать сигналы "
                   "с реальным преимуществом.")
    out.append(
        "1) ИЗДЕРЖКИ\n"
        f"С издержками:\n  IS: {_line(base[base.entry_ts < split_ts])}\n  OOS: {_line(base[base.entry_ts >= split_ts])}\n"
        f"Без издержек (комиссия 0, проскальзывание 0):\n  IS: {_line(free[free.entry_ts < split_ts])}\n"
        f"  OOS: {_line(free[free.entry_ts >= split_ts])}\n"
        f"Комиссия в среднем {base['cost'].mean():.3f}R на сделку; разрыв «без издержек» и «с издержками» "
        f"{m_free - base['r'].mean():+.3f}R.\n"
        f"ВЫВОД: {verdict}"
    )

    # 2) сетапы и направление
    lines = ["2) СЕТАПЫ И НАПРАВЛЕНИЕ (все данные IS+OOS)"]
    for strat in sorted(base.strategy.unique()):
        s = base[base.strategy == strat]
        lines.append(f"{strat}: {_line(s)}")
        for side, nm in ((1, "лонг"), (-1, "шорт")):
            lines.append(f"   {nm}: {_line(s[s.side == side])}")
    out.append("\n".join(lines))

    # 3) по баллу
    lines = ["3) ПО БАЛЛУ СИГНАЛА (только сигналы именно этого балла)"]
    for k in (3, 4, 5):
        d = _sim_all(per_symbol, a, lambda s, k=k: s == k)
        lines.append(f"балл {k}: {_line(d)}")
    out.append("\n".join(lines))

    # 4) размер стопа и издержки
    sp = base["stop_pct"]
    lines = [
        "4) РАЗМЕР СТОПА И ИЗДЕРЖКИ",
        f"Стоп в % от цены: 25% сделок {sp.quantile(.25):.2f}%, медиана {sp.median():.2f}%, 75% {sp.quantile(.75):.2f}%",
        f"Комиссия в R: медиана {base['cost'].median():.3f}; сделок, где комиссия > 0.25R: {100 * (base['cost'] > 0.25).mean():.0f}%",
    ]
    try:
        grp = pd.qcut(sp, 3, labels=["узкий стоп", "средний стоп", "широкий стоп"], duplicates="drop")
        for lab in grp.cat.categories:
            d = base[grp == lab]
            lines.append(f"{lab} ({d.stop_pct.min():.2f}-{d.stop_pct.max():.2f}%): {_line(d)}")
        lines.append("(это гипотеза для проверки на OOS в этапе 2, а не готовый вывод)")
    except ValueError:
        pass
    out.append("\n".join(lines))

    # 5) выходы
    lines = ["5) КАК ЗАКРЫВАЛИСЬ СДЕЛКИ"]
    names = {"stop": "по стопу", "tp": "по цели", "time": "по времени"}
    for rs, nm in names.items():
        d = base[base.reason == rs]
        if len(d):
            lines.append(f"{nm}: {100 * len(d) / len(base):.0f}% сделок, средняя чистая {d['r'].mean():+.2f}R, "
                         f"медиана {int(d['bars'].median())} свечей")
    out.append("\n".join(lines))

    # 6) MFE/MAE: ход без цели (только стоп и время)
    ap = copy.copy(a)
    ap.rr = 999.0
    probe = _sim_all(per_symbol, ap, ok)
    lines = ["6) ХОД ЦЕНЫ ДО СТОПА (без цели; в R)"]
    for x in (1, 1.5, 2, 3):
        p = (probe["mfe"] >= x).mean()
        lines.append(f"доходили до +{x:g}R до стопа/таймаута: {100 * p:.0f}%  "
                     f"(прикидка до издержек для цели {x:g}R: {x * p - (1 - p):+.2f}R, таймауты как убыток)")
    win = probe[probe["mfe"] >= 2]
    if len(win):
        lines.append(
            f"Среди дошедших до +2R: глубина просадки по пути медиана {win['mae'].median():.2f}R, "
            f"у 75% не глубже {win['mae'].quantile(.75):.2f}R"
        )
    lines.append(f"Сделок, закрывшихся по времени без цели: {100 * (probe['reason'] == 'time').mean():.0f}%")
    out.append("\n".join(lines))

    # 7) сессии
    lines = ["7) СЕССИИ (время входа, UTC)"]
    for lo_h, hi_h, nm in ((0, 8, "Азия 00-08"), (8, 16, "Европа 08-16"), (16, 24, "США 16-24")):
        lines.append(f"{nm}: {_line(base[(base.hour >= lo_h) & (base.hour < hi_h)])}")
    out.append("\n".join(lines))

    # 8) монеты
    g = base.groupby("symbol")["r"].agg(["count", "mean"])
    g = g[g["count"] >= 20].sort_values("mean")
    lines = ["8) МОНЕТЫ (где не менее 20 сделок)"]
    if len(g):
        lines.append(f"Прибыльных монет: {int((g['mean'] > 0).sum())} из {len(g)}")
        lines.append("Лучшие: " + ", ".join(f"{i.split('/')[0]} {v:+.2f}R" for i, v in g["mean"].iloc[::-1].head(3).items()))
        lines.append("Худшие: " + ", ".join(f"{i.split('/')[0]} {v:+.2f}R" for i, v in g["mean"].head(3).items()))
    else:
        lines.append("Слишком мало сделок по отдельным монетам.")
    lines += [""] + notes
    lines.append("\nЭто диагностика: наблюдения по группам помогают выбрать гипотезы, но подтверждать их нужно на OOS "
                 "(этап 2), иначе это подгонка. Не гарантия прибыли.")
    out.append("\n".join(lines))
    return out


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
    p.add_argument("--stop-mult", type=float, default=1.5, help="стоп в ATR (по умолчанию 1.5)")
    p.add_argument("--min-stop-pct", type=float, default=0.0, help="не брать сигналы с более узким стопом (%% цены)")
    p.add_argument("--include-noncrypto", action="store_true", help="не исключать золото/акции/ETF из списка пар")
    p.add_argument("--diag", action="store_true", help="диагностика вместо сравнения вариантов")
    p.add_argument("--allow-countertrend", action="store_true", help="разрешить сигналы против тренда 1ч (старое поведение)")
    p.add_argument("--refresh", action="store_true")
    a = p.parse_args()
    a.require_trend = not a.allow_countertrend

    ex = getattr(ccxt, a.exchange)({"enableRateLimit": True, "options": {"defaultType": "swap"}})
    symbols = get_universe(ex, a.top, a.min_volume, set() if a.include_noncrypto else None)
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
    if a.diag:
        for block in run_diagnostics(data, btc1h, a):
            print("\n" + block)
        return
    run_backtest(data, btc1h, a)
    print(
        "\nКак читать: сравнивайте строки OOS. Фильтр стоит включать, только если он улучшает OOS "
        "(средн.R и PF) и не режет сделки до совсем малого числа. Разница меньше 2 x SE между "
        "вариантами - это шум, а не улучшение. Не подбирайте пороги под таблицу, это переобучение."
    )


if __name__ == "__main__":
    main()
