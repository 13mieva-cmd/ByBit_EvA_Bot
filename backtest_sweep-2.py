"""
backtest_sweep.py - проверка входов на СНЯТИИ ЛИКВИДНОСТИ (stop hunt) на истории.

Что проверяется:
  * уровни, где скопились стопы, берутся по ЗАКРЫТЫМ часовым свечам: равные максимумы/минимумы
    (>= 2 касаний), максимум/минимум прошлых суток UTC, 7-дневный максимум/минимум;
  * сигнал: закрытая 15м свеча проколола живой уровень (на 0.1-2 ATR 15м), но закрылась обратно
    по свою сторону уровня, с отвергающим хвостом (закрытие в дальней от прокола половине свечи)
    и объёмом выше нормы; до этого уровень не снимали;
  * вход: по ОТКРЫТИЮ следующей 15м свечи, стоп за экстремумом прокола + запас, цель rr x R;
  * издержки: комиссия taker и проскальзывание, одна позиция на монету, стоп приоритетнее цели.

Чего здесь НЕТ: стакан (OBI) и поток сделок. Исторических снимков стакана у Bybit нет, поэтому
их нельзя проверить на истории. Бот пишет собственный журнал, см. команду /obi.

Погрешность (±SE) считается кластерно по месяцам входа: сделки разных монет в одно время коррелированы.
"""
import argparse
import copy
from types import SimpleNamespace

import numpy as np
import pandas as pd

try:
    from inflow_scanner_v3_render import (DAY_LONG_MIN, DAY_SHORT_MAX, MIN_DAY_RANGE, add_indicators, find_levels,
                                          level_bucket, swing_flags, sweep_on_bar)
except ImportError:
    from inflow_scanner_v2_render import (DAY_LONG_MIN, DAY_SHORT_MAX, MIN_DAY_RANGE, add_indicators, find_levels,
                                          level_bucket, swing_flags, sweep_on_bar)

H = 3_600_000
DAY = 86_400_000


def default_args(days=120, top=30):
    return argparse.Namespace(
        days=days, top=top, min_depth=0.1, max_depth=2.0, vol_min=1.3, stop_buf=0.15, max_dist=2.5,
        min_stop_pct=0.6, rr=2.0, max_bars=96, fee=0.00055, slip=0.0002, day=True, min_range=MIN_DAY_RANGE,
        day_long_min=DAY_LONG_MIN, day_short_max=DAY_SHORT_MAX,
    )


def params_text(a):
    return (
        f"Параметры: прокол {a.min_depth:g}-{a.max_depth:g} ATR(15м), объём свечи ≥ x{a.vol_min:g}, стоп за хвостом + {a.stop_buf:g} ATR, "
        f"мин. стоп {a.min_stop_pct:g}%, цель {a.rr:g}R, уровень не дальше {a.max_dist:g} ATR(1ч), фильтр дня "
        f"{'вкл' if a.day else 'выкл'} (лонг ≥{a.day_long_min:g}%, шорт ≤{a.day_short_max:g}%), мин. диапазон 24ч {a.min_range:g}%, "
        f"комиссия {a.fee * 100:.3f}%/сторону, проскальзывание {a.slip * 100:.3f}%/сторону, макс. {a.max_bars} свечей в сделке"
    )


def trend_arr(d):
    up = (d["ema50"] > d["ema200"]) & (d["close"] > d["ema50"]) & (d["adx"] > 20)
    dn = (d["ema50"] < d["ema200"]) & (d["close"] < d["ema50"]) & (d["adx"] > 20)
    return np.select([up.values, dn.values], [1, -1], 0)


def collect_sweeps(d15, d1, a, start_ts):
    """Все сигналы снятия ликвидности по монете (без заглядывания вперёд: уровни по закрытым часовым свечам)."""
    ts15, h15, l15, c15, v15 = (d15[k].values for k in ("ts", "high", "low", "close", "volume"))
    vm15, at15 = d15["vol_ma"].values, d15["atr"].values
    dayref, rng24 = d15["day_ref"].values, d15["range24"].values
    ts1, h1, l1, c1, at1 = (d1[k].values for k in ("ts", "high", "low", "close", "atr"))
    trend1 = trend_arr(d1)
    flags = swing_flags(h1, l1)
    j_arr = np.searchsorted(ts1 + H, ts15, side="right") - 1  # последняя закрытая часовая к открытию 15м свечи
    p = SimpleNamespace(min_depth=a.min_depth, max_depth=a.max_depth, vol_min=a.vol_min)
    cache, sigs = {}, []
    for i in range(2, len(d15) - 2):
        if ts15[i] < start_ts:
            continue
        j = int(j_arr[i])
        if j < 60 or at1[j] <= 0 or at15[i] <= 0:
            continue
        lv = cache.get(j)
        if lv is None:
            lv = find_levels(h1, l1, ts1, j, float(at1[j]), float(c1[j]), flags=flags)
            cache[j] = lv
        prev_close = float(c15[i - 1])
        near = [L for L in lv if abs(L["price"] - prev_close) / at1[j] <= a.max_dist]
        if not near:
            continue
        k0 = int(np.searchsorted(ts15, ts1[j] + H, side="left"))
        fh = float(h15[k0:i].max()) if k0 < i else -1e18
        fl = float(l15[k0:i].min()) if k0 < i else 1e18
        cand = sweep_on_bar(float(h15[i]), float(l15[i]), float(c15[i]), float(v15[i]), float(vm15[i]), float(at15[i]),
                            prev_close, near, fh, fl, p)
        if not cand:
            continue
        d = cand["dir"]
        if a.day and ((d == 1 and dayref[i] < a.day_long_min) or (d == -1 and dayref[i] > a.day_short_max)):
            continue
        if a.min_range > 0 and rng24[i] < a.min_range:
            continue
        entry = float(c15[i])
        stop = cand["extreme"] - d * a.stop_buf * float(at15[i])
        dist = abs(entry - stop)
        if dist <= 0 or (d == 1 and stop >= entry) or (d == -1 and stop <= entry):
            continue
        sp = 100 * dist / entry
        if sp < a.min_stop_pct:
            continue
        sigs.append({"i": i, "dir": d, "stop": stop, "aligned": int(trend1[j] == d), "rvol": cand["rvol"],
                     "strength": cand["strength"], "bucket": level_bucket(cand["level"]), "depth": cand["depth_atr"]})
    return sigs


def simulate(sym, d15, sigs, a):
    o, h, l, c = (d15[k].values for k in ("open", "high", "low", "close"))
    ts = d15["ts"].values
    n = len(d15)
    busy, trades = -1, []
    for s in sigs:
        i = s["i"]
        if i <= busy:
            continue
        j, d = i + 1, s["dir"]
        entry = o[j] * (1 + d * a.slip)
        stop = s["stop"]
        dist = abs(entry - stop)
        if dist <= 0 or (d == 1 and stop >= entry) or (d == -1 and stop <= entry):
            continue
        tp = entry + d * a.rr * dist
        exit_px, exit_k, reason = None, None, "время"
        for k in range(j, min(j + a.max_bars, n - 1) + 1):
            stop_hit = l[k] <= stop if d == 1 else h[k] >= stop
            tp_hit = h[k] >= tp if d == 1 else l[k] <= tp
            if stop_hit:
                exit_px, exit_k, reason = stop * (1 - d * a.slip), k, "стоп"
                break
            if tp_hit:
                exit_px, exit_k, reason = tp, k, "цель"
                break
        if exit_px is None:
            exit_k = min(j + a.max_bars, n - 1)
            exit_px = c[exit_k]
        gross = d * (exit_px - entry) / dist
        cost = a.fee * (entry + exit_px) / dist
        busy = exit_k
        trades.append({"symbol": sym, "side": d, "entry_ts": int(ts[j]), "exit_ts": int(ts[exit_k]), "r": gross - cost,
                       "gross": gross, "cost": cost, "stop_pct": 100 * dist / entry, "reason": reason,
                       "aligned": s["aligned"], "rvol": s["rvol"], "strength": s["strength"], "bucket": s["bucket"]})
    return trades


VARIANTS = {
    "A: все снятия": lambda s: True,
    "B: по тренду 1ч": lambda s: s["aligned"] == 1,
    "C: объём свечи ≥ x2": lambda s: s["rvol"] >= 2.0,
    "D: сильный уровень": lambda s: s["strength"] >= 3,
    "E: B + C + D": lambda s: s["aligned"] == 1 and s["rvol"] >= 2.0 and s["strength"] >= 3,
}


def cluster_se(df):
    r = df["r"].values
    n = len(r)
    if n < 3:
        return float("nan")
    mean = r.mean()
    month = pd.to_datetime(df["entry_ts"], unit="ms").dt.to_period("M")
    g = df.groupby(month)["r"].agg(["sum", "count"])
    if len(g) < 3:
        return float(r.std(ddof=1) / np.sqrt(n))
    return float(np.sqrt(((g["sum"] - g["count"] * mean) ** 2).sum()) / n)


def pf_of(r):
    wins, losses = r[r > 0].sum(), -r[r <= 0].sum()
    return wins / losses if losses > 0 else float("inf")


def line(df):
    if df is None or len(df) == 0:
        return "нет сделок"
    r = df["r"].values
    return (f"n={len(r)}, WR {100 * (r > 0).mean():.1f}%, ср.R {r.mean():+.3f}±{cluster_se(df):.3f}, "
            f"PF {pf_of(r):.2f}, ΣR {r.sum():+.1f}")


def criteria(oos, is_):
    fails = []
    r = oos["r"].values if len(oos) else np.array([])
    if len(r) < 100:
        fails.append(f"мало сделок на OOS ({len(r)} < 100)")
    else:
        m, se = r.mean(), cluster_se(oos)
        if m < 0.10:
            fails.append(f"ср.R {m:+.3f} < +0.10")
        if not (m - 2 * se > 0):
            fails.append("не отличается от нуля (ср.R − 2·SE ≤ 0)")
        if pf_of(r) < 1.3:
            fails.append(f"PF {pf_of(r):.2f} < 1.3")
    if len(is_) and is_["r"].mean() <= 0:
        fails.append("на IS ср.R ≤ 0")
    return fails


def run_sweep_backtest(data, a):
    """data: {symbol: (df15_raw, df1h_raw, funding, oi)}. Возвращает список текстовых блоков."""
    per, ends = {}, []
    for sym, tup in data.items():
        raw15, raw1h = tup[0], tup[1]
        try:
            d15 = add_indicators(raw15.iloc[:-1]).dropna().reset_index(drop=True)
            d1 = add_indicators(raw1h.iloc[:-1]).dropna().reset_index(drop=True)
        except Exception:
            continue
        if len(d15) < 500 or len(d1) < 200:
            continue
        start_ts = int(d15["ts"].iloc[-1]) - a.days * DAY
        per[sym] = (d15, collect_sweeps(d15, d1, a, start_ts), start_ts)
        ends.append(int(d15["ts"].iloc[-1]))
    if not per:
        return ["Нет данных для теста."]
    start = min(v[2] for v in per.values())
    split_ts = start + 0.7 * (max(ends) - start)
    n_sig = sum(len(v[1]) for v in per.values())

    results = {}
    for label, f in VARIANTS.items():
        tr = []
        for sym, (d15, sigs, _) in per.items():
            tr += simulate(sym, d15, [s for s in sigs if f(s)], a)
        results[label] = pd.DataFrame(tr)
    base = results["A: все снятия"]
    out = [
        f"🎯 Входы по снятию ликвидности: {a.days} дн., монет {len(per)}\n{params_text(a)}\n"
        f"Найдено сигналов: {n_sig}, сделок в варианте A: {len(base)}. IS = первые 70% периода, OOS = последние 30%. "
        f"±SE по месяцам входа."
    ]
    if base.empty:
        out.append("Сделок нет: ослабьте условия (depth, vol, minstop) или увеличьте период и число пар.")
        return out

    lines = ["1) ВАРИАНТЫ (одни и те же снятия, разные фильтры)"]
    for label, df in results.items():
        if df.empty:
            lines.append(f"{label}: сделок нет")
            continue
        is_, oos = df[df.entry_ts < split_ts], df[df.entry_ts >= split_ts]
        lines.append(f"{label}\n   IS: {line(is_)}\n   OOS: {line(oos)}")
    out.append("\n".join(lines))

    lines = ["2) ВАРИАНТ A ПО ТИПУ УРОВНЯ И НАПРАВЛЕНИЮ (весь период)"]
    for b in ("равные ×3+", "равные ×2", "суточный", "недельный"):
        g = base[base.bucket == b]
        if len(g):
            lines.append(f"{b}: {line(g)}")
    lines.append(f"Лонги: {line(base[base.side == 1])}")
    lines.append(f"Шорты: {line(base[base.side == -1])}")
    out.append("\n".join(lines))

    reasons = base["reason"].value_counts(normalize=True)
    out.append(
        "3) ИЗДЕРЖКИ И ВЫХОДЫ (вариант A)\n"
        f"До комиссии (с проскальзыванием): {base['gross'].mean():+.3f}R | комиссия: {base['cost'].mean():.3f}R | "
        f"чистая: {base['r'].mean():+.3f}R\n"
        f"Стоп в % цены: медиана {base['stop_pct'].median():.2f}%; закрытия: "
        + ", ".join(f"{k} {100 * v:.0f}%" for k, v in reasons.items())
    )

    verdicts = []
    for label in ("A: все снятия", "E: B + C + D"):
        df = results[label]
        if df.empty:
            verdicts.append(f"{label}: сделок нет")
            continue
        fails = criteria(df[df.entry_ts >= split_ts], df[df.entry_ts < split_ts])
        verdicts.append(f"{label}: " + ("✅ критерии OOS пройдены" if not fails else "❌ " + "; ".join(fails)))
    out.append(
        "4) КРИТЕРИИ (OOS: не менее 100 сделок, ср.R ≥ +0.10, ср.R − 2·SE > 0, PF ≥ 1.3, IS > 0)\n" + "\n".join(verdicts)
        + "\n\nВажно: чем больше вариантов смотришь, тем выше шанс найти случайный «успех», поэтому выбирайте по OOS и "
          "подтверждайте на другом периоде. Стакан (OBI) и поток сделок здесь не проверяются: нет исторических данных, "
          "их эффект накапливает журнал /obi. Это не гарантия прибыли."
    )
    return out
