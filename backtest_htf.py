"""
backtest_htf.py - бэктест трендовой стратегии на СТАРШИХ таймфреймах (вариант A).

Стратегия (классический канальный пробой, без подгонки под монету):
  * тренд: дневная цена выше/ниже дневной EMA (по умолчанию 100 дней);
  * вход: на закрытии 4ч свечи цена пробивает максимум (минимум) за N дней (по умолчанию 20)
    по направлению тренда; исполнение по ОТКРЫТИЮ следующей 4ч свечи;
  * стоп: stop_mult * ATR(4ч) от входа (по умолчанию 3), задаёт 1R;
  * выход: пробой противоположного канала за M дней (по умолчанию 10), либо стоп,
    либо таймаут; выход по каналу исполняется по открытию следующей свечи;
  * одна позиция на монету; шорты включены (перпетуалы).

Издержки: комиссия taker, проскальзывание и ФАНДИНГ (константа, упрощение: лонг платит,
шорт получает; реальный фандинг меняется со временем).

Статистика: сделки по разным монетам в одно время сильно коррелированы, поэтому
погрешность (±SE) считается КЛАСТЕРНО по месяцам входа. Она заметно честнее обычной.

Ограничение (смещение выжившего): список пар берётся по ТЕКУЩЕМУ объёму, то есть это монеты,
которые дожили до сегодня. Для лонгов в трендовой стратегии это приукрашивает историю.

Запуск локально:
    python backtest_htf.py --years 2 --top 30
    python backtest_htf.py --years 3 --top 30 --grid
Файл должен лежать рядом со сканером (inflow_scanner_v3_render.py или inflow_scanner_v2_render.py).
"""
import argparse
import copy

import numpy as np
import pandas as pd

try:
    from inflow_scanner_v3_render import atr, get_universe
except ImportError:
    from inflow_scanner_v2_render import atr, get_universe

MS = {"4h": 14_400_000, "1d": 86_400_000}
BARS_PER_DAY = 6


# ----------------------------- параметры -----------------------------
def default_params(years=2, top=30):
    return argparse.Namespace(
        years=years, top=top,
        entry_n=20,        # канал входа, дней
        exit_n=10,         # канал выхода, дней
        stop_mult=3.0,     # стоп в ATR(4ч)
        trend_n=100,       # дневная EMA для тренда, дней
        shorts=True,
        fee=0.00055,       # комиссия taker за сторону
        slip=0.0005,       # проскальзывание за сторону
        fund=0.0001,       # фандинг за 8 часов (0.01%), лонг платит, шорт получает
        max_hold_days=120,
    )


def params_text(p):
    return (
        f"Параметры: вход по пробою {p.entry_n} дн., выход по каналу {p.exit_n} дн., стоп {p.stop_mult:g} ATR(4ч), "
        f"тренд: дневная EMA{p.trend_n}, шорты {'да' if p.shorts else 'нет'}, комиссия {p.fee * 100:.3f}%/сторону, "
        f"проскальзывание {p.slip * 100:.3f}%/сторону, фандинг {p.fund * 100:.3f}% за 8ч, макс. удержание {p.max_hold_days} дн."
    )


# ----------------------------- данные -----------------------------
def fetch_ohlcv_history(ex, symbol, tf, days):
    ms = MS[tf]
    since = ex.milliseconds() - days * 86_400_000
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
    return df.drop_duplicates("ts").sort_values("ts").reset_index(drop=True)


def load_data(ex, symbols, years, progress=None):
    """{symbol: (df_4h, df_1d)}. Берём запас истории на прогрев индикаторов."""
    days = int(years * 365) + 260
    data = {}
    for n, s in enumerate(symbols, 1):
        try:
            d4, d1 = fetch_ohlcv_history(ex, s, "4h", days), fetch_ohlcv_history(ex, s, "1d", days)
            if len(d4) > 400 and len(d1) > 150:
                data[s] = (d4, d1)
        except Exception as e:
            print(f"{s}: не загружен ({str(e)[:90]})")
        if progress and n % 10 == 0 and n < len(symbols):
            progress(f"Загружено {n}/{len(symbols)} пар...")
    return data


# ----------------------------- признаки -----------------------------
def prepare(raw4, raw1d, p):
    d4 = raw4.iloc[:-1].copy().reset_index(drop=True)  # последняя свеча может быть незакрытой
    d1 = raw1d.iloc[:-1].copy().reset_index(drop=True)
    N, M = int(p.entry_n * BARS_PER_DAY), int(p.exit_n * BARS_PER_DAY)
    d4["atr"] = atr(d4, 14)
    d4["hh"] = d4["high"].rolling(N).max().shift(1)   # максимум за N дней до текущей свечи
    d4["ll"] = d4["low"].rolling(N).min().shift(1)
    d4["xl"] = d4["low"].rolling(M).min().shift(1)    # канал выхода из лонга
    d4["xh"] = d4["high"].rolling(M).max().shift(1)   # канал выхода из шорта
    ema = d1["close"].ewm(span=p.trend_n, adjust=False).mean()
    tr = np.where(d1["close"] > ema, 1.0, -1.0)
    tr[: p.trend_n] = np.nan  # EMA ещё не прогрета
    h = pd.DataFrame({"avail": d1["ts"] + MS["1d"], "trend": tr}).dropna().sort_values("avail")
    left = pd.DataFrame({"close_t": d4["ts"] + MS["4h"]})
    m = pd.merge_asof(left, h, left_on="close_t", right_on="avail", direction="backward")
    d4["trend"] = m["trend"].fillna(0).values  # тренд только по ЗАКРЫТЫМ дневным свечам
    return d4


# ----------------------------- симуляция -----------------------------
def simulate(sym, d, p):
    o, h, l, c = (d[k].values for k in ("open", "high", "low", "close"))
    atrv, hh, ll, xl, xh, trend = (d[k].values for k in ("atr", "hh", "ll", "xl", "xh", "trend"))
    ts = d["ts"].values
    n = len(d)
    warm = int(max(p.entry_n, p.exit_n) * BARS_PER_DAY) + 20
    max_hold = int(p.max_hold_days * BARS_PER_DAY)
    trades = []
    i = warm
    while i < n - 2:
        side = 0
        if trend[i] == 1 and c[i] > hh[i]:
            side = 1
        elif p.shorts and trend[i] == -1 and c[i] < ll[i]:
            side = -1
        if side == 0 or np.isnan(atrv[i]) or atrv[i] <= 0:
            i += 1
            continue
        j = i + 1
        entry = o[j] * (1 + side * p.slip)
        dist = p.stop_mult * atrv[i]
        stop = entry - side * dist
        last = min(j + max_hold, n - 1)
        k = j
        while True:
            if side == 1 and l[k] <= stop:  # стоп внутри свечи; при гэпе вниз исполнение по открытию
                exit_px, ek, reason = min(stop, o[k]) * (1 - p.slip), k, "стоп"
                break
            if side == -1 and h[k] >= stop:
                exit_px, ek, reason = max(stop, o[k]) * (1 + p.slip), k, "стоп"
                break
            if k >= n - 1:
                exit_px, ek, reason = c[k] * (1 - side * p.slip), k, "конец данных"
                break
            if side == 1 and c[k] < xl[k]:  # выход по каналу: сигнал на закрытии, исполнение на следующем открытии
                exit_px, ek, reason = o[k + 1] * (1 - p.slip), k + 1, "канал"
                break
            if side == -1 and c[k] > xh[k]:
                exit_px, ek, reason = o[k + 1] * (1 + p.slip), k + 1, "канал"
                break
            if k >= last:
                exit_px, ek, reason = c[k] * (1 - side * p.slip), k, "время"
                break
            k += 1
        held = max(ek - j, 1)
        gross = side * (exit_px - entry) / dist
        fee_r = p.fee * (entry + exit_px) / dist
        fund_r = side * p.fund * (held / 2.0) * entry / dist  # 4ч свеча = полпериода фандинга
        trades.append(
            {"symbol": sym, "side": side, "entry_ts": int(ts[j]), "exit_ts": int(ts[ek]),
             "r": gross - fee_r - fund_r, "gross": gross, "fee_r": fee_r, "fund_r": fund_r,
             "stop_pct": 100 * dist / entry, "bars": held, "reason": reason}
        )
        i = ek
    return trades


def run_all(data, p):
    out = []
    for sym, (raw4, raw1d) in data.items():
        d = prepare(raw4, raw1d, p)
        out += simulate(sym, d, p)
    df = pd.DataFrame(out)
    if df.empty:
        return df, None, None
    last_ts = max(int(r4["ts"].iloc[-1]) for r4, _ in data.values())
    start_ts = last_ts - int(p.years * 365 * 86_400_000)
    df = df[df.entry_ts >= start_ts].reset_index(drop=True)  # тестовое окно без периода прогрева
    return df, start_ts, last_ts


# ----------------------------- статистика -----------------------------
def cluster_se(df):
    """Погрешность среднего с кластеризацией по месяцу входа (сделки одного месяца коррелированы)."""
    r = df["r"].values
    n = len(r)
    if n < 3:
        return float("nan")
    mean = r.mean()
    month = pd.to_datetime(df["entry_ts"], unit="ms").dt.to_period("M")
    g = df.groupby(month)["r"].agg(["sum", "count"])
    if len(g) < 3:
        return r.std(ddof=1) / np.sqrt(n)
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


def max_dd(df):
    eq = df.sort_values("exit_ts")["r"].cumsum().values
    return float((np.maximum.accumulate(eq) - eq).max()) if len(eq) else 0.0


def concurrency(df):
    ev = sorted([(t, 1) for t in df.entry_ts] + [(t, -1) for t in df.exit_ts])
    cur = mx = 0
    at_entry = []
    for _, d in ev:
        cur += d
        mx = max(mx, cur)
        if d == 1:
            at_entry.append(cur)
    return mx, (float(np.mean(at_entry)) if at_entry else 0.0)


# ----------------------------- отчёт -----------------------------
def run_htf(data, p, grid=False, meta=None):
    """Возвращает список текстовых блоков для вывода."""
    if not data:
        return ["Нет данных для теста."]
    df, start_ts, last_ts = run_all(data, p)
    if df.empty:
        return ["Сделок нет: увеличьте период или число пар, либо ослабьте параметры."]
    split_ts = start_ts + 0.67 * (last_ts - start_ts)
    is_, oos = df[df.entry_ts < split_ts], df[df.entry_ts >= split_ts]
    span = pd.to_datetime(start_ts, unit="ms").strftime("%Y-%m-%d"), pd.to_datetime(last_ts, unit="ms").strftime("%Y-%m-%d")
    out = [
        f"📈 Старший таймфрейм (4ч вход, дневной тренд)\n{params_text(p)}\n"
        f"Период {span[0]} … {span[1]}, монет {len(data)}, сделок {len(df)}.\n"
        + (meta_text(meta, len(data)) + "\n" if meta else "")
        + "IS = первые 2/3 периода, OOS = последняя треть. ±SE посчитана по месяцам (честнее обычной)."
    ]

    out.append(
        "1) РЕЗУЛЬТАТ\n"
        f"Все: {line(df)}\nIS: {line(is_)}\nOOS: {line(oos)}\n"
        f"Лонги: {line(df[df.side == 1])}\nШорты: {line(df[df.side == -1])}\n"
        f"Макс. просадка (сумма R по порядку выходов): {max_dd(df):.1f}R"
        + (lambda o: (f"\nНе закрыто на конец данных: {len(o)} сделок (оценены по последней цене), ΣR {o['r'].sum():+.1f}; "
                      f"по закрытым сделкам ср.R {df[df.reason != 'конец данных']['r'].mean():+.3f}") if len(o) else "")(
            df[df.reason == "конец данных"])
    )

    out.append(
        "2) ИЗДЕРЖКИ (в среднем на сделку, R)\n"
        f"До издержек (с проскальзыванием): {df['gross'].mean():+.3f}\n"
        f"Комиссия: {df['fee_r'].mean():.3f} | Фандинг: {df['fund_r'].mean():+.3f}\n"
        f"Чистая: {df['r'].mean():+.3f}\n"
        f"Стоп в % цены: медиана {df['stop_pct'].median():.1f}%; удержание: медиана {df['bars'].median() / BARS_PER_DAY:.1f} дн., "
        f"средняя {df['bars'].mean() / BARS_PER_DAY:.1f} дн."
    )

    q = pd.to_datetime(df["entry_ts"], unit="ms").dt.to_period("Q").astype(str)
    gq = df.groupby(q)["r"].agg(["count", "sum", "mean"])
    lines = ["3) ПО КВАРТАЛАМ ВХОДА (зависимость от рыночного режима)"]
    for k, r_ in gq.iterrows():
        lines.append(f"{k}: сделок {int(r_['count'])}, ΣR {r_['sum']:+.1f}, ср.R {r_['mean']:+.2f}")
    sel = gq[gq["count"] >= 5]
    pos_share = float((sel["sum"] > 0).mean()) if len(sel) else 0.0
    lines.append(f"Прибыльных кварталов (с ≥5 сделок): {int((sel['sum'] > 0).sum())} из {len(sel)}")
    out.append("\n".join(lines))

    r_sorted = np.sort(df["r"].values)[::-1]
    top3_removed = r_sorted[3:].mean() if len(r_sorted) > 6 else float("nan")
    k5 = max(int(len(r_sorted) * 0.05), 1)
    total_pos = r_sorted[r_sorted > 0].sum()
    share5 = r_sorted[:k5].sum() / total_pos if total_pos > 0 else float("nan")
    by_coin = df.groupby("symbol")["r"].sum().sort_values(ascending=False)
    no_best = df[df.symbol != by_coin.index[0]] if len(by_coin) > 1 else df
    mx, avg_c = concurrency(df)
    out.append(
        "4) УСТОЙЧИВОСТЬ И РИСК\n"
        f"Ср.R без трёх лучших сделок: {top3_removed:+.3f} (сейчас {df['r'].mean():+.3f})\n"
        f"Доля положительной прибыли от лучших 5% сделок: {100 * share5:.0f}%\n"
        f"Без лучшей монеты ({by_coin.index[0].split('/')[0]}): {line(no_best)}\n"
        f"Прибыльных монет: {int((by_coin > 0).sum())} из {len(by_coin)}\n"
        f"Одновременно открытых позиций: максимум {mx}, в среднем {avg_c:.1f}. "
        f"Они коррелированы (в обвале все лонги падают вместе), поэтому риск 1R на каждую складывается."
    )

    if len(data) > 10:
        out.append(liquidity_groups(data, p))
    else:
        out.append("5) ПО ГРУППАМ ЛИКВИДНОСТИ: монет не больше 10. Для разбивки запустите, например, /exp4h 3 60 minvol=10.")
    out.append(portfolio_view(df, data))

    # критерии
    r_oos = oos["r"].values
    m_o = r_oos.mean() if len(r_oos) else float("nan")
    se_o = cluster_se(oos) if len(oos) else float("nan")
    fails = []
    if len(oos) < 100:
        fails.append(f"мало сделок на OOS ({len(oos)} < 100)")
    if not m_o >= 0.10:
        fails.append(f"ср.R на OOS {m_o:+.3f} < +0.10")
    if not (m_o - 2 * se_o > 0):
        fails.append("OOS не отличается от нуля (ср.R − 2·SE ≤ 0)")
    if len(r_oos) and pf_of(r_oos) < 1.3:
        fails.append(f"PF на OOS {pf_of(r_oos):.2f} < 1.3")
    if len(is_) and is_["r"].mean() <= 0:
        fails.append("на IS ср.R ≤ 0")
    if pos_share < 0.55:
        fails.append(f"прибыльных кварталов {100 * pos_share:.0f}% < 55%")
    out.append(
        "7) КРИТЕРИИ (OOS)\n"
        + ("✅ Все критерии пройдены. Это повод для проверки на других монетах и периодах и форвард-теста без денег, "
           "а не для торговли." if not fails else "❌ Не пройдено: " + "; ".join(fails))
        + "\n\nОграничения: список монет по текущему объёму (смещение выжившего приукрашивает лонги), фандинг "
          "константный, сделок мало, а история охватывает один-два рыночных цикла. Это не гарантия прибыли."
    )

    if grid:
        out.append(run_grid(data, p))
    return out


def meta_text(meta, loaded):
    if not meta:
        return ""
    parts = [
        f"Запрошено топ-{meta['requested']}; прошло фильтр объёма (≥{meta['min_volume'] / 1e6:g} млн USDT за сутки): "
        f"{meta['listed']}; загружено с историей: {loaded}."
    ]
    if meta.get("missing"):
        names = [x.split("/")[0] for x in meta["missing"]]
        parts.append("Без данных или с короткой историей: " + ", ".join(names[:15]) + ("…" if len(names) > 15 else ""))
    if meta.get("excluded"):
        parts.append("Исключены как не-крипто: " + ", ".join(meta["excluded"]))
    if meta["listed"] < meta["requested"]:
        parts.append("Пар меньше запрошенного из-за порога объёма: снизьте его параметром minvol=10 (млн USDT).")
    return "\n".join(parts)


def liquidity_groups(data, p):
    """Результат по группам ликвидности (порядок монет в data = по убыванию объёма).
    Для менее ликвидных групп дополнительно стресс проскальзывания: x2 для 11-30 и x4 для 31-100."""
    syms = list(data)
    groups = [("топ 1-10", 0, 10, 1.0), ("11-30", 10, 30, 2.0), ("31-100", 30, 100, 4.0)]
    lines = ["5) ПО ГРУППАМ ЛИКВИДНОСТИ (крупные монеты против мелких)"]
    for name, lo, hi, mult in groups:
        sub = {s: data[s] for s in syms[lo:hi]}
        if not sub:
            continue
        df, s0, s1 = run_all(sub, p)
        if df.empty:
            lines.append(f"{name} ({len(sub)} монет): сделок нет")
            continue
        sp = s0 + 0.67 * (s1 - s0)
        oo = df[df.entry_ts >= sp]
        text = (f"{name} ({len(sub)} монет): n={len(df)}, ср.R {df['r'].mean():+.3f}±{cluster_se(df):.3f}, "
                f"OOS {oo['r'].mean():+.3f} (n={len(oo)})" if len(oo) else
                f"{name} ({len(sub)} монет): n={len(df)}, ср.R {df['r'].mean():+.3f}±{cluster_se(df):.3f}, OOS нет сделок")
        if mult > 1:
            q = copy.copy(p)
            q.slip = p.slip * mult
            d2, _, _ = run_all(sub, q)
            if not d2.empty:
                text += f"\n   со стрессом проскальзывания x{mult:g} ({q.slip * 100:.2f}%): ср.R {d2['r'].mean():+.3f}"
        lines.append(text)
    lines.append("Если преимущество есть только в мелких группах, где проскальзывание реально выше модельного, "
                 "оно скорее всего недостижимо на практике. Монеты упорядочены по ТЕКУЩЕМУ объёму (смещение выжившего остаётся).")
    return "\n".join(lines)


def portfolio_view(df, data):
    """Те же сделки, но с лимитом одновременных позиций (на практике нельзя держать 50 сразу).
    Сделки по монетам независимы, поэтому пропуск одной не меняет остальные."""
    import heapq

    rank = {s: i for i, s in enumerate(data)}
    d = df.assign(rank_=df["symbol"].map(rank)).sort_values(["entry_ts", "rank_"])
    lines = ["6) ПОРТФЕЛЬ С ЛИМИТОМ ОДНОВРЕМЕННЫХ ПОЗИЦИЙ (при совпадении времени первыми берутся более ликвидные монеты)"]
    for cap in (5, 10, 20):
        heap, acc = [], []
        for row in d.itertuples():
            while heap and heap[0] <= row.entry_ts:
                heapq.heappop(heap)
            if len(heap) < cap:
                heapq.heappush(heap, row.exit_ts)
                acc.append(row.Index)
        sub = df.loc[acc]
        if sub.empty:
            continue
        r = sub["r"].values
        lines.append(
            f"не более {cap}: сделок {len(sub)} из {len(df)}, ср.R {r.mean():+.3f}, ΣR {r.sum():+.1f}, "
            f"макс. просадка {max_dd(sub):.1f}R | при риске 0.25% капитала на сделку ≈ {r.sum() * 0.25:+.0f}% за период, "
            f"просадка ≈ {max_dd(sub) * 0.25:.0f}%"
        )
    lines.append("Проценты: простая сумма без реинвестирования, просадка только по закрытым сделкам (реальная глубже), "
                 "результат тестовый, не прогноз и не гарантия.")
    return "\n".join(lines)


def run_grid(data, p):
    """Соседние параметры: нужно ПЛАТО (прибыльны многие ячейки), а не один пик."""
    chs, stops = (10, 20, 40), (2.0, 3.0, 4.0)
    rows_all, rows_oos = [], []
    pos_oos = 0
    for ch in chs:
        ra, ro = [], []
        for st in stops:
            q = copy.copy(p)
            q.entry_n, q.stop_mult = ch, st
            df, s0, s1 = run_all(data, q)
            if df.empty:
                ra.append("—")
                ro.append("—")
                continue
            sp = s0 + 0.67 * (s1 - s0)
            oo = df[df.entry_ts >= sp]
            ra.append(f"{df['r'].mean():+.2f} ({len(df)})")
            if len(oo):
                ro.append(f"{oo['r'].mean():+.2f} ({len(oo)})")
                pos_oos += oo["r"].mean() > 0
            else:
                ro.append("—")
        rows_all.append(f"вход {ch:>2} дн.: " + " | ".join(ra))
        rows_oos.append(f"вход {ch:>2} дн.: " + " | ".join(ro))
    hdr = "стоп " + " | ".join(f"{s:g} ATR" for s in stops)
    return (
        "8) СЕТКА СОСЕДНИХ ПАРАМЕТРОВ: ср.R (число сделок), выход по каналу и прочее как выше\n"
        f"Весь период [{hdr}]\n" + "\n".join(rows_all) + f"\nТолько OOS [{hdr}]\n" + "\n".join(rows_oos)
        + f"\nПоложительных ячеек на OOS: {pos_oos} из 9. Если прибыльна одна-две ячейки, это подгонка; "
          "параметры не выбирайте по таблице, она нужна только для проверки плато."
    )


# ----------------------------- запуск из командной строки -----------------------------
def main():
    import ccxt

    ap = argparse.ArgumentParser()
    ap.add_argument("--exchange", default="bybit")
    ap.add_argument("--years", type=float, default=2)
    ap.add_argument("--top", type=int, default=30)
    ap.add_argument("--min-volume", type=float, default=50_000_000)
    ap.add_argument("--ch", type=int, default=20, help="канал входа, дней")
    ap.add_argument("--exit", dest="exit_n", type=int, default=10, help="канал выхода, дней")
    ap.add_argument("--stop", type=float, default=3.0, help="стоп в ATR(4ч)")
    ap.add_argument("--ema", type=int, default=100, help="дневная EMA тренда")
    ap.add_argument("--no-shorts", action="store_true")
    ap.add_argument("--fee", type=float, default=0.055, help="комиссия, %% за сторону")
    ap.add_argument("--slip", type=float, default=0.05, help="проскальзывание, %% за сторону")
    ap.add_argument("--fund", type=float, default=0.01, help="фандинг, %% за 8ч")
    ap.add_argument("--grid", action="store_true")
    ap.add_argument("--include-noncrypto", action="store_true")
    a = ap.parse_args()
    p = default_params(a.years, a.top)
    p.entry_n, p.exit_n, p.stop_mult, p.trend_n = a.ch, a.exit_n, a.stop, a.ema
    p.shorts, p.fee, p.slip, p.fund = not a.no_shorts, a.fee / 100, a.slip / 100, a.fund / 100
    ex = getattr(ccxt, a.exchange)({"enableRateLimit": True, "options": {"defaultType": "swap"}})
    symbols = get_universe(ex, a.top, a.min_volume, set() if a.include_noncrypto else None)
    print(f"Загружаю {len(symbols)} пар...")
    data = load_data(ex, symbols, a.years, progress=print)
    for block in run_htf(data, p, grid=a.grid):
        print("\n" + block)


if __name__ == "__main__":
    main()
