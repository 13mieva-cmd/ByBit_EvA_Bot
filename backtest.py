"""Условный сценарий после сигнала. Исполнение по минутной свече недоказуемо."""
import time
import config


def simulate(side, entry, candles, tp_pct, sl_pct, horizon_min, complete):
    if side not in ("LONG", "SHORT", "Buy", "Sell") or min(entry, tp_pct, sl_pct, horizon_min) <= 0:
        raise ValueError("Неверные параметры сценария")
    d = 1 if side in ("LONG", "Buy") else -1
    tp = entry * (1 + d * tp_pct / 100)
    sl = entry * (1 - d * sl_pct / 100)
    used = candles[:horizon_min]
    for c in used:
        if (c["l"] <= sl if d == 1 else c["h"] >= sl):
            return {"outcome":"SL", "pnl_pct":-sl_pct}
        if (c["h"] >= tp if d == 1 else c["l"] <= tp):
            return {"outcome":"TP", "pnl_pct":tp_pct}
    if not complete or len(used) < horizon_min:
        return {"outcome":"OPEN", "pnl_pct":0.0}
    return {"outcome":"TIMEOUT", "pnl_pct":d*(used[-1]["c"]/entry-1)*100}


async def run_backtest(api, signals, horizon=60):
    if not signals:
        return "Нет записанных сигналов."
    stats = dict(TP=0, SL=0, TIMEOUT=0)
    unclear = missing = fresh = 0
    net = []
    fee = config.FEE_MAKER_PCT + config.FEE_TAKER_PCT
    for s in signals:
        start = (int(s["ts"])//60+1)*60000
        end = start + horizon*60000
        if end > time.time()*1000:
            fresh += 1
            continue
        try:
            rows = await api.klines(s["symbol"], "1", horizon, end-1)
            if [c["t"] for c in rows] != list(range(start,end,60000)):
                raise ValueError
            entry = s["limit"]
            if not rows[0]["l"] <= entry <= rows[0]["h"]:
                unclear += 1
                continue
            # Нельзя засчитать TP до касания входа в той же свече.
            if rows[0]["l"] <= s["tp_price"] <= rows[0]["h"] and not rows[0]["l"] <= s["sl_price"] <= rows[0]["h"]:
                unclear += 1
                continue
            result = simulate(s["side"],entry,rows,abs(s["tp_price"]-entry)*100/entry,
                              abs(s["sl_price"]-entry)*100/entry,horizon,True)
            stats[result["outcome"]] += 1
            net.append(result["pnl_pct"]-fee)
        except Exception:
            missing += 1
    avg = f"{sum(net)/len(net):+.3f}%" if net else "нет данных"
    return (f"Условный сценарий {config.MODE}, {horizon} мин. Сигналов {len(signals)}, учтено {len(net)}.\n"
            f"TP {stats['TP']}, SL {stats['SL']}, по времени {stats['TIMEOUT']}. Среднее {avg} после {fee:g}% комиссии.\n"
            f"Вход/порядок неясен {unclear}, нет данных {missing}, рано {fresh}.\n"
            "Допущение — касание лимита в первой полной минуте. При двух касаниях приоритет SL. "
            "Без точного TTL, очереди, BE, проскальзывания и funding. Это не результат торгов.")
