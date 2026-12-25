"""Offline paired analysis; no exchange API. Only fully observed paired modeled outcomes."""
import json,sys,statistics
from datetime import datetime,timezone
from collections import defaultdict

def stats(rows,variant):
    vals=[r["variants"][variant]["net"] for _,r in rows]
    pos=sum(x for x in vals if x>0);neg=-sum(x for x in vals if x<0)
    equity=peak=dd=0.
    for x in vals:
        equity+=x;peak=max(peak,equity);dd=max(dd,peak-equity)
    return dict(n=len(vals),net=round(sum(vals),5),expectancy=round(statistics.mean(vals),5) if vals else None,
                pf=round(pos/neg,4) if neg else None,drawdown=round(dd,5),
                fees=round(sum(r["variants"][variant]["fees"] for _,r in rows),5),
                slippage=round(sum(r["variants"][variant]["slippage"] for _,r in rows),5),
                entry_slippage=round(sum(r["variants"][variant].get("entry_slippage",0) for _,r in rows),5),
                exit_slippage=round(sum(r["variants"][variant].get("exit_slippage",0) for _,r in rows),5),
                mean_mfe_R=round(statistics.mean(r.get("mfe_R",0) for _,r in rows),4) if rows else None,
                mean_mae_R=round(statistics.mean(r.get("mae_R",0) for _,r in rows),4) if rows else None)

def report(path):
    starts={};out={};censored=set();rejects=defaultdict(int);bad=0
    with open(path) as f:
        for line in f:
            try:r=json.loads(line)
            except ValueError:bad+=1;continue
            if r["kind"]=="start":starts[r["id"]]=r
            elif r["kind"]=="outcome":out[r["id"]]=r
            elif r["kind"]=="censored":censored.add(r["id"])
            elif r["kind"]=="reject":rejects[r["stage"]+":"+r["reason"]]+=1
    rows=sorted([(starts[k],r) for k,r in out.items() if k in starts and k not in censored and set(r["variants"])==set("ABC") and r.get("source")=="public_model"],key=lambda p:p[1]["ts"])
    # Split by complete UTC days, no selection/tuning based on final holdout.
    day=lambda t:datetime.fromtimestamp(t,timezone.utc).date().isoformat()
    days=sorted(set(day(s["ts"]) for s,r in rows));cut=max(1,int(len(days)*.7))
    hold=set(days[cut:]);groups=defaultdict(list)
    for s,r in rows:
        groups["all"].append((s,r))
        groups["day:"+day(s["ts"])].append((s,r))
        groups["phase:"+str(s["meta"].get("phase"))].append((s,r))
        groups["holdout" if day(s["ts"]) in hold else "development"].append((s,r))
    return dict(source="public_model_NOT_exchange_PnL",starts=len(starts),paired=len(rows),censored=len(censored),
                incomplete=len(set(starts)-set(out)-censored),malformed=bad,rejections=dict(rejects),
                adequate_sample=len(rows)>=100,holdout_days=sorted(hold),
                groups={g:{v:stats(rs,v) for v in "ABC"} for g,rs in groups.items()},
                walk_forward=[{"test_day":d,"train_days":days[:i],"train":{v:stats([(s,r) for s,r in rows if day(s["ts"]) in days[:i]],v) for v in "ABC"},
                               "test":{v:stats(groups["day:"+d],v) for v in "ABC"}} for i,d in enumerate(days) if i>0])

if __name__=="__main__":print(json.dumps(report(sys.argv[1]),indent=2))
