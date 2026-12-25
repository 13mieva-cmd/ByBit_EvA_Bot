import sys, math, numpy as np, pandas as pd
from pathlib import Path
from collections import Counter
from eva_risk import plan_trade

def read(path):
    df=pd.read_csv(path,usecols=['timestamp','symbol','side','size','price','trdMatchID'])
    assert not df.trdMatchID.duplicated().any()
    df=df.sort_values('timestamp',kind='stable')
    assert set(df.side.unique())<={'Buy','Sell'} and (df.price>0).all() and (df['size']>0).all()
    return df.timestamp.to_numpy(),df.price.to_numpy(),df['size'].to_numpy(),(df.side=='Buy').to_numpy()
def detect(ts,p,q,buy):
    # Event-time simulation, one causal evaluation per public trade, no same timestamp future prints.
    v=p*q;c=np.r_[0,np.cumsum(v)];bc=np.r_[0,np.cumsum(v*buy)]
    r=np.arange(1,len(ts)+1);l=np.searchsorted(ts,ts-4);b=np.searchsorted(ts,ts-300)
    v4=c[r]-c[l];base=(c[l]-c[b])/74;bs=bc[r]-bc[l]
    warm=(ts-ts[0]>=300)&(r-l>=3)
    day=ts%86400
    funding=np.minimum(day%28800,28800-day%28800)>120
    ok=warm&funding;report=Counter(total_events=len(ts),warm_funding=int(ok.sum()))
    ok&=v4>=60000;report['min_volume']=int(ok.sum())
    ok&=v4>=8*np.maximum(base,1);report['vol_ratio']=int(ok.sum())
    share=np.divide(bs,v4,out=np.full(len(ts),.5),where=v4>0)
    ok&=(share>=.75)|(share<=.25);report['delta']=int(ok.sum())
    output=[]
    for i in np.flatnonzero(ok):
        d=1 if share[i]>=.75 else -1
        prices=p[l[i]:i+1]
        index=int(np.argmin(prices) if d>0 else np.argmax(prices))
        start=prices[index];peak=(prices[index:].max() if d>0 else prices[index:].min())
        move=d*(peak-start)/start
        if not .0045<=move<=.018:continue
        output.append((float(ts[i]),d,float(start),float(peak),float(move),float(p[i]),i))
    report['move']=len(output)
    return output,dict(report)
def btc_filter(sigs,btc):
    out=[];rj=Counter();ts,p=btc
    for sig in sigs:
        now,d,start,peak,move,pr,i=sig
        if now>ts[-1] or now<ts[0]:rj['btc_outside_coverage']+=1;continue
        j=np.searchsorted(ts,now,'right')-1
        if j<0 or now-ts[j]>10:rj['btc_stale']+=1;continue
        a=np.searchsorted(ts,ts[j]-120,'right')-1;b=np.searchsorted(ts,ts[j]-4,'right')-1
        if min(a,b)<0:rj['btc_warmup']+=1;continue
        if d*(p[j]/p[a]-1)<-.0025:rj['btc_guard']+=1;continue
        if move-d*(p[j]/p[b]-1)<.0035:rj['btc_alpha']+=1;continue
        out.append(sig)
    return out,dict(rj)
def simulate(ts,p,q,buy,sigs,mode,ttl,entry_fee,tick,step):
    # Proxy only; market 300 ms after confirmation +0.02% adverse slip;
    # passive maker limit requires a subsequent opposing print one tick through.
    count=Counter();rows=[];next_allowed=-1
    for now,d,start,peak,move,pr,i in sigs:
        if now<next_allowed:continue
        count['signals']+=1
        target=peak-.4*(peak-start);limit=(math.floor(target/tick+1e-8) if d>0 else math.ceil(target/tick-1e-8))*tick
        raw_stop=start*(1-d*.0025) # observable impulse origin + existing structure buffer; no candle ATR/L2.
        i=np.searchsorted(ts,now+.3)
        end=np.searchsorted(ts,now+ttl,'right')
        hit=None;fill=None
        if mode=='passive':
            for j in range(i,end):
                if d*(p[j]-limit)<=-tick+1e-12 and bool(buy[j])!=(d>0):
                    hit=j;fill=limit;break
        else:
            touched=None
            for j in range(i,end):
                if d*(p[j]-raw_stop)<=0:break
                if d*(p[j]-limit)<=0:
                    if touched is None:touched=j
                    continue
                if touched is None or d*(p[j]-limit)<tick-1e-12:continue
                # Fresh post-touch directional notional share >=60%, at least 3 trades
                # within 1.5s. No invented orderbook confirmation.
                a=max(touched,int(np.searchsorted(ts,ts[j]-1.5)))
                if j-a+1<3:continue
                vv=p[a:j+1]*q[a:j+1]
                if (vv*(buy[a:j+1]==(d>0))).sum()<.6*vv.sum():continue
                z=np.searchsorted(ts,ts[j]+.3)
                if z>=end:break
                if d*(p[z]/p[j]-1)>.0012:continue
                hit=z;fill=p[z]*(1+d*.0002);break
        if hit is None:count['not_filled']+=1;next_allowed=now+ttl+300;continue
        plan=plan_trade('LONG' if d>0 else 'SHORT',fill,raw_stop,tick,step,step,5,entry_fee=entry_fee)
        if plan is None:count['risk_or_qty']+=1;next_allowed=now+ttl+300;continue
        stop=float(plan.stop);tg=list(map(float,plan.targets));legs=list(map(float,plan.legs));remaining=float(plan.qty)
        net=0;leg=0;deadline=ts[hit]+90
        for j in range(hit+1,len(ts)):
            px=p[j]
            if ts[j]>deadline or d*(px-stop)<=0:
                ex=px*(1-d*.0005)
                net+=remaining*(d*(ex-fill)-entry_fee*fill-.00055*ex);break
            while leg<3 and d*(px-tg[leg])>=tick-1e-12:
                x=tg[leg];qn=legs[leg];result=qn*(d*(x-fill)-entry_fee*fill-.00055*x)
                net+=result;remaining-=qn;leg+=1
                if leg==1 and result>=.05-1e-8:
                    stop=max(stop,float(plan.breakeven)) if d>0 else min(stop,float(plan.breakeven))
                    deadline=ts[j]+300
            if leg==3:break
        else:count['unresolved']+=1;break
        rows.append((ts[j],net,leg));next_allowed=ts[j]+600
        count['trades']+=1
    return rows,dict(count)
def summary(rows):
    a=np.array([r[1] for r in rows]);curve=np.r_[0,a.cumsum()]
    return dict(n=len(a),pnl=round(float(a.sum()),4),expectancy=round(float(a.mean()),4) if len(a) else None,winrate=round(float((a>0).mean()),4) if len(a) else None,drawdown=round(float((np.maximum.accumulate(curve)-curve).max()),4),tp1=sum(x[2]>0 for x in rows))
if __name__=='__main__':
    from glob import glob
    tape_only='--pre-btc' in sys.argv; partial='--btc-prefix' in sys.argv; allrows={};btc={}
    for f in ([] if tape_only else glob(str(Path(__file__).parent/'BTCUSDT*.csv.gz'))):
        try: ts,p,_,_=read(f); btc[Path(f).stem.split('USDT')[1][:10]]=(ts,p)
        except Exception as e:
            print('BTC full file unavailable',Path(f).name,type(e).__name__,flush=True)
            if partial:
                chunks=[]
                try:
                    for ch in pd.read_csv(f,usecols=['timestamp','price','trdMatchID'],chunksize=100000):
                        chunks.append(ch)
                except Exception as err: print('BTC complete chunks only, truncated gzip:',type(err).__name__,flush=True)
                if chunks:
                    df=pd.concat(chunks,ignore_index=True)
                    assert df.timestamp.is_monotonic_increasing and not df.trdMatchID.duplicated().any() and (df.price>0).all()
                    tt=df.timestamp.to_numpy();pp=df.price.to_numpy()
                    btc[Path(f).stem.split('USDT')[1][:10]]=(tt,pp)
                    print('PARTIAL BTC COVERAGE; checksum incomplete, chronological complete chunks',len(tt),pd.Timestamp(tt[0],unit='s',tz='UTC'),pd.Timestamp(tt[-1],unit='s',tz='UTC'),flush=True)
    for f in (arg for arg in sys.argv[1:] if arg not in ('--pre-btc','--btc-prefix')):
        ts,p,q,buy=read(f);sigs,funnel=detect(ts,p,q,buy)
        date=Path(f).stem.split('USDT')[1][:10]
        print(Path(f).name,'prints',len(ts),'turnover',round(float((p*q).sum()),2),'funnel',funnel,flush=True)
        if tape_only: print('PRE-BTC SENSITIVITY, alpha/funding/24h/L2 omitted',flush=True)
        elif date not in btc:print('BTC unavailable; no full L1 eligibility asserted',flush=True);continue
        else: sigs,rj=btc_filter(sigs,btc[date]);print('BTC eligible',len(sigs),rj,flush=True)
        tick=float(f'{np.diff(np.unique(p)).min():.8g}');step=float(f'{np.diff(np.unique(q)).min():.8g}')
        for mode,fee in [('passive',.0002),('passive',.00055),('confirm',.00055)]:
            for ttl in (10,45):
                key=(mode,fee,ttl);rows,rj=simulate(ts,p,q,buy,sigs,mode,ttl,fee,tick,step);allrows.setdefault(key,[]).extend(rows)
                print(key,summary(rows),rj,flush=True)
    for key,rows in allrows.items():print('TOTAL',key,summary(sorted(rows)),flush=True)
