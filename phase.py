"""Trend context evaluated at the 5m signal close, never on a forming candle."""
from decimal import Decimal as D
from transport import require
import micro

def ema(values,n):
    x=sum(values[:n])/n
    for y in values[n:]:
        x+=(y-x)*2/(n+1)
    return x

def directional(rows,n=14):
    tr=pos=neg=adx=D(0)
    for i,(a,b) in enumerate(zip(rows,rows[1:]),1):
        if i>n:
            tr-=tr/n
            pos-=pos/n
            neg-=neg/n
        tr+=max(b[0],a[2])-min(b[1],a[2])
        u=b[0]-a[0]
        d=a[1]-b[1]
        if u>max(d,0):pos+=u
        if d>max(u,0):neg+=d
        if i>=n:
            dx=100*abs(pos-neg)/(pos+neg) if pos+neg else D(0)
            if i<2*n:adx+=dx/n
            else:adx+=(dx-adx)/n
    require(tr>0)
    return adx,100*pos/tr,100*neg/tr

def frame(sym,end,minutes):
    dt=minutes*60000
    cutoff=end//dt*dt
    r=micro.fetch('kline','linear',sym,interval=str(minutes),end=cutoff-1,limit=400)
    raw=r['list']
    require(r['symbol']==sym and 200<=len(raw)<=400)
    rows=[]
    for i,x in enumerate(raw):
        require(int(x[0])==cutoff-(i+1)*dt)
        o,h,l,c,v=map(D,x[1:6])
        require(all(z.is_finite() for z in (o,h,l,c,v)) and 0<l<=min(o,c)<=max(o,c)<=h and v>=0)
        rows.append((h,l,c))
    rows.reverse()
    close=[x[2] for x in rows]
    fast,slow=ema(close,50),ema(close,200)
    adx,plus,minus=directional(rows)
    old,recent=rows[-12:-6],rows[-6:]
    high=lambda b:max(x[0] for x in b)
    low=lambda b:min(x[1] for x in b)
    structure=1 if high(recent)>high(old) and low(recent)>low(old) else (
        -1 if high(recent)<high(old) and low(recent)<low(old) else 0)
    side=1 if fast>slow and plus>minus else -1 if fast<slow and minus>plus else 0
    if adx<20:
        state=0
    elif not side or structure==-side:
        state=None
    else:
        state=side*(2 if adx>25 and structure==side else 1)
    return dict(state=state,adx=round(adx,2),plus=round(plus,2),minus=round(minus,2),
                structure=structure,breakdown=close[-1]<low(rows[-5:-1]) and minus>plus)

def classify(s,name,frames):
    conflicts=sum(x['state'] is None for x in frames)
    if any(x['state'] is None and x.get('adx',0)>25 and
           (x.get('plus',0)-x.get('minus',0))*s<0 for x in frames):
        return 'strong_against',None
    h4,h1,m15=[x['state'] or 0 for x in frames]
    penalty=5*conflicts
    if name=='Pump Reversal SHORT':
        if s==-1 and frames[2]['breakdown'] and m15<=0 and (
                (h4!=2 and h1!=2) or frames[1]['breakdown']):
            return 'reversal',80+penalty
        return 'no_breakdown',None
    if any(s*x<0 for x in (h4,h1,m15)):return 'against',None
    if name=='Impulse Pullback' and (not h1 or not m15):return 'no_trend',None
    if not h1 or not m15:
        return ('range',75+penalty) if name=='Squeeze LONG' and s==1 else ('blocked',None)
    if s*h1==2 and s*m15==2 and s*h4>0:return 'strong',65+penalty
    return 'moderate',70+penalty

def context(sym,end):
    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor(max_workers=3) as pool:
        return list(pool.map(lambda x:frame(sym,end,x),(240,60,15)))

def check(sym,setup,end):
    frames=context(sym,end)
    mode,threshold=classify(setup[0],setup[4],frames)
    data=dict(phase=mode,threshold=threshold,h4=frames[0],h1=frames[1],m15=frames[2])
    if threshold is None:return False,mode,data
    passed,reason,metrics=micro.check(sym,setup,end)
    data.update(metrics)
    if not passed:return False,reason,data
    if data['score']<threshold:return False,'phase_score',data
    return True,'pass',data

def levels(mode):
    a,b,c={'strong':('1','1.5','2.2'),'moderate':('1','1.5','2'),
           'range':('.7','1','1.4'),'reversal':('.7','1','1.5'),
           'legacy':('1','1.5','2')}[mode]
    return D(a),D(b),D(c)

def probe():
    from transport import now,log
    try:
        f=context('BTCUSDT',now()//300000*300000)
        log('phase_ready',states=[x['state'] for x in f])
    except Exception as exc:
        log('phase_unavailable',error=type(exc).__name__)
