"""Public Bybit data only. No private credentials."""
from collections import deque
from threading import Lock,Thread
from decimal import Decimal as D
import json,time
from transport import now,request,require,log,urlencode

events=deque(maxlen=20000)
lock=Lock()
wanted=()
running=False
online=False

def absorb(packet):
    for x in packet.get('data',[]):
        if packet['topic']!='allLiquidation.'+x['s']:continue
        # Bybit S is the liquidated position side.
        if x['S'] not in ('Buy','Sell'):continue
        value=D(x['p'])*D(x['v'])
        if value.is_finite() and value>0:
            with lock:events.append((int(x['T']),x['s'],x['S'],value))

def stream():
    global online
    from websockets.sync.client import connect
    delay=2
    while True:
        try:
            names=wanted
            with connect('wss://stream.bybit.com/v5/public/linear',open_timeout=6,close_timeout=2,ping_interval=15) as ws:
                ws.send(json.dumps(dict(op='subscribe',args=['allLiquidation.'+n for n in names])))
                beat=time.monotonic()
                while names==wanted:
                    if time.monotonic()-beat>=15:
                        ws.send('{"op":"ping"}')
                        beat=time.monotonic()
                    try:p=json.loads(ws.recv(timeout=2))
                    except TimeoutError:continue
                    if p.get('op')=='subscribe':
                        require(p['success'] is True)
                        online=True
                        delay=2
                        log('liquidations_ready',symbols=len(names))
                    if p.get('topic','').startswith('allLiquidation.'):absorb(p)
        except Exception as exc:
            online=False
            log('liquidations_gap',error=type(exc).__name__)
            time.sleep(delay)
            delay=min(60,delay*2)
        finally:online=False

def subscribe(names):
    global wanted,running
    wanted=tuple(sorted(names))
    if not running:
        Thread(target=stream,daemon=True).start()
        running=True

def fetch(path,category,sym,**params):
    r=request('api.bybit.com','/v5/market/'+path+'?'+urlencode(dict(category=category,symbol=sym,**params)))
    require(r['retCode']==0 and abs(r['time']-now())<3500)
    return r['result']

def tape(rows,sym,side,t):
    seen=set()
    total=good=D(0)
    fast=slow=0
    for x in rows:
        require(x['symbol']==sym and x['side'] in ('Buy','Sell'))
        age=t-int(x['time'])
        require(age>=-500)
        if age>30000 or x.get('isBlockTrade') or x['execId'] in seen:continue
        seen.add(x['execId'])
        v=D(x['price'])*D(x['size'])
        require(v.is_finite() and v>0)
        if age<=5000:
            fast+=1
            total+=v
            if x['side']==side:good+=v
        else:slow+=1
    require(fast>=3 and total>0)
    # A truncated tape cannot prove acceleration over a 25s baseline.
    complete=len(rows)<1000 or t-min(int(x['time']) for x in rows)>=30000
    return good/total,fast*5/max(1,slow) if complete else 0,total

def book_check(book,sym,s):
    require(book['s']==sym and abs(now()-int(book['ts']))<2500)
    a,b=[[(D(p),D(q)) for p,q in book[k]] for k in ('a','b')]
    require(0<b[0][0]<a[0][0]<=b[0][0]*D('1.0006'))
    depths=[]
    for direction,rows in ((1,a),(-1,b)):
        require(all(p>0 and q>0 for p,q in rows))
        require(all(direction*(j[0]-i[0])>0 for i,j in zip(rows,rows[1:])))
        depths.append(sum(p*q for p,q in rows if abs(p/rows[0][0]-1)<=D('.001')))
    require(min(depths)>=2000)
    opp=a if s==1 else b
    vols=[p*q for p,q in opp]
    return max(vols)>8*sum(vols)/len(vols) and max(vols)>10000

def check(sym,setup,end):
    s,_,_,_,name=setup
    side='Buy' if s==1 else 'Sell'
    ticker,=fetch('tickers','linear',sym)['list']
    require(ticker['symbol']==sym and D(ticker['turnover24h'])>=15000000)
    funding=D(ticker['fundingRate'])
    require(abs(funding)<=D('.0008') and int(ticker['nextFundingTime'])-now()>120000)
    oi=fetch('open-interest','linear',sym,intervalTime='5min',limit=3)
    require(oi['symbol']==sym)
    points={int(x['timestamp']):D(x['openInterest']) for x in oi['list']}
    latest=max(points)
    require(latest in (end,end-300000) and points[latest]>0 and points[latest-300000]>0)
    delta=points[latest]/points[latest-300000]-1
    btc=fetch('kline','linear','BTCUSDT',interval='1',limit=2)
    require(btc['symbol']=='BTCUSDT' and 0<=now()-int(btc['list'][1][0])<121000)
    move=D(btc['list'][0][4])/D(btc['list'][1][1])-1
    require(abs(int(btc['list'][0][0])-int(btc['list'][1][0]))==60000)
    if s*move<D('-.0025'):return False,'btc',{}
    spot=fetch('recent-trade','spot',sym,limit=60)['list']
    perp=fetch('recent-trade','linear',sym,limit=1000)['list']
    book=fetch('orderbook','linear',sym,limit=50)
    t=now()
    a,rate,value=tape(perp,sym,side,t)
    b,_,_=tape(spot,sym,side,t)
    wall=book_check(book,sym,s)
    with lock:
        liq=sum(v for ts,n,k,v in events if n==sym and k!=side and 0<=t-ts<=300000)
    metrics=dict(aggression=a,spot=b,tps=round(rate,2),oi_change=delta,funding=funding,
                 liquidated=liq if online else None,wall=wall,checked_ms=t)
    if a<D('.65') or b<D('.5') or value<1000:return False,'tape',metrics
    # OI expansion or forced covering. Missing WS never earns credit.
    points=60+10*(rate>=1.5)+10*(delta>=D('.001'))+10*(online and liq>=1000)+5*(b>=D('.6'))+5*(s*funding<=0)-15*wall
    metrics['score']=points
    return points>=65,'pass' if points>=65 else 'score',metrics

def probe():
    # One read-only integration check, independent of order management.
    try:
        end=now()//300000*300000
        _,reason,_=check('BTCUSDT',(1,None,None,None,'probe'),end)
        log('eva2_public_probe',result=reason)
    except Exception as exc:
        import traceback
        log('eva2_public_probe',result=type(exc).__name__,line=traceback.extract_tb(exc.__traceback__)[-2].lineno)

