"""EVA week — private traffic only to Bybit Demo."""
import phase
import micro
import argparse,fcntl,sqlite3,sys,pathlib
from transport import api,rows,request,require,flat_leverage,now,log,isolated_funds,D,os,time,json,urlencode,hashlib
from strategy import signal,plan,trail,tick

BAR=300000
WEEK=7*86400000
MAX=5
def public(path,**params):
    res=request('api.bybit.com','/v5/market/'+path+'?'+urlencode(dict(category='linear',**params)))
    require(res['retCode']==0 and abs(res['time']-now())<4000)
    return res['result']['list']

def dbopen(path):
    db=sqlite3.connect(path)
    db.executescript("""pragma synchronous=FULL;
    create table if not exists state(k text primary key,v text);
    create table if not exists journal(ms integer,event text,data text);
    create table if not exists seen(symbol text,bar integer,primary key(symbol,bar));""")
    return db

def record(db,event,**data):
    db.execute('insert into journal values(?,?,?)',(now(),event,json.dumps(data,default=str)))
    db.commit()
    log(event,**json.loads(json.dumps(data,default=str)))

def save(db,k,v):
    db.execute('insert or replace into state values(?,?)',(k,json.dumps(v,default=str)))
    db.commit()

def get(db,k,default=None):
    r=db.execute('select v from state where k=?',(k,)).fetchone()
    return json.loads(r[0]) if r else default

def capacity(n,equity,free):
    return n<MAX and min(D(1000),equity)>=110*(n+1) and free>=110

def account():
    mode=api('account/info')['marginMode']
    if mode not in ('REGULAR_MARGIN','ISOLATED_MARGIN'):
        log('demo_margin_block',mode=mode if mode in ('REGULAR_MARGIN','PORTFOLIO_MARGIN') else 'unknown')
        raise RuntimeError('margin')
    w,=api('account/wallet-balance',accountType='UNIFIED')['list']
    require(w['accountType']=='UNIFIED')
    eq,free=isolated_funds(w['coin'])
    require(eq.is_finite() and eq>0 and free.is_finite() and free>=0)
    if mode=='REGULAR_MARGIN':
        total=D(w['totalEquity'])
        available=D(w['totalAvailableBalance'])
        usdt,=[x for x in w['coin'] if x['coin']=='USDT']
        usd=D(usdt['usdValue'])
        require(all(z.is_finite() for z in (total,available,usd)) and total>0 and available>=0 and usd>0)
        conversion=max(D(1),usd/eq)
        eq=min(eq,total/conversion)
        free=min(free,eq,available/conversion)
    return eq,free

def positions():
    ps={}
    for p in rows('position/list',settleCoin='USDT',limit=200):
        q=D(p['size'])
        require(q.is_finite() and q>=0)
        if q:
            sym=p['symbol']
            require(sym not in ps and p['positionIdx']==0 and p['positionStatus']=='Normal' and D(p['leverage'])==10 and int(p['autoAddMargin'])==0)
            ps[sym]=p
    return ps

def order(db,sym,t,kind,q,**kw):
    require(not t.get('pending'))
    link='eva'+hashlib.sha256((t['id']+kind).encode()).hexdigest()[:28]
    t['pending']=[link,kind,str(q)]
    save(db,sym,t)
    record(db,'reserved',symbol=sym,kind=kind,link=link,qty=q)
    res=api('order/create',True,category='linear',symbol=sym,positionIdx=0,qty=format(q,'f'),orderLinkId=link,**kw)
    require(res['orderLinkId']==link and res['orderId'])

def confirm(db,sym,t):
    link,kind,q=t['pending']
    h=rows('order/history',symbol=sym,orderLinkId=link)
    if not h:return False
    a,=h
    filled=D(a['cumExecQty'])
    if a['orderStatus'] in ('Cancelled','Rejected','Deactivated') and filled==0:
        if kind=='entry':t['done']=True
        else:t['blocked']=True
    elif a['orderStatus']=='Filled' and filled==D(q):
        require(a['side']==('Buy' if (t['s']==1)==(kind=='entry') else 'Sell'))
        if kind=='entry':
            t['entry']=a['avgPrice']
            t['qty']=q
        else:
            t['qty']=str(D(t['qty'])-filled)
            t[kind]=True
    else:return False
    del t['pending']
    save(db,sym,t)
    record(db,'confirmed',symbol=sym,kind=kind,qty=filled,price=a.get('avgPrice'),status=a['orderStatus'])
    return True

def manage(db,sym,t,p):
    s=t['s']
    e=D(t['entry'])
    qty=D(t['qty'])
    sl=D(p['stopLoss'])
    require(qty>0 and qty==D(p['size']) and p['side']==('Buy' if s==1 else 'Sell')
            and D(p['avgPrice'])==e and sl>0 and s*(sl-D(t['sl']))>=0)
    m=D(p['markPrice'])
    orig=D(t['original'])
    risk=s*(e-orig)
    require(0<risk and m>0 and s*(m-sl)>0)
    be,tp1,tp2=phase.levels(t.get("phase","legacy"))
    # Resolve an uncertain stop write against a fresh position snapshot.
    if 'stop_request' in t:
        requested=D(t['stop_request'])
        if s*(sl-requested)>=0:
            t['sl']=str(sl)
            t.pop('stop_request')
            save(db,sym,t)
            record(db,'stop_recovered',symbol=sym,price=sl)
        elif now()-t['stop_sent']<15000:
            return False
        else:
            # Require a second read before calculating a fresh, tighter stop.
            current,=rows('position/list',symbol=sym)
            require(current['symbol']==sym and current['side']==p['side'] and
                    D(current['size'])==qty and D(current['avgPrice'])==e and D(current['stopLoss'])==sl)
            t['sl']=str(sl)
            t.pop('stop_request')
            save(db,sym,t)
            record(db,'stop_unchanged',symbol=sym)
            return False
    raised=trail(s,e,orig,sl,m,D(t['atr']),D(t['tick']),be)
    if raised!=sl:
        require(s*(m-raised)>0)
        t.update(stop_request=str(raised),stop_sent=now())
        save(db,sym,t)
        api('position/trading-stop',True,category='linear',symbol=sym,positionIdx=0,tpslMode='Full',stopLoss=format(raised,'f'),slTriggerBy='MarkPrice')
        check,=rows('position/list',symbol=sym)
        require(check['symbol']==sym and check['side']==p['side'] and D(check['size'])==qty
                and D(check['avgPrice'])==e and D(check['stopLoss'])==raised)
        t['sl']=str(raised)
        t.pop('stop_request')
        save(db,sym,t)
        record(db,'stop',symbol=sym,price=raised)
        m=D(check['markPrice'])
        require(m>0 and s*(m-raised)>0)
        sl=raised
    if not t.get('notified'):
        t['notified']=True
        save(db,sym,t)
        record(db,'protected',strategy=t.get('strategy','legacy'),symbol=sym,side=s,entry=e,qty=qty,stop=sl,phase=t.get('phase','legacy'),tp1=e+s*risk*tp1,tp2=e+s*risk*tp2)
    if t.get('blocked'):return False
    for key,level in [('tp1',tp1),('tp2',tp2)]:
        if not t.get(key) and s*(m-e)>=risk*level:
            order(db,sym,t,key,D(t['part']),side='Sell' if s==1 else 'Buy',orderType='Market',reduceOnly=True)
            return False
    return True

def reconcile(db,write):
    active={k:json.loads(v) for k,v in db.execute("select k,v from state where k not like '@%'") if not json.loads(v).get('done')}
    safe=True
    for sym,t in active.items():
        if t.get('pending') and write:
            if not confirm(db,sym,t):safe=False
    ps=positions()
    orders=rows('order/realtime',settleCoin='USDT',openOnly=0,limit=50)
    for a in orders:
        p=ps.get(a['symbol'])
        if not (p and a['reduceOnly'] is True and a['stopOrderType']=='StopLoss' and a['side']!=p['side'] and D(a['triggerPrice'])==D(p['stopLoss'])):safe=False
    if set(ps)-set(active):safe=False
    for sym,t in active.items():
        if t.get('pending') or t.get('done'):
            safe=False
            continue
        if sym not in ps:
            if not write:return False
            recent=rows('position/closed-pnl',symbol=sym,limit=100)
            exits=[x for x in recent if int(x['updatedTime'])>=t['start'] and x['side']==('Sell' if t['s']==1 else 'Buy')]
            if sum(D(x['closedSize']) for x in exits)!=D(t['initial']):
                safe=False
                continue
            t['done']=True
            data=dict(strategy=t.get('strategy','legacy'),symbol=sym,side=t['s'],
                      pnl=str(sum(D(x['closedPnl']) for x in exits)),link=t['id'])
            with db:
                db.execute('update state set v=? where k=?',(json.dumps(t,default=str),sym))
                db.execute("insert into journal values(?,'closed',?)",(now(),json.dumps(data)))
            log('closed',**data)
            continue
        if write:
            try:
                if not manage(db,sym,t,ps[sym]):safe=False
            except Exception as exc:
                record(db,'protection_check_failed',symbol=sym,error=type(exc).__name__)
                safe=False
        else:
            p=ps[sym]
            if t.get('stop_request'):return False
            require(D(p['size'])==D(t['qty']) and D(p['stopLoss'])>0 and D(p['avgPrice'])==D(t['entry']) and p['side']==('Buy' if t['s']==1 else 'Sell'))
    if not safe or len(ps)>MAX:
        log('entries_blocked',positions=len(ps))
        return False
    return ps

def risk_room(db,s):
    # Never offset realized losses with profitable trades or a UI reset.
    day=now()//86400000*86400000
    lost=sum(max(D(0),-D(json.loads(x)['pnl'])) for x, in
             db.execute("select data from journal where event='closed' and ms>=?",(day,)))
    active=[json.loads(v) for v, in db.execute("select v from state where k not like '@%'")]
    active=[x for x in active if not x.get('done')]
    return (lost+20*(1+len(active))<=100 and
            20*(1+sum(x['s']==s for x in active))<=60 and
            not any(x.get('pending') or x.get('stop_request') for x in active))

def enter(db,sym,end,setup,checked,mode):
    s,sl,atr,mult,strategy=setup
    info,=public('instruments-info',symbol=sym)
    require(info['symbol']==sym and info['status']=='Trading' and info['contractType']=='LinearPerpetual' and info['settleCoin']=='USDT')
    lev=info['leverageFilter']
    require(D(lev['minLeverage'])<=10<=D(lev['maxLeverage']) and (10-D(lev['minLeverage']))%D(lev['leverageStep'])==0)
    lot=info['lotSizeFilter']
    step=D(lot['qtyStep'])
    px=D(info['priceFilter']['tickSize'])
    ps=reconcile(db,True)
    if ps is False or sym in ps or not capacity(len(ps),*account()):return
    import panel
    if not panel.allowed(db):return
    if not risk_room(db,s):return log('entry_skip',reason='risk_budget')
    if not 0<=now()-checked<5000:return
    if flat_leverage(sym)!=10:
        api('position/set-leverage',True,category='linear',symbol=sym,buyLeverage='10',sellLeverage='10')
        require(flat_leverage(sym)==10)
    book=api('market/orderbook',category='linear',symbol=sym,limit=50)
    ask,bid=D(book['a'][0][0]),D(book['b'][0][0])
    require(book['s']==sym and 0<bid<=ask<=bid*D('1.0006') and abs(now()-int(book['ts']))<2500)
    result=plan(s,ask if s==1 else bid,sl,step,px)
    if not result:return
    limit,stop,q=result
    part=tick(q/4,step)
    require(part>=D(lot['minOrderQty']) and part*min(stop,limit)>=D(lot['minNotionalValue']) and q<=min(D(lot['maxOrderQty']),D(lot['maxMktOrderQty'])))
    require(sum(D(v) for p,v in book['a' if s==1 else 'b'] if s*(limit-D(p))>=0)>=2*q)
    require(0<=now()-end<100000 and now()<get(db,'@until'))
    t=dict(phase=mode,strategy=strategy,id=sym+str(end),s=s,original=stop,sl=stop,initial=q,part=part,tick=px,atr=atr,start=now())
    if not panel.allowed(db) or not risk_room(db,s) or not 0<=now()-checked<5000:return
    order(db,sym,t,'entry',q,side='Buy' if s==1 else 'Sell',orderType='Limit',price=format(limit,'f'),timeInForce='FOK',stopLoss=format(stop,'f'),slTriggerBy='MarkPrice',tpslMode='Full')
    time.sleep(1)
    reconcile(db,True)

def select_coins(tickers):
    eligible={x['symbol']:x for x in tickers if x['symbol'].endswith('USDT') and x.get('fundingRate') and D(x['turnover24h'])>=15000000}
    return sorted(eligible.values(),key=lambda x:(-D(x['turnover24h']),x['symbol']))[:200]

def candles(sym,end):
    for attempt in range(2):
        try:
            return read_bars(sym,end)
        except Exception as exc:
            if attempt or not 0<=now()-end<90000:
                log('candle_unavailable',symbol=sym,error=type(exc).__name__,line=__import__('traceback').extract_tb(exc.__traceback__)[-2].lineno)
                return False,None
            time.sleep(.25)

def read_bars(sym,end):
    raw=public('kline',symbol=sym,interval='5',end=end-1,limit=22)
    require(len(raw)==22 and all(int(v[0])==end-(j+1)*BAR for j,v in enumerate(raw)))
    bars=[list(map(D,v[1:6])) for v in raw[::-1]]
    require(all(0<l<=min(o,c)<=max(o,c)<=h and v>=0 for o,h,l,c,v in bars))
    return True,signal(bars)


def scan(db,end,armed):
    from concurrent.futures import ThreadPoolExecutor
    import panel
    universe=select_coins(public('tickers'))
    require(universe)
    names=[x['symbol'] for x in universe]
    if armed:micro.subscribe(names)
    checked=[]
    last=now()
    try:
        with ThreadPoolExecutor(max_workers=4) as pool:
            for i in range(0,len(universe),4):
                if not 0<=now()-end<100000:break
                if armed and now()-last>8000:
                    with panel.mutex:
                        if reconcile(db,True) is False:armed=False
                    last=now()
                start=time.monotonic()
                batch=universe[i:i+4]
                tasks=[pool.submit(candles,x['symbol'],end) for x in batch]
                for x,task in zip(batch,tasks):
                    sym=x['symbol']
                    valid,setup=task.result()
                    if not valid:
                        log('market_skip',symbol=sym)
                        continue
                    checked.append(sym)
                    if setup and db.execute('insert or ignore into seen values(?,?)',(sym,end)).rowcount:
                        record(db,'signal',strategy=setup[4],symbol=sym,end=end,side=setup[0],stop=setup[1],atr=setup[2],volume=setup[3],oi=x['openInterest'],funding=x['fundingRate'])
                        if armed and 0<=now()-end<100000:
                            try:
                                passed,reason,metrics=phase.check(sym,setup,end)
                            except Exception as exc:
                                passed,reason,metrics=False,'data_'+type(exc).__name__,dict(line=__import__('traceback').extract_tb(exc.__traceback__)[-2].lineno)
                            record(db,'filter',symbol=sym,strategy=setup[4],passed=passed,reason=reason,**metrics)
                            if passed:
                                with panel.mutex:
                                    if panel.allowed(db):enter(db,sym,end,setup,metrics['checked_ms'],metrics['phase'])
                time.sleep(max(0,.4-(time.monotonic()-start)))
    finally:
        skipped=[n for n in names if n not in checked]
        save(db,'@coins',dict(end=end,checked=checked,skipped=skipped))
        record(db,'scan',bar=end,checked=len(checked),total=len(names),symbols=names,skipped=skipped)

def initial_transfer(db,ident):
    # One transition for the original untraded installation only.
    old=get(db,'@key')
    require(isinstance(old,str) and len(old)==64 and old!=ident)
    require(not get(db,'@enabled') and get(db,'@until') is None)
    require(get(db,'@transfer_v1') is None)
    require(not db.execute("select 1 from state where k not like '@%' limit 1").fetchone())
    require(not db.execute("select 1 from journal where event not in ('scan','signal') limit 1").fetchone())
    for _ in range(2):
        require(reconcile(db,False)=={})
        require(capacity(0,*account()))
    with db:
        db.execute("insert into state values('@transfer_v1','true')")
        db.execute("update state set v=? where k='@key' and v=?",(json.dumps(ident),json.dumps(old)))
        require(db.execute('select changes()').fetchone()[0]==1)
        db.executemany('insert or replace into state values(?,?)',[('@enabled','false'),('@ready','false')])
        db.execute("insert into journal values(?,'transfer','{}')",(now(),))
    log('transfer_verified_paused',message='Demo transfer verified flat, paused')

def main():
    for name in ('TELEGRAM_CHAT_ID','TELEGRAM_BOT_TOKEN','BYBIT_DEMO_API_KEY','BYBIT_DEMO_API_SECRET','BOT_PROFILE'):
        os.environ[name]=os.getenv(name,'').strip()
    p=argparse.ArgumentParser()
    p.add_argument('--diagnose',action='store_true')
    p.add_argument('--report',action='store_true')
    p.add_argument('--once',action='store_true')
    args=p.parse_args()
    root=pathlib.Path(os.getenv('EVA_DIR','/data/eva_week' if os.getenv('RAILWAY_SERVICE_ID') else './data'))
    if os.getenv('RAILWAY_SERVICE_ID'):require(os.path.ismount('/data'))
    root.mkdir(exist_ok=True,parents=True)
    if args.report:
        db=sqlite3.connect('file:'+str(root/'eva.db')+'?mode=ro',uri=True)
        print('until_ms',get(db,'@until'))
        for event,n in db.execute('select event,count(*) from journal group by event'):print(event,n)
        for side in (-1,1):
            data=[json.loads(v) for v, in db.execute("select data from journal where event='closed'")]
            pnl=[D(x['pnl']) for x in data if x['side']==side]
            print('side',side,'closed',len(pnl),'pnl',sum(pnl))
        return
    lock=open(root/'eva.lock','a')
    fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
    db=dbopen(root/'eva.db')
    armed=os.getenv('BOT_PROFILE','').upper()=='DEMO' and not args.once
    if armed or args.diagnose:
        require(os.environ.get('BYBIT_DEMO_API_KEY') and os.environ.get('BYBIT_DEMO_API_SECRET'))
        ident=hashlib.sha256(os.environ['BYBIT_DEMO_API_KEY'].encode()).hexdigest()
        if get(db,'@key',ident)!=ident:
            require(not args.diagnose)
            try:
                initial_transfer(db,ident)
            except Exception as exc:
                log('transfer_blocked',error=type(exc).__name__,stack=[(f.name,f.lineno) for f in __import__('traceback').extract_tb(exc.__traceback__)[-4:]])
                armed=False
        if args.diagnose:
            ps=reconcile(db,False)
            require(ps is not False and account()[0]>0)
            log('diagnostic_pass',flat=not ps)
            return
        if armed:save(db,'@key',ident)
    import panel,threading
    if not args.once:
        save(db,'@enabled',False)
        save(db,'@ready',False)
        save(db,"@panel",False)
        if os.getenv('TELEGRAM_BOT_TOKEN') and os.getenv('TELEGRAM_CHAT_ID'):
            threading.Thread(target=panel.poll,args=(root/'eva.db',armed),daemon=True).start()
    if armed:threading.Thread(target=phase.probe,daemon=True).start()
    if armed:threading.Thread(target=micro.probe,daemon=True).start()
    log('start',mode='demo' if armed else 'public')
    last=None
    while True:
        try:
            if armed:
                with panel.mutex:ps=reconcile(db,True)
                if now()//60000!=get(db,'@health_min'):
                    log('eva2_health',positions=len(ps) if ps is not False else -1,enabled=panel.allowed(db),liquidations=micro.online)
                    save(db,'@health_min',now()//60000)
                save(db,'@status',('Сверка блокирует входы' if ps is False else f'Открыто {len(ps)}/5')+time.strftime(' %H:%M UTC',time.gmtime()))
                if ps is False:
                    time.sleep(3)
                    continue
                if not get(db,'@ready'):
                    require((not ps or get(db,"@until")) and account()[0]>0)
                    public('tickers',symbol='BTCUSDT')
                    if not micro.running:
                        initial=[x['symbol'] for x in select_coins(public('tickers'))]
                        if initial:micro.subscribe(initial)
                    if not get(db,'@ready'):
                        log('ready_paused',message='EVA DEMO ready paused')
                        save(db,'@ready',True)
                if get(db,'@until') and now()>=get(db,'@until'):
                    if not ps:
                        if not get(db,'@finished'):
                            save(db,'@finished',True)
                            save(db,'@enabled',False)
                            record(db,'finished')
                    time.sleep(8)
                    continue
            end=now()//BAR*BAR
            if end!=last and 3000<=now()-end<100000:
                last=end
                scan(db,end,armed)
            if args.once:
                lock.close()
                if last is None:log('outside_window')
                return
        except Exception as exc:
            save(db,'@enabled',False)
            save(db,'@ready',False)
            save(db,'@status','Режим маржи не поддерживается' if str(exc)=='margin' else 'Ошибка API или сверки')
            if armed and not args.once:
                end=now()//BAR*BAR
                if end!=last and 3000<=now()-end<100000:
                    last=end
                    try:scan(db,end,False)
                    except Exception:log('public_unavailable')
            log('cycle_blocked',error=type(exc).__name__,stack=[(f.name,f.lineno) for f in __import__('traceback').extract_tb(exc.__traceback__)[-5:]])
            if args.once:raise SystemExit(1)
            time.sleep(10)
        time.sleep(6)

if __name__=='__main__':
    sys.modules['eva']=sys.modules[__name__]
    main()

