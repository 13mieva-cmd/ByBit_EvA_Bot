import re
from decimal import localcontext
import hashlib, hmac, http.client, json, os, time
from urllib.parse import urlencode
from decimal import Decimal as D


def log(event,**fields):
    print(json.dumps(dict(event=event,**fields)),flush=True)


def require(ok):
    if not ok:
        raise RuntimeError("unsafe or unknown state")


def request(host, path, data=None, headers=None):
    # One request. No redirects, no automatic retries, no URL logging.
    conn = http.client.HTTPSConnection(host, timeout=6)
    try:
        conn.request("GET" if data is None else "POST", path, data, headers or {})
        response = conn.getresponse()
        if response.status!=200:
            log('transport_status',service='telegram' if host=='api.telegram.org' else 'bybit',status=response.status)
        require(response.status == 200)
        return json.loads(response.read(8000000))
    finally:
        conn.close()


def now():
    return time.time_ns() // 1000000


GuardError = RuntimeError
ENDPOINTS={"position/trading-stop",'position/closed-pnl','position/list','order/realtime','order/history','account/info',
           'account/wallet-balance','order/create','position/set-leverage',
           'market/orderbook','market/instruments-info'}
FIELDS=set('retCode time result list nextPageCursor category symbol side size positionIdx positionStatus leverage stopLoss avgPrice reduceOnly stopOrderType triggerPrice orderLinkId orderStatus cumExecQty marginMode coin borrowAmount totalEquity totalAvailableBalance orderId'.split())
class ProtocolError(RuntimeError):
    pass

def fault(path,stage,field=None,code=None):
    endpoint=path if path in ENDPOINTS else 'unknown'
    name=field if field in FIELDS else 'unknown'
    detail=dict(endpoint=endpoint,stage=stage)
    if field is not None:
        detail['field']=name
    if type(code) is int:
        detail['retCode']=code
    message='demo_check '+' '.join(f'{k}={v}' for k,v in detail.items())
    log('demo_error',message=message,**detail)
    raise ProtocolError(message) from None

def need(obj,key,path,code=0):
    if not isinstance(obj,dict):
        fault(path,'invalid_object',code=code)
    if key not in obj:
        fault(path,'missing_field',key,code)
    if obj[key] is None:
        fault(path,'null_field',key,code)
    return obj[key]

def check_clock(signed_ms,start_ns):
    path='account/info'
    before=time.monotonic_ns()
    if not 0<=before-start_ns<2_000_000_000:
        fault(path,'signed_request_slow',code=0)
    try:
        clock=request('api.bybit.com','/v5/market/time')
        finish=time.monotonic_ns()
        wall=now()
        elapsed=(finish-start_ns)/1_000_000
        rtt=(finish-before)/1_000_000
        require(0<=rtt<750 and 0<=elapsed<2750 and abs(wall-signed_ms-elapsed)<100)
        require(type(clock['retCode']) is int and clock['retCode']==0)
        sec,nano=(clock['result'][k] for k in ('timeSecond','timeNano'))
        require(all(isinstance(x,str) and x.isascii() and x.isdecimal() for x in (sec,nano)))
        server=int(nano)//1_000_000
        require(int(sec)==server//1000 and type(clock['time']) is int
                and abs(clock['time']-server)<100)
        # Bound both ends of the possible clock offset, including network delay.
        require(max(abs(server-wall),abs(server+rtt-wall))<750)
        require(server+rtt-5000<=signed_ms<server+1000)
    except Exception:
        fault(path,'public_clock_unverified',code=0)
    log('clock_guard',message='account/info missing time: public clock verified')


def validate(path,response,*,read_timing=None):
    code=need(response,'retCode',path,None)
    if type(code) is not int:
        fault(path,'invalid_code','retCode')
    if code:
        fault(path,'rejected',code=code)
    result=need(response,'result',path)
    if not isinstance(result,dict):
        fault(path,'invalid_result','result',0)
    if path=='account/info' and 'time' not in response and read_timing is not None:
        need(result,'marginMode',path)
        check_clock(*read_timing)
    else:
        stamp=need(response,'time',path)
        if type(stamp) is not int or abs(stamp-now())>=5000:
            fault(path,'invalid_time','time',0)
    fields={'position/closed-pnl':'symbol orderId closedSize avgEntryPrice avgExitPrice closedPnl updatedTime',
            'position/list':'symbol positionIdx size positionStatus leverage',
            'order/realtime':'symbol side reduceOnly stopOrderType triggerPrice',
            'order/history':'symbol orderLinkId orderStatus cumExecQty',
            'account/wallet-balance':'coin'}
    if path in fields:
        items=need(result,'list',path)
        if type(items) is not list:
            fault(path,'invalid_list','list',0)
        if path!='account/wallet-balance':
            if need(result,'category',path)!='linear':
                fault(path,'wrong_category','category',0)
            token=need(result,'nextPageCursor',path)
            if type(token) is not str or len(token)>4096 or any(not 33<=ord(ch)<=126 for ch in token):
                fault(path,'invalid_cursor','nextPageCursor',0)
        for item in items:
            for key in fields[path].split():
                need(item,key,path)
            if path=='position/list' and item['size'] not in ('0',0):
                for key in ('side','stopLoss','avgPrice'):
                    need(item,key,path)
            if path=='account/wallet-balance':
                if type(item['coin']) is not list:
                    fault(path,'wallet_coin_shape','coin',0)
                for coin in item['coin']:
                    need(coin,'coin',path)
                    need(coin,'borrowAmount',path)
    if path=='account/info':
        need(result,'marginMode',path)
    return result

def api(path,post=False,**params):
    require(path in ENDPOINTS)
    try:
        return _api(path,post,**params)
    except ProtocolError:
        raise
    except KeyError as e:
        fault(path,'configuration',e.args[0])
    except Exception:
        fault(path,'transport_or_decode')

def _api(path, post=False, **params):
    if path in ('market/instruments-info','market/orderbook') and not post:
        # Public, unsigned market data only. No credentials on this route.
        r = request('api.bybit.com','/v5/'+path+'?'+urlencode(params))
        require(r['retCode']==0 and abs(r['time']-now())<5000)
        return r['result']
    key = os.environ['BYBIT_DEMO_API_KEY']
    secret = os.environ['BYBIT_DEMO_API_SECRET']
    payload = json.dumps(params, separators=(',', ':')) if post else urlencode(params)
    start_ns = time.monotonic_ns()
    stamp = str(now())
    sig = hmac.new(secret.encode(), (stamp+key+'5000'+payload).encode(), 'sha256')
    headers = {'X-BAPI-API-KEY':key, 'X-BAPI-SIGN':sig.hexdigest(),
               'X-BAPI-TIMESTAMP':stamp, 'X-BAPI-RECV-WINDOW':'5000',
               'Content-Type':'application/json'}
    result = request('api-demo.bybit.com', '/v5/'+path+('' if post else '?'+payload),
                     payload if post else None, headers)
    timing=(int(stamp),start_ns) if path=="account/info" and post is False else None
    return validate(path,result,read_timing=timing)


PAGED={'position/closed-pnl','position/list','order/realtime','order/history'}
MAX_PAGES=20


def page_walk(path,filters,started):
    params=dict(category='linear',**filters)
    seen=set()
    items=[]
    snapshot={}
    for page in range(1,MAX_PAGES+1):
        result=api(path,**params)
        if not 0<=time.monotonic()-started<15:
            fault(path,'pagination_timeout')
        # api() checks each signed envelope, category, row schema and cursor.
        for item in result['list']:
            sym=item['symbol']
            if (not isinstance(sym,str) or not sym or sym!=filters.get('symbol',sym)
                    or not sym.endswith(filters.get('settleCoin','USDT'))):
                fault(path,'pagination_symbol')
            if path=='position/list':
                idx=item['positionIdx']
                if type(idx) is not int or idx not in (0,1,2):
                    fault(path,'pagination_position')
                identity=(sym,idx)
                keys='side size positionStatus leverage stopLoss takeProfit avgPrice updatedTime'
            else:
                identity=need(item,'orderId',path)
                if type(identity) is not str or not identity.strip():
                    fault(path,'pagination_order')
                if 'orderLinkId' in filters and item.get('orderLinkId')!=filters['orderLinkId']:
                    fault(path,'pagination_filter')
                keys='closedPnl closedSize avgExitPrice symbol orderLinkId orderStatus cumExecQty side reduceOnly stopOrderType triggerPrice qty updatedTime'
            if identity in snapshot:
                fault(path,'pagination_duplicate')
            snapshot[identity]=tuple(item.get(k) for k in keys.split())
            items.append(item)
        token=result['nextPageCursor']
        if token=='':
            return items,snapshot,page
        if token in seen:
            fault(path,'pagination_cycle','nextPageCursor')
        seen.add(token)
        params['cursor']=token
    fault(path,'pagination_limit')


def rows(path, **kw):
    if path not in PAGED:
        result=api(path,category='linear',**kw)
        require(not result.get('nextPageCursor'))
        return result['list']
    require('cursor' not in kw)
    started=time.monotonic()
    try:
        items,state,pages=page_walk(path,kw,started)
        if pages>1:
            items,confirmed,_=page_walk(path,kw,started)
            if state!=confirmed:
                fault(path,'pagination_changed')
            log('pagination',endpoint=path,message='complete stable traversal: '+path)
        return items
    except Exception:
        log('pagination',endpoint=path,message='traversal blocked: '+path)
        raise


def guard(ok,code):
    if not ok:
        message='demo_guard '+code
        log('demo_guard',code=code,message=message)
        raise GuardError(message) from None


def amount(value,code):
    try:
        number=D(value)
    except (TypeError,ValueError,ArithmeticError):
        guard(False,code)
    guard(type(value) in (int,str,D) and number.is_finite(),code)
    return number


def coin_value(row,key):
    raw=row.get(key)
    code='invalid_'+key
    guard(type(raw) is str and re.fullmatch(r'[0-9]{1,18}(?:\.[0-9]{1,18})?',raw),code)
    return amount(raw,code)


def isolated_funds(coins):
    seen=set()
    funds=None
    for row in coins:
        guard(type(row) is dict,'wallet_coin_shape')
        name=row.get('coin')
        guard(type(name) is str and re.fullmatch('[A-Z0-9]{1,40}',name)
              and name not in seen,'asset_identity')
        seen.add(name)
        for key in ('borrowAmount','spotBorrow'):
            guard(coin_value(row,key)==0,'wallet_borrow_present')
        if 'accruedInterest' in row:
            guard(coin_value(row,'accruedInterest')==0,'wallet_interest_present')
        eq,balance,pos,orders,locked,bonus=[coin_value(row,k) for k in (
            'equity','walletBalance','totalPositionIM','totalOrderIM','locked','bonus')]
        if name=='USDT':
            with localcontext() as ctx:
                ctx.prec=48
                funds=eq,balance-pos-orders-locked-bonus
        else:
            guard(pos==orders==locked==0,'other_asset_encumbered')
    guard(funds is not None,'wallet_settlement')
    return funds


def flat_leverage(sym):
    (p,) = rows('position/list',symbol=sym)
    require(p['symbol']==sym and p['positionIdx']==0 and D(p['size'])==0
            and p['positionStatus']=='Normal' and D(p['leverage'])>0)
    return D(p['leverage'])

