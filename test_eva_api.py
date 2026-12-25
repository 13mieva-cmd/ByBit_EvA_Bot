import sys,types,asyncio,importlib.util
from pathlib import Path
from decimal import Decimal as D
# Isolate config, never inspect real credentials or dotenv.
_old_config=sys.modules.get("config")
try:
    sys.modules["config"]=types.SimpleNamespace(SHADOW_ONLY=False,creds_for=lambda mode:("fake","fake"))
    _spec=importlib.util.spec_from_file_location("_isolated_eva_api_test",Path(__file__).with_name("bybit_api.py"))
    _api_module=importlib.util.module_from_spec(_spec)
    _spec.loader.exec_module(_api_module)
finally:
    if _old_config is None:sys.modules.pop("config",None)
    else:sys.modules["config"]=_old_config
import pytest
BybitClient,BybitError=_api_module.BybitClient,_api_module.BybitError
from eva_ownership import verify_fills,position_matches,protective_matches,aggregate_closed

def run(coro):return asyncio.run(coro)
def test_no_live_endpoint():
    with pytest.raises(BybitError):BybitClient("MAINNET")
    api=BybitClient("DEMO")
    api.base="https://api.bybit.com"
    with pytest.raises(BybitError):run(api.request("POST","/v5/order/create",{},True))

def test_cursor_full_and_incomplete():
    api=BybitClient("DEMO")
    calls=[]
    async def request(*args):
        calls.append(dict(args[2]))
        return {"list":[{"orderId":"b" if len(calls)==2 else "a"}],
                "nextPageCursor":"next" if len(calls)==1 else ""}
    api.request=request
    assert len(run(api.pages("/v5/order/realtime",{})))==2
    assert calls[1]["cursor"]=="next"
    async def missing(*args):return {"list":[]}
    api.request=missing
    with pytest.raises(BybitError):run(api.pages("/v5/order/realtime",{}))
    async def loop(*args):return {"list":[],"nextPageCursor":"x"}
    api.request=loop
    with pytest.raises(BybitError):run(api.pages("/v5/order/realtime",{}))

def test_orders_both_filters_and_history_windows():
    api=BybitClient("DEMO")
    calls=[]
    async def pages(path,params,auth=True):
        calls.append((path,params.copy()))
        if path=="/v5/order/realtime":return [{"orderId":params["orderFilter"],"symbol":"XUSDT"}]
        return [{"symbol":"XUSDT","orderId":"x"}]
    api.pages=pages
    assert {x["orderId"] for x in run(api.orders())}=={"Order","StopOrder"}
    assert len(run(api.closed_pnl("XUSDT",start_ms=1,end_ms=7*86400000+5)))==2
    assert calls[-1][1]["startTime"]==calls[-2][1]["endTime"]+1

def test_exact_lookup_and_unknown():
    api=BybitClient("DEMO")
    async def pages(path,params,auth=True):
        return [{"symbol":"YUSDT","orderId":"bad","orderLinkId":"wrong"}]
    api.pages=pages
    with pytest.raises(BybitError):run(api.get_order("XUSDT",link_id="durable"))
    async def empty(*args):return []
    api.pages=empty
    assert run(api.get_order("XUSDT",link_id="durable")) is None

def test_ioc_and_owned_tp_and_close_params():
    api=BybitClient("DEMO")
    api.instruments["XUSDT"]={"step":D(".1"),"tick":D(".01"),"min_qty":D(".1"),"min_notional":D(5)}
    requests=[]
    async def request(*args):requests.append(args);return {"orderId":"x"}
    api.request=request
    run(api.place_entry_ioc("XUSDT","LONG",D("1.0"),D("100.00"),D("99.50"),"eva-a"))
    run(api.place_tp("XUSDT","LONG",D(".3"),D("101.00"),"eva-t1"))
    run(api.close_market("XUSDT","Buy","0.7","eva-exit"))
    p,tp,cl=[r[2] for r in requests]
    assert p["timeInForce"]=="IOC" and p["orderType"]=="Limit" and p["stopLoss"]=="99.5" and "takeProfit" not in p
    assert tp["reduceOnly"] and tp["side"]=="Sell" and tp["timeInForce"]=="GTC"
    assert cl["reduceOnly"] and cl["side"]=="Sell" and cl["orderLinkId"]=="eva-exit"
    with pytest.raises(BybitError):run(api.place_market("XUSDT","LONG",1,95,105,"x"))

def test_post_ratelimit_never_retries():
    api=BybitClient("DEMO")
    calls=[]
    class Response:
        status=200
        async def __aenter__(self):return self
        async def __aexit__(self,*args):pass
        async def text(self):return '{"retCode":10006,"retMsg":"rate"}'
    def request(*args,**kwargs):
        calls.append(args);return Response()
    api.session=types.SimpleNamespace(request=request)
    with pytest.raises(BybitError):run(api.request("POST","/v5/order/create",{},True))
    assert len(calls)==1

def test_margin_read_only_and_leverage_requires_readback():
    api=BybitClient("DEMO")
    calls=[]
    async def request(method,path,params,auth):
        calls.append((method,path))
        return {"marginMode":"ISOLATED_MARGIN"} if method=="GET" else {}
    async def pages(*args):
        return [{"symbol":"XUSDT","positionIdx":0,"size":"0","leverage":"5"}]
    async def orders(*args):return []
    api.request=request;api.pages=pages;api.orders=orders
    with pytest.raises(BybitError):run(api.setup_symbol("XUSDT",10))
    assert calls==[("GET","/v5/account/info"),("POST","/v5/position/set-leverage")]

def test_terminal_partial_fills_late_and_dedup():
    order={"orderId":"a","orderLinkId":"eva-z","symbol":"XUSDT","side":"Buy","positionIdx":0,"orderStatus":"Cancelled","cumExecQty":"2","qty":"5"}
    row={"orderId":"a","orderLinkId":"eva-z","symbol":"XUSDT","side":"Buy","execId":"one","execType":"Trade","execQty":"1","execPrice":"100","execFee":".05","execTime":"1765000000123"}
    assert verify_fills(order,[row],"XUSDT","eva-z","LONG") is None
    row2={**row,"execId":"two","execPrice":"101"}
    got=verify_fills(order,[row,row,row2],"XUSDT","eva-z","LONG")
    assert got["qty"]==2 and got["avg"]==D("100.5") and got["fee"]==D(".1")
    with pytest.raises(ValueError):verify_fills(order,[row,{**row,"execFee":".06"},row2],"XUSDT","eva-z","LONG")
    assert verify_fills({**order,"orderStatus":"PartiallyFilled"},[row],"XUSDT","eva-z","LONG") is None
    active=verify_fills({**order,"orderStatus":"PartiallyFilled","cumExecQty":"1"},[row],"XUSDT","eva-z","LONG",require_terminal=False)
    assert active["qty"]==1 and not active["terminal"] and active["status"]=="PartiallyFilled"

def test_position_and_stop_exact():
    pos={"symbol":"XUSDT","side":"Buy","positionIdx":0,"size":"2","avgPrice":"100.01"}
    assert position_matches(pos,"XUSDT","LONG",2,100,.01)
    assert not position_matches({**pos,"size":"2.1"},"XUSDT","LONG",2,100,.01)
    stop={"symbol":"XUSDT","side":"Sell","positionIdx":0,"orderId":"s","parentOrderLinkId":"a","stopOrderType":"StopLoss","triggerPrice":"99.00","orderStatus":"Untriggered"}
    assert protective_matches(stop,"XUSDT","LONG","a",99)
    assert not protective_matches({**stop,"parentOrderLinkId":"foreign"},"XUSDT","LONG","a",99)

def test_closed_pnl_only_known_ids_no_fake():
    row={"symbol":"XUSDT","orderId":"tp","closedSize":"1","closedPnl":".2","openFee":".01","closeFee":".01","avgExitPrice":"101"}
    stop={**row,"orderId":"sl","closedPnl":"-.7","avgExitPrice":"99"}
    assert aggregate_closed([row],["tp","sl"],2,"XUSDT") is None
    got=aggregate_closed([row,row,stop,{**row,"orderId":"foreign","closedPnl":"99"}],["tp","sl"],2,"XUSDT")
    assert got["pnl"]==D("-.5") and got["qty"]==2 and got["fees"]==D(".04")
    with pytest.raises(ValueError):aggregate_closed([row,{**row,"closedPnl":"5"},stop],["tp","sl"],2,"XUSDT")
