"""Actual EVA-treiding.py module and main, with only network/chart collaborators mocked."""
import asyncio,importlib.util,sys,types,time,json
from decimal import Decimal as D
from pathlib import Path
import pytest
# No dotenv access or real chart/network stack in isolated tests.
sys.modules.setdefault("dotenv",types.SimpleNamespace(load_dotenv=lambda:None))
sys.modules.setdefault("chart_builder",types.SimpleNamespace(build_chart=lambda *a:None))
spec=importlib.util.spec_from_file_location("eva_entrypoint",Path(__file__).with_name("EVA-treiding.py"))
eva=importlib.util.module_from_spec(spec);spec.loader.exec_module(eva)
C=eva.config
def run(coro):return asyncio.run(coro)

S="BTCUSDT"
class FakeTG:
    def __init__(self,*args):self.sent=[]
    async def start(self):pass
    async def close(self):pass
    async def set_commands(self):pass
    async def send(self,*args):self.sent.append(args)

class FakeAPI:
    def __init__(self,*args):
        self.key="mock";self.instruments={S:{"tick":D(".01"),"step":D(".01"),"min_qty":D(".01"),"min_notional":D(5),"quote":"USDT","base":"BTC"}}
        self.rows={};self.fills={};self.pos=None;self.calls=[];self.pnl=[];self.mode="DEMO";self.fail_entry=False;self.fail_be=False
    async def start(self):pass
    async def close(self):pass
    async def load_instruments(self):pass
    async def tickers(self):return {"list":[]}
    async def balance(self):return {"equity_all":1000,"avail":900}
    async def positions(self,symbol=None):return [dict(self.pos)] if self.pos else []
    async def orders(self,symbol=None):return [dict(r) for r in self.rows.values() if r["orderStatus"] not in ("Filled","Cancelled","Rejected","Deactivated")]
    async def closed_pnl(self,symbol,**kw):return list(self.pnl)
    async def setup_symbol(self,symbol,leverage):self.calls.append(("setup",symbol,leverage));return True
    async def get_order(self,symbol,order_id=None,link_id=None,**kw):
        return self.rows.get(order_id or link_id)
    async def executions(self,symbol,order_id,**kw):return self.fills.get(order_id,[])
    async def history(self,symbol,**kw):return list(self.rows.values())
    def order(self,symbol,oid,side,qty,status="New",filled="0"):
        return {"symbol":symbol,"orderId":oid,"orderLinkId":oid,"positionIdx":0,"side":side,
                "qty":str(qty),"cumExecQty":str(filled),"orderStatus":status,"reduceOnly":False}
    def fill(self,oid,qty,price,side):
        return {"symbol":S,"orderId":oid,"orderLinkId":oid,"execId":oid+"-f","execType":"Trade",
                "side":side,"execQty":str(qty),"execPrice":str(price),"execFee":str(D(qty)*D(price)*D(".00055")),
                "execTime":str(int(time.time()*1000)),"feeCurrency":"USDT"}
    async def place_entry_ioc(self,symbol,side,qty,limit,sl,link):
        self.calls.append(("entry",symbol,link))
        durable=json.loads(Path(C.STATE_FILE).read_text())["execution_pending"][symbol]
        assert durable["link"]==link
        if self.fail_entry:raise TimeoutError
        filled=D(".9")
        self.rows[link]=self.order(symbol,link,"Buy",qty,"Cancelled",filled)
        self.fills[link]=[self.fill(link,filled,100,"Buy")]
        self.pos={"symbol":symbol,"size":str(filled),"side":"Buy","positionIdx":0,"avgPrice":"100","stopLoss":str(sl),"markPrice":"100.8","unrealisedPnl":"0"}
        self.rows["stop"]={"symbol":symbol,"orderId":"stop","orderLinkId":"server-sl","parentOrderLinkId":link,"positionIdx":0,
            "side":"Sell","stopOrderType":"StopLoss","triggerPrice":str(sl),"orderStatus":"Untriggered","cumExecQty":"0","qty":"0"}
        return {"orderId":link,"orderLinkId":link}
    async def place_tp(self,symbol,side,qty,price,link):
        self.calls.append(("tp",symbol,link))
        self.rows[link]=self.order(symbol,link,"Sell",qty)
        self.rows[link]["reduceOnly"]=True
        self.rows[link]["price"]=str(price)
        return {"orderId":link,"orderLinkId":link}
    async def set_stop_loss(self,symbol,price):
        self.calls.append(("stop",symbol,str(price)))
        if self.fail_be:raise RuntimeError("mock denied")
        self.pos["stopLoss"]=str(price);self.rows["stop"]["triggerPrice"]=str(price)
    async def close_market(self,symbol,side,size,link):
        self.calls.append(("close",symbol,link))
        return {"orderId":link,"orderLinkId":link}
    async def cancel_order(self,symbol,**kw):
        self.calls.append(("cancel",symbol,kw))

def make_bot(monkeypatch,tmp_path):
    monkeypatch.setattr(C,"SHADOW_ONLY",False)
    monkeypatch.setattr(C,"STATE_FILE",str(tmp_path/"state.json"))
    monkeypatch.setattr(eva,"BybitClient",FakeAPI)
    monkeypatch.setattr(eva,"Telegram",FakeTG)
    b=eva.Bot()
    return b

def watch(b):
    now=time.time()
    b.public_up=1;b.btc_local=now;b.btc_against=lambda _:False
    b.flows[S]=types.SimpleNamespace(since=now,d4=[])
    b.books[S]=types.SimpleNamespace(fresh=lambda _:True,lists=lambda _:{"b":[(99.99,100)],"a":[(100.0,100)]})
    b.state["auto"]=True
    p=eva.Pending({"symbol":S,"side":"LONG","price":100,"sl_price":99,"ctx":{}},None,0,True,100)
    p.flow_epoch=now
    p.watch=types.SimpleNamespace(update=lambda *a:"confirmed",entry_quote=lambda *a:100,max_chase=100.04,deadline=now+10)
    b.pending[S]=p
    return p

def test_actual_main_starts_paused_preserves_legacy_no_orders(monkeypatch,tmp_path):
    monkeypatch.setattr(C,"SHADOW_ONLY",False)
    path=tmp_path/"state.json"
    path.write_text(json.dumps({"auto":True,"positions":{},"acct":{},"trades":[{"pnl":-1,"mode":"DEMO"}]}))
    monkeypatch.setattr(C,"STATE_FILE",str(path));monkeypatch.setattr(C,"TG_TOKEN","test")
    monkeypatch.setattr(eva,"BybitClient",FakeAPI);monkeypatch.setattr(eva,"Telegram",FakeTG)
    built=[]
    async def idle(self):await asyncio.sleep(100)
    async def public(self,*args):await asyncio.sleep(100)
    async def finish(self):
        built.append(self)
        assert not self.state["auto"] and self.execution.ready
        assert self.state["trades"][0]["pnl"]==-1 and not self.state["trades"][0]["verified"]
        self.stop()
    for name in ("ticker_loop","tg_loop","private_ws","reconcile_loop"):monkeypatch.setattr(eva.Bot,name,idle)
    monkeypatch.setattr(eva.Bot,"public_ws",public);monkeypatch.setattr(eva.Bot,"notice_loop",finish)
    run(eva.main())
    assert built and not built[0].api.calls

def test_exact_partial_ioc_then_three_tp_and_verified_be(monkeypatch,tmp_path):
    b=make_bot(monkeypatch,tmp_path);run(b.execution.reconcile());assert b.execution.ready
    p=watch(b);assert run(b.execution.submit_watch(p))
    assert S in b.execution.durable and not b.positions
    run(b.execution.reconcile());owner=b.positions[S]
    assert owner["qty_exact"]=="0.9" and not b.execution.durable
    assert len(owner["legs"])==3 and len([x for x in b.api.calls if x[0]=="tp"])==3
    assert not owner["be_done"]
    run(b.execution.reconcile());assert not owner["be_done"]
    first=owner["legs"][0];oid=first["link"]
    b.api.rows[oid].update(orderStatus="Filled",cumExecQty=first["qty"])
    b.api.fills[oid]=[b.api.fill(oid,first["qty"],first["price"],"Sell")]
    b.api.pos["size"]=str(D(owner["qty_exact"])-D(first["qty"]))
    b.api.fail_be=True
    run(b.execution.reconcile());assert not owner["be_done"]
    b.api.fail_be=False
    run(b.execution.reconcile());assert not owner["be_done"]
    run(b.execution.reconcile());assert owner["be_done"]
    assert len([x for x in b.api.calls if x[0]=="tp"])==3

def test_unknown_ioc_persists_blocks_duplicate_after_restart(monkeypatch,tmp_path):
    b=make_bot(monkeypatch,tmp_path);run(b.execution.reconcile())
    p=watch(b);b.api.fail_entry=True
    assert run(b.execution.submit_watch(p))
    n=len(b.api.calls)
    run(b.execution.reconcile());assert not b.execution.ready and S in b.execution.durable
    assert not run(b.execution.submit_watch(p));assert len(b.api.calls)==n
    restarted=eva.Bot()
    assert S in restarted.execution.durable and S in restarted.pending and not restarted.state["auto"]

def test_flat_unattributed_pnl_remains_blocked_no_estimate(monkeypatch,tmp_path):
    b=make_bot(monkeypatch,tmp_path);run(b.execution.reconcile());p=watch(b);run(b.execution.submit_watch(p));run(b.execution.reconcile())
    owner=b.positions[S]
    for leg in owner["legs"]:
        oid=leg["link"];b.api.rows[oid].update(orderStatus="Filled",cumExecQty=leg["qty"])
        b.api.fills[oid]=[b.api.fill(oid,leg["qty"],leg["price"],"Sell")]
    b.api.pos=None;b.api.rows.pop("stop")
    run(b.execution.reconcile());assert S in b.positions and not b.execution.ready and not b.state["trades"]
    b.api.pnl=[{"symbol":S,"orderId":x["link"],"closedSize":x["qty"],"closedPnl":".05","avgExitPrice":x["price"],"openFee":".01","closeFee":".01"} for x in owner["legs"]]
    run(b.execution.reconcile());assert not b.positions
    assert len(b.state["trades"])==1 and b.state["trades"][0]["verified"] and b.state["trades"][0]["pnl"]==pytest.approx(.15)

def test_foreign_position_fails_closed_without_order(monkeypatch,tmp_path):
    b=make_bot(monkeypatch,tmp_path);b.api.pos={"symbol":S,"side":"Buy","positionIdx":0,"size":"1","avgPrice":"100"}
    run(b.execution.reconcile())
    assert not b.execution.ready and not b.api.calls and not b.positions

def test_structural_raw_not_clipped():
    from context_analyzer import calc_levels
    lv=calc_levels("LONG",100,101.8,1.0)
    assert lv["sl_pct"]==3.0 and lv["sl_pct"]>C.MAX_SL_PCT

def test_corrupt_state_never_replaced(monkeypatch,tmp_path):
    path=tmp_path/"state.json";path.write_text("bad")
    monkeypatch.setattr(C,"STATE_FILE",str(path))
    with pytest.raises(Exception):eva.Bot()
    assert path.read_text()=="bad"

def test_fallback_procfile_is_same_eva_and_csv_verification_column():
    import csv,io
    root=Path(__file__).parent
    assert (root/"Procfile").read_text().strip()=="worker: python EVA-treiding.py"
    assert "EVA-treiding.py" in (root/"bot.py").read_text() and "inflow_scanner" not in (root/"bot.py").read_text()
    out=list(csv.reader(io.StringIO(eva.trades_csv([{"pnl":.1,"verified":True}]).decode("utf-8-sig")),delimiter=";"))
    assert len(out[0])==len(out[1]) and out[0][-1]=="verified" and out[1][-1]=="1"
