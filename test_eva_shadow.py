from decimal import Decimal as D
import json, time
from eva_shadow import Journal, Shadow, Episode
from eva_risk import plan_trade
from eva_shadow_report import report
from test_eva_entrypoint import eva, C, FakeAPI,FakeTG,run
import asyncio

def plan(side="LONG"):
    return plan_trade(side,100,99 if side=="LONG" else 101,.01,.01,.01,5)
def book(p):return {"b":[(p,100)],"a":[(p+.01,100)]}
def test_paired_outcomes_and_no_touch_inference(tmp_path):
    j=Journal(tmp_path/"shadow.jsonl",reserve=0)
    sh=Shadow(j)
    p=plan();assert sh.start("X","LONG",100,p,1000,{"phase":"TREND"})
    ep=sh.active["X"]
    # Even marketable book above TP1 without subsequent tape is not a simulated TP.
    sh.book("X",1001,book(101),1001,{})
    assert not ep.states["A"]["done"] and ep.states["B"]["leg"]==0
    sh.trade("X",1001.5,102)
    sh.book("X",1002,book(102),1002,{})
    assert ep.states["A"]["done"] and ep.states["B"]["leg"]==1 and ep.states["C"]["leg"]==1
    sh.book("X",1002.5,book(102.1),1002.5,{})
    sh.book("X",1003,book(102.2),1003,{})
    sh.trade("X",1003.1,100.5)
    sh.book("X",1003.2,book(100.5),1003.2,{})
    r=report(j.path);assert r["paired"]==1 and not r["adequate_sample"]
    assert all(r["groups"]["all"][v]["fees"]>0 for v in "ABC")

def test_short_stop_and_gap_censor(tmp_path):
    j=Journal(tmp_path/"shadow.jsonl",reserve=0);sh=Shadow(j)
    assert sh.start("X","SHORT",100,plan("SHORT"),1000,{})
    sh.book("X",1001,book(101.2),1001,{})
    assert report(j.path)["paired"]==1
    assert all(report(j.path)["groups"]["all"][v]["net"]<0 for v in "ABC")
    sh.start("Y","LONG",100,plan(),1010,{})
    sh.sweep(1014)
    assert report(j.path)["censored"]==1

def test_journal_cap_fail_closed(tmp_path):
    j=Journal(tmp_path/"shadow.jsonl",max_bytes=20,reserve=0);sh=Shadow(j)
    assert not sh.start("X","LONG",100,plan(),1000,{})
    assert j.failed and not sh.active

def test_actual_main_shadow_never_private_or_orders(monkeypatch,tmp_path):
    class PublicOnly(FakeAPI):
        async def positions(self,*a,**kw):raise AssertionError("private")
        async def orders(self,*a,**kw):raise AssertionError("private")
        async def balance(self,*a,**kw):raise AssertionError("private")
    monkeypatch.setattr(C,"STATE_FILE",str(tmp_path/"state.json"))
    monkeypatch.setattr(C,"SHADOW_ONLY",True);monkeypatch.setattr(C,"TG_TOKEN","")
    monkeypatch.setattr(eva,"BybitClient",PublicOnly);monkeypatch.setattr(eva,"Telegram",FakeTG)
    seen=[]
    async def idle(self,*args):await asyncio.sleep(100)
    async def finish(self):
        seen.append(self)
        assert self.shadow and not self.state["auto"] and not self.private_task
        assert "запрещены" in await self.cmd_auto_on()
        assert (await self.place_entry({},False))[0] is False
        self.stop()
    monkeypatch.setattr(eva.Bot,"ticker_loop",finish)
    monkeypatch.setattr(eva.Bot,"public_ws",idle)
    monkeypatch.setattr(eva.Bot,"private_ws",lambda self: (_ for _ in ()).throw(AssertionError("private WS")))
    run(eva.main());assert seen and not seen[0].api.calls

def test_shadow_private_API_rejected(monkeypatch):
    from bybit_api import BybitClient,BybitError
    import pytest
    monkeypatch.setattr(C,"SHADOW_ONLY",True)
    monkeypatch.setattr(C,"creds_for",lambda m:("",""))
    a=BybitClient("DEMO")
    with pytest.raises(BybitError):run(a.request("POST","/v5/order/create",{},False))
    with pytest.raises(BybitError):run(a.request("GET","/v5/position/list",{},True))

def test_actual_shadow_watch_uses_shared_quote_and_no_order(monkeypatch,tmp_path):
    from test_eva_entrypoint import watch, S
    import types
    monkeypatch.setattr(C,"STATE_FILE",str(tmp_path/"state.json"))
    monkeypatch.setattr(C,"SHADOW_ONLY",True)
    monkeypatch.setattr(eva,"BybitClient",FakeAPI);monkeypatch.setattr(eva,"Telegram",FakeTG)
    b=eva.Bot();p=watch(b);b.pending.clear()
    b.state["auto"]=False
    p.res.update(start=99,peak=101,event_ts=time.time(),flow_epoch=p.flow_epoch,delta=.85)
    monkeypatch.setattr(eva,"PullbackConfirmation",lambda *a,**kw:p.watch)
    run(b.shadow_watch(p.res))
    assert S in b.shadow.active and not b.api.calls
    ep=b.shadow.active[S]
    assert ep.risk<=C.RISK_BUDGET_USDT and ep.qty*ep.entry<=100
    assert b.shadow.journal.path.read_text().count('"kind":"start"')==1

def test_no_future_tape_and_restart_incomplete(tmp_path):
    j=Journal(tmp_path/"shadow.jsonl",reserve=0);sh=Shadow(j)
    sh.start("X","LONG",100,plan(),1000,{})
    sh.trade("X",1001.5,102)
    sh.book("X",1002,book(102),1001,{})
    assert not sh.active["X"].states["A"]["done"]
    # Restart does not synthesize a close from old pending records.
    assert report(j.path)["incomplete"]==1
