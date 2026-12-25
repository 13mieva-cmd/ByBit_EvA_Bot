from collections import deque
import sys
import types
try:
    import dotenv
except ImportError:
    sys.modules["dotenv"]=types.SimpleNamespace(load_dotenv=lambda:None)
from orderbook_tracker import OrderBook,exec_check
from pullback_confirmation import PullbackConfirmation,fresh_trade

B=[["100","100"]]; A=[["100.03","100"]]

def book(bk,snapshot,now=1000,**kw):
    arg=dict(event_ts=now,update_id=10,seq=20)
    arg.update(kw)
    return bk.apply(snapshot,B,A,now,**arg)

def test_book_requires_snapshot_sequence_and_timestamp():
    bk=OrderBook("X")
    assert not book(bk,False)
    assert not bk.fresh(1000)
    assert not bk.apply(True,B,A,1000)
    assert book(bk,True)
    assert bk.fresh(1001)
    assert not book(bk,False,1001)
    assert bk.upd==1000
    assert book(bk,False,1001,update_id=13,seq=25)
    assert not bk.fresh(1004)
    assert not book(bk,False,1004,event_ts=1000,update_id=14,seq=26)
    assert not bk.ready

def test_book_reject_cross_nan_and_mixed_sequence():
    bk=OrderBook("X");assert book(bk,True)
    assert not bk.apply(False,[["101","10"]],[],1000.1,event_ts=1000.1,update_id=11,seq=21)
    assert not bk.ready and not bk.lists()["b"]
    assert book(bk,True)
    assert not bk.apply(False,[["nan","10"]],[],1000.2,event_ts=1000.2,update_id=11,seq=21)
    assert not bk.ready
    assert book(bk,True)
    assert not book(bk,False,1000.1,update_id=9,seq=21)
    assert not bk.ready

def test_book_reset_removes_events_and_trade_history():
    bk=OrderBook("X");assert book(bk,True)
    assert bk.on_trade(1000,100,2,True,now=1000)
    assert not bk.on_trade(997,100,2,True,now=1000)
    bk.events.append({"kind":"WALL_EROSION","side":"a","t":1000})
    assert bk.recent_event("WALL_EROSION","a",1000)
    bk.reset()
    assert not bk.events and not bk.trades and not bk.ready
    assert not book(bk,False,1000.1,update_id=12,seq=22)

def test_execution_check_rejects_crossed_and_invalid():
    assert not exec_check({"b":[(101,20)],"a":[(100,20)]},10)[0]
    assert not exec_check({"b":[(0,20)],"a":[(100,20)]},10)[0]
    assert not exec_check({"b":[(100,20),(101,20)],"a":[(101,20)]},10)[0]

def add(w,q,t,p,buy,n=10,now=None):
    q.append((t,p,n,buy))
    return w.update(q,t if now is None else now)

def test_long_requires_zone_then_three_directional_prints_and_quote():
    w=PullbackConfirmation("LONG",100,101,1000);q=deque()
    assert add(w,q,1000.1,100.75,True)=="watching"
    assert w.entry_quote(1000.1,100.74,100.75) is None
    assert add(w,q,1000.2,100.59,False)=="pulled_back"
    assert add(w,q,1000.3,100.57,False)=="pulled_back"
    assert add(w,q,1000.4,100.58,True)=="pulled_back"
    assert add(w,q,1000.5,100.61,True)=="pulled_back"
    assert add(w,q,1000.6,100.62,True)=="confirmed"
    assert w.entry_quote(1000.6,100.61,100.62)==100.62
    assert w.entry_quote(1000.6,100.75,100.76) is None
    assert w.entry_quote(1002,100.61,100.62) is None

def test_short_symmetric_and_new_extreme_resets():
    w=PullbackConfirmation("SHORT",101,100,1000);q=deque()
    add(w,q,1000.1,100.4,True)
    add(w,q,1000.2,100.39,False)
    add(w,q,1000.3,100.38,False)
    assert add(w,q,1000.4,100.37,False)=="confirmed"
    assert w.entry_quote(1000.4,100.37,100.38)==100.37
    assert add(w,q,1000.5,100.45,True)=="pulled_back"
    assert w.entry_quote(1000.5,100.37,100.38) is None
    assert add(w,q,1000.6,101.01,True)=="invalid"

def test_confirmation_lost_cursor_deadline_no_old_data():
    w=PullbackConfirmation("LONG",100,101,1000);q=deque()
    add(w,q,1000.1,100.59,False)
    q.clear()
    assert add(w,q,1000.2,100.61,True)=="invalid"
    w=PullbackConfirmation("LONG",100,101,1000)
    assert w.update([],1046)=="expired"
    assert not fresh_trade(999,1002)
    assert not fresh_trade(1000,1000.1,1000.01)
    assert fresh_trade(1000,1000.1,1000)
