"""Fail-closed attribution for V5 Demo data; never infer fills from ticker/position alone."""
from decimal import Decimal
DEAD={"Filled","Cancelled","PartiallyFilledCanceled","Rejected","Deactivated"}
D=Decimal

def number(v):
    n=D(str(v))
    if not n.is_finite():
        raise ValueError("nonfinite exchange value")
    return n

def side_name(side):
    if side in ("LONG","Buy"): return "Buy"
    if side in ("SHORT","Sell"): return "Sell"
    raise ValueError("unknown side")

def verify_fills(order,rows,symbol,link_id,side,expected_order_id=None,require_terminal=True):
    """Exact identity and execution sum. Terminal by default; require_terminal=False
    admits known active status with separately returned terminal=False. Return None for incomplete order/fills; invalid/conflicting metadata raises ValueError. Empty terminal fill is
    qty=0, avg=None. link_id may be None ONLY for an independently verified stop orderId."""
    if not order:
        return None
    expected_side=side_name(side)
    oid=order.get("orderId")
    if (not oid or not (link_id or expected_order_id) or order.get("symbol")!=symbol
        or order.get("side")!=expected_side or int(order.get("positionIdx",-1))!=0
        or (link_id and order.get("orderLinkId")!=link_id)
        or (expected_order_id and oid!=expected_order_id)):
        raise ValueError("order attribution mismatch")
    status=order.get("orderStatus")
    is_terminal=status in DEAD
    if not is_terminal and (require_terminal or status not in ("New","PartiallyFilled","Untriggered","Triggered","Active")):
        return None
    expected=number(order["cumExecQty"])
    if expected<0:
        raise ValueError("negative execution quantity")
    if order.get("qty") not in ("",None) and expected>number(order["qty"]):
        # If the server's full position stop type uses qty=0, it cannot prove ownership here.
        if number(order["qty"])!=0 or order.get("stopOrderType")!="StopLoss":
            raise ValueError("execution exceeds order quantity")
    unique={}
    for r in rows:
        eid=r.get("execId")
        if (not eid or r.get("orderId")!=oid or r.get("symbol")!=symbol or r.get("side")!=expected_side
                or (link_id and r.get("orderLinkId") not in (None,"",link_id))
                or r.get("execType")!="Trade"):
            raise ValueError("execution attribution mismatch")
        qty,price,fee=number(r["execQty"]),number(r["execPrice"]),number(r["execFee"])
        ts=int(r["execTime"])
        if qty<=0 or price<=0 or ts<=0:
            raise ValueError("invalid execution values")
        if r.get("feeCurrency") not in (None,"","USDT"):
            raise ValueError("unexpected fee currency")
        value=(qty,price,fee,ts)
        if eid in unique and unique[eid]!=value:
            raise ValueError("conflicting duplicate execId")
        unique[eid]=value
    filled=sum((v[0] for v in unique.values()),D(0))
    if filled>expected:
        raise ValueError("execution quantity exceeds terminal total")
    if filled!=expected:
        return None
    if order.get("orderStatus")=="Filled" and expected==0:
        raise ValueError("Filled without quantity")
    if expected==0:
        return {"qty":D(0),"avg":None,"fee":D(0),"exec_ids":[],"exec_time_ms":None,
                "last_exec_time_ms":None,"order_id":oid,"status":status,"terminal":is_terminal}
    avg=sum((v[0]*v[1] for v in unique.values()),D(0))/filled
    return {"qty":filled,"avg":avg,"fee":sum((v[2] for v in unique.values()),D(0)),
            "exec_ids":sorted(unique),"exec_time_ms":min(v[3] for v in unique.values()),
            "last_exec_time_ms":max(v[3] for v in unique.values()),"order_id":oid,
            "status":status,"terminal":is_terminal}

def position_matches(position,symbol,side,qty,avg_price,tick):
    """Require exact side/index/symbol/remaining qty and tolerance only one price tick."""
    try:
        avg=number(avg_price);step=number(tick)
        q=number(qty)
        return (position.get("symbol")==symbol and position.get("side")==side_name(side)
                and int(position.get("positionIdx",-1))==0 and q>0 and number(position["size"])==q
                and avg>0 and step>0 and abs(number(position["avgPrice"])-avg)<=step)
    except (AttributeError,KeyError,ValueError,TypeError,ArithmeticError):
        return False

def protective_matches(order,symbol,side,parent_link,stop_price):
    """Only attached full stop with exact durable parent, symbol, index, side and trigger."""
    try:
        return (bool(parent_link) and bool(order.get("orderId")) and order.get("symbol")==symbol
                and order.get("parentOrderLinkId")==parent_link and int(order.get("positionIdx",-1))==0
                and order.get("side")!=side_name(side) and order.get("side") in ("Buy","Sell")
                and order.get("stopOrderType")=="StopLoss"
                and order.get("orderStatus") in ("New","Untriggered","Triggered","PartiallyFilled","Active","Filled","Cancelled","PartiallyFilledCanceled")
                and number(order["triggerPrice"])==number(stop_price)>0)
    except (KeyError,ValueError,AttributeError,TypeError,ArithmeticError):
        return False

def aggregate_closed(rows,exit_ids,expected_qty,symbol):
    """Require closed-PnL proof for every independently verified exit order ID and exact qty.
    Ignore unrelated rows, never estimate, never deduct fees again from exchange closedPnl."""
    ids=set(exit_ids)
    if not ids or "" in ids or None in ids:
        raise ValueError("missing exit order IDs")
    expected=number(expected_qty)
    if expected<=0:
        raise ValueError("invalid expected position quantity")
    unique={}
    for row in rows:
        oid=row.get("orderId")
        if oid not in ids: continue
        if row.get("symbol")!=symbol:
            raise ValueError("closed PnL symbol mismatch")
        qty,pnl=number(row["closedSize"]),number(row["closedPnl"])
        # fees individually visible when API supplies them; missing stay None, never zero.
        op=number(row["openFee"]) if row.get("openFee") not in (None,"") else None
        cl=number(row["closeFee"]) if row.get("closeFee") not in (None,"") else None
        price=number(row["avgExitPrice"])
        if qty<=0 or price<=0:
            raise ValueError("invalid closed quantity/price")
        record=(qty,pnl,op,cl,price)
        if oid in unique and record!=unique[oid]:
            raise ValueError("conflicting closed PnL rows")
        unique[oid]=record
    qty=sum((v[0] for v in unique.values()),D(0))
    if qty>expected: raise ValueError("closed PnL exceeds owned quantity")
    if set(unique)!=ids or qty!=expected:
        return None
    open_fee=sum((v[2] for v in unique.values()),D(0)) if all(v[2] is not None for v in unique.values()) else None
    close_fee=sum((v[3] for v in unique.values()),D(0)) if all(v[3] is not None for v in unique.values()) else None
    return {"qty":qty,"pnl":sum((v[1] for v in unique.values()),D(0)),
            "avg_exit":sum((v[0]*v[4] for v in unique.values()),D(0))/qty,
            "open_fee":open_fee,"close_fee":close_fee,
            "fees":open_fee+close_fee if open_fee is not None and close_fee is not None else None}
