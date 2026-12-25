"""Pure deterministic risk planning; prices/rates are positive decimal fractions.
No exchange logic. Call only for bot-owned confirmed fills or pre-entry planning.
"""
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation, ROUND_FLOOR, ROUND_CEILING

D=lambda x: Decimal(str(x))
@dataclass(frozen=True)
class Plan:
    qty: Decimal
    stop: Decimal
    targets: tuple
    legs: tuple
    risk: Decimal
    breakeven: Decimal

def _round(x,step,up):
    return (x/step).to_integral_value(rounding=ROUND_CEILING if up else ROUND_FLOOR)*step
def _dir(side):
    if side.upper() in ("LONG","BUY"):return D(1)
    if side.upper() in ("SHORT","SELL"):return D(-1)
    raise ValueError("invalid side")
def breakeven_price(side,entry,tick_size,*,entry_fee=.00055,exit_fee=.00055,stop_slip=.0005,fee_buffer=.0002):
    k=_dir(side);e,t,a,b,s,buf=map(D,(entry,tick_size,entry_fee,exit_fee,stop_slip,fee_buffer))
    if not all(x.is_finite() for x in (e,t,a,b,s,buf)) or min(e,t)<=0 or min(a,b,s,buf)<0 or max(a,b+buf,s)>=1:raise ValueError("invalid BE")
    # Solve residual leg zero net using conservative exit price after adverse stop slippage.
    return _round(e*(1+k*a)/((1-k*(b+buf))*(1-k*s)),t,k>0)

def plan_trade(side,entry,structural_stop,tick_size,qty_step,min_qty,min_notional,*,
               max_notional=100,risk_budget=1.9,entry_fee=.00055,exit_fee=.00055,
               stop_slip=.0005,fee_buffer=.0002,tp1_net=.05,max_stop_pct=.018,qty=None):
    try:
        k=_dir(side)
        e,raw,t,step,mq,mn,cap,budget,a,b,s,buf,net,maxdist=map(D,(entry,structural_stop,tick_size,qty_step,min_qty,min_notional,max_notional,risk_budget,entry_fee,exit_fee,stop_slip,fee_buffer,tp1_net,max_stop_pct))
        vals=(e,raw,t,step,mq,mn,cap,budget,a,b,s,buf,net,maxdist)
        if not all(x.is_finite() for x in vals) or min(e,raw,t,step,cap,budget,net,maxdist)<=0 or min(mq,mn,a,b,s,buf)<0 or max(a,b+buf,s,maxdist)>=1:return None
        stop=_round(raw,t,k<0)
        R=k*(e-stop)
        if stop<=0 or R<=0 or R/e>maxdist:return None
        stop_fill=stop*(1-k*s)
        per_unit=k*(e-stop_fill)+a*e+(b+buf)*stop_fill
        if per_unit<=0:return None
        limit=_round(min(cap/e,budget/per_unit),step,False)
        if qty is None:q=limit
        else:
            q=D(qty)
            if not q.is_finite() or q!=_round(q,step,False) or q>limit:return None
        q1=_round(q/3,step,False);legs=(q1,q1,q-2*q1)
        if min(legs)<=0 or min(legs)<mq:return None
        # Each residual must satisfy exchange minima at the relevant order price.
        rate=b+buf
        first_price=(e*(1+k*a)+k*net/q1)/(1-k*rate)
        p1=_round(e+k*max(D('.6')*R,k*(first_price-e)),t,k>0)
        p2=_round(e+k*max(D('1.2')*R,k*(p1-e)+t),t,k>0)
        p3=_round(e+k*max(D(2)*R,k*(p2-e)+t),t,k>0)
        tg=(p1,p2,p3)
        if min(tg)<=0 or min(x*min(e,y,stop_fill) for x,y in zip(legs,tg))<mn:return None
        if any(k*(y-x)<=0 for x,y in zip((e,p1,p2),tg)):return None
        if q*per_unit>budget or q*e>cap:return None
        if q1*(k*(p1-e)-a*e-rate*p1)<net:return None
        be=breakeven_price(side,e,t,entry_fee=a,exit_fee=b,stop_slip=s,fee_buffer=buf)
        return Plan(q,stop,tg,legs,q*per_unit,be)
    except (InvalidOperation,ValueError,TypeError,ZeroDivisionError,AttributeError):
        return None

def replan_fill(*args,qty,**kwargs):
    return plan_trade(*args,qty=qty,**kwargs)
