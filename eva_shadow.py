"""Paired, public-data-only shadow experiment. Never submits or claims exchange fills."""
import json, math, os, shutil, uuid
from pathlib import Path
from datetime import datetime, timezone

FEE=.00055
SLIP=.0005
MAX_GAP=3
MAX_BYTES=64*1024**2
RESERVE=100*1024**2

class Journal:
    def __init__(self,path,max_bytes=MAX_BYTES,reserve=RESERVE):
        self.path=Path(path);self.max_bytes=max_bytes;self.reserve=reserve;self.failed=False
        self.path.parent.mkdir(parents=True,exist_ok=True)
        self.size=self.path.stat().st_size if self.path.exists() else 0
    def append(self,kind,**data):
        if self.failed:return False
        try:
            raw=(json.dumps(dict(kind=kind,**data),allow_nan=False,separators=(",",":"))+"\n").encode()
            if self.size+len(raw)>self.max_bytes or shutil.disk_usage(self.path.parent).free<self.reserve+len(raw):
                self.failed=True;return False
            with self.path.open("ab") as f:
                f.write(raw);f.flush();os.fsync(f.fileno())
            self.size+=len(raw);return True
        except (OSError,ValueError):
            self.failed=True;return False

def exit_quote(book,k,qty):
    rows=book["b" if k>0 else "a"]
    left=qty;total=0.
    for price,size in rows:
        if not math.isfinite(price) or not math.isfinite(size) or min(price,size)<=0:return None
        q=min(left,size);total+=q*price;left-=q
        if left<=1e-9:return total/qty*(1-k*SLIP)
    return None

class Episode:
    def __init__(self,symbol,side,entry,plan,now,meta):
        self.id=uuid.uuid4().hex;self.symbol=symbol;self.k=1 if side=="LONG" else -1
        self.entry=float(entry);self.qty=float(plan.qty);self.stop=float(plan.stop)
        self.R=abs(self.entry-self.stop);self.targets=list(map(float,plan.targets));self.legs=list(map(float,plan.legs))
        self.be=float(plan.breakeven);self.risk=float(plan.risk);self.born=self.last=now;self.meta=meta
        self.mfe=self.mae=0.;self.high=self.entry;self.last_print=None;self.last_sample=now;self.last_exchange=now;self.last_top=None;self.ofi=0.;self.entry_slip=abs(self.entry-float(meta.get("entry_quote",self.entry)))*self.qty
        self.states={v:dict(left=self.qty,stop=self.stop,leg=0,gross=0.,fees=self.qty*self.entry*FEE,
                            slippage=self.entry_slip,fills=[],done=False) for v in "ABC"}
    def trade(self,ts,px):
        if ts>self.born and (self.last_print is None or ts>=self.last_print[0]):self.last_print=(ts,px)
    def step(self,now,book,exchange_ts):
        if now-self.last>MAX_GAP or now-self.born>310:return "gap"
        if exchange_ts<=self.born or exchange_ts<self.last_exchange or exchange_ts>now+.5 or now-exchange_ts>2:return None
        if not book["b"] or not book["a"] or book["b"][0][0]>=book["a"][0][0]:return None
        self.last=now;self.last_exchange=exchange_ts;k=self.k;e=self.entry
        bid,bq=book["b"][0];ask,aq=book["a"][0]
        if self.last_top:
            pb,pbq,pa,paq=self.last_top
            self.ofi+=(bq if bid>=pb else 0)-(pbq if bid<=pb else 0)-(aq if ask<=pa else 0)+(paq if ask>=pa else 0)
        self.last_top=(bid,bq,ask,aq)
        executable=exit_quote(book,k,self.qty)
        if executable is None:return None
        move=k*(executable-e);self.mfe=max(self.mfe,move);self.mae=min(self.mae,move)
        self.high=max(self.high,executable) if k>0 else min(self.high,executable)
        tape=self.last_print
        fresh=tape is not None and tape[0]<=exchange_ts and 0<=now-tape[0]<=2
        for name,s in self.states.items():
            if s["done"]:continue
            price=exit_quote(book,k,s["left"])
            if price is None:continue
            reason=None;amount=s["left"]
            if k*(price-s["stop"])<=0:reason="stop"
            elif now-self.born>=(300 if s["leg"] else 90):reason="timeout"
            elif name=="A" and fresh and k*(tape[1]-self.targets[0])>=0 and k*(price-self.targets[0])>=0:
                reason="full_tp"
            elif name=="B" and fresh and s["leg"]<3:
                target=self.targets[s["leg"]];q=self.legs[s["leg"]]
                leg_px=exit_quote(book,k,q)
                if leg_px is not None and k*(tape[1]-target)>=0 and k*(leg_px-target)>=0:
                    amount=q;price=leg_px;reason="tp"+str(s["leg"]+1)
            elif name=="C" and fresh and not s["leg"] and k*(tape[1]-self.targets[0])>=0 and k*(price-self.targets[0])>=0:
                # Activate only after target observed through fresh tape and executable depth;
                # no exit at target, subsequent adverse tick triggers the monotone trailing stop.
                s["leg"]=1;s["stop"]=max(s["stop"],self.be) if k>0 else min(s["stop"],self.be)
            if name=="C" and s["leg"] and reason is None:
                trail=self.high-k*self.R
                s["stop"]=max(s["stop"],trail) if k>0 else min(s["stop"],trail)
            if reason:
                gross=k*(price-e)*amount;fee=price*amount*FEE
                s["gross"]+=gross;s["fees"]+=fee;s["slippage"]+=amount*price*SLIP/(1-k*SLIP)
                s["left"]=max(0.,s["left"]-amount)
                s["fills"].append(dict(ts=now,price=price,qty=amount,reason=reason,fee=fee))
                if name=="B" and reason.startswith("tp"):
                    s["leg"]+=1
                    if s["leg"]==1 and gross-fee-e*amount*FEE>0:
                        s["stop"]=max(s["stop"],self.be) if k>0 else min(s["stop"],self.be)
                s["done"]=s["left"]<1e-8
        if all(s["done"] for s in self.states.values()):return "done"
    def result(self):
        return {v:dict(net=s["gross"]-s["fees"],fees=s["fees"],slippage=s["slippage"],entry_slippage=self.entry_slip,exit_slippage=s["slippage"]-self.entry_slip,fills=s["fills"]) for v,s in self.states.items()}

class Shadow:
    def __init__(self,journal,max_open=3):
        self.journal=journal;self.active={};self.max_open=max_open
    def event(self,kind,**data):
        return self.journal.append(kind,**data)
    def start(self,sym,side,entry,plan,now,meta):
        if self.journal.failed or sym in self.active or len(self.active)>=self.max_open:return False
        ep=Episode(sym,side,entry,plan,now,meta)
        if not self.event("start",id=ep.id,symbol=sym,side=side,ts=now,entry=ep.entry,qty=ep.qty,stop=ep.stop,risk=ep.risk,targets=ep.targets,legs=ep.legs,meta=meta,source="public_model"):
            return False
        self.active[sym]=ep;return True
    def censor(self,sym,reason,now):
        ep=self.active.pop(sym,None)
        if ep:self.event("censored",id=ep.id,ts=now,reason=reason)
    def trade(self,sym,ts,px):
        if sym in self.active:self.active[sym].trade(ts,px)
    def book(self,sym,now,book,exchange_ts,features):
        ep=self.active.get(sym)
        if not ep:return
        result=ep.step(now,book,exchange_ts)
        if result=="gap":self.censor(sym,"market_data_gap",now);return
        if now-ep.last_sample>=1:
            ep.last_sample=now
            if not self.event("snapshot",id=ep.id,ts=now,exchange_ts=exchange_ts,bid=book["b"][:5],ask=book["a"][:5],print=ep.last_print,features=dict(features,ofi_top_since_snapshot=ep.ofi)):
                self.active.clear();return
            ep.ofi=0.
        if result=="done":
            self.event("outcome",id=ep.id,ts=now,source="public_model",mfe=ep.mfe,mae=ep.mae,mfe_R=ep.mfe/ep.R,mae_R=ep.mae/ep.R,variants=ep.result())
            self.active.pop(sym,None)
    def sweep(self,now):
        for sym,ep in list(self.active.items()):
            if now-ep.last>MAX_GAP:self.censor(sym,"market_data_gap",now)
