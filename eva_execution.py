"""EVA's post-pullback execution. Only exact durable Demo-owned records may mutate exchange."""
import asyncio,time,uuid,math
from decimal import Decimal,ROUND_FLOOR,ROUND_CEILING
import config as C
from eva_risk import plan_trade,replan_fill
from eva_ownership import verify_fills,position_matches,protective_matches,aggregate_closed,DEAD,number,side_name
from orderbook_tracker import exec_check

D=number
def opposite(side):return "Sell" if side_name(side)=="Buy" else "Buy"
def link(prefix):return "eva-"+prefix+"-"+uuid.uuid4().hex[:22]
def utc_start():return int(time.time()//86400*86400000)
def qtystr(x):return format(D(x),"f")

class Execution:
    def __init__(self,bot):
        self.b=bot;self.api=bot.api
        self.lock=asyncio.Lock();self.ready=False
        self.blockers=[];self.last_report=None
        self.durable=bot.state["execution_pending"]

    def persist(self):
        self.b.save_state()

    def _owner_order(self,row,sym,owner):
        if not owner.get("link"):return False
        links={owner["link"],*(x["link"] for x in owner.get("legs",[])),*(x["link"] for x in owner.get("exits",[]))}
        if row.get("orderLinkId") in links and row.get("symbol")==sym:
            try:return int(row.get("positionIdx",-1))==0
            except (TypeError,ValueError):return False
        return any(protective_matches(row,sym,owner["side"],owner["link"],p)
                   for p in (owner.get("initial_stop"),owner.get("be_requested"),owner.get("sl_price")) if p)

    def _pending_order(self,row,sym,intent):
        if row.get("symbol")!=sym:return False
        try:
            if row.get("orderLinkId")==intent["link"] and int(row.get("positionIdx",-1))==0:
                return row.get("side")==side_name(intent["side"])
        except (TypeError,ValueError):return False
        return protective_matches(row,sym,intent["side"],intent["link"],intent["stop"])

    async def snapshot(self):
        positions,orders,wallet=await asyncio.gather(self.api.positions(),self.api.orders(),self.api.balance())
        pos={}
        for p in positions:
            s=p.get("symbol")
            if not s or s in pos or int(p.get("positionIdx",-1))!=0:raise RuntimeError("unexpected position mode")
            pos[s]=p
        if D(wallet.get("equity_all",0))<=0:raise RuntimeError("wallet unavailable")
        return pos,orders,wallet

    def inspect_external(self,pos,orders):
        for sym,p in pos.items():
            if sym not in self.b.positions and sym not in self.durable:
                self.blockers.append("foreign position "+sym)
        for row in orders:
            sym=row.get("symbol")
            if not (sym in self.b.positions and self._owner_order(row,sym,self.b.positions[sym])
                    or sym in self.durable and self._pending_order(row,sym,self.durable[sym])):
                self.blockers.append("foreign order "+str(sym))
        for sym,owner in self.b.positions.items():
            if not owner.get("link") or not owner.get("entry_order_id"):
                self.blockers.append("legacy ownership requires manual reconciliation "+sym)

    async def daily_risk(self,pos):
        rows=await self.api.closed_pnl(None,start_ms=utc_start(),end_ms=int(time.time()*1000))
        seen={}
        for row in rows:
            oid=row.get("orderId")
            pnl=D(row["closedPnl"])
            if not oid or (oid in seen and seen[oid]!=pnl):raise RuntimeError("ambiguous day PnL")
            seen[oid]=pnl
        actual=sum(seen.values(),D(0))
        unreal=sum((D(p.get("unrealisedPnl") or 0) for p in pos.values()),D(0))
        a=self.b.acct()
        if min(actual,D(a["pnl"])+min(D(a.get("legacy_guard_pnl",0)),D(0)))+unreal<=-D(C.DAILY_LOSS_LIMIT) or a["stops"]>=C.MAX_CONSECUTIVE_STOPS:
            a["kill"],a["reason"]=True,"confirmed day loss / stop streak"
            self.b.state["auto"]=False;self.persist()
            return False
        return not a["kill"]

    def _plan(self,symbol,side,entry,stop,qty=None,fee=None,notional=None):
        i=self.api.instruments[symbol]
        rate=max(D(str(C.FEE_TAKER_PCT/100)),fee or D(0))
        return plan_trade(side,entry,stop,i["tick"],i["step"],i["min_qty"],i["min_notional"],
                max_notional=notional or C.MARGIN_USDT*C.LEVERAGE,risk_budget=C.RISK_BUDGET_USDT,
                entry_fee=rate,exit_fee=C.FEE_TAKER_PCT/100,stop_slip=C.STOP_SLIP_RATE,
                fee_buffer=C.FEE_BUFFER_RATE,tp1_net=C.TP1_NET_FLOOR,max_stop_pct=C.MAX_SL_PCT/100,qty=qty)

    def _quote(self,p,shadow=False):
        b=self.b;now=time.time();s=p.symbol
        f=b.flows.get(s);bk=b.books.get(s)
        if (b.stopping or p.cancel_requested or (not shadow and ((p.auto and not b.state["auto"]) or b.acct()["kill"]))
                or not f or f.since!=p.flow_epoch or not bk or not bk.fresh(now)
                or not b.public_up or now-b.btc_local>2 or b.btc_against(p.side)):
            return None
        status=p.watch.update(f.d4,now)
        if status!="confirmed":return None
        book=bk.lists(10)
        if not exec_check(book,C.MARGIN_USDT*C.LEVERAGE)[0]:return None
        quote=p.watch.entry_quote(now,book["b"][0][0],book["a"][0][0])
        if quote is None:return None
        i=self.api.instruments[s]
        k=D(1) if p.side=="LONG" else D(-1);q=D(quote)
        cap=q*(1+k*D(C.MAX_ENTRY_SLIP_PCT)/100)
        chase=D(p.watch.max_chase)
        cap=min(cap,chase) if k>0 else max(cap,chase)
        limit=(cap/i["tick"]).to_integral_value(rounding=ROUND_FLOOR if k>0 else ROUND_CEILING)*i["tick"]
        if k*(limit-q)<0:return None
        # Require displayed quantity entirely inside fixed IOC boundary, not generic depth.
        stop=D(p.res["sl_price"])
        if (stop>=D(book["b"][0][0]) if k>0 else stop<=D(book["a"][0][0])):return None
        nominal=D(C.MARGIN_USDT)*D(C.LEVERAGE)*limit/max(q,limit)
        plan=self._plan(s,p.side,limit,stop,notional=nominal)
        if plan is None:return None
        depth=sum((D(v) for px,v in (book["a"] if k>0 else book["b"]) if k*(D(px)-limit)<=0),D(0))
        if depth<plan.qty:return None
        return limit,plan

    async def submit_watch(self,p):
        if C.SHADOW_ONLY:return False
        async with self.lock:
            if not self.ready or self.durable or p.symbol in self.b.positions:return False
            first=self._quote(p)
            if first is None:return False
            pos,orders,wallet=await self.snapshot()
            self.blockers=[];self.inspect_external(pos,orders)
            if self.blockers or p.symbol in pos or D(wallet.get("avail",0))<D(C.MARGIN_USDT):
                self.ready=False;return False
            if len(pos)+len(self.b.pending)>C.MAX_OPEN_TRADES or not await self.daily_risk(pos):return False
            await self.api.setup_symbol(p.symbol,C.LEVERAGE)
            generation=self.b.account_generation
            fresh_pos,fresh_orders,fresh_wallet=await self.snapshot()
            self.blockers=[];self.inspect_external(fresh_pos,fresh_orders)
            if self.blockers or p.symbol in fresh_pos or D(fresh_wallet.get("avail",0))<D(C.MARGIN_USDT):
                self.ready=False;return False
            # Final revalidation after network waits. Never chase beyond first planned limit.
            after=self._quote(p)
            if after is None:return False
            original,plan=first;candidate,_=after
            k=1 if p.side=="LONG" else -1
            if candidate!=original:return False  # immutable bound; do not widen even versus a new favorable quote
            # Recheck current quote and displayed depth for unchanged original order.
            q=p.watch.entry_quote(time.time(),*map(lambda x:x[0][0],(self.b.books[p.symbol].lists(10)["b"],self.b.books[p.symbol].lists(10)["a"])))
            if q is None or k*(D(q)-original)>0:return False
            book=self.b.books[p.symbol].lists(10)
            if sum((D(v) for px,v in (book["a"] if k>0 else book["b"]) if k*(D(px)-original)<=0),D(0))<plan.qty:return False
            if time.time()>p.watch.deadline or self.b.stopping or p.cancel_requested or (p.auto and not self.b.state["auto"]):return False
            intent={"symbol":p.symbol,"side":p.side,"link":link("in"),"qty":qtystr(plan.qty),"limit":qtystr(original),
                    "stop":qtystr(plan.stop),"born":time.time(),"auto":p.auto,"res":p.res}
            self.durable[p.symbol]=intent;p.order_id=None;p.qty=float(plan.qty);p.stage="intent"
            self.persist()  # durable identity before any exchange action
            self.ready=False
            final=self._quote(p)
            if (final is None or final[0]!=original or final[1].qty<plan.qty or self.b.account_generation!=generation
                    or time.time()>p.watch.deadline):
                # Proven locally: no submit call happened. Preserve no phantom order.
                self.durable.pop(p.symbol);p.stage="watch";self.persist()
                return False
            try:
                ack=await self.api.place_entry_ioc(p.symbol,p.side,plan.qty,original,plan.stop,intent["link"])
                if ack.get("orderLinkId")==intent["link"] and ack.get("orderId"):
                    intent["order_id"]=ack["orderId"];p.order_id=ack["orderId"];self.persist()
                print("EVA IOC acknowledged",p.symbol,flush=True)
            except Exception as e:
                print("EVA IOC uncertain",p.symbol,type(e).__name__,flush=True)
            return True

    async def _order_fill(self,sym,ref,side,terminal=True):
        row=await self.api.get_order(sym,order_id=ref.get("order_id"),link_id=ref.get("link"),start_ms=int(ref.get("born",time.time()-300)*1000)-1000)
        if not row:return None,None
        if terminal and row.get("orderStatus") not in DEAD:return row,None
        expected=D(row.get("cumExecQty") or 0)
        fills=await self.api.executions(sym,row["orderId"],start_ms=int(ref.get("born",time.time()-300)*1000)-1000) if expected else []
        proof=verify_fills(row,fills,sym,ref.get("link"),side,ref.get("order_id"),require_terminal=terminal)
        if proof and ref.get("qty") and proof["qty"]>D(ref["qty"]):raise RuntimeError("fill exceeds owned intent")
        return row,proof

    async def pending_step(self,sym,intent,pos,orders):
        row,proof=await self._order_fill(sym,intent,intent["side"])
        if not proof:
            # IOC should become terminal on its own. No blind resubmit; retry known order status.
            self.blockers.append("IOC awaiting exact terminal/execution "+sym)
            return
        if proof["qty"]==0:
            if sym in pos or any(self._pending_order(x,sym,intent) for x in orders):
                self.blockers.append("empty IOC but residual exposure "+sym);return
            self.durable.pop(sym);self.b.pending.pop(sym,None);self.b.release_symbol(sym,C.CANCEL_COOLDOWN_SEC);self.persist()
            return
        p=pos.get(sym);q=proof["qty"];avg=proof["avg"];f=proof["fee"]
        i=self.api.instruments.get(sym)
        if i is None or (p and not position_matches(p,sym,intent["side"],q,avg,i["tick"])):
            self.blockers.append("IOC position attribution unresolved "+sym);return
        born=proof["exec_time_ms"]/1000
        if not intent["born"]-.5<=born<=time.time()+.5:
            self.blockers.append("execution timing invalid "+sym);return
        # Exact immutable attached stop; actual fill may make risk/qty infeasible -> verified reduce-only close.
        plan=self._plan(sym,intent["side"],avg,intent["stop"],qty=q,fee=max(D(0),f)/(avg*q))
        invalid=(plan is None or (avg>D(intent["limit"]) if intent["side"]=="LONG" else avg<D(intent["limit"])))
        owner={"symbol":sym,"side":intent["side"],"link":intent["link"],"entry_order_id":proof["order_id"],
               "entry":float(avg),"qty":float(q),"qty_exact":qtystr(q),"entry_exact":qtystr(avg),"entry_fee":qtystr(f),
               "entry_exec_ids":proof["exec_ids"],"opened":born,"initial_stop":intent["stop"],
               "sl_price":float(D(intent["stop"])),"sl_pct":abs(float(avg-D(intent["stop"])))/float(avg)*100,
               "tp_price":float(plan.targets[-1]) if plan else float(avg),"tp_pct":abs(float(plan.targets[-1]-avg))/float(avg)*100 if plan else 0,
               "legs":[{"link":link("tp"),"qty":qtystr(x),"price":qtystr(y),"born":time.time(),"attempted":False} for x,y in zip(plan.legs,plan.targets)] if plan else [],
               "exits":[],"risk_invalid":invalid,"risk":qtystr(plan.risk) if plan else None,
               "be_price":qtystr(plan.breakeven) if plan else None,"be_done":False,"be_tries":0,
               "auto":intent["auto"],"ctx":intent["res"].get("ctx"),"entry_notice_pending":True}
        self.b.positions[sym]=owner;self.durable.pop(sym);self.b.pending.pop(sym,None);self.b.set_phase(sym,"open")
        self.persist()
        print("EVA verified entry",sym,"qty",qtystr(q),"avg",qtystr(avg),"fees",qtystr(f),"risk",owner["risk"],flush=True)

    async def _exit_fills(self,sym,owner):
        total=D(0);ids={};reasons={};tp1=None;unknown=False
        for ix,leg in enumerate(owner.get("legs",[])):
            if not leg.get("attempted"):continue
            row,proof=await self._order_fill(sym,leg,opposite(owner["side"]),terminal=False)
            if proof is None:unknown=True;continue
            leg["verified"]=True
            if proof["qty"]>0:
                total+=proof["qty"];ids[proof["order_id"]]=proof["qty"];reasons[proof["order_id"]]=f"TP{ix+1}"
                if proof["status"]=="Filled" and not leg.get("fill_logged"):
                    leg["fill_logged"]=True
                    print("EVA verified TP",sym,ix+1,"qty",qtystr(proof["qty"]),"fee",qtystr(proof["fee"]),flush=True)
                if ix==0 and proof["status"]=="Filled" and proof["qty"]==D(leg["qty"]):
                    k=D(1) if owner["side"]=="LONG" else D(-1)
                    net=k*(proof["avg"]-D(owner["entry_exact"]))*proof["qty"]-proof["fee"]-D(owner["entry_fee"])*proof["qty"]/D(owner["qty_exact"])
                    if net>=D(C.TP1_NET_FLOOR):
                        tp1=proof["last_exec_time_ms"]/1000
                        if not owner["opened"]-.5<=tp1<=time.time()+.5:raise RuntimeError("TP1 timestamp invalid")
            if proof["status"] in DEAD and proof["qty"]<D(leg["qty"]):
                owner["ladder_failed"]=True
        for ex in owner.get("exits",[]):
            row,proof=await self._order_fill(sym,ex,opposite(owner["side"]))
            if not proof:unknown=True;continue
            ex["terminal"]=True
            if proof["qty"]>0:
                total+=proof["qty"];ids[proof["order_id"]]=proof["qty"];reasons[proof["order_id"]]=ex["reason"]
        return total,ids,reasons,tp1,unknown

    async def request_close(self,sym,owner,p,reason):
        if any(not e.get("terminal") for e in owner.get("exits",[])):return
        ex={"link":link("out"),"qty":qtystr(p["size"]),"born":time.time(),"reason":reason}
        owner.setdefault("exits",[]).append(ex);self.persist()
        print("EVA exit requested",sym,reason,flush=True)
        try:
            ack=await self.api.close_market(sym,p["side"],p["size"],ex["link"])
            if ack.get("orderLinkId")==ex["link"] and ack.get("orderId"):
                ex["order_id"]=ack["orderId"];self.persist()
        except Exception as e:print("EVA close uncertain",sym,type(e).__name__,flush=True)

    async def finish(self,sym,owner,orders,total,ids,reasons,unknown):
        if total<D(owner["qty_exact"]):
            for row in await self.api.history(sym,start_ms=int(owner["opened"]*1000)-1000,end_ms=int(time.time()*1000)):
                if not any(protective_matches(row,sym,owner["side"],owner["link"],p) for p in
                           (owner.get("initial_stop"),owner.get("be_requested"),owner.get("sl_price")) if p):continue
                oid=row["orderId"]
                if oid in ids or D(row.get("cumExecQty") or 0)<=0:continue
                fills=await self.api.executions(sym,oid,start_ms=int(owner["opened"]*1000)-1000)
                proof=verify_fills(row,fills,sym,None,opposite(owner["side"]),oid)
                if proof and proof["qty"]>0:
                    total+=proof["qty"];ids[oid]=proof["qty"];reasons[oid]="exchange_StopLoss"
        if unknown or total!=D(owner["qty_exact"]):
            self.blockers.append("flat but exit attribution unresolved "+sym);return
        residual=[x for x in orders if self._owner_order(x,sym,owner)]
        if residual:
            for row in residual:
                if row.get("orderLinkId") in {x["link"] for x in owner["legs"]} and str(row.get("reduceOnly")).lower() in ("true","1"):
                    try:await self.api.cancel_order(sym,order_id=row["orderId"],link_id=row["orderLinkId"])
                    except Exception as e:print("EVA residual cancel uncertain",sym,type(e).__name__,flush=True)
            self.blockers.append("owned residual orders "+sym);return
        rows=await self.api.closed_pnl(sym,start_ms=int(owner["opened"]*1000)-1000,end_ms=int(time.time()*1000))
        result=aggregate_closed(rows,ids,D(owner["qty_exact"]),sym)
        if result is None:
            self.blockers.append("closed PnL pending "+sym);return
        pnl=float(result["pnl"]);fees=float(result["fees"]) if result["fees"] is not None else None
        a=self.b.acct();a["pnl"]+=pnl;a["stops"]=a["stops"]+1 if pnl<0 else 0
        if a["stops"]>=C.MAX_CONSECUTIVE_STOPS or a["pnl"]+min(a.get("legacy_guard_pnl",0),0)<=-C.DAILY_LOSS_LIMIT:
            a["kill"]=True;a["reason"]="confirmed risk cap";self.b.state["auto"]=False
            for watch in self.b.pending.values():watch.cancel_requested=True
        reason="+".join(sorted(set(reasons.values())))
        self.b.state["trades"].append({"ts":int(time.time()),"symbol":sym,"side":owner["side"],"pnl":pnl,
            "reason":reason,"mode":"DEMO","entry":owner["entry"],"exit":float(result["avg_exit"]),"fees":fees,
            "opened":int(owner["opened"]),"qty":owner["qty"],"ctx":owner.get("ctx"),"auto":owner.get("auto"),"verified":True})
        self.b.positions.pop(sym);self.b.release_symbol(sym,C.TRADE_COOLDOWN_SEC);self.persist()
        print("EVA verified realized",sym,"reason",reason,"net",pnl,"fees",fees,flush=True)
        self.b.queue_notice(f"{sym}: закрыто {reason}; подтвержденный PnL {pnl:+.2f} USDT.")

    async def owner_step(self,sym,owner,pos,orders):
        if not owner.get("link") or not owner.get("entry_order_id"):return
        p=pos.get(sym)
        if any(x.get("symbol")==sym and not self._owner_order(x,sym,owner) for x in orders):
            self.blockers.append("ambiguous order on owned symbol "+sym);return
        total,ids,reasons,tp1,unknown=await self._exit_fills(sym,owner)
        if not p:
            await self.finish(sym,owner,orders,total,ids,reasons,unknown);return
        remaining=D(owner["qty_exact"])-total
        i=self.api.instruments.get(sym)
        if unknown or not i or not position_matches(p,sym,owner["side"],remaining,owner["entry_exact"],i["tick"]):
            self.blockers.append("owned quantity awaiting exact reconciliation "+sym);return
        k=1 if owner["side"]=="LONG" else -1
        current=D(p.get("stopLoss") or 0);desired=D(owner["initial_stop"])
        mark=D(p.get("markPrice") or 0)
        if current<=0 or k*(current-desired)<0:
            if mark<=0 or k*(mark-desired)<=0:
                await self.request_close(sym,owner,p,"missing_or_crossed_stop");return
            try:await self.api.set_stop_loss(sym,desired)
            except Exception as e:
                print("EVA protective stop uncertain",sym,type(e).__name__,flush=True)
                await self.request_close(sym,owner,p,"protective_stop_failed")
            self.blockers.append("protective stop awaiting readback "+sym);return
        if mark<=0 or k*(mark-current)<=0:
            self.blockers.append("exchange stop trigger may be in progress "+sym);return
        if tp1 is not None:owner.setdefault("tp1_at",tp1)
        expired=time.time()-(owner.get("tp1_at") or owner["opened"])>(C.RUNNER_HOLD_SEC if owner.get("tp1_at") else C.MAX_HOLD_SEC)
        if owner.get("risk_invalid") or owner.get("ladder_failed") or expired:
            reason="risk_invalid" if owner.get("risk_invalid") else "ladder_failed" if owner.get("ladder_failed") else "runner_timeout" if owner.get("tp1_at") else "pre_tp1_timeout"
            await self.request_close(sym,owner,p,reason);return
        if any(not x.get("terminal") for x in owner.get("exits",[])):return
        for leg in owner["legs"]:
            if leg.get("attempted"):continue
            if self.b.stopping:return
            leg["attempted"]=True;self.persist()
            try:
                ack=await self.api.place_tp(sym,owner["side"],leg["qty"],leg["price"],leg["link"])
                if ack.get("orderLinkId")==leg["link"] and ack.get("orderId"):
                    leg["order_id"]=ack["orderId"];self.persist()
            except Exception as e:
                print("EVA TP uncertain",sym,type(e).__name__,flush=True);break
        if owner.get("tp1_at") and not owner["be_done"]:
            new=D(owner["be_price"])
            if k*(current-new)>=0:
                owner["be_done"]=True;owner["sl_price"]=float(current)
                print("EVA BE verified",sym,qtystr(current),flush=True)
            elif k*(mark-new)>0:
                owner["be_requested"]=qtystr(new);self.persist()
                try:await self.api.set_stop_loss(sym,new)
                except Exception as e:print("EVA BE request uncertain",sym,type(e).__name__,flush=True)
        if owner.get("entry_notice_pending") and owner["legs"] and all(x.get("verified") for x in owner["legs"]):
            owner["entry_notice_pending"]=False
            self.b.queue_notice(f"{sym} {owner['side']} исполнено {owner['qty']} @ {owner['entry']}; SL подтвержден; 3 TP подтверждены (не гарантированы).")
        self.persist()

    async def reconcile_locked(self):
        self.ready=False;self.blockers=[]
        pos,orders,_=await self.snapshot()
        self.inspect_external(pos,orders)
        for sym,intent in list(self.durable.items()):
            await self.pending_step(sym,intent,pos,orders)
        for sym,owner in list(self.b.positions.items()):
            await self.owner_step(sym,owner,pos,orders)
        self.inspect_external(pos,orders)
        self.ready=not self.blockers and not self.durable and not self.b.stopping
        counts=(len(pos),len(orders),len(self.b.positions),len(self.durable),tuple(sorted(set(self.blockers))))
        if counts!=self.last_report:
            print("EVA Demo reconcile positions/working/owned/pending",counts,flush=True);self.last_report=counts
        return self.ready

    async def reconcile(self):
        async with self.lock:
            try:return await self.reconcile_locked()
            except Exception as e:
                self.ready=False
                print("EVA reconcile error",type(e).__name__,flush=True)
                return False
