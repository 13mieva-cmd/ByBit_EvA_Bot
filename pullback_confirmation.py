"""Causal continuation after an actual 40% retrace, no exchange operations.

Inputs: original impulse start/peak and event-time born, with subsequent
exchange-timestamped Flow.d4 tuples (time, price, USDT notional, is_buy).
Only fresh, bounded quotes after a pullback and recross are entry candidates.
"""
import math


def fresh_trade(event_ts, now, previous_ts=None, ttl=2.0):
    return (math.isfinite(event_ts) and math.isfinite(now)
            and -.5<=now-event_ts<=ttl
            and (previous_ts is None or event_ts>=previous_ts))


class PullbackConfirmation:
    """Stateful watch; instantiate once per immutable signal and discard on reconnect."""
    def __init__(self,side,start,peak,born,ttl=45,retrace=.40,max_chase_retrace=.25):
        self.side,self.start,self.peak,self.born=side,float(start),float(peak),float(born)
        self.sign=1 if side=="LONG" else -1
        self.width=(self.peak-self.start)*self.sign
        if (side not in ("LONG","SHORT") or not all(math.isfinite(x) for x in (start,peak,born,ttl))
                or self.width<=0 or start<=0 or peak<=0 or ttl<=0
                or not 0<max_chase_retrace<retrace<1):
            raise ValueError("invalid immutable impulse")
        self.deadline=born+ttl
        self.zone=peak-self.sign*self.width*retrace
        self.max_chase=peak-self.sign*self.width*max_chase_retrace
        self.state="watching"
        self.cursor=None
        self.extreme=None
        self.extreme_t=None
        self.recross=None
        self.touch_t=None
        self.last_price=None
        self.last_ts=None
        self.tape=[]

    def _advance(self,row):
        t,p,n,buy=row
        if not all(math.isfinite(x) for x in (t,p,n)) or p<=0 or n<=0:
            self.state="invalid"
            return
        if self.last_ts is not None and t<self.last_ts:
            self.state="invalid"
            return
        self.last_ts,self.last_price=t,p
        k=self.sign
        if k*(p-self.start)<=0:
            self.state="invalid"
            return
        if self.state=="watching":
            if k*(p-self.zone)<=0:
                self.state="pulled_back"
                self.touch_t=t
                self.extreme,self.extreme_t=p,t
                self.recross=self.zone
                self.tape=[]
            return
        if self.state in ("pulled_back","confirmed"):
            if k*(p-self.extreme)<0:
                self.state="pulled_back"
                self.extreme,self.extreme_t=p,t
                self.tape=[]
                return
            self.tape.append(row)
            self.tape=[r for r in self.tape if r[0]>=t-1.5]
            # Need a genuine bounce, at least three post-extreme directional
            # prints and a return above/below the original zone. Reconfirm
            # after new lows/highs, never buy merely because zone was touched.
            volume=sum(r[2] for r in self.tape)
            winning=[r for r in self.tape if r[3]==(k==1)]
            directional=sum(r[2] for r in winning)
            if (k*(p-self.recross)>0 and t>self.extreme_t and len(winning)>=3
                    and volume>0 and directional/volume>=.60):
                self.state="confirmed"
            elif self.state=="confirmed" and (k*(p-self.recross)<=0
                    or volume<=0 or directional/volume<.60):
                self.state="pulled_back"

    def update(self,trades,now):
        """Process new tuples by identity; a lost cursor fails closed after zone touch.
        Flow's deque must retain the actual tuples (do not reconstruct them).
        """
        if self.state in ("invalid","expired"):
            return self.state
        if now>self.deadline or now<self.born-.5:
            self.state="expired"
            return self.state
        rows=list(trades)
        if self.cursor is None:
            unseen=rows
        else:
            i=next((i for i in range(len(rows)-1,-1,-1) if rows[i] is self.cursor),None)
            if i is None:
                if self.state!="watching":
                    self.state="invalid"
                    return self.state
                unseen=rows
            else:
                unseen=rows[i+1:]
        for row in unseen:
            self.cursor=row
            if row[0]<=self.born:
                continue
            if not fresh_trade(row[0],now,ttl=4.5):
                self.state="invalid"
                break
            self._advance(row)
            if self.state=="invalid":
                break
        return self.state

    def entry_quote(self,now,bid,ask):
        """Executable quote only, not an order. Caller applies IOC/tick and risk checks."""
        if (self.state!="confirmed" or now>self.deadline or self.last_ts is None
                or not fresh_trade(self.last_ts,now,ttl=1.0)
                or not all(math.isfinite(x) for x in (bid,ask)) or not 0<bid<ask):
            return None
        price=ask if self.side=="LONG" else bid
        k=self.sign
        if k*(price-self.zone)<=0 or k*(price-self.max_chase)>0:
            return None
        # Also prevent trading a lagging quote if latest futures print already
        # retraced again or ran past the bounded continuation window.
        if k*(self.last_price-self.zone)<=0 or k*(self.last_price-self.max_chase)>0:
            return None
        fresh=[r for r in self.tape if now-1.5<=r[0]<=now+.5]
        winning=[r for r in fresh if r[3]==(k==1)]
        volume=sum(r[2] for r in fresh)
        if len(winning)<3 or volume<=0 or sum(r[2] for r in winning)/volume<.60:
            return None
        return price
