from decimal import Decimal as D, ROUND_UP
def tick(x,step,up=False):
    return (x/step).to_integral_value(rounding=ROUND_UP if up else 'ROUND_DOWN')*step

def signal(b):
    # ascending closed OHLCV bars
    o,h,l,c,v=b[-1]
    prev=b[-13:-1]
    hi=max(x[1] for x in prev)
    lo=min(x[2] for x in prev)
    avg=sum(x[4] for x in b[-21:-1])/20
    atr=sum(max(x[1],p[3])-min(x[2],p[3]) for p,x in zip(b[-15:-1],b[-14:]))/14
    if avg<=0 or atr<=0 or h<=l:return
    if hi<lo*D('1.03') and hi<c<hi*D('1.01') and v>=5*avg and c>o and c-l>=(h-l)*D('.7'):
        return 1,l-atr/5,atr,v/avg,"Squeeze LONG"
    if v>=5*avg and hi>b[-13][3]*D('1.05') and hi==max(x[1] for x in prev[-3:]) and c<min(x[2] for x in prev[-2:]) and c<o:
        return -1,max(hi,h)+atr/5,atr,v/avg,"Pump Reversal SHORT"
    if len(b)>=22:
        po,ph,pl,pc,pv=b[-2]
        base=sum(row[4] for row in b[-22:-2])/20
        span=ph-pl
        if base>0 and pv>=5*base and span>0 and abs(pc-po)>=span*D(".65"):
            s=1 if pc>po else -1
            retreat=(ph-c if s==1 else c-pl)/span
            if D(".25")<=retreat<=D(".55") and l>=pl and h<=ph:
                return s,(pl if s==1 else ph)-s*atr/5,atr,pv/base,"Impulse Pullback"

def plan(s,entry,sl,step,price_step):
    limit=tick(entry*(1+s*D('.0005')),price_step,s<0)
    stop=tick(sl,price_step,s<0)
    r=s*(limit-stop)
    if not limit*D('.005')<=r<=limit*D('.03'):return
    qty=tick(D(1000)/limit,step)
    if qty<=0 or qty*r+qty*(limit+stop)*D('.001')>D('20'):return
    return limit,stop,qty

def trail(s,entry,original,current,price,atr,step,be=D(1)):
    risk=s*(entry-original)
    if risk<=0 or s*(price-entry)<risk*be:return current
    target=s*entry+entry*D('.0025')
    if s*(price-entry)>=3*risk:
        target=max(target,s*price-max(atr*D('1.5'),risk/2))
    return s*max(s*current,s*tick(s*target,step,s>0))
