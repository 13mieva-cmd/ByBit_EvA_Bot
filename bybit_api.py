"""Асинхронный клиент Bybit V5 (REST). Подпись HMAC-SHA256, округление по tickSize / qtyStep."""
import asyncio
import hashlib
import hmac
import json
import logging
import time
from decimal import Decimal, ROUND_DOWN, ROUND_UP, ROUND_HALF_UP
from urllib.parse import urlencode

import aiohttp
from yarl import URL

import config

log = logging.getLogger("bybit")


class BybitError(Exception):
    def __init__(self, code, msg, path=""):
        super().__init__(f"{path}: [{code}] {msg}")
        self.code = code
        self.msg = msg


def _fmt(d: Decimal) -> str:
    return format(d.normalize(), "f")


class BybitClient:
    RECV = "5000"

    def __init__(self, mode: str):
        self.session = None
        self.sem = asyncio.Semaphore(8)
        self.instruments = {}
        self.set_mode(mode)

    def set_mode(self, mode: str):
        if mode != "DEMO":
            raise BybitError(-10, "DEMO only")
        self.mode = "DEMO"
        self.base = "https://api-demo.bybit.com"
        self.key, self.secret = ("","") if config.SHADOW_ONLY else config.creds_for("DEMO")

    async def start(self):
        self.session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=15))

    async def close(self):
        if self.session:
            await self.session.close()

    # ---------- низкий уровень ----------
    def _sign(self, ts: str, payload: str) -> str:
        raw = f"{ts}{self.key}{self.RECV}{payload}"
        return hmac.new(self.secret.encode(), raw.encode(), hashlib.sha256).hexdigest()

    async def request(self, method, path, params=None, auth=False):
        if config.SHADOW_ONLY and (auth or method != "GET"):
            raise BybitError(-12, "shadow public GET only", path)
        if self.mode != "DEMO" or self.base != "https://api-demo.bybit.com":
            raise BybitError(-10, "DEMO only", path)
        if method not in ("GET", "POST") or not path.startswith("/v5/") or "?" in path or "#" in path:
            raise BybitError(-11, "invalid request", path)
        params = {k: v for k, v in (params or {}).items() if v is not None}
        for attempt in range(2 if method=="GET" else 1):
            headers = {}
            url = self.base + path
            data = None
            if method == "GET":
                qs = urlencode(params)
                if qs:
                    url += "?" + qs
                payload = qs
            else:
                payload = json.dumps(params, separators=(",", ":"))
                data = payload
                headers["Content-Type"] = "application/json"
            if auth:
                if not self.key or not self.secret:
                    raise BybitError(-1, "API-ключи не заданы для режима " + self.mode, path)
                ts = str(int(time.time() * 1000))
                headers.update({
                    "X-BAPI-API-KEY": self.key,
                    "X-BAPI-TIMESTAMP": ts,
                    "X-BAPI-RECV-WINDOW": self.RECV,
                    "X-BAPI-SIGN": self._sign(ts, payload),
                })
            async with self.sem:
                async with self.session.request(method, URL(url, encoded=True), data=data, headers=headers, allow_redirects=False) as r:
                    txt = await r.text()
                    status = r.status
            if status != 200:
                raise BybitError(-2, f"HTTP {status}, result unconfirmed", path)
            try:
                js = json.loads(txt)
            except ValueError:
                raise BybitError(-2, f"HTTP {status}, malformed response", path)
            code = js.get("retCode")
            if code == 10006 and method == "GET" and attempt == 0:  # rate limit
                await asyncio.sleep(1.0)
                continue
            if code != 0:
                raise BybitError(code, js.get("retMsg"), path)
            return js.get("result", {})

    async def pages(self, path, params, auth=True):
        query=dict(params)
        seen=set()
        rows=[]
        for _ in range(200):
            result=await self.request("GET",path,query,auth)
            if not isinstance(result,dict) or not isinstance(result.get("list"),list):
                raise BybitError(-12,"missing list; snapshot unavailable",path)
            if not isinstance(result.get("nextPageCursor"),str):
                raise BybitError(-12,"missing cursor; snapshot unavailable",path)
            if any(not isinstance(r,dict) for r in result["list"]):
                raise BybitError(-12,"invalid row; snapshot unavailable",path)
            rows.extend(result["list"])
            cursor=result["nextPageCursor"]
            if not cursor:
                return rows
            if cursor in seen:
                raise BybitError(-12,"pagination loop",path)
            seen.add(cursor)
            query["cursor"]=cursor
        raise BybitError(-12,"pagination limit; incomplete snapshot",path)

    # ---------- рынок ----------
    async def load_instruments(self):
        rows=await self.pages("/v5/market/instruments-info",{"category":"linear","limit":1000},False)
        current={}
        for it in rows:
            if it.get("status")!="Trading" or it.get("contractType")!="LinearPerpetual" or it.get("quoteCoin")!="USDT" or it.get("settleCoin")!="USDT":
                continue
            lf,pf=it["lotSizeFilter"],it["priceFilter"]
            current[it["symbol"]]={"tick":Decimal(pf["tickSize"]),"step":Decimal(lf["qtyStep"]),
                "min_qty":Decimal(lf["minOrderQty"]),"min_notional":Decimal(lf.get("minNotionalValue") or "5"),
                "quote":it["quoteCoin"],"base":it["baseCoin"]}
        self.instruments=current
        log.info("Инструментов загружено: %d",len(current))

    async def tickers(self):
        return await self.request("GET", "/v5/market/tickers", {"category": "linear"})

    async def klines(self, symbol, interval="1", limit=240, end=None):
        res = await self.request("GET", "/v5/market/kline", {
            "category": "linear", "symbol": symbol, "interval": interval, "limit": limit, "end": end})
        rows = res.get("list", [])[::-1]  # Bybit отдаёт от новых к старым
        return [{"t": int(r[0]), "o": float(r[1]), "h": float(r[2]), "l": float(r[3]),
                 "c": float(r[4]), "v": float(r[5]), "turn": float(r[6])} for r in rows]

    async def orderbook(self, symbol, limit=25):
        res = await self.request("GET", "/v5/market/orderbook",
                                 {"category": "linear", "symbol": symbol, "limit": limit})
        return {"b": [(float(p), float(s)) for p, s in res.get("b", [])],
                "a": [(float(p), float(s)) for p, s in res.get("a", [])]}

    # ---------- округление ----------
    def round_price(self, symbol, price, rounding=ROUND_HALF_UP) -> str:
        tick = self.instruments[symbol]["tick"]
        d = (Decimal(str(price)) / tick).to_integral_value(rounding=rounding) * tick
        return _fmt(d)

    def round_qty(self, symbol, qty) -> Decimal:
        step = self.instruments[symbol]["step"]
        return (Decimal(str(qty)) / step).to_integral_value(rounding=ROUND_DOWN) * step

    @staticmethod
    def qty_str(q: Decimal) -> str:
        return _fmt(q)

    # ---------- приватные ----------
    @staticmethod
    def _f(x):
        try:
            return float(x)
        except (TypeError, ValueError):   # Bybit отдаёт "" вместо числа, если поле неприменимо
            return 0.0

    async def balance(self):
        """Баланс USDT и счёта целиком. В режиме изолированной маржи Bybit отдаёт пустой totalAvailableBalance,
        поэтому «доступно» считаем по монете USDT: кошелёк − маржа позиций − маржа ордеров."""
        res = await self.request("GET", "/v5/account/wallet-balance", {"accountType": "UNIFIED"}, True)
        lst = res.get("list") or []
        if not lst:
            raise BybitError(-3, "пустой ответ wallet-balance", "/v5/account/wallet-balance")
        acc, f = lst[0], self._f
        usdt = next((c for c in acc.get("coin", []) if c.get("coin") == "USDT"), {})
        wallet = f(usdt.get("walletBalance"))
        upnl = f(usdt.get("unrealisedPnl"))
        im = f(usdt.get("totalPositionIM")) + f(usdt.get("totalOrderIM"))
        avail = f(acc.get("totalAvailableBalance"))
        calc = False
        if avail <= 0:
            avail = f(usdt.get("availableToWithdraw"))
        if avail <= 0:
            avail, calc = max(0.0, wallet - im), True
        return {"equity_all": f(acc.get("totalEquity")), "wallet": wallet, "upnl": upnl, "avail": avail,
                "margin_used": im, "calc": calc}

    async def equity(self):
        b = await self.balance()
        return b["equity_all"], b["avail"]

    async def ensure_margin_mode(self):
        """Read only. Refuse non-isolated/unknown account mode; never change it."""
        result=await self.request("GET","/v5/account/info",{},True)
        if result.get("marginMode")!="ISOLATED_MARGIN":
            raise BybitError(-13,"expected ISOLATED_MARGIN; account setting unchanged")
        return True

    async def setup_symbol(self,symbol,leverage):
        """For new entry only. Verify one-way, flat, no order, isolated then leverage readback."""
        await self.ensure_margin_mode()
        params={"category":"linear","symbol":symbol,"limit":200}
        pre,orders=await asyncio.gather(self.pages("/v5/position/list",params),self.orders(symbol))
        try:
            ok=(bool(pre) and len(pre)==1 and pre[0]["symbol"]==symbol and
                int(pre[0]["positionIdx"])==0 and Decimal(pre[0]["size"])==0 and not orders)
        except (KeyError,TypeError,ValueError,ArithmeticError):
            ok=False
        if not ok:
            raise BybitError(-13,"symbol is not verified flat one-way with no active orders")
        try:
            await self.request("POST","/v5/position/set-leverage",{
                "category":"linear","symbol":symbol,"buyLeverage":str(leverage),"sellLeverage":str(leverage)},True)
        except BybitError as e:
            if e.code!=110043:
                raise
        post,orders=await asyncio.gather(self.pages("/v5/position/list",params),self.orders(symbol))
        try:
            ok=(bool(post) and len(post)==1 and post[0]["symbol"]==symbol and
                 int(post[0]["positionIdx"])==0 and Decimal(post[0]["size"])==0 and
                 Decimal(post[0]["leverage"])==Decimal(str(leverage)) and not orders)
        except (KeyError,TypeError,ValueError,ArithmeticError):
            ok=False
        if not ok:
            raise BybitError(-13,"leverage/position review failed; entry blocked")
        return True

    @staticmethod
    def _side(side):
        if side not in ("LONG","SHORT","Buy","Sell"):
            raise BybitError(-14,"invalid side")
        return "Buy" if side in ("LONG","Buy") else "Sell"

    @staticmethod
    def _link(link_id):
        if not isinstance(link_id,str) or not 1<=len(link_id)<=36 or not all(c.isascii() and (c.isalnum() or c in "_-") for c in link_id):
            raise BybitError(-14,"invalid durable link ID")
        return link_id

    def _priced_qty(self,symbol,qty,price):
        q,p=Decimal(str(qty)),Decimal(str(price))
        inst=self.instruments[symbol]
        if (not q.is_finite() or not p.is_finite() or q<=0 or p<=0 or
            q%inst["step"] or p%inst["tick"] or q<inst["min_qty"] or q*p<inst["min_notional"]):
            raise BybitError(-14,"quantity/price not on valid exchange grid")
        return self.qty_str(q), self.qty_str(p)

    def _exact_price(self,symbol,p):
        d=Decimal(str(p))
        if not d.is_finite() or d<=0 or d%self.instruments[symbol]["tick"]:
            raise BybitError(-14,"price not on exchange tick")
        return self.qty_str(d)

    async def place_entry_ioc(self,symbol,side,qty,limit_price,sl,link_id):
        side=self._side(side)
        q,p=self._priced_qty(symbol,qty,limit_price)
        stop=self._exact_price(symbol,sl)
        if (side=="Buy" and Decimal(stop)>=Decimal(p)) or (side=="Sell" and Decimal(stop)<=Decimal(p)):
            raise BybitError(-14,"stop wrong side of IOC limit")
        return await self.request("POST","/v5/order/create",{
            "category":"linear","symbol":symbol,"side":side,"orderType":"Limit","qty":q,"price":p,
            "timeInForce":"IOC","positionIdx":0,"reduceOnly":False,"stopLoss":stop,
            "tpslMode":"Full","slTriggerBy":"LastPrice","slOrderType":"Market",
            "orderLinkId":self._link(link_id)},True)

    async def place_tp(self,symbol,side,qty,price,link_id):
        """side denotes owned position side, never order side."""
        q,p=self._priced_qty(symbol,qty,price)
        return await self.request("POST","/v5/order/create",{
            "category":"linear","symbol":symbol,"side":"Sell" if self._side(side)=="Buy" else "Buy",
            "orderType":"Limit","qty":q,"price":p,"reduceOnly":True,"timeInForce":"GTC","positionIdx":0,
            "orderLinkId":self._link(link_id)},True)

    async def place_limit(self,*args,**kwargs):
        raise BybitError(-14,"legacy passive entry disabled; use bounded IOC")

    async def place_market(self,*args,**kwargs):
        raise BybitError(-14,"market entry disabled; use bounded IOC")

    async def cancel_order(self,symbol,order_id=None,link_id=None):
        if not order_id and not link_id:
            raise BybitError(-14,"exact order identity required")
        if link_id: self._link(link_id)
        return await self.request("POST","/v5/order/cancel",{
            "category":"linear","symbol":symbol,"orderId":order_id,"orderLinkId":link_id},True)

    async def get_order(self,symbol,order_id=None,link_id=None,start_ms=None):
        if not order_id and not link_id:
            raise BybitError(-14,"exact order identity required")
        query={"category":"linear","symbol":symbol,"orderId":order_id,"orderLinkId":link_id,"limit":50}
        for path in ("/v5/order/realtime","/v5/order/history"):
            params=dict(query)
            if path.endswith("/history") and start_ms is not None:
                params["startTime"]=int(start_ms)
                params["endTime"]=min(int(time.time()*1000),int(start_ms)+7*86400000-1)
            rows=await self.pages(path,params)
            if not rows:
                continue
            if (len(rows)!=1 or rows[0].get("symbol")!=symbol
                    or (order_id and rows[0].get("orderId")!=order_id)
                    or (link_id and rows[0].get("orderLinkId")!=link_id)):
                raise BybitError(-12,"order attribution mismatch",path)
            return rows[0]
        return None

    async def positions(self,symbol=None):
        rows=await self.pages("/v5/position/list",{"category":"linear","symbol":symbol,
            "settleCoin":None if symbol else "USDT","limit":200})
        out=[]
        seen=set()
        for p in rows:
            qty=Decimal(str(p["size"]))
            if not qty.is_finite() or qty<0:
                raise BybitError(-12,"invalid position size")
            if qty==0: continue
            k=(p["symbol"],int(p["positionIdx"]))
            if (symbol and p["symbol"]!=symbol) or not p["symbol"].endswith("USDT") or k in seen:
                raise BybitError(-12,"position identity mismatch")
            seen.add(k);out.append(p)
        return out

    async def orders(self,symbol=None):
        async def read(kind):
            return await self.pages("/v5/order/realtime",{"category":"linear","symbol":symbol,
                "settleCoin":None if symbol else "USDT","orderFilter":kind,"openOnly":0,"limit":50})
        batches=await asyncio.gather(read("Order"),read("StopOrder"))
        unique={}
        for row in batches[0]+batches[1]:
            oid=row.get("orderId")
            if not oid or not row.get("symbol","").endswith("USDT") or (symbol and row["symbol"]!=symbol):
                raise BybitError(-12,"order identity mismatch")
            if oid in unique and unique[oid]!=row:
                raise BybitError(-12,"inconsistent duplicate order rows")
            unique[oid]=row
        return list(unique.values())

    async def set_stop_loss(self,symbol,sl_price):
        # ACK, including not-modified, cannot establish BE; caller must read back exact owned position.
        try:
            return await self.request("POST","/v5/position/trading-stop",{
                "category":"linear","symbol":symbol,"positionIdx":0,"tpslMode":"Full",
                "stopLoss":self._exact_price(symbol,sl_price),"slTriggerBy":"LastPrice"},True)
        except BybitError as e:
            if e.code==34040: return {}
            raise

    async def close_market(self,symbol,pos_side,size,link_id):
        q=Decimal(str(size))
        if not q.is_finite() or q<=0 or q%self.instruments[symbol]["step"]:
            raise BybitError(-14,"invalid exact owned close quantity")
        return await self.request("POST","/v5/order/create",{
            "category":"linear","symbol":symbol,"side":"Sell" if self._side(pos_side)=="Buy" else "Buy",
            "orderType":"Market","qty":self.qty_str(q),"reduceOnly":True,"positionIdx":0,
            "timeInForce":"IOC","orderLinkId":self._link(link_id)},True)

    async def _time_pages(self,path,query,start_ms=None,end_ms=None):
        end=int(time.time()*1000) if end_ms is None else int(end_ms)
        start=max(0,end-7*86400000+1) if start_ms is None else int(start_ms)
        if start<0 or end<start or end-start>730*86400000:
            raise BybitError(-12,"unsupported history time range")
        rows=[]
        while start<=end:
            to=min(end,start+7*86400000-1)
            rows.extend(await self.pages(path,{**query,"startTime":start,"endTime":to}))
            start=to+1
        return rows

    async def executions(self,symbol,order_id,start_ms=None,end_ms=None):
        if not order_id:
            raise BybitError(-14,"exact order ID required")
        rows=await self._time_pages("/v5/execution/list",{"category":"linear","symbol":symbol,
            "orderId":order_id,"limit":100},start_ms,end_ms)
        if any(x.get("symbol")!=symbol or x.get("orderId")!=order_id for x in rows):
            raise BybitError(-12,"execution identity mismatch")
        return rows

    async def history(self,symbol,start_ms=None,end_ms=None):
        return await self._time_pages("/v5/order/history",{"category":"linear","symbol":symbol,
            "limit":50},start_ms,end_ms)

    async def closed_pnl(self,symbol,limit=100,start_ms=None,end_ms=None):
        # limit is a page size, not a total; all pages and windows are required.
        rows=await self._time_pages("/v5/position/closed-pnl",{"category":"linear","symbol":symbol,
            "limit":min(100,max(1,int(limit)))},start_ms,end_ms)
        if symbol is not None and any(x.get("symbol")!=symbol for x in rows):
            raise BybitError(-12,"PnL symbol mismatch")
        return rows
