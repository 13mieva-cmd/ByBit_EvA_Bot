"""Run in its own process: python3 -I -B test_offline.py"""
import sys, os, socket, asyncio, unittest, tempfile, time, types
from pathlib import Path
from decimal import Decimal as D
from unittest.mock import AsyncMock, patch
if __name__ != "__main__":
    raise unittest.SkipTest("Отдельный процесс обязателен")
os.environ.clear()
def deny(*args, **kw):
    raise AssertionError("network disabled")
sys.addaudithook(lambda name,args: deny() if name in ("socket.connect","socket.getaddrinfo","socket.sendto") else None)
sys.path.insert(0,str(Path(__file__).resolve().parent))
REAL = "--real-libs" in sys.argv
if REAL:
    sys.argv.remove("--real-libs")
    cache=tempfile.TemporaryDirectory()
    os.environ["MPLCONFIGDIR"]=cache.name
else:
    for name in ("websockets","aiohttp","yarl","chart_builder"):
        sys.modules[name] = types.ModuleType(name)
    sys.modules["yarl"].URL = deny
    sys.modules["chart_builder"].build_chart = deny
import inflow_scanner_v4_full as m
import config, backtest
from orderbook_tracker import OrderBook
from context_analyzer import calc_levels

class Tests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        config.STATE_FILE = tmp.name+"/state.json"
        self.b = b = m.Bot()
        self.tasks = []
        b.spawn = lambda coro: self.tasks.append(coro)
        self.addCleanup(lambda: [c.close() for c in self.tasks])
        b.tg.send = AsyncMock()
        b.notify = AsyncMock()
        b.api.audit = AsyncMock(return_value=([],[]))
        b.api.setup_symbol = AsyncMock()
        b.api.place_limit = AsyncMock(return_value={"orderId":"o"})
        b.api.positions = AsyncMock(return_value=[])
        b.api.get_order = AsyncMock(return_value=None)
        b.api.cancel_order = AsyncMock()
        b.api.closed_pnl = AsyncMock(return_value=[])
        b.btc_local = time.time()
        b.btc_hist.append([time.time(),100])
        b.state["auto"] = True
        self.enter = b.place_entry
        b.last_tickers=time.time()
        self.c = self.card("AAAUSDT")
        q = patch.object(m,"funding_quiet",return_value=False)
        q.start()
        self.addCleanup(q.stop)

    def card(self,s):
        b=self.b
        b.symbols.append(s)
        b.tickers[s]={"turn":1e9}
        b.api.instruments[s] = dict(min_qty=D(".01"),min_notional=D("5"),step=D(".01"),tick=D(".01"))
        fl=b.flows[s]=m.Flow()
        fl.received=time.time()
        fl.add(time.time(),100,100,True)
        bk=b.books[s]=OrderBook(s)
        bk.apply(True, [["99.99","12"]],[["100.01","12"]],time.time())
        r=dict(symbol=s,ts=time.time(),price=100,price_now=100,side="LONG",limit=99.9,sl_price=98.8,
               tp_price=102.32,sl_pct=1.1,tp_pct=2.42,score=90,phase="TREND",gate_ok=True,min_score=75)
        c=b.active[s]=b.cards[s]=m.Card(r,s)
        return c

    async def order(self):
        c=self.c
        self.b.decision_ok=lambda *a:"ok"
        ok,msg=await self.enter(c.res,True,c)
        self.assertTrue(ok,msg)
        return self.b.pending[c.symbol]

    async def test_concurrent(self):
        async def delay(*a):
            await asyncio.sleep(0)
            return {"orderId":"1"}
        self.b.api.place_limit.side_effect=delay
        self.b.decision_ok=lambda *a:"ok"
        with patch.object(config,"MAX_OPEN_TRADES",1):
            results=await asyncio.gather(*(self.enter(c.res,True,c) for c in (self.c,self.card("BBB"))))
        self.assertEqual(sum(ok for ok,_ in results),1)
        self.assertEqual(self.b.api.place_limit.await_count,1)

    async def test_skip_during_setup(self):
        async def skip(*args):
            await self.b.cb_skip(self.c.sid)
        self.b.api.setup_symbol.side_effect=skip
        self.assertFalse((await self.enter(self.c.res,True,self.c))[0])
        self.b.api.place_limit.assert_not_called()

    async def test_unknown_restart(self):
        self.b.api.place_limit.side_effect=TimeoutError
        p=await self.order()
        other=m.Bot()
        other.spawn=self.b.spawn
        other.restore_orders()
        self.assertFalse(other.state["auto"])
        self.assertTrue(other.pending[p.symbol].cancel_requested)
        self.assertEqual(other.pending[p.symbol].link,p.link)
        self.assertFalse(await self.b.refresh_order(p))
        self.assertIn(p.symbol,self.b.pending)

    async def test_partial(self):
        p=await self.order()
        self.b.api.get_order.return_value=dict(orderId="o",orderLinkId=p.link,orderStatus="Cancelled",cumExecQty=".2",avgPrice="99.9")
        await self.tasks[0]
        self.assertEqual(self.b.positions[p.symbol]["qty"],.2)
        self.assertFalse(self.b.state["intents"])

    async def test_cancel_uncertain(self):
        p=await self.order()
        p.cancel_requested=True
        self.b.api.cancel_order.side_effect=TimeoutError
        with patch.object(asyncio,"sleep",side_effect=asyncio.CancelledError):
            with self.assertRaises(asyncio.CancelledError):
                await self.tasks[0]
        self.assertIn(p.symbol,self.b.pending)
        self.assertIn(p.symbol,m.Bot().state["intents"])

    async def test_settle(self):
        await self.test_partial()
        s=self.c.symbol
        await self.b.handle_close(s)
        self.assertFalse(self.b.state["trades"])
        self.assertIn(s,self.b.state["settling"])
        self.b.api.closed_pnl.return_value=[dict(createdTime=time.time()*1000,symbol=s,side="Sell",orderId="close",
            avgEntryPrice="99.9",closedSize=".2",closedPnl="-.22",avgExitPrice="98.8")]
        await asyncio.gather(self.b.handle_close(s),self.b.handle_close(s))
        self.assertEqual(len(self.b.state["trades"]),1)
        self.assertEqual(self.b.acct()["pnl"],-.22)
        self.assertFalse(self.b.state["settling"])

    async def test_unknown_position(self):
        self.b.api.audit.return_value=([{"size":"1"}],[])
        self.assertFalse(await self.b.audit_account())

    async def test_unknown_order(self):
        self.b.api.audit.return_value=([],[{"symbol":"BBB"}])
        self.assertFalse(await self.b.audit_account())

    async def test_stale(self):
        self.b.books[self.c.symbol].upd=0
        self.assertFalse((await self.enter(self.c.res,True,self.c))[0])

    async def test_be_failed(self):
        await self.test_partial()
        s=self.c.symbol
        pos=self.b.positions[s]
        self.b.api.set_stop_loss=AsyncMock()
        for _ in range(5):
            await self.b.move_breakeven(s,pos)
        self.assertTrue(pos["be_failed"])
        self.assertFalse(pos["be_done"])

    async def test_be_verified(self):
        await self.test_partial()
        s=self.c.symbol
        pos=self.b.positions[s]
        self.b.api.set_stop_loss=AsyncMock()
        self.b.api.positions.return_value=[{"stopLoss":"100.10","takeProfit":"102.32"}]
        await self.b.move_breakeven(s,pos)
        self.assertTrue(pos["be_done"])

    async def test_live(self):
        await self.b.switch_mode("MAINNET")
        self.assertEqual(self.b.mode,"DEMO")
        with self.assertRaises(ValueError):
            self.b.api.set_mode("MAINNET")

    async def test_kill(self):
        p=await self.order()
        self.b.acct()["pnl"]=-15
        await self.b.check_kill()
        self.assertTrue(p.cancel_requested and self.b.acct()["kill"])

    async def test_corruption(self):
        Path(config.STATE_FILE).write_text("{")
        with self.assertRaises(ValueError): m.Bot()

    async def test_report(self):
        api=self.b.api
        s=dict(self.c.res,ts=60)
        api.klines=AsyncMock(return_value=[dict(t=120000,l=99,h=100,c=99.9),dict(t=180000,l=99,h=103,c=102)])
        report=await backtest.run_backtest(api,[s],2)
        self.assertIn("TP 1",report)
        api.klines.return_value=[]
        self.assertIn("нет данных 1",await backtest.run_backtest(api,[s],2))

    def test_sides(self):
        for side,high,low,result in [("LONG",103,100,"TP"),("SHORT",100,97,"TP"),("LONG",104,95,"SL"),("SHORT",104,95,"SL")]:
            self.assertEqual(backtest.simulate(side,100,[dict(h=high,l=low,c=100)],2,1,1,True)["outcome"],result)
        self.assertAlmostEqual(calc_levels("LONG",100,101,.1)["limit"],100.6)

    async def test_old_button(self):
        b=self.b
        await self.order()
        b.tg.answer_cb=AsyncMock()
        b.close_or_cancel=AsyncMock(return_value="ok")
        msg=dict(id="1",message=dict(chat=dict(id=42,type="private")),data="x:old")
        msg["from"]={"id":42}
        with patch.object(config,"TG_CHAT_ID","42"):
            await b.on_callback(msg)
            b.close_or_cancel.assert_not_called()
            msg["data"]="x:"+b.exit_id(self.c.symbol)
            await b.on_callback(msg)
            b.close_or_cancel.assert_awaited_once_with(self.c.symbol)

    async def test_live_session(self):
        with patch.object(config,"MODE","MAINNET"), patch.object(config,"LIVE_ALLOWED",True), patch.object(config,"TG_CHAT_ID","42"):
            b=m.Bot()
            self.assertFalse(b.armed or b.state["auto"])
            b.private_ok=True
            b.tg.answer_cb=AsyncMock()
            msg=dict(id="1",message=dict(chat=dict(id=42,type="private"),date=time.time()),data="arm:"+b.session_id)
            msg["from"]={"id":77}
            await b.on_callback(msg)
            self.assertFalse(b.armed)
            msg["from"]={"id":42}
            await b.on_callback(msg)
            self.assertTrue(b.armed)
            await b.cmd_live_off()
            await b.on_callback(msg)
            self.assertFalse(b.armed)
            b.save_state()
        with self.assertRaises(ValueError):
            m.Bot()

    async def test_account_pages(self):
        api=m.BybitClient("DEMO")
        api.request=AsyncMock(side_effect=[{"marginMode":"ISOLATED_MARGIN"},
            {"list":[1],"nextPageCursor":"abc"},{"list":[2]},{"list":[]}])
        self.assertEqual(await api.audit(),([1,2],[]))
        api.request=AsyncMock(return_value={"marginMode":"REGULAR_MARGIN"})
        with self.assertRaises(ValueError):
            await api.audit()

    async def test_order_contract(self):
        api=m.BybitClient("DEMO")
        api.instruments=self.b.api.instruments
        api.request=AsyncMock(return_value={"orderId":"demo"})
        await api.place_limit(self.c.symbol,"SHORT",D(".25"),100,101,98,"test")
        method,path,body,private=api.request.await_args.args
        self.assertEqual((method,path,body["side"],body["positionIdx"],private),("POST","/v5/order/create","Sell",0,True))
        self.assertEqual(D(body["stopLoss"]),101)
        await api.close_market(self.c.symbol,"Sell",".25")
        self.assertTrue(api.request.await_args.args[2]["reduceOnly"])

    async def test_budget(self):
        self.b.acct()["pnl"]=-14.99
        ok,reason=await self.enter(self.c.res,True,self.c)
        self.assertFalse(ok)
        self.assertIn("плановый",reason)
        self.b.api.place_limit.assert_not_called()

    async def test_storage(self):
        with patch.object(os,"replace",side_effect=OSError):
            ok,_=await self.enter(self.c.res,True,self.c)
            self.assertFalse(ok or self.b.storage_ok)
            self.b.api.place_limit.assert_not_called()

    async def test_reconnect(self):
        book=self.b.books[self.c.symbol]
        book.reset()
        book.apply(False,[[99,10]],[[101,10]],time.time())
        self.assertFalse(book.ready)
        book.on_trade(1,100,500,True)
        book.on_trade(2,101,300,True)
        book.on_trade(3,100,10,True)
        self.assertEqual(book._executed("a",100,2),10)

    async def test_signal_to_card(self):
        candles=[]
        for i in range(240):
            price=97.6+i/100
            candles.append(dict(t=1700000000000+i*60000,o=price-.01,c=price,h=price+.02,l=price-.02,v=100,turn=10000))
        sig=dict(symbol=self.c.symbol,side="LONG",start=99,peak=100,price=100,cur_price=100,ratio=20,
                 vol4=1e6,delta=.96,move=1,alpha=.8,ch24=3,funding=0,btc2=0,tps=40,tps_avg=5,tps_x=8)
        r,why=m.analyze(sig,candles,self.b.books[self.c.symbol].lists())
        self.assertTrue(r,why)
        self.assertIn("LONG",self.b.format_card(r))
        self.assertIn("100",self.b.decision_ok(r,True,False))
        if REAL:
            png=await m.build_chart(candles,r)
            self.assertTrue(png.startswith(b"\x89PNG"))
            self.assertGreater(len(png),10000)



    async def test_shutdown_and_restore(self):
        b=m.Bot()
        b.api.load_instruments=AsyncMock()
        b.api.tickers=AsyncMock(return_value={"list":[{"symbol":"BTCUSDT","turnover24h":"100000"}]})
        b.api.audit=AsyncMock(return_value=([],[]))
        for obj in [b.api,b.tg]:
            obj.start=AsyncMock()
            obj.close=AsyncMock()
        started=asyncio.Event()
        async def send(*a,**kw):
            started.set()
        b.tg.send=send
        b.tg.set_commands=AsyncMock()
        b.public_ws=AsyncMock()
        b.private_ws=AsyncMock()
        b.tg_loop=AsyncMock()
        runner=asyncio.create_task(b.run())
        await asyncio.wait_for(started.wait(),1)
        runner.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await runner
        b.api.close.assert_awaited_once()
        self.assertFalse(m.Bot().state["auto"])

    async def test_ws_subscription(self):
        b=self.b
        b.on_private({"op":"auth","success":True})
        self.assertFalse(b.private_ok)
        b.on_private({"op":"subscribe","success":True})
        self.assertTrue(b.private_ok)

    async def test_rollover(self):
        self.b.acct().update(day="2000-01-01",kill=True,pnl=-20)
        self.assertFalse(self.b.acct()["kill"])
        self.assertEqual(self.b.acct()["pnl"],0)
        await self.test_settle()
        self.assertIn("просадка",await self.b.cmd_stats())

unittest.main(verbosity=2)
