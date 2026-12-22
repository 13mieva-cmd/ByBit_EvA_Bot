"""Проверка стратегии, фильтров и расчётов на имитации биржи: python -m unittest -v"""
import asyncio
import os
import tempfile
import unittest
from decimal import Decimal as D
from unittest.mock import patch

from amd_engine import BTC, AMDEngine, Phase, Position
from bybit_client import BybitClient, Candle, Instrument
from config import Config

SYM = "AAAUSDT"
M5, M15 = 300_000, 900_000
T0 = 1_800_000_000_000 // M15 * M15


class FakeClient(BybitClient):
    def __init__(self, cfg):
        super().__init__(cfg)
        self.clock = T0
        self.open_list, self.orders, self.stops = [], [], []
        self.equity = 10_000.0
        self.quote = {"bid": 100.0, "ask": 100.01, "last": 100.0, "funding_rate": 0.0, "next_funding": 0}
        self.instruments[SYM] = Instrument(SYM, "AAA", D("0.01"), D("0.1"), D("0.1"), D("1000"), D("5"), 50)

    def now_ms(self): return self.clock
    async def set_leverage(self, symbol): pass
    async def wallet(self): return {"equity": self.equity, "available": 9000.0, "usdt": self.equity}
    async def positions(self): return list(self.open_list)
    async def ticker(self, symbol): return dict(self.quote)
    async def set_trading_stop(self, symbol, sl=None, tp=None): self.stops.append(sl)

    async def market_order(self, symbol, side, qty, sl, tp):
        self.orders.append((side, qty, sl, tp))
        price = self.quote["ask"] if side == "Buy" else self.quote["bid"]
        self.open_list.append(self.parse_position(
            {"symbol": symbol, "side": side, "size": qty, "avgPrice": price, "stopLoss": sl, "takeProfit": tp}))


class EngineTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        env = dict(BYBIT_API_KEY="k", BYBIT_API_SECRET="s", TELEGRAM_BOT_TOKEN="t",
                   TELEGRAM_ADMIN_ID="1", STATE_DIR=tempfile.mkdtemp())
        with patch.dict(os.environ, env, clear=True):
            self.cfg = Config.from_env()
        self.client = FakeClient(self.cfg)
        self.messages = []

        async def notify(text, symbol):
            self.messages.append(text)

        async def no_history(symbols):
            pass

        self.engine = AMDEngine(self.cfg, self.client, notify)
        self.engine._load_history = no_history
        await self.engine.set_symbols([SYM])
        await self.engine._roll_day()

        # 4 часа боковика 99.8 … 101.6 и спокойные 5m-свечи
        for i in range(16, 0, -1):
            await self.engine.on_kline(SYM, "15", Candle(T0 - i * M15, 100, 101.6, 99.8, 100.5, 10, True))
        self.state = self.engine.states[SYM]
        for i in range(23, 0, -1):
            self.engine.states[BTC].c5.append(Candle(T0 - i * M5, 100, 100, 100, 100, 1, True))
            self.state.c5.append(Candle(T0 - i * M5, 100, 100.5, 99.9, 100, 10, True))
        self.engine.states[BTC].last_price = 100

    async def candle(self, high, low, close, volume=50, index=0):
        start = T0 + index * M5
        self.client.clock = start + M5 + 1000
        # BTC без изменений, если тест не задал другое
        for t in range(T0, start + M5, M5):
            self.engine.states[BTC].c5.append(Candle(t, 100, 100, 100, 100, 1, True))
        await self.engine.on_kline(SYM, "5", Candle(start, 100, high, low, close, volume, True))
        while self.engine._tasks:
            await asyncio.wait(set(self.engine._tasks))

    async def long_sweep(self, **kw):
        await self.candle(100.2, 99.5, 100.0, **kw)

    def assert_skipped(self, word):
        self.assertEqual(self.client.orders, [])
        self.assertTrue(any(word in m for m in self.messages), self.messages)

    async def test_range_locked(self):
        self.assertEqual(self.state.phase, Phase.RANGE_LOCKED)
        self.assertEqual((self.state.range_low, self.state.range_high), (99.8, 101.6))

    async def test_long_grade_a(self):
        await self.long_sweep()
        side, qty, sl, tp = self.client.orders[0]
        self.assertEqual((side, qty, sl, tp), ("Buy", "9.9", "99.35", "101.6"))
        self.assertEqual(self.engine.positions[SYM].grade, "A")

    async def test_short(self):
        self.client.quote.update(bid=101.4, ask=101.41)
        await self.candle(101.9, 101.0, 101.4)
        side, _, sl, tp = self.client.orders[0]
        self.assertEqual((side, sl, tp), ("Sell", "102.06", "99.8"))

    async def test_grade_b_half_size(self):
        await self.long_sweep(volume=10)
        self.assertEqual(self.client.orders[0][1], "4.9")

    async def test_deep_break_is_trend(self):
        await self.candle(100.2, 98.0, 100.0)
        self.assertEqual((self.state.phase, self.client.orders), (Phase.SEARCH_RANGE, []))
        self.assertGreater(self.state.blocked_until, T0 + M5)

    async def test_timeout_four_candles(self):
        for i in range(4):
            await self.candle(99.9, 99.5, 99.6, index=i)
        self.assertEqual((self.state.phase, self.client.orders), (Phase.SEARCH_RANGE, []))

    async def test_return_on_fourth_candle(self):
        for i in range(3):
            await self.candle(99.9, 99.5, 99.6, index=i)
        await self.candle(100.1, 99.6, 100.0, index=3)
        self.assertEqual(len(self.client.orders), 1)

    async def test_btc_filter(self):
        self.engine.states[BTC].last_price = 99.0
        await self.long_sweep()
        self.assert_skipped("BTC")

    async def test_funding(self):
        self.client.quote.update(funding_rate=0.001, next_funding=T0 + M5 + 600_000)
        await self.long_sweep()
        self.assert_skipped("фандинг")

    async def test_spread(self):
        self.client.quote.update(ask=100.2)
        await self.long_sweep()
        self.assert_skipped("спред")

    async def test_low_rr(self):
        self.client.quote.update(bid=100.9, ask=100.91)
        await self.long_sweep()
        self.assert_skipped("R:R")
        self.assertIn("&lt;", self.messages[-1])  # HTML экранирован

    async def test_position_limit(self):
        self.client.open_list = [{"symbol": f"X{i}"} for i in range(5)]
        await self.long_sweep()
        self.assert_skipped("лимит")

    async def test_pause(self):
        self.engine.pause()
        await self.long_sweep()
        self.assertEqual(self.client.orders, [])

    async def test_breakeven_long_and_short(self):
        for side, entry, tp, price, expected in (
            ("Buy", 100.0, 102.0, 101.0, "100.12"), ("Sell", 100.0, 98.0, 99.0, "99.88"),
        ):
            position = Position(SYM, side, "1", entry, 101.0 if side == "Sell" else 99.0, tp, "A", 0)
            self.engine._check_breakeven(position, price)
            await asyncio.wait(set(self.engine._tasks))
            self.assertEqual(self.client.stops[-1], expected)
            self.assertTrue(position.be_done)

    async def test_three_losses_halt_until_start(self):
        async def closed(symbol, start):
            return [{"closedPnl": "-7", "closedSize": "1"}]

        self.client.closed_pnl = closed
        for _ in range(3):
            await self.engine._finalize(Position(SYM, "Buy", "1", 100, 99, 102, "A", T0))
        self.assertEqual(self.engine.day.halted, "streak")
        self.engine.resume()
        self.assertEqual(self.engine.day.halted, "")

    async def test_daily_drawdown(self):
        self.client.equity = 9_400.0
        await self.long_sweep()
        self.assertEqual((self.engine.day.halted, self.client.orders), ("drawdown", []))


if __name__ == "__main__":
    unittest.main()
