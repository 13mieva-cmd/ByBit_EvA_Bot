from unittest import TestCase
from unittest.mock import patch
from decimal import Decimal as D
import micro as m, strategy as s, eva, panel
T=300000000
def rows(side='Buy'):
    return [dict(symbol='ABCUSDT',side=side,price='100',size='10',time=T-i*100,execId=str(i)) for i in range(5)]
book=dict(s='ABCUSDT',ts=T,a=[['100.01','50']],b=[['100','50']])
def fixture():
    return [dict(list=[dict(symbol='ABCUSDT',turnover24h='15000000',fundingRate='0',nextFundingTime=T+400000)]),
            dict(symbol='ABCUSDT',list=[dict(timestamp=T,openInterest='101'),dict(timestamp=T-300000,openInterest='100')]),
            dict(symbol='BTCUSDT',list=[[T,100,101,99,100],[T-60000,100,101,99,100]]),
            dict(list=rows()),dict(list=rows()),book]

class TestMicro(TestCase):
    def check(self,data):
        with patch.object(m,'fetch',side_effect=data),patch.object(m,'now',return_value=T):
            return m.check('ABCUSDT',(1,1,1,1,'Squeeze LONG'),T)
    def test_pass(self):
        self.assertTrue(self.check(fixture())[0])
    def test_spot(self):
        d=fixture()
        d[3]['list']=rows('Sell')
        self.assertFalse(self.check(d)[0])
    def test_bad_oi(self):
        d=fixture()
        d[1]['list'].pop()
        with self.assertRaises(KeyError):self.check(d)
    def test_stale(self):
        d=fixture()
        d[-1]=dict(book,ts=T-4000)
        with self.assertRaises(RuntimeError):self.check(d)
    def test_depth(self):
        d=fixture()
        d[-1]=dict(book,b=[['100','1']])
        with self.assertRaises(RuntimeError):self.check(d)
    def test_no_credit(self):
        with patch.object(m,'online',False):
            self.assertIsNone(self.check(fixture())[2]['liquidated'])
    def test_liq(self):
        with patch.object(m,'online',True),patch.object(m,'events',[]):
            m.absorb(dict(topic='allLiquidation.ABCUSDT',data=[dict(T=T,s='ABCUSDT',S='Sell',p='100',v='15')]))
            self.assertEqual(self.check(fixture())[2]['liquidated'],1500)
    def test_impulse(self):
        b=[list(map(D,x)) for x in [[100,101,99,100,10]]*20+[[100,102,100,102,50],[102,102,101,101,10]]]
        self.assertEqual(s.signal(b)[4],'Impulse Pullback')
        b[-2][4]=D(49)
        self.assertIsNone(s.signal(b))
    def test_stats(self):
        db=eva.dbopen(':memory:')
        eva.record(db,'closed',strategy='Impulse Pullback',pnl='5')
        self.assertIn('5.00',panel.handle(db,'Статистика',False))
        db.close()
    def test_retry_read(self):
        raw=[[T-i*300000,100,101,99,100,10] for i in range(1,23)]
        with patch.object(eva,'public',side_effect=[ConnectionResetError(),raw]),patch.object(eva,'now',return_value=T+10000),patch('time.sleep'):
            self.assertEqual(eva.candles('ABCUSDT',T),(True,None))
        with patch.object(eva,'public',return_value=raw[:-1]),patch.object(eva,'now',return_value=T+10000),patch('time.sleep'):
            self.assertEqual(eva.candles('ABCUSDT',T),(False,None))
    def test_transport(self):
        with patch.object(panel,'call',side_effect=[OSError(),ConnectionResetError(),[]]),patch('time.sleep'):
            self.assertEqual(panel.read_updates({}),[])
        with patch.object(panel,'call',side_effect=RuntimeError()) as call:
            with self.assertRaises(RuntimeError):panel.read_updates({})
            call.assert_called_once()
