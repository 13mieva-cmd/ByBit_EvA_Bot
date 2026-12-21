import unittest
from unittest.mock import patch
import eva as e

class Safety(unittest.TestCase):
    def setUp(self):
        self.db=e.dbopen(':memory:')
        self.addCleanup(self.db.close)
        self.t=dict(phase='strong',s=1,entry='100',qty='10',sl='99',original='99',atr='1',tick='.01',part='2.5')
        self.p=dict(symbol='ABC',size='10',side='Buy',avgPrice='100',stopLoss='99',markPrice='101.6')
        e.save(self.db,'ABC',self.t)
    def run_stop(self):
        return e.manage(self.db,'ABC',e.get(self.db,'ABC'),self.p)
    def test_timeout(self):
        with patch.object(e,'api',side_effect=TimeoutError()) as api:
            self.assertRaises(TimeoutError,self.run_stop)
            self.assertEqual(e.get(self.db,'ABC')['sl'],'99')
            self.assertFalse(self.run_stop())
            with patch.object(e,'now',return_value=e.now()+16000),patch.object(e,'rows',return_value=[self.p]):
                self.assertFalse(self.run_stop())
            self.assertNotIn('stop_request',e.get(self.db,'ABC'))
            api.assert_called_once()
    def test_already_applied(self):
        with patch.object(e,'api',side_effect=TimeoutError()) as api,patch.object(e,'order') as tp:
            self.assertRaises(TimeoutError,self.run_stop)
            self.p['stopLoss']='100.25'
            self.run_stop()
            api.assert_called_once()
            tp.assert_called_once()
            self.assertEqual(e.D(e.get(self.db,'ABC')['sl']),e.D('100.25'))
    def test_budget(self):
        for sym in ['X','Y']:e.save(self.db,sym,self.t)
        self.assertFalse(e.risk_room(self.db,1))
        self.assertTrue(e.risk_room(self.db,-1))
        e.record(self.db,'closed',pnl='-21')
        e.save(self.db,'@since',e.now()+1)
        self.assertFalse(e.risk_room(self.db,-1))
    def test_unverified(self):
        with patch.object(e,'api'),patch.object(e,'rows',return_value=[self.p]):
            self.assertRaises(RuntimeError,self.run_stop)
            self.assertEqual(e.get(self.db,'ABC')['sl'],'99')
