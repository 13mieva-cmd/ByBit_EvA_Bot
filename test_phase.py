import unittest
from unittest.mock import patch
from decimal import Decimal as D
import phase as p
from strategy import trail

def frames(*states):
    return [dict(state=x,breakdown=False) for x in states]

class Trends(unittest.TestCase):
    def test_direction(self):
        for side in (-1,1):
            self.assertEqual(p.classify(side,'Impulse Pullback',frames(side,side*2,side*2)),('strong',65))
            self.assertEqual(p.classify(side,'Impulse Pullback',frames(0,side,side)),('moderate',70))
            for i in range(3):
                f=frames(side,side,side)
                f[i]['state']=-side
                self.assertIsNone(p.classify(side,'Impulse Pullback',f)[1])
    def test_range(self):
        self.assertEqual(p.classify(1,'Squeeze LONG',frames(0,0,0)),('range',75))
        self.assertIsNone(p.classify(1,'Impulse Pullback',frames(0,0,0))[1])
        self.assertEqual(p.classify(1,'Squeeze LONG',frames(None,2,2))[1],75)
        f=frames(None,2,2)
        f[0].update(adx=35,minus=44,plus=10)
        self.assertIsNone(p.classify(1,'Squeeze LONG',f)[1])
    def test_reversal(self):
        f=frames(2,1,-1)
        decide=lambda:p.classify(-1,'Pump Reversal SHORT',f)[1]
        self.assertIsNone(decide())
        f[2]['breakdown']=True
        self.assertIsNone(decide())
        f[1]['breakdown']=True
        self.assertEqual(decide(),80)
    def test_price(self):
        for s in (1,-1):
            for mode in ('strong','moderate','range','reversal','legacy'):
                be,a,b=p.levels(mode)
                self.assertTrue(0<be<a<b)
                price=D(100)+s*D('.75')
                stop=trail(s,D(100),D(100-s),D(100-s),price,D(1),D('.01'),be)
                self.assertEqual(s*(stop-100)>0,mode in ('range','reversal'))
    def test_cutoff(self):
        dt=240*60000
        end=500*dt+300000
        for sign in (1,-1):
            raw=[]
            for i in range(400):
                v=500-i*sign
                raw.append([(499-i)*dt,v,v+1,v-1,v,10])
            with patch.object(p.micro,'fetch',return_value=dict(symbol='ABC',list=raw)) as get:
                self.assertEqual(p.frame('ABC',end,240)['state'],sign*2)
                self.assertEqual(get.call_args.kwargs['end'],500*dt-1)
                raw[0][0]+=dt
                self.assertRaises(RuntimeError,p.frame,'ABC',end,240)
    def test_gate(self):
        with patch.object(p,'context',return_value=frames(0,0,0)),patch.object(p.micro,'check') as check:
            for n in (74,75):
                check.return_value=True,'pass',dict(score=n)
                self.assertEqual(p.check('ABC',(1,0,0,0,'Squeeze LONG'),0)[0],n==75)
        with patch.object(p,'context',return_value=frames(-2,2,2)),patch.object(p.micro,'check') as check:
            self.assertFalse(p.check('ABC',(1,0,0,0,'Squeeze LONG'),0)[0])
            check.assert_not_called()
    def test_resume_targets(self):
        import eva,tempfile,os
        with tempfile.TemporaryDirectory() as root:
            path=os.path.join(root,'state.db')
            db=eva.dbopen(path)
            t=dict(phase='range',s=1,entry='100',qty='10',sl='100.25',original='99',atr='1',tick='.01',part='2.5',tp1=True)
            eva.save(db,'ABC',t)
            db.close()
            db=eva.dbopen(path)
            pos=dict(size='10',side='Buy',avgPrice='100',stopLoss='100.25',markPrice='101.41')
            with patch.object(eva,'order') as order:
                eva.manage(db,'ABC',eva.get(db,'ABC'),pos)
                self.assertEqual(order.call_args.args[3],'tp2')
                del t['phase']
                order.reset_mock()
                eva.manage(db,'ABC',t,pos)
                order.assert_not_called()
            db.close()
