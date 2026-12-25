import unittest
from decimal import Decimal as D
from eva_risk import plan_trade,replan_fill
class RiskTests(unittest.TestCase):
 def make(self,side='LONG',stop=99,**kw):return plan_trade(side,100,stop,.01,.01,.01,5,**kw)
 def test_two_sides(self):
  for side,stop,k in [('LONG',99,1),('SHORT',101,-1)]:
   p=self.make(side,stop);self.assertIsNotNone(p)
   self.assertEqual(sum(p.legs),p.qty)
   self.assertLessEqual(p.qty*100,D(100)); self.assertLessEqual(p.risk,D('1.9'))
   self.assertTrue(all(k*(b-a)>0 for a,b in zip((D(100),)+p.targets,p.targets)))
   self.assertTrue(k*(p.breakeven-100)>0)
 def test_wide_reject(self):
  self.assertIsNone(self.make(stop=98.19)); self.assertIsNone(self.make('SHORT',101.81))
 def test_budget_size(self):
  p=self.make(stop=98.2);self.assertIsNotNone(p);self.assertLess(p.qty,D(1));self.assertLessEqual(p.risk,D('1.9'))
 def test_qty_floor_and_actual_reject(self):
  self.assertIsNone(plan_trade('LONG',100,99,.01,.01,.01,40))
  self.assertIsNone(replan_fill('LONG',100,99,.01,.01,.01,5,qty=1.1))
 def test_first_fee_target(self):
  for side,stop,k in [('LONG',99.99,1),('SHORT',100.01,-1)]:
   p=self.make(side,stop)
   self.assertGreaterEqual(p.legs[0]*(k*(p.targets[0]-100)-D('.00055')*100-D('.00075')*p.targets[0]),D('.05'))
 def test_rounded_stop_never_clipped(self):
  self.assertEqual(self.make(stop=99.009).stop,D('99'))
  self.assertEqual(self.make('SHORT',100.991).stop,D('101'))
if __name__=='__main__':unittest.main()
