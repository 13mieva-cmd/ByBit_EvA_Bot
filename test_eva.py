import unittest,tempfile,os,time
from unittest.mock import patch
import eva as e,panel as p
from decimal import Decimal as D
from strategy import plan,trail,signal
class T(unittest.TestCase):
 def setUp(self):
    self.d=e.dbopen(':memory:')
    self.t=dict(id='ABC1',s=1,entry='100',qty='10',original='99',sl='99',atr='1',tick='.01',part='2.5')
    self.pos=dict(size='10',side='Buy',avgPrice='100',markPrice='101',stopLoss='99')
 def test_capacity(self):
    self.assertTrue(e.capacity(4,1000,500))
    self.assertFalse(e.capacity(5,1000,500))
    self.assertFalse(e.capacity(0,1000,99))
 def test_price(self):
    for s in [-1,1]:
        limit,stop,q=plan(s,D(100),D(100-s),D('.01'),D('.01'))
        self.assertLessEqual(limit*q,1000)
        self.assertGreater(q*limit,998)
        self.assertIsNone(plan(s,D(100),D(100-3*s),D('.01'),D('.01')))
 def test_signals(self):
    b=[[D(x) for x in [100,101,99,100,10]] for _ in range(21)]
    b[-1]=list(map(D,['101','102','100','101.9','55']))
    self.assertEqual(signal(b)[0],1)
    b[-2][1]=D(107)
    b[-1]=list(map(D,['101','102','97','98','55']))
    self.assertEqual(signal(b)[0],-1)
 def test_trail(self):
    for s in [1,-1]:
        e0=D(100)
        t=trail(s,e0,e0-s,e0-s,e0+s,D(1),D('.01'))
        self.assertEqual(t,e0+s*D('.25'))
        self.assertEqual(t,trail(s,e0,e0-s,t,e0+s*D('.7'),D(1),D('.01')))
 def test_pending(self):
    with patch.object(e,'api',side_effect=TimeoutError) as m:
        with self.assertRaises(TimeoutError):e.order(self.d,'ABC',self.t,'entry',D(10))
        with self.assertRaises(RuntimeError):e.order(self.d,'ABC',e.get(self.d,'ABC'),'entry',D(10))
        self.assertEqual(m.call_count,1)
 def test_missing_stop(self):
    self.pos['stopLoss']='0'
    with self.assertRaises(RuntimeError):e.manage(self.d,'ABC',self.t,self.pos)
 def test_partial(self):
    self.pos.update(markPrice='102',stopLoss='100.25')
    with patch.object(e,'api',side_effect=lambda *a,**kw:dict(orderLinkId=kw['orderLinkId'],orderId='1')) as m:
        e.manage(self.d,'ABC',self.t,self.pos)
        self.assertTrue(m.call_args.kwargs['reduceOnly'])
        self.assertEqual(m.call_args.kwargs['qty'],'2.5')
 def test_unknown(self):
    with patch.object(e,'positions',return_value={'ABC':self.pos}),patch.object(e,'rows',return_value=[]):
        self.assertIs(e.reconcile(self.d,True),False)
 def test_telegram(self):
    m={'chat':{'type':'private','id':7},'from':{'id':7,'is_bot':False},'date':e.now()//1000}
    self.assertTrue(p.authorized(m,7))
    self.assertFalse(p.authorized(m,8))
    self.assertFalse(p.authorized(dict(m,forward_origin={}),7))
    for row in p.KEYS:
        for k in row:
            if k!='Экспорт':self.assertTrue(p.handle(self.d,k,False))
    with patch.object(p,'call') as call:
        p.export(self.d,7)
        self.assertEqual(call.call_args.args[0],'sendDocument')
    self.assertFalse(p.allowed(self.d))
 def test_pause(self):
    e.save(self.d,'@ready',True)
    e.save(self.d,'@until',e.now()+10000)
    with patch.object(p,'healthy',time.monotonic()+20),patch.object(p,'reconcile',return_value={}),patch.object(p,'account',return_value=(1000,1000)):
        p.handle(self.d,'Включить Demo',True)
        self.assertTrue(p.allowed(self.d))
        p.handle(self.d,'Пауза Demo',True)
        self.assertFalse(p.allowed(self.d))
 def test_cli(self):
    with tempfile.TemporaryDirectory() as path,patch.dict(os.environ,EVA_DIR=path),patch('sys.argv',['eva.py','--once']),patch.object(e,'now',return_value=300010000),patch.object(e,'public',return_value=[dict(symbol='ABCUSDT',fundingRate='0',turnover24h='20000000')]),patch.object(e,'api') as api:
        e.main()
        api.assert_not_called()
 def test_observe_only(self):
    bars=[[str(300000000-i*300000),'100','101','99','100','10','1000'] for i in range(1,23)]
    bars[0][1:6]=['101','102','100','101.9','55']
    markets=[dict(symbol='ABCUSDT',fundingRate='0',turnover24h='20000000',openInterest='1200')]
    with patch.object(e,'now',return_value=300010000),patch.object(e,'public',side_effect=[markets,bars,markets,bars]),patch.object(e,'enter') as enter:
        for i in range(2):e.scan(self.d,300000000,False)
        enter.assert_not_called()
        self.assertEqual(len(p.entries(self.d,'signal')),1)
 def test_account_block(self):
    with patch.object(e,'api',return_value={'marginMode':'PORTFOLIO_MARGIN'}):
        self.assertRaises(RuntimeError,e.account)
 def test_cross(self):
    w=dict(accountType='UNIFIED',coin=[dict(coin='USDT',usdValue='1000')],totalEquity='2000',totalAvailableBalance='85')
    with patch.object(e,'api',side_effect=[{'marginMode':'REGULAR_MARGIN'},{'list':[w]}]),patch.object(e,'isolated_funds',return_value=(D(1000),D(900))):
        self.assertEqual(e.account(),(D(1000),D(85)))
 def test_portfolio_denied(self):
    with patch.object(e,'api',return_value={'marginMode':'PORTFOLIO_MARGIN'}):
        self.assertRaises(RuntimeError,e.account)
 def test_transfer(self):
    e.save(self.d,'@key','a'*64)
    e.record(self.d,'signal',symbol='BTCUSDT')
    with patch.object(e,'reconcile',return_value={}) as r,patch.object(e,'account',return_value=(1000,1000)):
        e.initial_transfer(self.d,'b'*64)
        self.assertEqual(r.call_count,2)
        self.assertEqual(e.get(self.d,'@key'),'b'*64)
        self.assertFalse(e.get(self.d,'@enabled'))
        self.assertRaises(RuntimeError,e.initial_transfer,self.d,'c'*64)
        self.assertEqual(len(p.entries(self.d,'signal')),1)
 def test_block_transfer(self):
    e.save(self.d,'@key','a'*64)
    with patch.object(e,'reconcile',return_value=False):
        self.assertRaises(RuntimeError,e.initial_transfer,self.d,'b'*64)
    e.save(self.d,'ABC',dict(pending=True))
    with patch.object(e,'reconcile') as r:
        self.assertRaises(RuntimeError,e.initial_transfer,self.d,'b'*64)
        r.assert_not_called()
    self.assertEqual(e.get(self.d,'@key'),'a'*64)
 def test_200(self):
    a=[dict(symbol=f'X{i}USDT',turnover24h=str(15000000+i),fundingRate='0') for i in range(205)]
    a+= [dict(symbol='NOUSDT',turnover24h='99999999',fundingRate=''),dict(symbol='NOUSDC',turnover24h='99999999',fundingRate='1')]
    x=e.select_coins(a)
    self.assertEqual((len(x),x[0]['symbol'],x[-1]['symbol']),(200,'X204USDT','X5USDT'))
    self.assertFalse(e.select_coins([dict(symbol='LOWUSDT',turnover24h='9999999',fundingRate='0')]))
    end=e.now()-5000
    with patch.object(e,'public',return_value=a),patch.object(e,'candles',side_effect=lambda sym,t:(sym!='X7USDT',None)),patch.object(e.time,'sleep'),patch.object(e,'log'):
        e.scan(self.d,end,False)
    msg=p.handle(self.d,'Монеты',False)
    self.assertIn('199 из 200',msg)
    self.assertIn('Пропущены\nX7USDT',msg)
    self.assertEqual(msg,p.handle(self.d,'/coins',False))
    self.assertIn(['Монеты'],p.KEYS)
