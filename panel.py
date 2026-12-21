import os,time,sqlite3,json,io,csv,threading,secrets
from transport import request,log,now,require,D
from eva import get,save,positions,rows,account,reconcile,capacity,MAX

KEYS=[['Статус','Статистика'],['Мои сделки','Бэктест'],['Подключить авто-торговлю','Отключить авто-торговлю'],['Я вышел','Сброс'],['Экспорт','Сигналы'],['Монеты']]
mutex=threading.RLock()
healthy=0

def allowed(db):
    return time.monotonic()<healthy and get(db,'@enabled',False) and now()<get(db,'@until',0)

def call(method,params):
    if isinstance(params,bytes):
        body=params
        mime='multipart/form-data; boundary=EVAfile'
    else:
        body=json.dumps(params)
        mime='application/json'
    r=request('api.telegram.org','/bot'+os.environ['TELEGRAM_BOT_TOKEN']+'/'+method,body,{'Content-Type':mime})
    require(r['ok'] is True)
    return r['result']

def authorized(m,chat):
    return (m.get('chat',{}).get('type')=='private' and m['chat']['id']==chat
        and m.get('from',{}).get('id')==chat and not m['from'].get('is_bot',True)
        and not any(k.startswith('forward') or k in ('via_bot','sender_chat') for k in m)
        and 0<=now()//1000-m.get('date',0)<90)

def entries(db,event):
    return [json.loads(d) for d, in db.execute('select data from journal where event=? and ms>=? order by ms desc',(event,get(db,'@since',0)))]

def handle(db,text,armed):
    if text in ('Монеты','/coins'):
        data=get(db,'@coins')
        if not data:return 'Жду первого сканирования. Список обновляется каждые 5 минут.'
        stamp=time.strftime('%d.%m %H:%M UTC',time.gmtime(data['end']/1000))
        ok,miss=data['checked'],data['skipped']
        title=f"Bybit · {stamp} · проверено {len(ok)} из {len(ok)+len(miss)}"
        if now()-data['end']>400000:title+=' · данные устарели'
        return title+'\nПо обороту за 24 ч от 15 млн USDT\n'+', '.join(ok)+('\nПропущены\n'+', '.join(miss) if miss else '')
    if 'live' in text.lower():return 'LIVE отсутствует. Только Bybit Demo.'
    if text in ('Отключить авто-торговлю','Пауза Demo','/pause'):
        save(db,'@enabled',False)
        return 'Новые входы остановлены. Позиции не закрывались.'
    if text in ('Подключить авто-торговлю','Включить Demo','/enable'):
        if not armed or not get(db,'@ready') or get(db,'@until',now()+1_000)<=now() or time.monotonic()>=healthy:return 'Включение недоступно. Проверь настройки Demo и срок теста.'
        with mutex:
            save(db,'@enabled',False)
            ps=reconcile(db,False)
            require(ps is not False and capacity(len(ps),*account()))
            if not get(db,'@until'):save(db,'@until',now()+604800000)
            save(db,'@enabled',True)
            log('demo_enabled')
        return 'EVA Demo включена. До пяти позиций по 1 000 USDT номинала.'
    if text=='Я вышел':
        if not armed:return 'Demo не настроено.'
        with mutex:
            state=reconcile(db,False)
        return 'Проверка не завершена. Дождись сверки.' if state is False else f'Открыто {len(state)}. Команда ничего не закрывает.'
    if text=='Сброс':
        code='Подтвердить '+secrets.token_hex(3)
        save(db,'@confirm',[code,now()+60000])
        return 'Только период статистики. В течение минуты отправь сообщение\n'+code
    if text.startswith('Подтвердить '):
        code,expiry=get(db,'@confirm',['',0])
        if text==code and now()<expiry:
            save(db,'@since',now())
            save(db,'@confirm',['',0])
            return 'Период обновлён. История сохранена.'
        return 'Подтверждение недействительно.'
    if text=='Статистика':
        pnl=[D(x['pnl']) for x in entries(db,'closed')]
        lines=[]
        for name in ('Squeeze LONG','Pump Reversal SHORT','Impulse Pullback','legacy'):
            def group(event):
                return [x for x in entries(db,event) if x.get('strategy','legacy')==name]
            done=group('closed')
            lines.append(f"{name} · сигналов {len(group('signal'))} · прошли {sum(bool(x['passed']) for x in group('filter'))} · защищено {len(group('protected'))} · закрыто {len(done)} · PnL {sum(D(x['pnl']) for x in done):.2f}")
        return '\n'.join(lines)+'\n'+f'DEMO · закрыто {len(pnl)} · прибыльных {sum(x>0 for x in pnl)} · закрытый PnL {sum(pnl):.3f} USDT. Funding отдельно не учтён.'
    if text in ('Бэктест','Сигналы'):
        sig=entries(db,'signal')
        return f'Фактические сигналы за период, без исторического бэктеста. LONG {sum(x["side"]==1 for x in sig)}, SHORT {sum(x["side"]==-1 for x in sig)}\n'+' '.join(x['symbol'] for x in sig[:10])
    if text=='Мои сделки':
        active=[]
        for k,v in db.execute("select k,v from state where k not like '@%'"):
            t=json.loads(v)
            if not t.get('done'):active.append(f"{k} {'LONG' if t['s']==1 else 'SHORT'} вход {t.get('entry','?')} объём {t.get('qty','?')} SL {t['sl']} "+('сверка' if t.get('pending') else ''))
        return 'По журналу Demo\n'+'\n'.join(active+[f"{x['symbol']} {x['pnl']} USDT" for x in entries(db,'closed')[:8]] or ['Нет сделок'])
    return 'EVA · DEMO · '+('входы разрешены' if allowed(db) else 'пауза')+'\nЛимит 5 × 1 000 · 10×\n'+get(db,'@status','Ожидание сверки')+'\nДо '+time.strftime('%d.%m %H:%M UTC',time.gmtime(get(db,'@until',0)/1000)) if get(db,'@until') else ('EVA DEMO · готова, нажми Подключить авто-торговлю' if get(db,'@ready') else 'EVA · '+get(db,'@status','ожидание настройки Demo и сверки'))

def export(db,chat):
    out=io.StringIO()
    w=csv.writer(out)
    w.writerow(['utc_ms','event','json'])
    w.writerows(db.execute('select * from journal where ms>=? order by ms',(get(db,'@since',0),)))
    body=f'--EVAfile\r\nContent-Disposition: form-data; name="chat_id"\r\n\r\n{chat}\r\n--EVAfile\r\nContent-Disposition: form-data; name="document"; filename="EVA.csv"\r\nContent-Type: text/csv\r\n\r\n'+out.getvalue()+'\r\n--EVAfile--\r\n'
    call('sendDocument',body.encode())

def read_updates(params):
    global healthy
    import ssl
    for attempt in range(3):
        try:return call('getUpdates',params)
        except ssl.SSLError:
            raise
        except OSError:
            healthy=0
            if attempt==2:raise
            time.sleep(.4*(attempt+1))

def poll(path,armed):
    global healthy
    db=sqlite3.connect(path,timeout=10)
    chat=int(os.environ['TELEGRAM_CHAT_ID'])
    require(chat>0)
    started=now()//1000
    delay=2
    while True:
        try:
            if not healthy:
                if call('getWebhookInfo',{})['url']:
                    log('telegram_webhook_present')
                    raise RuntimeError()
            params=dict(offset=get(db,'@offset',0),timeout=2,allowed_updates=['message'])
            updates=read_updates(params)
            if delay>2:log('telegram_restored_paused')
            healthy=time.monotonic()+20
            if delay==2 and not get(db,'@panel'):
                log('telegram_poll_ok',message='EVA Telegram polling ready')
                save(db,'@panel',True)
            for u in updates:
                if u['update_id']<get(db,'@offset',0):continue
                save(db,'@offset',u['update_id']+1)
                m=u.get('message',{})
                if not authorized(m,chat) or m['date']<=started:continue
                text=m.get('text','')
                if text=='Экспорт':
                    export(db,chat)
                    continue
                try:reply=handle(db,text,armed)
                except Exception:reply='Проверка Demo не пройдена. Проверь журнал.'
                while reply:
                    cut=reply.rfind(', ',0,1900)+2 if len(reply)>1900 else len(reply)
                    if cut<=1:cut=1900
                    call('sendMessage',dict(chat_id=chat,text=reply[:cut],reply_markup=dict(keyboard=KEYS,resize_keyboard=True,is_persistent=True)))
                    reply=reply[cut:]
            for rid,data in db.execute("select rowid,data from journal where event='protected' and rowid>? order by rowid limit 5",(get(db,'@sent',0),)).fetchall():
                save(db,'@sent',rid)
                x=json.loads(data)
                call('sendMessage',dict(chat_id=chat,text=f"DEMO {x.get('strategy','legacy')} · {x.get('phase','legacy')} · {x['symbol']} {'LONG' if x['side']==1 else 'SHORT'} · {x['qty']} @ {x['entry']} · SL {x['stop']} · TP1 {x['tp1']} · TP2 {x['tp2']}"))
            delay=2
            time.sleep(.5)
        except Exception as exc:
            log('telegram_error',error=type(exc).__name__,stack=[(f.name,f.lineno) for f in __import__('traceback').extract_tb(exc.__traceback__)[-4:]])
            healthy=0
            started=now()//1000
            save(db,'@enabled',False)
            log('telegram_unavailable_paused')
            time.sleep(delay)
            delay=min(60,delay*2)

