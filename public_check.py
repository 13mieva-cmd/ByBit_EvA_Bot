"""Read-only public V5 preflight. No project imports, credentials, redirects or proxies."""
import asyncio
import json
import time
import aiohttp
import websockets


async def check():
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=12),trust_env=False) as client:
        async with client.get("https://api.bybit.com/v5/market/kline",
                params={"category":"linear","symbol":"BTCUSDT","limit":"3","interval":"1"},
                allow_redirects=False) as resp:
            if resp.status!=200:
                raise RuntimeError(f"HTTP {resp.status}")
            payload=await resp.json()
            bars=payload["result"]["list"]
            if payload["retCode"]!=0 or len(bars)!=3 or abs(time.time()-payload["time"]/1000)>3:
                raise RuntimeError("Некорректный ответ REST или рассинхронизация часов")
            if any(int(a[0])-int(b[0])!=60000 for a,b in zip(bars,bars[1:])):
                raise RuntimeError("Пропуск минутных свечей")
    topics={"publicTrade.BTCUSDT","orderbook.50.BTCUSDT"}
    async with websockets.connect("wss://stream.bybit.com/v5/public/linear",proxy=None,open_timeout=12) as ws:
        await ws.send(json.dumps({"op":"subscribe","args":sorted(topics)}))
        async with asyncio.timeout(20):
            while topics:
                msg=json.loads(await ws.recv())
                if msg.get("data") and abs(time.time()-msg.get("ts",0)/1000)<3:
                    topics.discard(msg.get("topic"))
    print("OK • публичные REST, сделки и стакан. Приватное API не проверялось.")


if __name__=="__main__":
    try:
        asyncio.run(check())
    except Exception as exc:
        raise SystemExit("Проверка не пройдена • "+(str(exc) if type(exc)==RuntimeError else type(exc).__name__))
