"""EVA-treiding: точка входа 24/7 воркера AMD-бота."""
from __future__ import annotations

import asyncio
import html
import logging
import signal
import sys

from amd_engine import AMDEngine
from bybit_client import BybitClient, BybitWebSocket, parse_kline_message
from config import Config, ConfigError, setup_logging
from tg_bot import LogBuffer, TelegramUI

log = logging.getLogger("eva")


class App:
    def __init__(self, cfg: Config, logs: LogBuffer):
        self.cfg = cfg
        self.client = BybitClient(cfg)
        self.ui = TelegramUI(cfg, logs)
        self.engine = AMDEngine(cfg, self.client, self.ui.notify)
        self.ui.attach(self.engine, self.refresh_symbols)
        self.public = BybitWebSocket(
            cfg.ws_public_url, self.on_public, self.client, on_reconnect=self.engine.resync
        )
        self.private = BybitWebSocket(
            cfg.ws_private_url, self.on_private, self.client, private=True,
            on_reconnect=self.engine.reconcile,
        )
        self.stop_event = asyncio.Event()
        self._refresh_lock = asyncio.Lock()

    async def on_public(self, message: dict) -> None:
        if not message["topic"].startswith("kline."):
            return
        symbol, interval, candles = parse_kline_message(message)
        for candle in candles:
            await self.engine.on_kline(symbol, interval, candle)

    async def on_private(self, message: dict) -> None:
        if message["topic"].startswith("position"):
            for item in message.get("data", []):
                await self.engine.on_position(item)

    async def refresh_symbols(self) -> int:
        async with self._refresh_lock:
            symbols = await self.client.top_symbols(self.cfg.top_pairs_count)
            if not symbols:
                raise RuntimeError("Получен пустой список пар")
            await self.engine.set_symbols(symbols)
            await self.public.set_topics(self.engine.topics())
            log.info("Список пар обновлён: %s", ",".join(symbols))
            return len(symbols)

    async def refresh_loop(self) -> None:
        delay = self.cfg.top_refresh_hours * 3600
        while True:
            await asyncio.sleep(delay)
            try:
                await self.refresh_symbols()
                delay = self.cfg.top_refresh_hours * 3600
            except Exception:
                log.exception("Не удалось обновить список пар, повтор через 5 минут")
                delay = 300

    async def reconcile_loop(self) -> None:
        loop = asyncio.get_running_loop()
        synced_at = loop.time()
        while True:
            await asyncio.sleep(self.cfg.reconcile_seconds)
            try:
                if loop.time() - synced_at > 1800:
                    await self.client.sync_time()
                    synced_at = loop.time()
                await self.engine.reconcile()
                # подписки для позиций, принятых на сопровождение
                await self.public.set_topics(self.engine.topics())
            except Exception:
                log.exception("Ошибка сверки позиций")

    async def run(self) -> int:
        sender = asyncio.create_task(self.ui.sender(), name="tg-sender")
        tasks: list[asyncio.Task] = []
        exit_code = 0
        try:
            await self.client.open()
            await self.client.load_instruments()
            await self.client.prepare_account()
            await self.engine.start()
            await self.refresh_symbols()
            await self.private.set_topics(["position"])

            tasks = [
                asyncio.create_task(self.public.run(), name="ws-public"),
                asyncio.create_task(self.private.run(), name="ws-private"),
                asyncio.create_task(self.ui.polling(), name="tg-polling"),
                asyncio.create_task(self.refresh_loop(), name="refresh"),
                asyncio.create_task(self.reconcile_loop(), name="reconcile"),
            ]
            await self.ui.notify(
                f"🤖 EVA-treiding запущен [{self.cfg.mode}]. "
                f"{'⏸ Пауза' if self.engine.paused else '▶️ Торговля включена'}. Меню: /menu"
            )

            stopper = asyncio.create_task(self.stop_event.wait())
            done, _ = await asyncio.wait([*tasks, stopper], return_when=asyncio.FIRST_COMPLETED)
            if stopper not in done:
                # критическая задача не должна завершаться: выходим, Railway перезапустит
                for task in done:
                    log.error("Задача %s завершилась", task.get_name(),
                              exc_info=None if task.cancelled() else task.exception())
                exit_code = 1
            stopper.cancel()
        except Exception as exc:
            log.exception("Ошибка запуска")
            await self.ui.notify(f"🚨 EVA-treiding не запустился: {html.escape(str(exc))[:800]}")
            exit_code = 1
        finally:
            log.info("Остановка…")
            await self.public.stop()
            await self.private.stop()
            await self.engine.drain()
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            await self.ui.shutdown()
            sender.cancel()
            await asyncio.gather(sender, return_exceptions=True)
            await self.client.close()
        return exit_code


async def main() -> int:
    try:
        cfg = Config.from_env()
    except ConfigError as exc:
        print(f"Ошибка конфигурации: {exc}", file=sys.stderr)
        return 2
    setup_logging(cfg.log_level)
    logs = LogBuffer()
    logging.getLogger().addHandler(logs)

    app = App(cfg, logs)
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, app.stop_event.set)
        except NotImplementedError:  # Windows
            signal.signal(sig, lambda *_: loop.call_soon_threadsafe(app.stop_event.set))
    return await app.run()


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
