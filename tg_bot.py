"""Telegram-интерфейс (aiogram 3.x): меню, карточки позиций, уведомления, логи."""
from __future__ import annotations

import asyncio
import html
import logging
import time
from collections import deque
from typing import Awaitable, Callable, Optional

from aiogram import Bot, Dispatcher, F, Router
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.exceptions import TelegramRetryAfter
from aiogram.filters import Command
from aiogram.types import (
    CallbackQuery, ErrorEvent, InlineKeyboardButton, InlineKeyboardMarkup,
    KeyboardButton, Message, ReplyKeyboardMarkup,
)

from amd_engine import AMDEngine
from config import Config

log = logging.getLogger("telegram")

BTN_START = "▶️ Старт"
BTN_PAUSE = "⏸ Пауза"
BTN_POSITIONS = "📂 Открытые позиции"
BTN_RADAR = "📡 Радар AMD"
BTN_STATS = "📊 Статистика и Баланс"
BTN_REFRESH = "🔄 Обновить топ-30"
BTN_LOGS = "📜 Логи"
BTN_PANIC = "🛑 PANIC CLOSE (Закрыть всё)"
PANIC_CONFIRM_SEC = 60

MENU = ReplyKeyboardMarkup(
    keyboard=[
        [KeyboardButton(text=BTN_START), KeyboardButton(text=BTN_PAUSE)],
        [KeyboardButton(text=BTN_POSITIONS), KeyboardButton(text=BTN_RADAR)],
        [KeyboardButton(text=BTN_STATS), KeyboardButton(text=BTN_REFRESH)],
        [KeyboardButton(text=BTN_LOGS)],
        [KeyboardButton(text=BTN_PANIC)],
    ],
    resize_keyboard=True,
    is_persistent=True,
)


class LogBuffer(logging.Handler):
    """Последние строки лога для кнопки «Логи»."""

    def __init__(self, size: int = 100):
        super().__init__()
        self.lines: deque[str] = deque(maxlen=size)
        self.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s", "%H:%M:%S"))

    def emit(self, record: logging.LogRecord) -> None:
        self.lines.append(self.format(record))


def close_keyboard(symbol: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text=f"❌ Закрыть {symbol}", callback_data=f"close:{symbol}")
    ]])


class TelegramUI:
    def __init__(self, cfg: Config, logs: LogBuffer):
        self.cfg = cfg
        self.logs = logs
        self.bot = Bot(cfg.tg_token, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
        self.dp = Dispatcher()
        self.queue: asyncio.Queue = asyncio.Queue(maxsize=500)
        self.engine: Optional[AMDEngine] = None
        self.refresh: Optional[Callable[[], Awaitable[int]]] = None

    def attach(self, engine: AMDEngine, refresh: Callable[[], Awaitable[int]]) -> None:
        self.engine, self.refresh = engine, refresh
        self.dp.include_router(self._router())

    # ---------- уведомления (не блокируют торговый цикл) ----------

    async def notify(self, text: str, symbol: Optional[str] = None) -> None:
        if self.queue.full():
            log.warning("Очередь уведомлений переполнена, сообщение отброшено")
            return
        self.queue.put_nowait((text, symbol))

    async def sender(self) -> None:
        while True:
            text, symbol = await self.queue.get()
            try:
                for attempt in range(3):
                    try:
                        await self.bot.send_message(
                            self.cfg.tg_admin_id, text,
                            reply_markup=close_keyboard(symbol) if symbol else None,
                        )
                        break
                    except TelegramRetryAfter as exc:
                        await asyncio.sleep(exc.retry_after)
                    except Exception as exc:
                        log.warning("Telegram: отправка не удалась (%s/3): %s", attempt + 1, exc)
                        await asyncio.sleep(2)
            finally:
                self.queue.task_done()

    async def polling(self) -> None:
        await self.dp.start_polling(
            self.bot, handle_signals=False, close_bot_session=False,
            allowed_updates=["message", "callback_query"],
        )

    async def shutdown(self) -> None:
        try:
            await asyncio.wait_for(self.queue.join(), timeout=5)
        except asyncio.TimeoutError:
            log.warning("Не все уведомления отправлены")
        await self.bot.session.close()

    # ---------- обработчики ----------

    def _router(self) -> Router:
        router = Router()
        admin = self.cfg.tg_admin_id
        router.message.filter(F.from_user.id == admin, F.chat.type == "private")
        router.callback_query.filter(F.from_user.id == admin)
        engine = self.engine

        @router.message(Command("start", "menu"))
        async def menu(message: Message) -> None:
            state = "⏸ на паузе" if engine.paused else "▶️ торгует"
            await message.answer(f"EVA-treiding [{self.cfg.mode}]: {state}", reply_markup=MENU)

        @router.message(F.text == BTN_START)
        async def start(message: Message) -> None:
            await message.answer(engine.resume(), reply_markup=MENU)

        @router.message(F.text == BTN_PAUSE)
        async def pause(message: Message) -> None:
            engine.pause()
            await message.answer("⏸ Новые входы отключены. Сопровождение позиций работает.")

        @router.message(F.text == BTN_POSITIONS)
        async def positions(message: Message) -> None:
            rows = await engine.open_positions()
            if not rows:
                await message.answer("Открытых позиций нет.")
                return
            for p in rows:
                side = "LONG" if p["side"] == "Buy" else "SHORT"
                await message.answer(
                    f"<b>{p['symbol']}</b> {side} (Grade {p['grade']})\n"
                    f"Размер: {p['size']}\nВход: <code>{p['entry']}</code>\n"
                    f"SL: <code>{p['sl'] or 'нет'}</code>\n"
                    f"TP1: <code>{p.get('tp1') or 'нет'}</code>"
                    f"{' ✅' if p.get('tp1_done') else ''} | "
                    f"TP2: <code>{p['tp'] or 'нет'}</code>\n"
                    f"PnL: <b>{p['upnl']:+.2f} USDT</b>\n"
                    f"Безубыток: {'✅' if p['be_done'] else '—'}",
                    reply_markup=close_keyboard(p["symbol"]),
                )

        @router.message(F.text == BTN_RADAR)
        async def radar(message: Message) -> None:
            rows = engine.radar()
            if not rows:
                await message.answer("📡 Сейчас нет монет в RANGE_LOCKED или SWEEP_DETECTED.")
                return
            lines = []
            for r in rows:
                if r["phase"] == "SWEEP_DETECTED":
                    side = "SHORT" if r["side"] == "Sell" else "LONG"
                    head = f"⚡ <b>{r['symbol']}</b> вынос → {side}, свеча {r['candles']}"
                else:
                    head = f"🔒 <b>{r['symbol']}</b> боковик"
                lines.append(f"{head}\n{r['low']} … {r['high']} | цена {r['price']}")
            await message.answer("\n".join(lines[:30]))

        @router.message(F.text == BTN_STATS)
        async def stats(message: Message) -> None:
            s = await engine.stats()
            halted = {"streak": "серия убытков", "drawdown": "дневная просадка"}.get(s["halted"])
            status = f"🛑 Kill-Switch: {halted}" if halted else ("⏸ Пауза" if s["paused"] else "▶️ Работает")
            await message.answer(
                f"<b>Режим:</b> {self.cfg.mode} | {status}\n"
                f"Баланс USDT: <b>{s['usdt']:.2f}</b>\n"
                f"Equity: {s['equity']:.2f} | Доступно: {s['available']:.2f}\n"
                f"Сделок сегодня (UTC): {s['trades']}\n"
                f"Побед / убытков / БУ: {s['wins']} / {s['losses']} / {s['breakeven']}\n"
                f"Винрейт: {s['winrate']:.1f}%\n"
                f"Дневной PnL (закрытые): <b>{s['pnl']:+.2f} USDT</b>\n"
                f"Журнал: {s['journal_closed']} сделок, "
                f"PnL {s['journal_pnl']:+.2f} USDT, "
                f"средний {s['journal_avg_r']:+.2f}R"
            )

        @router.message(F.text == BTN_REFRESH)
        async def refresh(message: Message) -> None:
            await message.answer("Обновляю список пар…")
            count = await self.refresh()
            await message.answer(f"✅ В списке {count} пар: {', '.join(engine.watchlist)}")

        @router.message(F.text == BTN_LOGS)
        async def logs(message: Message) -> None:
            text = "\n".join(list(self.logs.lines)[-30:])[-3000:] or "Лог пуст."
            # экранирование после обрезки, чтобы не разрезать HTML-сущности
            await message.answer(f"<pre>{html.escape(text[-2500:])}</pre>")

        @router.message(F.text == BTN_PANIC)
        async def panic(message: Message) -> None:
            stamp = int(time.time())
            keyboard = InlineKeyboardMarkup(inline_keyboard=[[
                InlineKeyboardButton(text="🛑 Да, закрыть всё", callback_data=f"panic:{stamp}"),
                InlineKeyboardButton(text="Отмена", callback_data="panic:cancel"),
            ]])
            await message.answer(
                "Закрыть ВСЕ USDT-позиции по рынку (включая ручные) и поставить паузу?",
                reply_markup=keyboard,
            )

        @router.callback_query(F.data.startswith("panic:"))
        async def panic_confirm(query: CallbackQuery) -> None:
            value = query.data.split(":", 1)[1]
            await query.answer()
            if value == "cancel":
                await query.message.edit_text("Отменено.")
                return
            if time.time() - int(value) > PANIC_CONFIRM_SEC:
                await query.message.edit_text("Подтверждение устарело. Нажмите PANIC CLOSE ещё раз.")
                return
            await query.message.edit_text("Закрываю позиции…")
            sent, errors = await engine.panic_close()
            text = f"🛑 Отправлено на закрытие: {sent}. Бот на паузе."
            if errors:
                text += "\n⚠️ Ошибки, проверьте биржу:\n" + html.escape("\n".join(errors))[:1500]
            await query.message.answer(text)

        @router.callback_query(F.data.startswith("close:"))
        async def close(query: CallbackQuery) -> None:
            symbol = query.data.split(":", 1)[1]
            await query.answer("Закрываю…")
            if await engine.close_position(symbol):
                await self.notify(f"Ордер на закрытие {symbol} отправлен.")
            else:
                await self.notify(f"Позиция {symbol} уже закрыта.")

        @router.errors()
        async def on_error(event: ErrorEvent) -> None:
            log.error("Ошибка команды Telegram", exc_info=event.exception)
            await self.notify(f"⚠️ Команда не выполнена: {html.escape(str(event.exception))[:500]}")

        return router
