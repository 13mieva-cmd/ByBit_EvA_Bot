# EVA-treiding

Бот для USDT-перпетуалов Bybit: боковик на 15m, вынос на 5m, вход после возврата в диапазон.

## Запуск

Нужны переменные окружения:

- `BYBIT_API_KEY`
- `BYBIT_API_SECRET`
- `TELEGRAM_BOT_TOKEN`
- `TELEGRAM_ADMIN_ID`

Полезные режимы:

- `BYBIT_MODE=DEMO` или `MAINNET` (по умолчанию DEMO)
- `AUTOSTART=false` чтобы стартовать на паузе
- `STATE_DIR` для `amd_state.json` и журнала `trades.db`
- `RISK_USDT` — риск до стопа на одну сделку (по умолчанию 15)
- `TRADE_MARGIN_USDT` — потолок маржи на сделку
- `MAX_SAME_SIDE` — максимум позиций в одну сторону

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
.venv/bin/python -m unittest -v
.venv/bin/python EVA-treiding.py
```

## Тейк-профит

После входа бот ставит стоп на всю позицию и два лимитных тейка:

- TP1: 50% объёма на полпути от входа до дальней цели
- TP2: остаток на противоположной границе диапазона
- после исполнения TP1 стоп переносится в безубыток

Доли задаются `TP1_FRACTION` и `TP1_PATH`.

## Размер позиции и журнал

Объём считается от `RISK_USDT` и расстояния до стопа. `TRADE_MARGIN_USDT` ограничивает маржу сверху.

Каждая сделка пишется в `trades.db`: диапазон, глубина выноса, объём, R:R, вход, стоп, тейки, MAE/MFE, PnL и результат в R.
