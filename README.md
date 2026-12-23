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
- `STATE_DIR` для файла `amd_state.json`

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
