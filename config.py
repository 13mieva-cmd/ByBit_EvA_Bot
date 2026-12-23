"""Настройки бота. Все значения читаются из переменных окружения."""
from __future__ import annotations

import logging
import os
import sys
from dataclasses import dataclass


class ConfigError(RuntimeError):
    pass


def _str(name: str, default: str = "") -> str:
    return os.environ.get(name, default).strip()


def _int(name: str, default: int) -> int:
    raw = _str(name)
    try:
        return int(raw) if raw else default
    except ValueError as exc:
        raise ConfigError(f"{name}: ожидается целое число, получено {raw!r}") from exc


def _float(name: str, default: float) -> float:
    raw = _str(name)
    try:
        return float(raw) if raw else default
    except ValueError as exc:
        raise ConfigError(f"{name}: ожидается число, получено {raw!r}") from exc


def _bool(name: str, default: bool) -> bool:
    raw = _str(name).lower()
    if not raw:
        return default
    if raw in {"1", "true", "yes", "on"}:
        return True
    if raw in {"0", "false", "no", "off"}:
        return False
    raise ConfigError(f"{name}: ожидается true/false, получено {raw!r}")


@dataclass(frozen=True)
class Config:
    # Доступы
    api_key: str
    api_secret: str
    tg_token: str
    tg_admin_id: int
    mode: str

    # Лимиты и объём
    top_pairs_count: int
    max_open_positions: int
    max_same_side: int
    trade_margin_usdt: float
    risk_usdt: float
    leverage: int
    allow_grade_b: bool
    max_daily_loss_pct: float
    max_consecutive_losses: int

    # Стратегия AMD
    range_lookback: int
    range_min_pct: float
    range_max_pct: float
    range_min_touches: int
    range_touch_tol: float
    range_ttl_candles: int
    entry_zone: float
    sweep_max_depth: float
    sweep_timeout_candles: int
    volume_lookback: int
    volume_spike_mult: float
    btc_filter_pct: float
    sl_buffer_pct: float
    cooldown_minutes: int

    # Фильтры исполнения
    taker_fee_roundtrip: float
    min_rr: float
    max_spread_pct: float
    funding_block_minutes: int
    funding_block_rate: float
    be_trigger: float
    be_offset_pct: float
    tp1_fraction: float
    tp1_path: float
    max_signal_age_sec: int
    reset_pause_candles: int
    notify_skips: bool

    # Служебное
    top_refresh_hours: float
    reconcile_seconds: int
    manage_external: bool
    autostart: bool
    state_dir: str
    log_level: str
    excluded_coins: frozenset

    @property
    def rest_url(self) -> str:
        return "https://api-demo.bybit.com" if self.mode == "DEMO" else "https://api.bybit.com"

    @property
    def ws_public_url(self) -> str:
        # Demo использует рыночные данные основного контура
        return "wss://stream.bybit.com/v5/public/linear"

    @property
    def ws_private_url(self) -> str:
        host = "stream-demo" if self.mode == "DEMO" else "stream"
        return f"wss://{host}.bybit.com/v5/private"

    @classmethod
    def from_env(cls) -> "Config":
        required = ("BYBIT_API_KEY", "BYBIT_API_SECRET", "TELEGRAM_BOT_TOKEN", "TELEGRAM_ADMIN_ID")
        missing = [name for name in required if not _str(name)]
        if missing:
            raise ConfigError("Не заданы переменные окружения: " + ", ".join(missing))

        mode = _str("BYBIT_MODE", "DEMO").upper()
        if mode not in {"DEMO", "MAINNET"}:
            raise ConfigError("BYBIT_MODE должен быть DEMO или MAINNET")

        stable = "USDC,USDE,USDT,DAI,TUSD,FDUSD,USDD,PYUSD,BUSD,USD1,RLUSD,USDTB,XAU,XAG,XAUT,PAXG"
        excluded = frozenset(
            c.strip().upper() for c in _str("EXCLUDED_COINS", stable).split(",") if c.strip()
        )

        cfg = cls(
            api_key=_str("BYBIT_API_KEY"),
            api_secret=_str("BYBIT_API_SECRET"),
            tg_token=_str("TELEGRAM_BOT_TOKEN"),
            tg_admin_id=_int("TELEGRAM_ADMIN_ID", 0),
            mode=mode,
            top_pairs_count=_int("TOP_PAIRS_COUNT", 30),
            max_open_positions=min(_int("MAX_OPEN_POSITIONS", 3), 3),
            max_same_side=min(_int("MAX_SAME_SIDE", 2), 2),
            trade_margin_usdt=_float("TRADE_MARGIN_USDT", 250.0),
            risk_usdt=_float("RISK_USDT", 15.0),
            leverage=_int("LEVERAGE", 10),
            allow_grade_b=False,  # Grade B без всплеска объёма даёт слабые входы
            max_daily_loss_pct=_float("MAX_DAILY_LOSS_PCT", 5.0),
            max_consecutive_losses=_int("MAX_CONSECUTIVE_LOSSES", 2),
            range_lookback=_int("RANGE_LOOKBACK", 16),
            range_min_pct=_float("RANGE_MIN_PCT", 1.0) / 100,
            range_max_pct=_float("RANGE_MAX_PCT", 2.5) / 100,
            range_min_touches=_int("RANGE_MIN_TOUCHES", 2),
            range_touch_tol=_float("RANGE_TOUCH_TOL", 0.12),
            range_ttl_candles=_int("RANGE_TTL_CANDLES", 16),
            entry_zone=_float("ENTRY_ZONE", 0.45),
            sweep_max_depth=_float("SWEEP_MAX_DEPTH", 0.35),
            sweep_timeout_candles=_int("SWEEP_TIMEOUT_CANDLES", 4),
            volume_lookback=_int("VOLUME_LOOKBACK", 20),
            volume_spike_mult=_float("VOLUME_SPIKE_MULT", 2.0),
            btc_filter_pct=_float("BTC_FILTER_PCT", 0.8) / 100,
            sl_buffer_pct=_float("SL_BUFFER_PCT", 0.15) / 100,
            cooldown_minutes=_int("COOLDOWN_MINUTES", 60),
            taker_fee_roundtrip=_float("TAKER_FEE_ROUNDTRIP_PCT", 0.11) / 100,
            min_rr=max(_float("MIN_RR", 1.8), 1.8),
            max_spread_pct=_float("MAX_SPREAD_PCT", 0.08) / 100,
            funding_block_minutes=_int("FUNDING_BLOCK_MINUTES", 15),
            funding_block_rate=_float("FUNDING_BLOCK_RATE_PCT", 0.05) / 100,
            be_trigger=_float("BE_TRIGGER", 0.5),
            be_offset_pct=_float("BE_OFFSET_PCT", 0.12) / 100,
            tp1_fraction=_float("TP1_FRACTION", 0.5),
            tp1_path=_float("TP1_PATH", 0.5),
            max_signal_age_sec=_int("MAX_SIGNAL_AGE_SEC", 30),
            reset_pause_candles=_int("RESET_PAUSE_CANDLES", 4),
            notify_skips=_bool("NOTIFY_SKIPS", True),
            top_refresh_hours=_float("TOP_REFRESH_HOURS", 4.0),
            reconcile_seconds=_int("RECONCILE_SECONDS", 15),
            manage_external=_bool("MANAGE_EXTERNAL", True),
            autostart=_bool("AUTOSTART", mode == "DEMO"),
            state_dir=_str("STATE_DIR", "."),
            log_level=_str("LOG_LEVEL", "INFO").upper(),
            excluded_coins=excluded,
        )
        cfg._validate()
        return cfg

    def _validate(self) -> None:
        checks = (
            (self.tg_admin_id > 0, "TELEGRAM_ADMIN_ID должен быть положительным числом"),
            (1 <= self.top_pairs_count <= 100, "TOP_PAIRS_COUNT: от 1 до 100"),
            (self.max_open_positions >= 1, "MAX_OPEN_POSITIONS: минимум 1"),
            (1 <= self.max_same_side <= self.max_open_positions, "MAX_SAME_SIDE: от 1 до лимита позиций"),
            (self.trade_margin_usdt > 0, "TRADE_MARGIN_USDT должен быть больше 0"),
            (self.risk_usdt > 0, "RISK_USDT должен быть больше 0"),
            (1 <= self.leverage <= 50, "LEVERAGE: от 1 до 50"),
            (0 < self.max_daily_loss_pct < 100, "MAX_DAILY_LOSS_PCT: от 0 до 100"),
            (0 < self.range_min_pct < self.range_max_pct, "Неверные границы ширины диапазона"),
            (self.range_min_touches >= 2, "RANGE_MIN_TOUCHES: минимум 2"),
            (0 < self.range_touch_tol < 0.5, "RANGE_TOUCH_TOL: от 0 до 0.5"),
            (0 < self.entry_zone <= 0.5, "ENTRY_ZONE: от 0 до 0.5"),
            (self.range_lookback <= 60 and self.volume_lookback <= 50, "Слишком большой lookback"),
            (0 < self.be_trigger < 1, "BE_TRIGGER: от 0 до 1"),
            (0 < self.tp1_fraction < 1, "TP1_FRACTION: от 0 до 1"),
            (0 < self.tp1_path < 1, "TP1_PATH: от 0 до 1"),
        )
        for ok, message in checks:
            if not ok:
                raise ConfigError(message)


def setup_logging(level: str) -> None:
    logging.basicConfig(
        level=getattr(logging, level, logging.INFO),
        format="%(asctime)s level=%(levelname)s module=%(name)s msg=%(message)s",
        stream=sys.stdout,
        force=True,
    )
    logging.getLogger("aiogram.event").setLevel(logging.WARNING)
