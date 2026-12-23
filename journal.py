"""Постоянный журнал сделок AMD-бота."""
from __future__ import annotations

import os
import sqlite3
from contextlib import contextmanager
from typing import Any, Iterator, Optional


class TradeJournal:
    def __init__(self, state_dir: str):
        os.makedirs(state_dir, exist_ok=True)
        self.path = os.path.join(state_dir, "trades.db")
        with self._db() as db:
            db.execute(
                """
                CREATE TABLE IF NOT EXISTS trades (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    opened_ms INTEGER NOT NULL,
                    closed_ms INTEGER,
                    symbol TEXT NOT NULL,
                    side TEXT NOT NULL,
                    grade TEXT,
                    range_low REAL,
                    range_high REAL,
                    range_width_pct REAL,
                    extreme REAL,
                    sweep_depth REAL,
                    vol_ratio REAL,
                    entry REAL,
                    sl REAL,
                    tp1 REAL,
                    tp2 REAL,
                    qty REAL,
                    risk_usdt REAL,
                    rr REAL,
                    mae_r REAL DEFAULT 0,
                    mfe_r REAL DEFAULT 0,
                    pnl REAL,
                    r_multiple REAL,
                    reason TEXT
                )
                """
            )

    @contextmanager
    def _db(self) -> Iterator[sqlite3.Connection]:
        db = sqlite3.connect(self.path)
        db.row_factory = sqlite3.Row
        try:
            yield db
            db.commit()
        finally:
            db.close()

    def open_trade(self, row: dict[str, Any]) -> int:
        columns = (
            "opened_ms", "symbol", "side", "grade", "range_low", "range_high",
            "range_width_pct", "extreme", "sweep_depth", "vol_ratio", "entry",
            "sl", "tp1", "tp2", "qty", "risk_usdt", "rr",
        )
        values = [row.get(name) for name in columns]
        placeholders = ", ".join("?" for _ in columns)
        with self._db() as db:
            cursor = db.execute(
                f"INSERT INTO trades ({', '.join(columns)}) VALUES ({placeholders})",
                values,
            )
            return int(cursor.lastrowid)

    def update_excursions(self, trade_id: int, mae_r: float, mfe_r: float) -> None:
        if trade_id <= 0:
            return
        with self._db() as db:
            db.execute(
                "UPDATE trades SET mae_r = ?, mfe_r = ? WHERE id = ? AND closed_ms IS NULL",
                (mae_r, mfe_r, trade_id),
            )

    def close_trade(
        self,
        trade_id: int,
        *,
        closed_ms: int,
        pnl: float,
        r_multiple: Optional[float],
        mae_r: float,
        mfe_r: float,
        reason: str,
    ) -> None:
        if trade_id <= 0:
            return
        with self._db() as db:
            db.execute(
                """
                UPDATE trades
                SET closed_ms = ?, pnl = ?, r_multiple = ?, mae_r = ?, mfe_r = ?, reason = ?
                WHERE id = ?
                """,
                (closed_ms, pnl, r_multiple, mae_r, mfe_r, reason, trade_id),
            )

    def summary(self) -> dict[str, Any]:
        with self._db() as db:
            rows = db.execute(
                "SELECT pnl, r_multiple FROM trades WHERE closed_ms IS NOT NULL"
            ).fetchall()
        closed = len(rows)
        wins = sum(1 for row in rows if (row["pnl"] or 0) > 0)
        losses = sum(1 for row in rows if (row["pnl"] or 0) < 0)
        pnl = sum(float(row["pnl"] or 0) for row in rows)
        r_values = [float(row["r_multiple"]) for row in rows if row["r_multiple"] is not None]
        avg_r = sum(r_values) / len(r_values) if r_values else 0.0
        return {
            "closed": closed,
            "wins": wins,
            "losses": losses,
            "pnl": pnl,
            "avg_r": avg_r,
            "expectancy_r": avg_r,
        }
