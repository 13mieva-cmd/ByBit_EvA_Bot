# EVA Demo replacement candidate, exact deployed base a9f45bf2cb9957a051db49b6e6efb76a7d7fa63f

This is the separate ByBit_EvA_Bot, not new-mart or quant/EVE_auto_Bot.
Actual service start python EVA-treiding.py; fallback bot.py/Procfile now point to that same worker.
No live endpoint, no real account keys, no autonomous entry on startup. No deployment or exchange
commands were executed when creating this candidate. Profitability is unproven.

## Strategy and corrected execution

- Retain original 4s impulse detector: >=60,000 USDT, >=8× previous 5min average, >=75% aggressive
  direction, .45–1.8% movement, BTC .25%/2m guard and .35% alpha, 24h pump/funding checks,
  liquid USDT perpetuals >=60m 24h turnover. EMA 50/200 uses confirmed 1m candles; ADX, directional
  tape, wall/erosion, stricter RANGE eligibility retained. Current deployed scanner has only 7 eligible
  symbols; no promise of signal count.
- Instead of a blind 45s passive order, watch 40% retracement after original immutable 4s impulse,
  require real zone touch, subsequent recross and >=3 post-extreme directional prints / >=60% recent
  aggressive directional notional (1.5s), fresh book and BTC, no origin break, and remaining retrace
  >=25% of original move. Ten seconds maximum from signal (config range 8–12). Old card does not
  bypass confirmed continuation or safety gates. Bound IOC inside confirmation window and <=0.08% adverse
  quote, immutable limit/tick and executable displayed depth before setup, after REST and immediately
  before submission. No chasing or market entry fallback; cancel/unknown reserved until terminal.
- Structural stop from original impulse origin+buffer/ATR×3, never clip a wide requirement to 1.8%;
  reject if raw/worst-fill distance >1.8%, no fixed arbitrary 1.1% minimum. Size down from nominal <=100
  to modeled risk <=1.90 USDT including conservative actual entry/exit fees, buffer and adverse stop slip.
  No exchange guarantee of maximum realized loss. If all 3 legs cannot meet qty step/min notional, reject.
- On actual verified IOC fills recalc quantity/fees and target ladder from actual average while preserving
  original stop. 3 equal quantity parts (residue to third); TP1 max(.6R, costs plus .05 USDT net floor),
  TP2 >=1.2R and >=one tick beyond TP1, TP3 >=2R and >TP2. First full leg's exact execution-ID/fee
  proof must reach net floor before moving remaining stop to cost-aware BE. Exchange readback only marks BE;
  a failed update never marks BE. First 90s after actual entry execution, 300s after verified positive full
  first-leg execution. Stop and timeout reduce only own confirmed remaining qty. Closed cooloff 600s,
  cancelled watch/empty confirmed IOC 300s, persisted.
- All exchange actions limited to exact linked owned Demo orders and positions. Persist pending intent
  atomically before any submit. IOC Cancelled partial is a fill only if exact sum of actual dedup executions,
  order identity and one-way position/average match. Unknown response/order/cancel keeps reservation;
  never blind resubmit. Full active and conditional orders/positions paginate; unknown foreign exposure
  blocks entries. TP/owned exit attempts persisted before request. Stop linked by exact parent/symbol/index,
  opposite side and trigger. No adoption of unrelated positions. Reconciliation REST required; private WS only
  wakes the guard, not fill inference. No estimated PnL written to verified ledger. Close PnL is the
  exchange’s matched exit order IDs and exact verified full qty; fee fields shown only if supplied.
- Retain and atomically migrate /data/state.json; old journal values not deleted/recomputed, legacy outcomes
  labelled not verified by new code, old conservative daily guard retained until UTC rollover. New verified
  trades separately reported. Malformed state/missing persistent mount fail closed. If old legacy owner exists
  without exact order linkage, entries stay blocked, no auto-recovery or external position mutation; require
  explicit reconciliation before enable. Existing volume id/name unchanged (bybit_eva_bot-volume, /data).
- Explicit current Demo policy: margin 10 USDT, leverage 10x, max3, daily loss 15, 3 consecutive losses,
  default risk cap 1.90. Canonical names in .env.example; legacy Railway names (TRADE_MARGIN_USDT,
  MAX_OPEN_POSITIONS, MAX_DAILY_LOSS_PCT, VOLUME_SPIKE_MULT and other old aliases) not applied to silently
  widen limits. Effective config printed without credentials. Read-only isolated mode and one-way flat symbol
  leverage readback mandatory before entry; no account-wide margin mode change, no LIVE route.
- No trade-card Telegram call under execution lock. Bounded queue, 3s send timeout; missed notices logged.
  Old button Backtest explains historical minute proxy is not current strategy validation.

## Validation

31 offline tests passed on actual user entrypoint and new component tests, with fake API/Telegram/chart only.
Includes startup paused/history intact, true pullback book checks, structural no-clipping, durable unknown IOC
across restart, partial Cancelled exact fills, 3 TPs, BE failure/readback, foreign lock, no fabricated realized PnL,
pagination and exact close attribution. No live API payload or margin-mode readback verified; failure blocks entries.

Partial real public-trades replay in EVA_REPLAY_RESULTS.txt and EVA_REPLAY_METHOD.md (SOL, NEAR, BTC, Dec22–23,
official gzip validated): passive45s worst fees n5 −0.4004 USDT, confirm10s n2 −0.2293 (expectancy −.1146,
vs −.0801 passive). Both negative and too small to establish edge; no L2/queue/ATR/context/rolling 24h/funding
or real fill proof. Replay confirmation approximates directional tape recross, not exact production
25% chase/0.08% IOC cap. Source data not bundled. No parameters softened to force a signal.

Before authorized replacement: old EVA auto and pending entry paused, direct Demo positions and all ordinary/
conditional active orders at zero (or explicitly proven ownership migration), verified dedicated account/isolated mode,
same volume and latest exact Git source. Do not auto-rollback to old unsafe version that could resume persisted auto;
normal Git history and old deployment snapshot remain recovery references. Deploy starts paused, reconcile and
verify actual 0/0 and no pending/legacy blockers before explicit user Start. Public source repo must not receive secrets.

## EVA SHADOW A/B/C — default
`EVA_SHADOW_ONLY=true` (default) is a **public-data-only model**, not a trading mode.
It neither reads private exchange state nor opens/changes/cancels exchange orders.
The API client rejects all authenticated requests and all POST requests in this mode,
does not load Demo credentials, and private WS is not started. The Telegram status
does not imply an exchange account audit. Existing unresolved local trade state blocks
startup rather than making shadow take custody of it. Before deployment pause prior
worker and verify actual Demo positions AND all working/conditional orders are empty.
Only a separate authorized environment change to `EVA_SHADOW_ONLY=false` restores the
previous Demo-only execution path, still starts paused and subject to full reconciliation.
No automatic switch based on simulated profitability.

Same EVA 4-second detector, closed 1m context and continuation after observed pullback,
same freshly validated IOC-bound quote sizing, structural stop and $1.90 maximum
**modeled** initial risk ($100 nominal, $10 margin x10, 3 concurrent episodes).
The cohort is independent of exchange balances and actual daily loss; there are no
orders and no actual risk incurred. No more than three episodes active in total.
For an admitted episode model a full fill at the fixed adverse IOC limit if displayed
depth is sufficient. This is an assumption, not a fill; queue, network latency,
partial fills, impact, funding and liquidation are not reproduced.
A: entire quantity at the first cost-aware TP target. B: equal thirds, targets
0.6/1.2/2R with the existing fee floor, residual cost-aware BE after model TP1.
C: entire quantity, activate trailing after same TP1 threshold is observed, then
monotone 1R trailing stop with fee-aware BE floor. All use same initial stop; pre-TP1
90s timeout, B/C after TP1/activation 300s expiry from entry. Exit uses subsequent
fresh uncrossed depth sufficient for size, conservative taker fees 0.055% per side
and exit adverse slippage 0.05%. For limit-like TP require fresh aligned tape at or
through target and executable modeled exit price through target. This deliberately
does not assume a fill from price touch. B executes at most one leg per book update;
no sharing of depth between alternatives because strategies are counterfactual.
Stop can exceed risk in gaps; target attainment and profit not guaranteed.

`/data/eva-shadow-v1.jsonl` is append-only, fsync'd, with 64 MiB hard cap and 100 MiB
free-space reserve. Capture stops on cap or I/O failure; no existing data is deleted.
Signals rejected at candidate gates, admitted entry metadata/UTC timing, sampled
(1s) top-five bid/ask/print, signed four-second trade aggression, top-of-book OFI
(quantity change proxy, not full-depth institutional order flow), and wall erosion
flags (not proven absorption) are recorded. MFE/MAE use executable exit quotes,
both price and R. Exit model records fees, adverse slippage and reason separately.
No genuine exchange execution is written to this file. Data gaps >3s, disconnect,
shutdown and unfinished restart records censor or exclude the whole cohort;
report coverage and selection bias. A full sample could exceed cap; inspect status
before collecting more, export the journal rather than deleting history.

`python eva_shadow_report.py /data/eva-shadow-v1.jsonl` computes paired outcomes
only, net, expectancy, PF, close-order cumulative drawdown, fees and slippage,
MFE/MAE, rejects and incomplete/censored counts; split by UTC day and regime,
chronological 70/30 day holdout and expanding prior-days/test-day walk-forward
(no tuning or winner selection built in). Telegram Statistics/Backtest show summary.
Aim for at least 100–200 *complete paired* outcomes over multiple regimes/days
before choosing; 100 is a minimum diagnostic, not statistical proof. Judge net
reward relative to costs and risk, not a new rigid gate. Preserve model version
and evaluate future holdout without tuning. Prior 2-day SOL/NEAR/BTC public trades
replay is negative and incomplete; cannot generate actual historical L2, depth
or queue/absorption for this A/B/C experiment. No 30–90d synchronized L2 dataset
was available; do not invent it. Collect real public data prospectively.
