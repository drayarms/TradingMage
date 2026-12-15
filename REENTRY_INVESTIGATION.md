# Seven-case turning-point reentry investigation

This package uses V40 trading logic, including the emergency kill switch defaulting true and its range multiplier defaulting 0.75. The supplied base command sets the reentry delay bypass false. Diagnostics themselves do not change trading decisions. To reproduce the V38 control, explicitly set `bypass_lower_timeframe_delay_for_range_turning_point_reentries=false` in your base command. Historical outcomes for these seven cases have **not** been run here: the harness uses your existing local Alpaca/Redis endpoint setup.

## Install

Extract this package to a separate folder. Copy its `app/` contents into your existing TradingMage `app/`, replacing matching files. Copy these two new files into the TradingMage project root:

- `reentry_investigation.py`
- `run_reentry_investigation.sh`

Keep your existing `run_local_endpoint.sh`, environment files and current `run_range_cross_test.sh`. The packaged base command is a reference, not a requirement to overwrite your current selections. The runner reads the simple command in your existing base script without executing the full broad plot run. It rejects shell expansions/logic rather than evaluating them.

Activate your normal `.plot_venv` and use the same connectivity setup that already works for your local endpoint. Proxy settings, when needed, are inherited; this harness neither opens an Alpaca proxy nor changes credentials.

```bash
bash ./run_reentry_investigation.sh
```

The runner launches `/backtest/run` once per ticker through your existing endpoint runner. It uses your base command's trading settings, overriding only ticker/start/end. JSON results avoid chart-generation overhead. All dates below are inclusive, 04:00 through 20:00 America/New_York, in **2026**; offsets are derived per date, including November's EST. Alpaca's execution calendar still governs actual tradable bars.

| Ticker | Start | End | Focus |
|---|---|---|---|
| ADBE | July 30 | September 10 | Early-September short and subsequent retry |
| AMAT | August 1 | August 20 | Fourth short attempt near August 12 |
| AMD | October 1 | October 16 | Inspect entry and exit near October 8, then retry |
| CRM | November 9 | November 22 | Short around November 12–15 |
| INTC | September 28 | October 17 | Expected retry near October 8 |
| JPM | November 12 | November 28 | Short entry/exit after November 13 |
| TSLA | September 20 | October 3 | Short around September 25 |

AMD uses the requested October 1–16 window and inspects both entry and exit around October 8. An August alternative remains available if needed:

```bash
bash ./run_reentry_investigation.sh --case AMD --amd-window august
```

## Controls

Preview the seven exact requests without starting the application:

```bash
bash ./run_reentry_investigation.sh --dry-run
```

Run selected cases, or use another simple base command file:

```bash
bash ./run_reentry_investigation.sh --case AMAT
bash ./run_reentry_investigation.sh --case CRM --case JPM
bash ./run_reentry_investigation.sh --base-command ./my_current_command.sh
```

`--output-dir` can name a new directory; existing directories are not overwritten. A case failure is recorded and the remaining cases continue. The batch exits nonzero if any case failed, and still creates a results ZIP for review.

## What to return

The final terminal lines show:

- `investigation.md`: combined human-readable case summaries.
- `reentry_investigation_<timestamp>.zip`: the complete diagnostic bundle.

Attach that **results ZIP** so the actual blockers can be investigated. The downloaded code package is not the results ZIP.

Each ticker folder includes:

- `response.json`: complete endpoint response and effective strategy settings.
- `decisions.csv`: compressed per-side/per-pattern decision spans, with every failed check, cycle ID, latest turning point, prior exit, gradients/reference, HA extremes, FMA/bands, price distances, lower-delay state, session and pending-order status.
- `actual_prepare_calls.csv`: actual production entry-validation calls and results, including limit-fill revalidation. Observation does not call validation a second time.
- `execution_orders.csv`: actual submitted, filled, canceled and expired orders.
- `trades.csv`: actual turning-point fills and exits, including realized P&L and reasons.
- `emergency_snapshots.csv` and `emergency_triggers.csv`: entry-frozen ranges/first fills and emergency liquidation triggers.
- Working/lower candle CSVs and gradient reference candles. Lower context includes up to 14 days of available warmup to help explain a carried entry delay.
- `turning_points.csv`, `universal_veto_witnesses.json`, `diagnostics.json` and `console.log`.

The source-file SHA256 hashes identify the implementation actually used. The harness verifies ticker selection and checks returned trading settings against requested fields present in the effective settings. The manifest preserves all requested arguments. Visual-only parameters may not be meaningful to `/backtest/run`.

## Reading the evidence

Snapshots are collected after exits/before pending orders, and after entries. They use completed indicator rows and the actual simulated quote source. They do not execute policy `ready`, `context` or `prepare` a second time. Actual validation calls execute production exactly once and are observed separately. No live evaluator is instrumented.

A span retains its first/last observation, sample count and price range. Its detailed values belong to the first observation; unchanged-condition spans are compressed. Failed-check counts are observations, not unique missed trades, and several reasons may coexist. Near-miss lists highlight spans with at most two failed checks. Orders/fills must be consulted before concluding that a marker's absence means no attempt occurred.

Each requested window starts **flat**. Indicator warmup is preserved, but positions and retry opportunities from before its start are not recreated. If an expected original trade is absent, extend that case's start before attributing missing retries to entry filters. These runs diagnose actual conditions; they do not estimate counterfactual profits or loosen rules to manufacture desired trades.

Diagnostics are enabled only for this batch via `TRADINGMAGE_REENTRY_DIAGNOSTICS=1`, and are otherwise inactive. The base strategy switches retain their current values. The normal runner is unchanged.

## Validation

319 focused/regression tests passed, including pure condition agreement with production helpers, no state/fill changes from observation, exact seven-case windows and DST offsets, AMD window selection, missing-schema detection and a full fake-endpoint report/ZIP handoff. Python compilation and shell syntax checks passed. Real Alpaca/Redis case executions remain to be performed on your machine.
