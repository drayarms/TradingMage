# TradingMage V41 — normal-range rules and turning-point entry guard

Cumulative patch for your existing TradingMage project. Copy the contents of `app/` into the existing project’s `app/`, replacing matching files; do not create `app/app/`. Copy `run_range_cross_test.sh` to the project root. Keep your existing runner, credentials and environment files. Restart the application.

## Normal range (`range_strategy_enabled`)

Uses completed working-timeframe indicators and HA candles, and the current available execution price:

- Long entry: in a range zone, approaching or projected to approach the lower Bollinger, and latest HA is not bottom-wickless green.
- Short entry: in a range zone, approaching or projected to approach the upper Bollinger, and latest HA is not top-wickless red.
- Long exit: upper-band approach/projection, bottom-wickless green HA, or bearish outside-range zone.
- Short exit: lower-band approach/projection, top-wickless red HA, or bullish outside-range zone.
- `block_range_exit_on_favorable_trend=true` defers **all** normal-range exit triggers during a favorable working HA streak. The exit intent is retained until that streak breaks, including on a doji. Consequently a favorable wickless HA requests an exit but the supplied protection can defer its execution.
- A range-zone end alone does not close existing positions.
- One actual full `position_size` fill per continuous band approach visit. Leaving and returning permits another entry. Failed or unfilled attempts do not consume the visit. Visit state persists in the live ledger.
- No old normal-range ATR sizing, exposure cap, same-side spacing, implicit adverse-FMA exit, or outside-zone retry exception. The old sizing arguments remain in the supplied command as requested, but do not size normal-range entries.
- Explicit optional entry/exit filters retain the values in your supplied command. In particular, the normal-range opposing lower-timeframe trend filters remain true. ATR-based Bollinger proximity is still controlled by `bollinger_proximity_atr_multiple`; removing ATR sizing does not remove that approach definition. Projection still uses `range_bollinger_projection_candles`.

The normal-range book retains its existing single-side inventory; it does not take the opposing side while that book remains open. Execution-session, quote freshness and extended-hours limit-fill rules remain in force.

## Turning-point-only entry guard

New argument, default true in code and supplied command:

```bash
block_range_turning_point_entry_on_opposing_trendy_conditions=true
```

This guard applies **only** to `range_turning_point_enabled`, including original opportunities, delayed releases, both second-chance patterns and pending entry fills. It does not apply to `range_strategy_enabled`, Zone 2 or trend entries and does not close existing positions.

All comparisons use the working timeframe. Cloud boundaries use the spans computed 26 completed candles earlier, matching the cloud plotted at the current candle. Physical FMA/SMA crossings determine gradient reference points, independent of reversed cross labels. Both MA gradients are measured from their values on the latest relevant downward/upward cross candle. Cross references persist across live rolling-history updates and restarts. Without a known cross or sufficient aligned cloud data, these conditions cannot establish a block; other entry guards still apply.

| Side | Cloud/Bollinger placement | Required MA gradients | Block when |
|---|---|---|---|
| Long | Entire cloud and both bands below SMA; bands not entirely below cloud | Both negative from latest downward cross | Price closer to upper band than lower band |
| Short | Entire cloud and both bands above SMA; bands not entirely above cloud | Both positive from latest upward cross | Price closer to lower band than upper band |
| Long | Entire cloud below SMA; both bands below cloud | Both negative from latest downward cross | Price closer to FMA than lower band |
| Short | Entire cloud above SMA; both bands above cloud | Both positive from latest upward cross | Price closer to FMA than upper band |

Placement, gradient signs and distance comparisons are strict. Equal distances do not block. At a cross candle the gradient is zero. “Bands below cloud” means upper band below cloud minimum; “bands above cloud” means lower band above cloud maximum.

The supplied command preserves your baseline values, enables normal range as requested, and adds the new turning-point switch as true. The earlier emergency kill switch and turning-point displacement stop remain unchanged.

Validation uses deterministic local simulations; no Alpaca or Redis-backed market-data run is performed here. See `tests/test_normal_range_revamp_v41.py` for the new regression coverage.

---

## V40 retained behavior


Cumulative patch for the existing TradingMage application, not a standalone installation. Extract into a separate folder, then copy the contents of `app/` into your existing TradingMage `app/`, replacing matching files. Do not create `app/app/`. Copy the updated `run_range_cross_test.sh` to the project root when using the supplied command. Keep your existing `run_local_endpoint.sh` and credential/environment files. Restart the application.

## New endpoint arguments

```bash
range_turning_point_emergency_kill_switch=true \
range_turning_point_emergency_kill_switch_range_multiple=0.75 \
```

Both `/backtest/run` and `/backtest/plot`, the backtester and live settings accept these arguments. The switch defaults true. The multiplier defaults 0.75 and must be finite and strictly positive. The multiplier applies to **both long and short** positions, as clarified.

Your supplied command is retained, including:

```bash
bypass_lower_timeframe_delay_for_range_turning_point_reentries=false \
delay_range_turning_point_entry_on_advanced_lower_timeframe_streak=true \
```

The new stop applies only to the two independent turning-point range books. Other strategy books retain their existing exit policies.

## First-fill snapshot

At the first actual fill of each flat-to-open turning-point position:

1. Consider only completed working-timeframe candles available at that fill. A candle completed exactly at fill time is available; later candles are excluded. Signal/submission time does not anchor a delayed fill.
2. Find the most recent actual Bollinger contact, then work backward to the most recent opposite-band contact, and then to the most recent contact of the first band. The implementation retains the last contact in each alternating same-band run, which is equivalent to this backward search.
3. Use the Bollinger **band value** at each of those three contacts. Take the absolute difference between adjacent contact values, giving two displacements, and average them.
4. Freeze this average, the actual first fill price and `n × average` loss distance for that fill cycle. Later touches, turning points, second chances added to an existing position, or changes to average position cost do not replace them.

A fill cycle lasts until that side's inventory fully closes. All additions belong to the same first-fill stop and are liquidated together. A subsequent flat-to-open original or second-chance entry receives a new snapshot.

Contacts use actual regular-candle OHLC intervals against that completed candle's working Bollinger values. Upper contact requires `low <= upper_band <= high`; lower contact requires `low <= lower_band <= high`. Equality counts. Proximity, projections and HA extremes do not establish these contacts. A candle wholly outside a band without intersecting it does not establish an actual contact with that band.

Repeated contacts of the same band update the endpoint until an opposite-band contact occurs. Contacts are not restricted to shaded range zones, nor reset at turning points. Available indicator warmup history can supply pre-entry contacts.

If a completed candle touches both bands, their intrabar order is unknown. That ambiguous candle invalidates the contact chain; three later ordered contacts are required to establish a new valid snapshot. Missing/invalid contact data also invalidates the chain. If fewer than three ordered pre-entry touches are available, the emergency stop is marked unavailable for that fill cycle; later touches do not retroactively create its entry-time history. Other exits remain active.

## Thresholds

With `distance = n × frozen_average_range`:

- Long: force full liquidation when `first_fill_price - current_market_price > distance`.
- Short: force full liquidation when `current_market_price - first_fill_price > distance`.

The comparison is strictly greater. Equality does not trigger. The current observed market price is compared with the original actual fill, not the weighted-average cost after additions and not a trailing profit peak.

Example: the three historical band values are upper 112, lower 96, upper 118. The moves are 16 and 22, so the frozen average is 19. With n=0.75, the loss distance is 14.25. For a first fill at 100, a long triggers below 85.75; a short triggers above 114.25. Exact equality does not trigger.

## Exit priority and execution

The emergency trigger bypasses every turning-point strategy exit protection, including favorable working HA. It takes priority over the existing displacement exit and ordinary HA/cloud exits. It does not wait for a streak break, cloud crossing or additional confirmation.

Once triggered, the full liquidation request is retained until the position closes. A price recovery cannot cancel it. Older pending entry/ordinary-exit requests are superseded, additions are rejected while liquidation is latched, and an extended-hours order expiry does not clear the liquidation request. Existing exit intents are upgraded in place so retry loops preserve the emergency reason.

“Pending” describes execution, not an additional strategy condition. Eligible trading sessions, fresh executable prices and the simulator's full-quantity limit-touch/volume model remain required. Regular-session closes use the established execution-price model. An extended-hours order can require a subsequent eligible completed minute bar to fill. The implementation does not fabricate a fill during closed hours or without sufficient execution evidence.

Exit reason: `turning_point_emergency_kill_switch`.

## Persistence and diagnostics

The frozen first-fill price, average, loss distance, three contact endpoints and availability status persist in the live ledger. Triggered liquidation uses the existing persisted blocked-exit ledger. Snapshot state clears on full closure.

When upgrading an existing live position without an emergency snapshot, the loader extends working-history recovery back to its entry before attempting reconstruction. The persisted original `entry_price` is used; for a confirmed single-fill position only, average cost is an exact fallback. It does not substitute an averaged cost for an unknown first fill after additions. Missing first-fill/history data is exposed as an unavailable snapshot rather than guessed.

Backtest results expose `turning_point_emergency_snapshots` and `turning_point_emergency_exit_events`. The seven-case investigation runner additionally writes `emergency_snapshots.csv` and `emergency_triggers.csv`; its decision values show the emergency status/reference/distance, and its source hashes include the new module. Copy the updated investigation Python script when using these exports.

## Retained reentry behavior

The two second-chance arguments remain profitability-independent patterns. Winning-named entries accept favorable two-gradient, partial three-gradient or full three-gradient conditions, retain the coincident-HA universal exception and strict price-to-FMA distance check, and use side-specific cycle resets. Losing-named entries retain their own streak-break/initial-price/FMA-placement and opposing-full-gradient conditions. Their existing lower-timeframe delay bypass control is unchanged in code and explicitly false in this supplied command.

## Validation

319 focused/regression tests passed. New coverage includes latest alternating contacts, same-band endpoint updates, exact contact and strict threshold equality, ambiguous ordering, prefix causality, insufficient pre-entry history, first actual limit-fill timing, both directions at n×, first-fill anchoring through additions, full-quantity liquidation, snapshot freeze/reset, disabled control, legacy first-price recovery, favorable-HA override, closed-session deferral, price recovery, pending replacement/fills/expiry, JSON restoration, addition rejection after trigger, defaults/type validation, endpoint/backtester forwarding, live persistence and command values.

Python compilation and shell syntax checks passed. Market/calendar/broker dependencies use test doubles. Real Alpaca/Redis historical and live execution of this new stop remain unverified.
