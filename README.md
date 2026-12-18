# TradingMage V53 — selectable catastrophe re-trigger policy

Cumulative patch. Copy `app/` contents into your existing TradingMage `app/`, replacing matching files, then restart. Use the included command or add the new argument immediately below `bad_positions` in your current command. No other baseline values were changed.

```bash
bad_positions=opposing_trend \
catastrophic_pnl_retrigger_mode=while_below_threshold \
```

## Options

- `while_below_threshold` — new default in code, both backtest endpoints and supplied command. The first qualifying breach still selects bad positions immediately on an actual P&L mark. While actual P&L remains strictly below the current threshold, each newly completed native working-timeframe candle permits another selection of currently bad positions. A lower-timeframe EMA update does not increase this selection cadence. Repeated evaluations of the same working candle do not reselect. Actual P&L equal to the threshold does not trigger liquidation.
- `recovery_then_breach` — preserves the previous policy. After an initial selection, no new positions are selected until actual P&L rises strictly above the threshold and subsequently breaches it again. Threshold movement alone does not rearm the monitor without actual P&L recovery.

Both modes continue retrying already committed liquidations at eligible execution opportunities until filled, even if those positions subsequently cease to meet `bad_positions`. Ongoing scans skip positions already committed to liquidation, avoiding cancellation or replacement of pending catastrophe orders. A genuine recovery followed by a fresh breach remains eligible immediately in either mode; it does not wait for the next working candle.

`bad_positions` remains the selection filter. A position that becomes bad after the first breach, or a new position that later becomes bad, can be selected on the next working-candle recheck under the new default. This argument does not independently block new entries. The master `exit_all_bad_positions_on_catastrophic_pnl_drop` switch still controls whether catastrophe liquidations can occur at all.

Repeated selections require actual synchronized P&L marks. Phantom EMA interpolation updates never create historical liquidations. The working clock uses only native completed candle timestamps. Backtests and account-wide live monitoring use the same policy and persist the last selection slot. Changing only this mode preserves compatible live EMA/threshold state and pending exits. Audit events identify `trigger_kind` (`breach` or `while_below_threshold`) and `retrigger_mode`.

The V52 shared timeline and independent catastrophe-off comparison ledger remain in place; disabling catastrophe exits in that comparison ledger also disables both selection modes there. No live broker or Alpaca/Redis-backed backtest was executed during validation.

---

# TradingMage V52 — shared market preparation and timeline

Cumulative patch. Copy the contents of `app/` into your existing TradingMage `app/`, replacing matching files, then restart. For an existing V51 installation the changed application files are `range_trend_simulation.py`, `range_trend_portfolio.py`, `strategy_portfolio.py` and `counterfactual_pnl.py`. Keep your current command; no new arguments or trading rules are introduced.

## What changed

When catastrophe exits are enabled, one run now loads signals, trading calendar and execution bars once, computes working indicators/zones and lower-timeframe context once, and constructs/sorts one timeline. Both portfolios advance independently at each timestamp, with the same exit-before-entry ordering as the previous standalone simulation.

The secondary portfolio reuses read-only prepared candle rows, timestamp indexes, execution-price indexes, outside-zone context, turning-point events and lower-timeframe features. It does not load data again, rebuild indicators or duplicate Alpaca entity-response copies. The V51 safe-copy helper remains available for compatibility but is no longer used by this simulation path.

Positions, current-price dictionaries, pending orders, historical fill-volume allowances, re-entry and cycle state, realized/unrealized P&L, exit latches and monitors remain separate. An actual-ledger exit cannot close a comparison position or consume the comparison ledger's historical liquidity. Only the catastrophe flag differs between the two configurations. Shared data never includes partially completed candles in a decision; native completion boundaries are unchanged.

The regular actual P&L, EMA, support/resistance and catastrophe-off comparison overlays and audit export remain. Completed comparison results are snapshotted once and reused by the overlay and exported ledger, reducing duplicate result copying. With the catastrophe switch false, only one portfolio runs.

## Verification and performance

New integration tests compare each shared-timeline portfolio to its own standalone run, including a forced-exit case where actual and comparison trades diverge. They verify matching trades, P&L, positions, pending/execution orders and per-strategy/directional reports, one timeline build and one lower-context load, independent execution state, and unchanged shared indicator frames.

A small synthetic 4h fixture with mocked data services was measured three times per version. Median time was 3.235 seconds for sequential V51 versus 2.321 seconds for V52 (about 28% lower elapsed time). Timeline builds and lower-context loads each fell from two to one. This is a local illustrative benchmark, not a prediction of your full-run improvement. Evaluating and accounting for two independent portfolios still requires more work than running one.

No actual Alpaca/Redis-backed backtest or live broker execution was performed here. This optimization applies to historical backtest/plot runs; live behavior is unchanged.

---

# TradingMage V51 — Alpaca response copying fix

Cumulative patch. Copy `app/` contents into the existing application `app/` directory and restart. Alternatively, an existing V50 installation needs only the replacement `app/counterfactual_pnl.py`. Keep your existing command; no new arguments or trading-rule changes are required.

## Cause and fix

V50's replay cache used Python deepcopy directly on Alpaca calendar and bar entity objects. Alpaca's attribute lookup references `_raw`; deepcopy probes a newly allocated entity before `_raw` has been restored, causing infinite recursion and HTTP 500 while loading the trading calendar.

The new copy helper prepares entity instances in deepcopy's memo before copying response data. It preserves SDK response types, nested raw values, cached dataframes, shared references and cycles while keeping each scenario's response independently mutable. Calendar and bar responses are both covered. Exceptions are not hidden or retried as successful responses.

Regression tests use entity.py and entity_v2.py from the actual alpaca-trade-api 3.2.0 wheel, with no API credentials or network trading requests. They reproduce ordinary deepcopy's RecursionError and verify the replacement path, calendar property access, bar dataframe preservation and cross-ledger isolation.

The included command mirrors the supplied failed request's `exit_all_bad_positions_on_catastrophic_pnl_drop=true` and `bad_positions=opposing_trend`; all other baseline arguments remain unchanged. This patch does not change the behavior of either argument.

No actual Alpaca/Redis-backed backtest or execution on your Mac was performed here.

---

# TradingMage V50 — independent catastrophe-off P&L comparison

Cumulative patch. Copy the contents of `app/` into your existing TradingMage `app/`, replacing matching files. Restart the application. Keep your existing runner, credentials and environment.

When `exit_all_bad_positions_on_catastrophic_pnl_drop=true`, historical plot runs execute two independent full simulations. The actual portfolio retains the flag; the comparison portfolio disables only that flag. Both use private copies of the same cached historical API responses and separate positions, execution queues, volume budgets, entry/re-entry state and P&L accounting. All other exits and protections remain active in the comparison. No counterfactual orders reach a broker.

Each combined, enabled-strategy, owner and directional P&L chart overlays a purple dashed **Catastrophe exits off** line beside its actual running P&L and existing EMA. Comparison P&L uses its own snapshot timestamps because its fills may differ. Each chart receives its own matching report, rather than inheriting the combined comparison.

The generated chart ZIP includes `counterfactual_ledger.json`: comparison settings, trades, open positions, P&L histories, execution events and pending orders. This is a replay from the beginning, not an adjustment to actual closed trades. Later entries and exits can diverge naturally.

No new endpoint argument is needed. The included baseline command is unchanged and retains `exit_all_bad_positions_on_catastrophic_pnl_drop=false`; set it to true to activate the requested comparison. Enabled runs require additional backtest computation and memory. Disabled runs perform one simulation and add no comparison line.

This change applies to historical backtest/plot runs; it does not introduce a persistent live-broker shadow portfolio. Validation uses local deterministic tests and mocked APIs, not an actual Alpaca/Redis run.

---

# TradingMage V49 — previous-rise fallback for the catastrophe allowance

Cumulative patch. Copy the contents of `app/` into your existing TradingMage `app/`, replacing matching files; do not create `app/app/`. Replace the root command with the included `run_range_cross_test.sh`, retain existing runner/environment/credentials, and restart the application.

## New argument

```bash
catastrophic_pnl_drop_percent=25 \
min_current_latest_rise_to_prev_latest_rise_ratio=0.5 \
ema_timefrmae_for_plotting_pnl_support_resitance=lower \
catastrophic_pnl_ema_period=20 \
```

The new ratio defaults to 0.5 in code, both endpoints and the supplied command. It is placed immediately below `catastrophic_pnl_drop_percent`. Values must be finite and nonnegative. All earlier command values remain unchanged, including catastrophic exits disabled, EMA period 20 and the September 15 end date. No other new arguments are introduced.

## Allowance calculation

At each newly confirmed valid support-to-resistance rise:

1. Keep the actual **current rise**: current resistance minus its preceding support.
2. Retrieve the immediately preceding valid completed rise for that same strategy.
3. If `current_rise / previous_rise < min_current_latest_rise_to_prev_latest_rise_ratio`, use the previous rise for the allowable-drop calculation. Otherwise use the current rise. Equality does not activate the fallback.
4. Keep the **current support** as the threshold base:

`threshold = current_support - catastrophic_pnl_drop_percent / 100 * chosen_rise`

If no positive previous rise exists, use the current rise. Zero ratio disables this fallback for positive rises.

Example: previous rise $1,000, current rise $400, current support $2,000, percentage 25 and minimum ratio 0.5. Since 400/1000 = 0.4, use the previous $1,000 rise. The allowed drop below current support is $250, giving a threshold of $1,750. The current rise remains recorded as $400.

The comparison always uses actual completed rises, not earlier effective allowances. For rises $100 → $20 → $9, the $20 rise uses a $100 allowance basis, but the next $9 rise compares with $20 and therefore uses a $20 basis. It does not repeatedly inherit the old $100 allowance. Nonpositive pairs do not establish a valid rise.

Each enabled strategy maintains its own previous/current rise. This changes the catastrophe allowance only; EMA computation, raw-P&L level detection, plotted bars and classification of bad positions are unchanged. Existing strict breach, actual-P&L recovery/rebreach and committed-liquidation behavior remain in force.

## State and audit fields

Monitor snapshots and breach events expose `latest_rise` (actual current), `previous_latest_rise`, `current_to_previous_rise_ratio`, `allowable_drop_rise`, and `used_previous_latest_rise`. The threshold uses `allowable_drop_rise`.

Live snapshots preserve actual rise history and EMA state when changing only this ratio. Existing V48 raw-level snapshots recover the preceding rise from their stored support/resistance history where available. Older incompatible EMA-valued-level snapshots retain V48's fresh-monitor migration policy. Already committed liquidation ledgers are unaffected. Historical backtests should be rerun to apply the new allowance rule throughout their own timeline.

Validation uses deterministic local tests and mocked services. No actual Alpaca/Redis-backed market-data run or live broker execution was performed here.

---

## Retained V48 rules (allowable drop updated above)

# TradingMage V48 — EMA turn timing with raw-P&L support/resistance levels

Cumulative patch. Copy `app/` contents into your existing TradingMage `app/`, replacing matching files; do not create `app/app/`. Replace the root command with the included `run_range_cross_test.sh`. Keep your existing runner, credentials/environment files and restart the application.

## Detection points versus dollar levels

EMA direction changes still determine **when** a point is detected:

- Falling to rising: support.
- Rising to falling: resistance.
- Flat EMA observations preserve the preceding nonzero direction.

The EMA calculation, selected timeframe and detection/confirmation timing are unchanged for a fresh historical run. The dollar levels now come from the running **P&L itself**, not the smoothed EMA:

- Resistance: highest raw P&L observed since the last support point, when a support exists. Otherwise use the current P&L at recognition.
- Support: lowest raw P&L observed since the last resistance point, when a resistance exists. Otherwise use the current P&L at recognition.

The window starts at the opposite **EMA point timestamp**, includes that point and observations through the new point's confirmation, and resets for the next alternating cycle. Raw marks between EMA samples are included. For example, a $500 intraperiod spike is used for resistance even when adjacent EMA input samples are only $10 and $20. Old extremes before the latest opposite point do not leak into the next cycle.

The plotting bar keeps the EMA extremum's horizontal timestamp. Its vertical level uses the selected raw P&L extreme. These are intentionally separate from the timestamp at which that raw extreme occurred. Existing 24-point bar lengths remain unchanged.

Level output now includes:

- `value`: the new raw-P&L level used by plotting and thresholds.
- `ema_value`: the EMA extremum that identified the point.
- `time`: EMA point/plot timestamp.
- `pnl_extreme_time`: timestamp of the raw P&L supplying the level.
- `pnl_extreme_is_phantom`: whether the supplying value was interpolated.
- `confirmed_at`: when the level became actionable.
- `confirmation_slot`: EMA slot that confirmed the turn.
- `level_basis`: `raw_pnl_extrema_v1`.

If repeated observations share the same extreme value, the first witness is retained. No level is continuously revised after confirmation merely because a later raw mark changes; the next level is established at the next qualifying EMA turn.

## Retrospective gaps and exit thresholds

V46/V47 gap interpolation is retained. Phantom P&L inputs are processed in chronological order, using only endpoints known by their arrival time. Raw marks, interpolated inputs and their availability metadata feed the appropriate extrema windows. The actual arriving endpoint is included only after the earlier phantom slots are processed; it is not applied to earlier virtual slots.

New levels detected during retrospective gap processing become actionable at the arriving endpoint time, as before. Past entries, exits and arming decisions are not replayed. The current actual raw P&L is compared with the resulting threshold only after the new information is available.

The rise and catastrophe threshold now use the **raw-P&L support and resistance levels**. The existing formula and fresh-breach/recovery rules remain unchanged. A positive support-to-resistance rise is required; a nonpositive pair cannot establish a valid catastrophe threshold.

The trackers retain only bounded interval and cycle extrema, not an ever-growing minute-by-minute raw-P&L log. They are included in monitor snapshots and survive restarts. Because older live snapshots contain EMA-valued levels and lack complete raw extrema, those old monitor snapshots start a fresh monitor under the new level-basis version. Existing already-committed liquidation ledgers remain intact. Rerun historical backtests to recompute their levels with the new policy.

## Supplied command

Your command is preserved, including:

```bash
exit_all_bad_positions_on_catastrophic_pnl_drop=false \
catastrophic_pnl_drop_percent=25 \
ema_timefrmae_for_plotting_pnl_support_resitance=lower \
catastrophic_pnl_ema_period=20 \
```

The end date is `2026-09-15T20:00:00-04:00`. Catastrophe exits are disabled in this command, while EMA/level plotting and threshold tracking continue. Code defaults are unchanged. No new command arguments are introduced.

Validation uses local deterministic tests and mocked services. No actual Alpaca/Redis-backed backtest or live broker execution was performed here.

---

## Retained V47 behavior (P&L level basis updated above)

# TradingMage V47 — selectable P&L EMA timeframe and longer level bars

Cumulative patch. Copy `app/` contents into your existing TradingMage `app/`, replacing matching files; do not create `app/app/`. Replace the root command with the included `run_range_cross_test.sh`, keep existing credentials/environment files and restart the application.

The new command argument is placed directly below the catastrophe percentage:

```bash
catastrophic_pnl_drop_percent=25 \
ema_timefrmae_for_plotting_pnl_support_resitance=lower \
catastrophic_pnl_ema_period=12 \
```

The exact requested spelling is preserved. The default is `lower` in code, both endpoints and the supplied command. The only alternative is `working`. Every other command value is unchanged.

| Working timeframe | EMA with `lower` | EMA with `working` |
|---|---|---|
| 5m | 1m | 5m |
| 15m | 5m | 15m |
| 1h | 15m | 1h |
| 4h | 1h | 4h |

The selector changes the actual P&L EMA observation cadence, retrospective phantom-slot spacing, support/resistance levels and catastrophe thresholds for enabled strategy groups and the combined display. It also applies to owner/directional EMA chart replay. It does **not** change the working timeframe used for HA candles, Bollinger bands, moving-average trade rules, turning points or bad-position classification.

For working timeframe 4h and the default `lower`, an EMA period of 12 now uses twelve 1h observations. Selecting `working` retains twelve 4h observations. Native lower-timeframe completion events are used for the lower selection, rather than merely changing the chart label. Legend labels show the resolved timeframe, such as `1h EMA 12`.

Support/resistance plotting bars are doubled from 12 to 24 marker points. Their thickness is unchanged. They remain plotted at EMA extrema timestamps, with later confirmation/availability metadata controlling trading decisions.

The V46 retrospective interpolation policy is retained: after a new actual endpoint arrives, reconstruct the selected-timeframe missing slots behind it using linear interpolation. No past trade decisions are replayed. Levels and thresholds inferred through gap interpolation only become actionable when their endpoint is known.

Live snapshots now include the selected EMA mode/timeframe. Changing mode starts a fresh EMA monitor instead of mixing observations from different cadences; existing committed liquidations remain intact. A legacy V46 working-timeframe snapshot remains compatible when `working` is explicitly selected. Historical serialized chart results without the new setting retain their old working-timeframe label.

Validation uses local deterministic tests and mocked services; no actual Alpaca/Redis-backed market-data or live trading run was performed here.

---

## Retained V46 behavior (EMA cadence selected above)

# TradingMage V46 — retrospective P&L gap interpolation

Cumulative patch. Copy the contents of `app/` into your existing TradingMage `app/`, replacing matching files; do not create `app/app/`. The included `run_range_cross_test.sh` is unchanged from V45. Keep existing credentials/environment files and restart the application.

## Filling an observed gap after the next endpoint arrives

When a new actual running P&L mark arrives after an unobserved gap, fill the missing working-timeframe EMA slots **between the two now-known endpoints** using linear interpolation:

`phantom_PnL(t) = old_PnL + (new_PnL - old_PnL) * (t - old_time) / (new_time - old_time)`

For a 4h working timeframe, the missing slots occur every four elapsed hours, continuing from the last EMA slot. This applies to overnight/weekend/holiday gaps and missing working boundaries, on rising or falling ramps. It is not a carry-forward fill. The synthetic inputs match the straight line joining the observed endpoints on the raw P&L chart.

The arriving mark can be a minute evaluation; it does not have to wait for the next actual 4h candle to complete. At arrival, replay all missing slots strictly behind that mark through the EMA. If the arriving mark itself is a completed native working boundary, sample it normally once. Otherwise wait for the next native boundary for the next actual EMA sample. This preserves working-timeframe cadence instead of converting the EMA into a minute EMA. Missing slots are not generated before an endpoint is available.

## Plot timestamps versus decision timestamps

The interpolated slots feed the running EMA, support/resistance identification and catastrophe thresholds. They are retrospectively reconstructed estimates, not newly discovered real trades or prices.

- Each EMA history row identifies `is_phantom`, the plotted slot `time`, its input `raw_pnl`, the resulting `ema_pnl`, and `available_at`—the real arrival time when that estimate became available.
- Each support/resistance level keeps its actual EMA extremum `time`, its `confirmation_slot`, and its actionable `confirmed_at`.
- If a turn is discovered while replaying gap slots, `confirmed_at` is the arriving endpoint time, even when the plotted turn lies inside the past gap.
- The chart bars now sit at the **EMA extremum time**, fixing their previous right shift. Their labels note that the levels become known later.
- Gold EMA labels identify interpolated gaps when present. The actual jagged P&L series and its connecting diagonals are retained.

A late-Friday value followed by a much higher early-Monday value now produces a rising phantom-slot EMA across the weekend, rather than one long EMA segment based on only two native observations. A later decline can therefore establish a resistance near the reconstructed EMA peak. The precise level still depends on the EMA period, observations and gap length; it need not equal the raw P&L spike.

## Trade timing remains forward-only

No earlier trade decision, historical liquidation, entry, or arming/rearming transition is replayed. Phantom inputs update only EMA/extremum state. After the interpolation is complete, compare the **actual arriving raw P&L** with the then-available threshold, and select currently bad positions if a fresh breach qualifies. No liquidation event is dated at a phantom time. The existing recovery/rebreach rule uses actual marks, not synthetic intermediate values.

These rules apply to each enabled strategy across its tickers, and to the combined display-only monitor. Strategy-group, owner, directional and overall P&L charts use the same interpolation approach. Results expose `pnl_actual_sample_times` separately from all `pnl_sample_times`, so directional chart replay does not treat phantom slots as actual observations.

## Live behavior and restart

Live uses the same retrospective interpolation when a coordinated actual mark arrives. It does not manufacture market data during closures. The last actual endpoint and current EMA state persist in the existing shared Redis monitor snapshot. A restart therefore fills an observed gap once, rather than forgetting its starting endpoint or duplicating slots. Older V45 snapshots migrate from their last stored evaluation/mark where available; existing earlier trades are not recalculated. Re-run historical backtests with V46 to regenerate their plots and thresholds under the new policy.

No new command arguments are needed, and all V45 command values remain unchanged. Existing strategy rules, bad-position classification, forced-exit priority, recovery/rebreach behavior, execution-session restrictions and broker fill requirements remain in force.

Validation uses deterministic local data and mocked services. No actual Alpaca/Redis market-data backtest or live broker execution was performed here.

---

## Retained V45 behavior (gap and marker timing updated above)

# TradingMage V45 — catastrophic strategy P&L liquidation and EMA charts

Cumulative patch for the existing TradingMage application. Copy the contents of `app/` into your existing `app/`, replacing matching files; do not create `app/app/`. Copy the included `run_range_cross_test.sh` to the project root. Keep your existing runner, credentials and environment files. Restart the application.

## Arguments

```bash
exit_all_bad_positions_on_catastrophic_pnl_drop=true \
catastrophic_pnl_drop_percent=25 \
catastrophic_pnl_ema_period=12 \
bad_positions=losing_positions \
```

These are the defaults in code and the supplied command, forwarded through run/plot endpoints, settings and live execution. All earlier command values are preserved. EMA period must be a positive integer; the percentage must be finite and nonnegative; `bad_positions` accepts only `losing_positions` or `opposing_trend`.

## Scope and P&L

Each enabled strategy has an independent monitor across all tickers. Its long and short books are combined under its enabling switch:

| Strategy group | Books |
|---|---|
| `range` | Normal range |
| `range_zone_2` | Zone 2 |
| `range_turning_point` | Turning-point longs and shorts |
| `trend` | Trend longs and shorts |
| `lower_timeframe_trend` | Lower-timeframe trend longs and shorts |

Disabled strategies and their optional virtual simulations are excluded. The combined P&L is tracked and smoothed for display but never causes liquidation across unrelated strategies. Existing directional reports remain available.

P&L uses the existing realized-plus-unrealized formula and current available marks. The EMA advances once per **completed working candle**, not once per minute. With working timeframe 4h, EMA 12 means twelve 4h observations under recursive EMA smoothing (`alpha = 2/(12+1)`), seeded from the first available completed-period P&L mark. It is not twelve one-minute observations. Duplicate boundary events from multiple tickers do not advance it twice. Missing periods are not filled with invented observations.

Raw P&L is checked on each simulation valuation/decision event and each coordinated live minute evaluation. In simulation, the working-period raw mark is recorded before a catastrophic exit so the plotted curve includes the observation feeding its EMA.

## Causal support, resistance and threshold

- A confirmed EMA direction change from falling to rising establishes support.
- A confirmed change from rising to falling establishes resistance.
- Flat EMA periods preserve the last nonzero direction. They do not create extra extrema.
- The level is the preceding EMA extremum; it is only known at the later confirming working candle. Charts place its short horizontal bar at **confirmation time**, avoiding retrospective trade decisions.
- The latest rise is the newest confirmed resistance minus the support preceding that resistance. A positive completed support-to-resistance rise is required. Until such a pair exists, this exit guard is inactive.

The strict breach threshold is:

`support - catastrophic_pnl_drop_percent / 100 * (resistance - support)`

For support $1,000 and resistance $1,400 at 25%, the threshold is $900. Raw strategy P&L must fall **below** $900; equality does not trigger. A later support alone does not rewrite the completed rise; the pair updates when a new valid resistance is confirmed.

After a breach the monitor disarms. It rearms only when raw P&L moves strictly above its threshold. A subsequent drop below triggers a fresh liquidation. Repeated observations below the threshold do not repeatedly select positions, even if more positions become bad. Selecting no positions still consumes that breach. Each strategy rearms independently.

## Which positions close

`bad_positions=losing_positions`: select only open positions whose current unrealized P&L is strictly negative, using their average entry cost and full current quantity. Additions are treated as the same position. Break-even/profitable positions are retained.

`bad_positions=opposing_trend`: use the latest completed **working-timeframe** context. Select a long if **any** of these is true: top-wickless red HA; full negative three-gradient rule; bearish outside-range zone. Select a short if **any** is true: bottom-wickless green HA; full positive three-gradient rule; bullish outside-range zone. Gradients use the narrowest working Bollinger gap since the last confirmed working turning point, with the existing full-three-gradient magnitude definition. Partial and two-gradient classifications alone do not count. Conditions are current, not latched from earlier candles.

Selection happens once at the breach. All selected inventory is committed to liquidation and bypasses **every strategy exit veto**, including favorable working/higher HA protections. Later recovery, a newly favorable HA or a position becoming profitable does not rescind a selected liquidation. No additions are accepted into a selected position while liquidation is outstanding. Other strategies and unselected positions remain independent.

A trigger does not manufacture an impossible fill: trading sessions, fresh quotes, extended-hours DAY limit execution, subsequent bar/volume requirements and broker reconciliation remain in force. Selected exits are retained and retried until filled, including after a live restart. Their exit reason is `catastrophic_strategy_pnl_drop`. Existing pending orders for selected positions are superseded.

## Plots and output

The combined P&L plot overlays its working-timeframe EMA and confirmed support/resistance bars. New `00_<group>_combined_strategy_pnl.png` files do the same for each enabled strategy group. Existing owner/directional P&L plots also receive their own working-timeframe EMA overlays. The EMA is gold; support/resistance levels are short turquoise/pink horizontal bars. The original jagged P&L remains visible.

Results add `strategy_pnl_results`, `ema_pnl_history`, `pnl_support_resistance`, `pnl_sample_times`, `catastrophic_pnl_events` and `catastrophic_pnl_state`. Breach events include strategy, raw P&L, threshold, rise, support/resistance, and selected positions. Plot archives include `catastrophic_pnl_events.json`.

## Live coordination and recovery

The existing account lock coordinates all ticker ledgers. New triggers require synchronized fresh marks for all held positions. Known flat ticker ledgers contribute constant realized P&L without needing fresh market data. Unknown or stale held-position marks defer new account-level decisions rather than fabricate a drawdown. Existing selected exits remain committed and retry independently.

Shared EMA/arming state and affected per-ticker liquidation ledgers are persisted together in a Redis transaction before updated broker targets are reconciled. The existing NetBroker still manages actual net inventory, while strategy positions remain in the virtual ledgers. The configuration's working timeframe/EMA period/percentage is stored; changing those inputs starts a fresh monitor rather than mixing incompatible EMA history. Existing liquidation commitments survive that reset.

On a first deployment there is no invented historical strategy EMA: monitoring builds from observed completed working periods. If a live completion is missed, it is not backfilled from a later price. Full-range historical runs reconstruct EMA history from their own simulated P&L.

Validation uses deterministic local simulations and mocked Redis/broker interfaces. No Alpaca/Redis-backed market-data backtest or live broker execution was performed here.

---

## Retained V44 strategy rules

# TradingMage V44 — normal-range opposing-trendy entry guard

Cumulative patch for your existing TradingMage project. Copy the contents of `app/` into the existing `app/`, replacing matching files; do not create `app/app/`. Replace the root command script with the included `run_range_cross_test.sh`. Retain your existing runner, credentials and environment files. Restart the application.

## New switch

```bash
block_range_entry_on_opposing_trendy_conditions=true
```

Defaults true in code and on both run/plot endpoints. This applies the exact existing turning-point cloud/MA entry conditions to **normal range**, controlled independently from `block_range_turning_point_entry_on_opposing_trendy_conditions`. It applies to initial entries, additions and pending fill validation. The guard does not close existing positions, consume a band visit on a blocked attempt, or change spacing/sizing/exit rules.

Both switches call the same rule evaluator. They share completed working-timeframe cloud/MA data and causal cross references; neither switch enables or disables the other. Zone 2, trend and lower-timeframe trend entry policies are unchanged.

| Side | Placement | Required gradients | Block when |
|---|---|---|---|
| Long | Entire cloud and both Bollinger bands below SMA, bands not entirely below cloud | FMA and SMA negative since latest physical downward FMA/SMA cross | Price closer to upper band than lower band |
| Short | Entire cloud and both Bollinger bands above SMA, bands not entirely above cloud | FMA and SMA positive since latest physical upward FMA/SMA cross | Price closer to lower band than upper band |
| Long | Entire cloud below SMA and both bands below cloud | FMA and SMA negative since latest downward cross | Price closer to FMA than lower band |
| Short | Entire cloud above SMA and both bands above cloud | FMA and SMA positive since latest upward cross | Price closer to FMA than upper band |

The cloud uses spans computed 26 completed working candles earlier, matching the cloud at the current candle. Cross references use actual FMA/SMA values, independently of reversed marker labels, and retain existing live restart persistence. All placement, distance and gradient sign comparisons are strict; equal distances do not block. No known cross or insufficient aligned cloud data cannot establish this blocker. Other entry filters still apply. At the crossing candle the gradients are zero, so this rule does not block on that candle alone.

Your command enables both independent opposing-trendy switches and sets `block_range_entry_on_supspected_budding_opposing_trend=false` as supplied. Every other prior argument value is preserved. The optional FMA-cross exit remains false, and phantom proximity remains 0.3.

Validation uses deterministic local tests. No Alpaca/Redis-backed market-data backtest was run here.

---

## Retained V43 behavior

# TradingMage V43 — FMA-cross exit and budding opposing-trend entry blocker

Cumulative patch. Copy `app/` contents into your existing TradingMage `app/`, replacing matching files; do not create `app/app/`. Replace the root command script with the included `run_range_cross_test.sh`, retain your existing runner/environment/credentials, and restart the application.

## New arguments

| Argument | Code/API default | Supplied command |
|---|---|---|
| `exit_range_crossing_fast_moving_average` | true | false |
| `block_range_entry_on_supspected_budding_opposing_trend` | true | true |
| `phantom_bollinger_proximity_atr_multiple` | 0.3 | 0.3 |

The spelling `supspected` is retained exactly as requested. The earlier proposed name `exit_range_above_fast_moving_average` is not implemented. All three arguments pass through both run/plot endpoints, the backtester and live settings. Booleans must be booleans; phantom proximity must be finite and nonnegative.

## Optional early FMA exit — normal range only

When `exit_range_crossing_fast_moving_average=true`:

- Long: full **negative** three-gradient rule, plus price crossing from at/below working FMA to strictly above it.
- Short: full **positive** three-gradient rule, plus price crossing from at/above working FMA to strictly below it.

These gradients use the **narrowest working Bollinger gap since the last confirmed working turning point**, using the existing causal narrowest-gap reference. This differs from V42’s wickless-gradient exit, which retains its first-fill reference. The two references are intentionally separate. Full three-gradient magnitude requirements use `min_gradient_multiplier_to_establish_full_3_gradient_trend`; partial three-gradient and two-gradient classifications do not qualify for this new exit. Missing/zero-length reference history cannot establish the trigger.

The exit needs a crossing between successive available price/FMA evaluations; merely being on the far side at the first fill does not suffice. The latest price/FMA side is initialized at the first fill and persists across live restarts. Additions do not reset that observation. At an upgrade without saved crossing observations, the first evaluation establishes a baseline rather than inventing a prior crossing. Equality alone does not trigger; moving from equality to the required strict side does.

`block_range_exit_on_favorable_trend=true` still defers this exit during favorable **working-timeframe** HA streaks. Deferred intents are remembered until the streak breaks. The supplied command disables this optional early exit as requested; the two V42 base exit triggers remain active.

## Budding opposing-trend entry blocker — normal range only

When `block_range_entry_on_supspected_budding_opposing_trend=true`, check the two most recently completed working candles:

- Block long if an actual price in either completed period approached/projected to approach the upper Bollinger, and the latest completed working HA is top-wickless red **or** the latest completed working candle belongs to a bearish outside-range zone.
- Block short if an actual price in either completed period approached/projected to approach the lower Bollinger, and the latest completed working HA is bottom-wickless green **or** the latest completed working candle belongs to a bullish outside-range zone.

Both ordinary band approaches and projected approaches qualify. These historical checks exclusively use `phantom_bollinger_proximity_atr_multiple` and the existing `range_bollinger_projection_candles` horizon. Other entry/exit approaches retain `bollinger_proximity_atr_multiple`.

For an intraperiod witness, the completed regular candle’s high supplies the historical upper-band price, and its low supplies the lower-band price. The comparison uses the predecessor’s completed indicators, which were available while that candle was forming. A completed candle’s final Bollinger/ATR values are **not** applied retrospectively to its earlier high/low. At the completion instant, its close may also be checked against the newly completed indicators. This uses completed prices only and does not infer intrabar ordering or read future candles. A history shortage or missing price cannot establish a witness. HA shape/outside-zone confirmation comes from the latest completed working candle, not a partially completed one.

A third-older witness falls out of the lookback automatically. A historic approach without current HA/outside-zone confirmation does not block. The blocker applies to both fresh normal-range attempts and pending limit-fill validation; it does not affect turning-point, Zone 2 or trend entries.

Same-side spacing, same-timestamp re-entry protection, one actual fill per band visit, full-size entries and the remaining V42 rules are retained. No exposure cap or ATR sizing is added. Except for the three arguments above, supplied command values are unchanged.

Tests use deterministic local data; no Alpaca/Redis-backed market-data backtest was run here.

---

## Retained V42 rules

# TradingMage V42 — normal-range spacing and first-fill gradient exits

Cumulative patch for the existing TradingMage application. Copy the contents of `app/` into your existing `app/`, replacing matching files. Do not create `app/app/`. Copy the included `run_range_cross_test.sh` to the project root. Keep your existing runner, environment and credential files. Restart the application.

## Normal-range entries

The V41 entry conditions and one-fill-per-band-visit rule remain:

- Long only inside a range zone when approaching/projecting to approach the working lower Bollinger, provided latest completed working HA is not bottom-wickless green.
- Short only inside a range zone when approaching/projecting to approach the working upper Bollinger, provided latest completed working HA is not top-wickless red.
- All entries use full `position_size`. No ATR-based sizing or exposure cap.
- Explicit enabled entry filters still apply. The new turning-point cloud/MA guard remains turning-point-only.

Restored safeguards:

1. Same-side fills require at least one complete working candle between the previous fill's candle and the next fill's candle. Their completed-candle indexes must differ by at least two. Spacing uses actual fill time, including extended-hours fills, and persists across exits and live restarts. Rejected/unfilled attempts do not advance spacing.
2. No entry on either side at the exact timestamp of a normal-range exit. Later timestamps may qualify if band-visit, spacing and other entry conditions permit.

A new band visit alone does not override spacing. Spacing alone does not permit a second fill during an already consumed visit. Normal range retains its single-side inventory book.

## Replacement normal-range exits

Only these strategy exit triggers apply:

- Long: approaching/projecting to approach the upper Bollinger, OR bottom-wickless green working HA plus a positive two-gradient, partial three-gradient, or full three-gradient rule.
- Short: approaching/projecting to approach the lower Bollinger, OR top-wickless red working HA plus a negative two-gradient, partial three-gradient, or full three-gradient rule.

Gradients are differences between the latest completed working candle's indicator values and those of the most recent completed working candle available at the **first actual fill**. The signal/submission candle does not anchor a later fill. Additions preserve that first-fill reference; a fully closed and subsequently reopened position receives a new reference. The reference is saved in live state and exposed as `normal_range_gradient_anchor` on fill events. Missing reference data cannot establish a gradient exit; band exits still apply.

The classifications use the existing disjoint rules:

| Rule | Positive | Negative |
|---|---|---|
| Two-gradient | Upper BB and FMA > 0; lower BB <= 0 | Lower BB and FMA < 0; upper BB >= 0 |
| Partial three-gradient | All > 0; abs(lower) < m × abs(upper) | All < 0; abs(upper) < m × abs(lower) |
| Full three-gradient | All > 0; abs(lower) >= m × abs(upper) | All < 0; abs(upper) >= m × abs(lower) |

`m` remains `min_gradient_multiplier_to_establish_full_3_gradient_trend`. All three gradient values must be finite. At the reference candle gradients are zero, so the wickless-gradient trigger cannot yet qualify.

`block_range_exit_on_favorable_trend=true` takes precedence over **all** these exit triggers. Green working HA protects longs; red protects shorts. A deferred trigger is remembered and exits when that favorable streak breaks, including with a doji, subject to execution availability. It does not need to qualify again at release. Thus a favorable wickless-gradient candle can request an exit while the actual fill waits for the streak to end.

Outside-range zones, opposing lower-timeframe trends, lower-timeframe band breaches, opposing HA-run exits, legacy transition exits and adverse-FMA exits do not supply normal-range exits in this edition. The corresponding argument values are retained exactly in your supplied command; they do not enable those normal-range exit paths. Their behavior for other strategy books is unchanged. Entry filters using outside zones or lower-timeframe trends remain applicable. A range zone ending alone does not close a position.

Live upgrades discard saved deferred normal-range exits from the removed policies. An existing normal-range position without a saved gradient reference reconstructs it from completed history at its original first fill; it does not anchor to the upgrade candle. The live history request includes that first-fill time when reconstruction is needed.

Your supplied command is unchanged. No new endpoint arguments are required for these rules. Existing trading-session, current-quote and extended-hours limit execution checks remain in force.

## Turning-point-only entry guard

New argument, default true in code and supplied command:

```bash
block_range_turning_point_entry_on_opposing_trendy_conditions=true
```

This guard applies **only** to `range_turning_point_enabled`, including original opportunities, delayed releases, both second-chance patterns and pending entry fills. It does not apply to `range_strategy_enabled`, Zone 2 or trend entries and does not close existing positions.

All comparisons use the working timeframe. Cloud boundaries use the spans computed 26 completed candles earlier, matching the cloud plotted at the current candle. Physical FMA/SMA crossings determine gradient reference points, independent of reversed cross labels. Both MA gradients are measured from their values on the latest relevant downward/upward cross candle. Cross references persist across live rolling-history updates and restarts. Without a known cross or sufficient aligned cloud data, these conditions cannot establish a block; other entry guards still apply.

| Side | Cloud/Bollinger placement | Required MA gradients | Block when |
|
## Retained turning-point behavior

The V41 turning-point-only opposing-trendy entry guard and all earlier turning-point settings, emergency stops, displacement stops, second-chance rules and delay controls remain unchanged. See the included modules and tests.

Validation uses deterministic local simulations. No Alpaca/Redis-backed market-data backtest was run here.
