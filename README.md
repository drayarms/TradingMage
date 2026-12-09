# TradingMage V26 — renamed turning-point enable and opposing HA band-clinging exits

Copy the contents of `app/` into your existing TradingMage `app/`, replacing matching files, then restart. This cumulative patch requires the existing V8+ application. The included command follows your latest base, including `block_trend_entry_on_inter_range_mature_streak=false`.

## Public arguments

- Enable renamed from `turning_point_range` to `range_turning_point_enabled`, still default true. Use the new name in requests and scripts. The old public argument is removed.
- `exit_range_turning_point_on_opposite_wickless_heikin_ashis_clinging_to_bollinger=true` — the accepted exit-trigger name, rather than a name beginning with `block_...exit`.
- `range_turning_point_clinging_heikin_ashi_candles=2` — positive integer run length, default 2, placed beside the new exit switch in the command.

## Additional turning-point exit rule

Using the latest completed 4h anchor candles:

- Short position: request exit once the latest n consecutive HA candles are green, bottom-wickless, and each candle's high is strictly above its corresponding upper Bollinger.
- Long position: request exit once the latest n consecutive HA candles are red, top-wickless, and each candle's low is strictly below its corresponding lower Bollinger.

This checks actual HA highs/lows against the actual bands aligned with each candle. It needs no proximity margin, band projection, outside-range-zone classification or gradient condition. A doji, wrong color, relevant wick, missing band or absent strict breach resets that run. Candles touching but not exceeding a band do not count. The established history can precede the entry; there is no additional requirement that the run begin after the position fills.

Only the turning-point range strategy uses this new rule. Existing profit-band approach/projected-approach exits remain in place. Its unconditional favorable 4h HA streak protection still applies to every exit request. In a valid opposing-clinging run, the current HA color is already unfavorable to the held side, so that protection ordinarily permits the new exit immediately, subject to execution-session/fill constraints.

No entries, sizing, coexistence, precedence, markers, capital accounting or confirmation-time plotting rules are changed. Internal strategy/book identifiers and saved ledger keys retain `turning_point_range` names for compatibility with existing live inventory and consumed-point records; only the public enable argument was renamed.

147 focused/regression tests passed, including actual portfolio initialization/exits, causal counters, per-candle bands, threshold/equality cases, run breaks, disabling the new switch, preserving existing exits, endpoint wiring, defaults and the renamed enable. Python compilation and shell syntax checks passed. Full historical Alpaca/Redis backtests and live execution remain unverified.

---

Previous behavior retained:

# TradingMage V25 — turning-point range strategy and confirmation-time plots

Copy the contents of `app/` into your existing TradingMage `app/`, replacing matching files, then restart. This is a cumulative patch for the existing V8+ application, not a standalone application. Use the included command script. Your supplied command values are retained, including the two normal-range entry guards set false, and `range_turning_point_enabled=true` is added.

## Turning-point range

- New public boolean `range_turning_point_enabled` defaults to true.
- Uses the same existing confirmed 4h fast-MA minimum/maximum detector as the turning-point markers. Minimum -> one full `position_size` long entry/addition; maximum -> one full-size short entry/addition. Each point is eligible only at or after its `confirmed_at`, never on an earlier candle timestamp.
- Long and short inventories have distinct virtual books (`turning_point_range_long` / `turning_point_range_short`). They can coexist on the same ticker and with other strategy books under `entry_strategy_precedence=none`.
- No exposure cap, same-side candle-spacing guard, range-zone requirement, outside-zone guard, trend guard, wickless/mature-streak guard, or other strategy-specific blocker is inherited. `strategy_mode`, execution-session/order constraints and the existing family precedence policy remain in effect.
- It belongs to the range family: `entry_strategy_precedence=range` includes its open positions and qualifying entries. Precedence does not close the opposing turning-point book, since both are in that same family.
- Exit longs on current/projected upper 4h Bollinger approach; exit shorts on current/projected lower 4h Bollinger approach. Uses existing `bollinger_proximity_atr_multiple` and `range_bollinger_projection_candles`.
- The favorable completed-4h HA streak exception is unconditional for this strategy. Long exits wait through green candles; short exits through red candles. Dojis or opposite colors release remembered exits even if the original band condition no longer holds. There is no configurable bypass for this strategy.
- A point is consumed only after an actual simulated/virtual fill. Repeated evaluations or a restart cannot refill a consumed point; canceled/expired/unfilled orders do not consume it. Confirmations after the backtest start can wait for executable prices/sessions, and queued unfilled points are processed in order within each side. Warmup confirmations before the requested backtest start are not traded.
- Live virtual books, the initial observation floor, and consumed point identities persist with the existing ledger. On a new live symbol, the initial floor is the latest completed anchor candle; older warmup turns are not all replayed. Existing live net-inventory reconciliation includes both books, so opposing same-ticker shares offset in the actual target.
- Aggregate PnL, direction/strategy reports, open positions, net capital and gross virtual-ledger exposure include the new strategy.

## Chart changes

- All turning-point circles now use `confirmed_at` as their horizontal timestamp, in both the layered renderer and legacy plotting path. Their observed MA values are unchanged. Internal `time` stays available for historical indicator/gradient references; it is not used to backdate an entry or marker.
- The visible-window reversal filter uses confirmation time, including a point confirmed at the window start even when its candle opened earlier.
- New strategy long entries/exits use stars (`*`); shorts use pentagons (`p`). Entry turquoise `#16BDB4`, exit pink `#E83E8C`. Grouped trade legends include these symbols.

## Validation

139 tests passed, including real portfolio initialization, confirmed-time entry gating, one fill per point, additions, concurrent opposite inventories, unconditional favorable-streak exit deferral, family precedence, pending limit fills without an exposure cap, canceled-order retries, net/gross reporting, marker shapes and plotted confirmation timestamps. Python compilation and shell syntax checks passed. Full historical Alpaca/Redis runs and live broker execution remain unverified.

---

Previous strategy behavior retained below (turning-point range is exempt from the class-specific entry guards described there):

# TradingMage V24 — anchor entry guards and Zone 2 opposite-side opportunities

Copy the contents of `app/` into your existing TradingMage `app/`, replacing matching files, then restart. This cumulative patch requires the existing V8+ application; it is not standalone. Use the included command script. It preserves your latest base values except the two obsolete Zone 2 arguments described below.

## New V24 entry switches

All seven new arguments default to true and are true in the command:

- `block_range_entry_on_opposite_trend_wickless_heikin_ashi`
- `block_range_z2_entry_on_opposite_trend_wickless_heikin_ashi`
- `block_trend_entry_on_opposite_trend_wickless_heikin_ashi`
- `enter_opposite_side_after_range_zone2_exit`
- `block_range_entry_on_inter_range_mature_streak`
- `block_range_zone2_entry_on_inter_range_mature_streak`
- `block_trend_entry_on_inter_range_mature_streak`

### Opposite wickless candle guards

For the selected strategy class, block longs on the latest completed topped-wickless red 4h HA candle, and shorts on a bottom-wickless green candle. One candle suffices. Dojis and candles with the relevant wick do not trigger this guard. Zone 2's original primary-entry wickless prohibition is now governed by its new switch as well, so disabling that switch does not leave an unconditional duplicate guard behind.

### Mature-streak guards

- Block long when the latest HA is bottom-wickless green, its high is strictly below its corresponding upper band, current market price approaches that upper band (actual or projected), and the absolute price-to-upper-band distance is strictly less than price-to-fast-MA distance.
- Block short when the latest HA is top-wickless red, its low is strictly above its corresponding lower band, price approaches that lower band (actual or projected), and price is strictly closer to that band than the fast MA.
- Uses completed 4h anchor HA/indicators and current decision price, independent of plot selectors. Uses the existing proximity multiple and projection horizon. No additional native range-zone classification requirement is added to this predicate.
- Both new guard families apply to initial entries, additions, outside-zone retries, same-side second chances, opposite-side opportunities and actual pending fills for normal range, Zone 2 and anchor trend strategy respectively. The separately named lower-timeframe cloud strategy is unchanged.

### Earlier same-side second chance

After an actual Zone 2 exit, use the first encountered completed top-wickless red HA for another short, or bottom-wickless green HA for another long. No Bollinger proximity/touch/projection is required anymore. The qualifying candle may complete at the exit fill, but cannot precede it. If optional guards block the fill, the signal stays armed until the next universal peak/trough start. One additional full-size same-side entry per universal cycle; only an actual fill consumes it. Zone 2 must be flat.

### Opposite-side opportunity

- After a Zone 2 short exit, permit one full-size long in the same universal cycle when the red HA streak ends, current price approaches or is projected to approach the lower band, and fast MA <= lower + `trend_cloud_fast_ma_band_gap_fraction` * band gap.
- After a Zone 2 long exit, mirror with a green-streak break, upper-band approach/projection, and fast MA >= upper - fraction * gap.
- Dojis break streaks. The streak-break completion may equal the actual exit-fill time. Zone 2 must be flat; other strategies may retain positions in the same ticker, subject to configured precedence. No original universal-sequence/FMA-or-price entry guard is required for this special path. All enabled optional blockers still apply.
- The first eligible streak-break candle after the exit gets one decisive proximity/FMA test at its first examination. Failure permanently expires that exit episode's opposite opportunity; later quotes or breaks cannot revive it. A later actual exit can start a new episode, but only one actual opposite entry is allowed per universal cycle.
- If that decisive test passes but optional blockers prevent filling, the qualifying signal remains until the next universal event; required proximity/FMA placement and optional guards are revalidated at the actual fill. An expired/canceled/unfilled order consumes no entry. New universal peak/trough starts invalidate old opportunities.
- Fresh same-side and opposite qualifying candle patterns are mutually exclusive. If optional blockers have retained signals across different candles, the newest eligible signal takes precedence (opposite wins an equal-time tie).
- Failed/ready/consumed state persists in the existing live Zone 2 ledger.

### Existing exit controls retained

`block_trend_exit_on_favorable_trend`, `block_range_z2_exit_on_favorable_trend`, `second_chance_range_z2_entry`, and `force_exit_trend_position_outside_range_zone` remain true. Trend outside-zone exits request closure on detection, without FMA proximity, and target only the opposed trend direction. Configured favorable 4h HA streak blockers still defer exits and remember the intent until a doji/opposite color breaks the streak. Other optional filters retain your base command values.

## Zone 2 entries

All analysis uses completed 4h anchor candles; entry price is the examined market price.

- Short signal: a new universal peak zone starts, after an upward outside-zone start, which is at or after the preceding universal peak/trough zone start. Long mirrors this with a trough and downward outside zone. Outside-zone starts may coincide with either universal boundary. A continuous universal zone is one event, not a new signal on each candle. Simultaneous peak/trough starts cancel the old signal without choosing a side.
- The new Zone 2 opposite-wickless switch controls primary-entry candle restrictions too. No additional opposing-streak completion is required for a primary entry.
- Short: market > fast MA OR fast MA >= upper band - fraction * gap. Long: market < fast MA OR fast MA <= lower band + fraction * gap. Fraction is `trend_cloud_fast_ma_band_gap_fraction` (0.4 in your command).
- A blocked signal stays armed until the next universal peak/trough zone starts. Outside-zone termination or a later outside-zone start alone does not cancel it.
- Each signal permits one actual full `position_size` fill, including an addition to an existing same-side position. Closing a position does not replenish that signal. The old revisit/addition/HA-confirmation rules are removed.
- Other optional entry guards remain governed by their arguments. Full three-gradient guards use signs only; magnitude ratios apply only to the partial guard.

## Zone 2 exits

- Long: market approaches the upper 4h band or its projection. Short: market approaches the lower band or its projection. Proximity and horizon use `bollinger_proximity_atr_multiple` and `range_bollinger_projection_candles`.
- Also exit a long when its favorable green HA streak ends and all three gradients are negative. Exit a short when its favorable red streak ends and all three gradients are positive. Dojis break streaks. Gradients use upper band, lower band and fast MA, starting at the narrowest gap since the latest causally confirmed turning point. No magnitude requirement. This break must occur after the position's initial fill.
- Favorable completed-4h HA streak blocking is enabled by default for every Zone 2 exit request, including configured optional forced exits. Longs wait through green, shorts through red. The exit intent is remembered and released on an opposite color or doji even if its original condition disappears.
- `block_range_z2_exit_on_favorable_trend` is configurable again and true in your command. The obsolete `range_z2_fast_ma_band_gap_fraction` remains removed; the shared cloud fraction above governs primary entries.
- Other optional exits remain as configured. In particular, your Zone 2 force-outside-zone flag stays true and retains the existing approach-to-fast-MA trigger; its exit also obeys the configured favorable-streak delay.

## Trend strategy

- Uses the existing completed-4h strong trend zones (turquoise/pink dots), governed by the cloud/HA zone settings. It no longer uses lower-timeframe gradient trends as entry triggers.
- Long: in a strong long zone, market approaches or is projected to approach the lower 4h Bollinger, and the latter half of the latest red HA streak lies entirely above each candle's corresponding lower band (HA low strictly greater).
- Short: in a strong short zone, market approaches or is projected to approach the upper band, and the latter half of the latest green HA streak lies entirely below each candle's corresponding upper band (HA high strictly less).
- Ongoing streaks count. For five candles, test candles 3-5; for four, test 3-4. Dojis break streaks. The most recent opposing streak remains available after it ends. Without any opposing streak history, entry is not qualified.
- One full-size entry per distinct qualifying band visit. Price must leave the actual/projected proximity area before another visit can permit an addition. Pending entries revalidate zone, streak, visit and price at fill.
- Exit longs at upper-band actual/projected approach and shorts at lower-band actual/projected approach. `block_trend_exit_on_favorable_trend` now defers these exits during a favorable 4h HA streak when true. Trend disappearance alone does not trigger an exit.
- New visit state and consumed Zone 2 signals persist with the existing live virtual ledger. The separate cloud-based lower-timeframe strategy remains unchanged and disabled in the command.

## Preserved behavior and validation

Normal range rules, optional lower-timeframe filters, strategy precedence, execution sessions, net exposure accounting, markers and display selectors remain in place. Zone 2 shading remains off. Only completed candles and causally confirmed turning points inform indicators; quotes provide execution-time prices.

127 regression/focused tests passed, plus Python compilation and shell syntax validation. V22 also verified 300-row synthetic native-4h and lower-1h pipelines. The old Zone 2 and trend scenarios that were explicitly replaced are archived in `superseded_test_reference/`; new V22 tests cover their replacements. Full historical Alpaca/Redis backtests and live broker execution were not run.
