# TradingMage V31 — working-timeframe exit protection and unconditional displacement exit

Cumulative patch for your existing V8+ TradingMage application, not a standalone installation. Copy the contents of `app/` into the existing TradingMage `app/`, replacing matching files, copy the included command to the project root, then restart. Do not create `app/app/`.

The supplied command retains your latest values and date window, renames the protection switch and adds the displacement ratio:

```bash
block_range_turning_point_exit_on_favorable_working_timeframe_streak=true \
max_price_displacement_outside_bollinger_to_bollinger_gap_ratio=0.2 \
```

Cloud exits remain enabled and advanced lower-streak entry delay remains false in the command. Both of those V30 switches still default true in code.

## Working-timeframe protection replaces higher-timeframe protection

The removed public argument is `block_range_turning_point_exit_on_favorable_higher_timeframe_streak`. Use `block_range_turning_point_exit_on_favorable_working_timeframe_streak` instead; its code/API/live-JSON default is true.

For **turning-point range positions only**, the latest completed working HA now governs protection:

- Green protects a long.
- Red protects a short.
- A doji or opposite color allows exit.
- Wicks do not matter. Missing completed working-HA context does not establish that protection has ended.

This protection overrides both existing turning-point exit triggers: the working HA streak-end exit and the lower-timeframe aligned-cloud/Bollinger crossing exit. A blocked exit is remembered and retried at current execution prices. The current working HA is rechecked at each attempt, including pending limit fills. If the working color has become favorable again before execution, an ordinary exit is blocked again; a past streak break does not bypass the current protection. With the switch false, ordinary cloud exits may execute while the working HA remains favorable.

There is no daily/higher HA protection or higher-HA trading-context load. The working/lower/higher mapping and independent daily plotting support remain available. Other strategies retain their own existing exit policies.

## New displacement exit — highest priority

`max_price_displacement_outside_bollinger_to_bollinger_gap_ratio` is a finite, nonnegative number, default **0.2**. It applies **only to turning-point range positions**, and is active without a separate boolean switch.

Using current observed market price and the latest completed **working-timeframe** bands:

- Long: exit if `(price - upper_band) / (upper_band - lower_band) > ratio`.
- Short: exit if `(lower_band - price) / (upper_band - lower_band) > ratio`.

The comparison is strictly greater. Equality does not trigger. For upper=110, lower=90 and ratio=0.2, a long at exactly 114 or short at exactly 86 does not trigger; above 114 or below 86 does. A zero ratio triggers on any strict excursion beyond the corresponding band. Missing, nonfinite or nonpositive-width bands cannot establish the condition.

This exit overrides **every strategy exit protection** for the affected turning-point position, including favorable working HA. It does not require a cloud crossing, an HA color change, a band approach or a projection. Lower-timeframe bands and HA highs/lows are not used for this threshold.

Once triggered, liquidation remains pending until the position actually closes, even if market price retreats inside the bands or the bands change. The forced intent is tied to the current position object, persisted through the existing live blocked-exit ledger, and cleared on actual close. An older ordinary exit is upgraded to the forced reason. Older pending orders can be replaced by the new forced request, and a limit order's expiry does not erase the liquidation intent. On a pending fill, the latest market-bar decision price is used for threshold detection, not the old simulated limit-fill price.

The override does **not** bypass execution constraints: eligible sessions, fresh prices, subsequent-bar limit touches and available volume remain required. Remembered intents do not retain stale execution-price overrides. Regular-session retries use current executable prices; unfilled extended-hours limits retain the established order/fill model.

## Exit priority

1. A triggered or already latched displacement exit must liquidate, subject only to execution constraints.
2. Otherwise, favorable working-timeframe HA blocks exits while the renamed protection switch is true.
3. Once protection permits, execute the existing working-streak-end or aligned lower-cloud crossing exit, including a remembered request whose original condition has disappeared.

Only turning-point range is affected. Normal range, Zone 2, trend and independent lower-timeframe strategy behavior is unchanged by the new ratio.

## Retained V30/V29 behavior

Turning-point entries still require a confirmed minimum with green working HA for longs or a confirmed maximum with red working HA for shorts. Opportunities expire at the next confirmed working turning point. Optional lower-terminal delays, lower-universal entry blocking, full-size additions, independent long/short books, visually aligned past cloud values, native terminal features, range-zone definitions, net exposure reporting and entry-profitability summaries remain.

The command keeps `force_range_turning_point_exit_on_lower_timeframe_based_on_ichi_moku_cloud_position_relative_to_bollinger=true` and `delay_range_turning_point_entry_on_advanced_lower_timeframe_streak=false`. The lower cloud's crossing state remains anchored to the position's first actual strategy-ledger fill and is not reset by additions.

All candle analysis uses completed native candles. Price-based displacement checks use current observed market prices against already completed working bands, without looking ahead to an unfinished candle's eventual values. Plot selectors do not change trading calculations.

## Validation

233 focused/regression tests passed. Coverage includes current working protection for both sides, doji release, reblocking after color resumes, optional guard disablement, removal of higher-context loading, strict ratio boundaries and custom/zero values, invalid bands, current-price/working-band selection, strategy isolation, forced priority, ordinary-intent upgrades, closed-session deferral, live-style serialization, production close/limit deferral paths, pending fill revalidation, replacement and expiry, price retreat, and retained strategy/reporting behavior. Assertions for the removed V29 daily-protection behavior are retained only as archived reference; working-protection tests replace them.

Python compilation and shell syntax checks passed. Market/calendar/broker calls use test doubles in these tests. Full historical Alpaca/Redis backtests and live broker execution remain unverified.
