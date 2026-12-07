# TradingMage V22 — anchor Zone 2 and trend strategy replacement

Copy the contents of `app/` into your existing TradingMage `app/`, replacing matching files, then restart. This cumulative patch requires the existing V8+ application; it is not standalone. Use the included command script. It preserves your latest base values except the two obsolete Zone 2 arguments described below.

## Zone 2 entries

All analysis uses completed 4h anchor candles; entry price is the examined market price.

- Short signal: a new universal peak zone starts, after an upward outside-zone start, which is at or after the preceding universal peak/trough zone start. Long mirrors this with a trough and downward outside zone. Outside-zone starts may coincide with either universal boundary. A continuous universal zone is one event, not a new signal on each candle. Simultaneous peak/trough starts cancel the old signal without choosing a side.
- A short entry cannot occur on a bottom-wickless green HA candle. A long cannot occur on a top-wickless red HA candle. No additional opposing-streak completion is required.
- Short: market > fast MA OR fast MA >= upper band - fraction * gap. Long: market < fast MA OR fast MA <= lower band + fraction * gap. Fraction is `trend_cloud_fast_ma_band_gap_fraction` (0.4 in your command).
- A blocked signal stays armed until the next universal peak/trough zone starts. Outside-zone termination or a later outside-zone start alone does not cancel it.
- Each signal permits one actual full `position_size` fill, including an addition to an existing same-side position. Closing a position does not replenish that signal. The old revisit/addition/HA-confirmation rules are removed.
- Other optional entry guards remain governed by their arguments. Full three-gradient guards use signs only; magnitude ratios apply only to the partial guard.

## Zone 2 exits

- Long: market approaches the upper 4h band or its projection. Short: market approaches the lower band or its projection. Proximity and horizon use `bollinger_proximity_atr_multiple` and `range_bollinger_projection_candles`.
- Also exit a long when its favorable green HA streak ends and all three gradients are negative. Exit a short when its favorable red streak ends and all three gradients are positive. Dojis break streaks. Gradients use upper band, lower band and fast MA, starting at the narrowest gap since the latest causally confirmed turning point. No magnitude requirement. This break must occur after the position's initial fill.
- Favorable completed-4h HA streak blocking is mandatory for every Zone 2 exit request, including configured optional forced exits. Longs wait through green, shorts through red. The exit intent is remembered and released on an opposite color or doji even if its original condition disappears.
- Removed `block_range_z2_exit_on_favorable_trend` from the public parameters and command because this rule can no longer be disabled. Removed `range_z2_fast_ma_band_gap_fraction`, replaced by the shared cloud fraction above.
- Other optional exits remain as configured. In particular, your Zone 2 force-outside-zone flag stays true and retains the existing approach-to-fast-MA trigger; its exit also obeys the mandatory favorable-streak delay.

## Trend strategy

- Uses the existing completed-4h strong trend zones (turquoise/pink dots), governed by the cloud/HA zone settings. It no longer uses lower-timeframe gradient trends as entry triggers.
- Long: in a strong long zone, market approaches or is projected to approach the lower 4h Bollinger, and the latter half of the latest red HA streak lies entirely above each candle's corresponding lower band (HA low strictly greater).
- Short: in a strong short zone, market approaches or is projected to approach the upper band, and the latter half of the latest green HA streak lies entirely below each candle's corresponding upper band (HA high strictly less).
- Ongoing streaks count. For five candles, test candles 3-5; for four, test 3-4. Dojis break streaks. The most recent opposing streak remains available after it ends. Without any opposing streak history, entry is not qualified.
- One full-size entry per distinct qualifying band visit. Price must leave the actual/projected proximity area before another visit can permit an addition. Pending entries revalidate zone, streak, visit and price at fill.
- Exit longs at upper-band actual/projected approach and shorts at lower-band actual/projected approach. No favorable-HA exit exception for trend positions was added. Trend disappearance alone does not trigger an exit.
- New visit state and consumed Zone 2 signals persist with the existing live virtual ledger. The separate cloud-based lower-timeframe strategy remains unchanged and disabled in the command.

## Preserved behavior and validation

Normal range rules, optional lower-timeframe filters, strategy precedence, execution sessions, net exposure accounting, markers and display selectors remain in place. Zone 2 shading remains off. Only completed candles and causally confirmed turning points inform indicators; quotes provide execution-time prices.

97 regression/focused tests passed, along with 300-row synthetic native-4h and lower-1h pipeline checks, Python compilation and shell syntax validation. The old Zone 2 and trend scenarios that were explicitly replaced are archived in `superseded_test_reference/`; new V22 tests cover their replacements. Full historical Alpaca/Redis backtests and live broker execution were not run.
