# TradingMage V19 — enforce normal-range favorable-HA exit blocking

Cumulative incremental patch over a complete V8/V9/V10/V11 installation. This is not a standalone application. Copy the contents of `app/` into your existing project's `app/`, replacing matching files; do not create `app/app/`. Copy the supplied `run_range_cross_test.sh` to the project root. Restart the local app before running the command.

## V19 correction (supersedes previous normal-range forced-exit priority)

Normal ranges previously enforced `block_range_exit_on_favorable_trend` for ordinary exits but explicitly bypassed it for `range_position_outside_range_zone`. That bypass is removed. When the flag is true, ALL normal-range exit requests wait while the latest completed 4h HA candle is green for longs or red for shorts. This includes outside-zone forced exits, adverse-FMA exits, optional trend/HA exits and pending limit exit fills. Wicks do not matter. Doji/opposite-color candles release the remembered intent; the original condition need not still be true. Missing or invalid HA color does not count as a streak break.

Disabling `block_range_exit_on_favorable_trend` restores immediate policy permission for normal-range exits (session and order execution constraints still apply). Zone 2 remains separately controlled by `block_range_z2_exit_on_favorable_trend`. The V18 correction to repeated Zone 2 entry visit windows, all other Zone 2 changes, and shading-off behavior are included unchanged.

The supplied command retains both favorable-exit blockers true and matches the requested `range_z2_fast_ma_band_gap_fraction=0.55` and `exit_range_position_outside_range_zone_candles=1`. No new argument.

84 focused/regression checks passed (80 cumulative tests plus four older policy regressions). New checks cover normal-range forced/ordinary exit reasons for both directions, disabled flag, remembered-intent release on doji/opposite color, pending-limit cancellation and invalid HA context. Python compilation and shell syntax passed. Full historical and live execution remain unverified.

Apply this cumulative patch by copying `app/` contents into the existing project `app/` folder, replacing matching files, and restarting. Replace the project-root command with the included script.

## V18 correction (supersedes earlier visit-window descriptions)

The current return to the relevant band no longer clears an opposite-band visit from the preceding excursion. Snapshot that excursion's veto before updating the band-visit reference. Keep the veto through repeated observations and pending-fill validation. A blocked confirmation candle also remains blocked if there is another quote-level return during the same completed HA confirmation candle.

Short example: initial upper-band entry; clean dip and upper-band return permits the next entry; a later dip reaching the lower band followed by an upper-band return blocks that repeat entry. Longs mirror this. Actual and projected approaches both count. This is not a permanent cycle block: the blocked return may anchor a later clean departure/return, and a fresh completed HA streak-break candle can authorize that later attempt if all other rules pass.

No command or endpoint changes. Existing visit/cycle state is already serialized by the live ledger; the added excursion flag and veto-candle key use that same persistence. All V17 sizing, FMA constraints, gradient blockers, cycle rules, exit handling, and shading-off behavior remain.

79 checks passed (75 cumulative tests plus four earlier policy regressions), including the actual portfolio three-entry scenario for shorts and longs, repeated observations, same-confirmation retries, persistence round trips, projected opposite-band approaches and later same-cycle recovery. Python compilation/shell syntax passed. Full historical and live-market validation remain unperformed.

Install this cumulative patch over the existing project by copying `app/` contents into the existing `app/` folder and restarting. Your V17 command can be reused unchanged.

## V17 changes (supersede older Zone 2 sections below)

New arguments:

```bash
block_range_z2_exit_on_favorable_trend=true \
range_z2_fast_ma_band_gap_fraction=0.4 \
```

All Zone 2 exits, including forced outside-zone exits, wait while the most recent completed 4h HA candle favors the position: green for longs, red for shorts. Wicks do not matter. Dojis/opposite-color candles release the remembered exit even if its original condition no longer holds. The new blocker can be disabled. It applies before forced-exit bypass handling; normal ranges retain their distinct forced-exit priority. Session/order execution rules still govern actual fills.

Every Zone 2 entry must satisfy the FMA-band constraint in addition to its market-price/FMA and enabled gradient checks: long FMA <= lower + fraction*(upper-lower); short FMA >= upper - fraction*(upper-lower). No new gradient definitions; all three existing optional entry blockers remain enforced.

Same-direction outside-zone starts preserve the current cycle and confirmation: bearish for a long cycle, bullish for a short cycle. A newly starting opposite outside zone invalidates the cycle even if its gap is not wide enough to arm the opposite setup. A qualifying opposite setup may then arm. New universal peaks/troughs reset the old cycle and arm their associated direction. Simultaneous opposing universal triggers clear the setup.

After the first full-size fill for a cycle, repeat entries no longer need an HA wick poke. Track minute market-price visits to the relevant actual/projected band using the existing proximity and projection horizon. A visit, departure, and fresh return make a repeat attempt eligible; a fresh completed opposing HA streak break confirms it. Once a return has occurred, eligibility can survive moving away from the band before HA confirmation. Market price still must be below/above the FMA, and the FMA must satisfy its band-gap constraint.

An intervening opposite-band approach disqualifies that case, not the entire cycle. A fresh relevant-band visit resets that visit window and can restore eligibility. Each fill consumes its visit opportunity, requiring another departure/return for the next repeat. One actual fill per completed confirmation candle; each initial/repeat fill remains full `position_size`. Repeat entries also remain eligible after an earlier Zone 2 position has closed, provided the cycle is still valid and a fresh return/confirmation occurs. Initial entries within a new cycle keep their armed-confirmation behavior while waiting for an acceptable FMA price.

Pending fills recheck cycle, confirmation-candle identity for repeats, visit identity, market/FMA conditions and enabled blockers. Live ledger snapshots persist this visit/cycle/fill state. No change to entry precedence or independent books.

Zone 2 shading stays disabled, as requested; trade markers and other shading stay visible. This cumulative patch includes that shading-off file.

The supplied command matches the latest base: end `2026-08-30T20:00:00-04:00`, `force_exit_range_zone_2_position_outside_range_zone=true`, and batch ATR multiple `0.9`. Other supplied switches are retained.

76 focused/regression checks passed, including same-direction preservation/opposite-zone invalidation without expansion, new-universal resets, actual/projected visit state, per-case opposite-band invalidation, confirmation after moving away, all-entry FMA-band constraints, favorable-streak blocking of ordinary AND forced exits, doji release, full-size fills, and hidden Zone 2 shading. Python compilation/shell syntax passed. No full historical backtest or broker/live execution was performed.

Apply over a complete prior installation: copy the contents of `app/` into the existing `app/` directory (avoid `app/app/`), replace the project-root command script, restart and rerun.

## V16 — Range Zone 2

Long setups arm on a new universal trough, or a bearish outside-range zone whose current Bollinger gap reaches `universal_zone_min_bollinger_gap_expansion_multiple` times the smallest gap since the latest confirmed MA turning point. Shorts mirror this using a universal peak or bullish outside zone. The gap test applies to the outside-zone trigger; universal signals already use their own universal gates.

Setups remain armed after the originating zone ends. A new opposing trigger cancels/replaces the old setup. Simultaneous opposing triggers on one candle clear the setup rather than arbitrarily choosing a side. A completed 4h red-to-green/doji HA break confirms a long; green-to-red/doji confirms a short. Confirmation at the triggering candle's completion counts. Once confirmed, the setup stays ready while waiting for market price below the fast MA for longs / above for shorts. Trading uses completed 4h indicator context and current market-price approximation.

Each initial fill uses full `position_size`, once per trigger. With a same-side Zone 2 position open, a further full-size add requires a fresh opposing HA streak break on a newly completed candle, that candle's HA low below the lower band (long) / HA high above the upper band (short), and market price still on the required side of the FMA. No wicklessness condition for this add. One actual fill per completed candle. Pending order fills revalidate trigger, FMA, blockers and add-candle identity; canceled/unfilled orders do not consume a trigger. Live snapshots retain consumed-trigger and filled-candle identities.

New settings, grouped near the Zone 2 enable switch:

```bash
block_range_z2_entry_on_3_gradient_rule=true \
block_range_z2_entry_on_partial_3_gradient_rule=false \
block_range_z2_entry_on_2_gradient_rule=false \
min_gradient_multiplier_to_establish_full_3_gradient_trend=0.5 \
```

Gradients are changes from the latest causally confirmed turning-point candle to the latest completed anchor candle. If zero full candles lie strictly between them (index separation 0 or 1), use the previous confirmed turning point. If that reference is unavailable/invalid, an enabled gradient guard blocks entry; exits remain independently evaluated. If all three gradient guards are disabled, missing gradient history does not block an otherwise valid entry.

Full three-gradient blocker: all upper/lower/FMA changes are negative for longs or positive for shorts, and |upper| > m*|lower| for longs / |lower| > m*|upper| for shorts. Partial blocker: same three signs, but strict < magnitude comparison. Equality belongs to neither. Two-gradient blocker: lower and FMA negative, upper nonnegative for longs; upper and FMA positive, lower nonpositive for shorts. Zeros are not strictly signed gradients.

Zone 2 base exits now use the existing Bollinger approach distance (`bollinger_proximity_atr_multiple`) against the opposite band or its one-candle projection. These base exits do not wait for an HA streak break and are not gated by the new entry blockers. Previously exposed optional exit/filter switches remain available and retain their supplied false values.

The Zone 2 shading reflects armed setups; it is not a guarantee of a trade, since confirmation, FMA, optional guards, sessions, and execution still apply. Normal-range behavior is unchanged. Supplied command keeps `range_bollinger_gap_similarity_ratio=0.5` and `universal_zone_min_batch_atr_multiple=0.9`, as requested.

67 focused/regression checks passed, including trigger persistence/cancellation, doji confirmation, outside-zone gap expansion, confirmed-reference fallback, prefix invariance, all gradient variants for both directions, strict magnitude equality, full-size initial/add fills, once-per-candle limits and independent opposite-band exits. Python compilation and shell syntax passed. No full historical backtest or broker/live execution was performed.

## V15 changes

Universal peaks now require only upper-Bollinger deceleration (previous upper gradient positive; latest gradient smaller). Universal troughs require only lower-Bollinger acceleration (previous lower gradient negative; latest gradient larger). Neither requires the opposite band's condition. Gradients still use band[t]-band[t-n] and band[t-n]-band[t-2n].

Fast-MA direction/change threshold, valid ATR, batch true-range ratio and Bollinger-gap expansion rules are unchanged. This shared function governs execution and plotted zones. All universal-zone settings, their shading switch and shared trend/universal plotting selector are contiguous in the supplied command; values are unchanged.

55 focused/regression checks passed, including peaks with no lower-band acceleration, troughs with no upper-band deceleration, retained sign and other gates, and contiguous command arguments. No full historical or live validation was performed.

## V14 additions

Add `universal_zone_min_batch_atr_multiple=1.1` to the command. It is an additional requirement for both universal peaks and troughs: current batch mean true range must be at least the configured multiple of the previous batch mean true range. This is an arithmetic mean of regular-candle true ranges (including gaps to the previous close), not an average of the existing ATR(14) indicator and not HA ranges.

The current batch includes the current completed candle and extends backward through the more recent boundary: the latest causally confirmed MA turning-point candle, or the start of the most recent trending-up outside zone for peaks / trending-down outside zone for troughs. Previous batch is immediately before that boundary, contains up to the same number of candles, and does not overlap the current batch. Partial previous history is allowed. Missing/invalid history or zero previous mean suppresses the universal signal. An MA turning point affects classification only after its confirmation; future confirmation never changes prior outputs.

All prior universal-zone rules remain conjunctive with the new gate. Execution annotations and chart annotations share this computation; each plotted native timeframe uses its own candles and indicators. Batch mean diagnostics are retained in the annotated indicator frame.

Session backgrounds use the existing trading calendar's regular and extended-session boundaries, including early closes. Premarket/postmarket: very light grey `#EEEEEE`. Fully closed overnight/weekend/holiday gaps: still compressed to the existing session-time axis, marked by narrower even lighter grey `#F7F7F7` separators. No chart-time expansion or change to execution-session eligibility. A small Sessions legend identifies these shades.

The supplied command uses the latest requested end `2026-12-03T20:00:00-04:00`; all other switches stay as supplied. Copy `app/` contents over the existing `app/` directory and use the included project-root command.

## New zone starts

`outside_range_zone_opposite_gradient_magnitude_ratio=0.6` is new. `outside_range_zone_gradient_candles=1` continues to define gradient as band[t] - band[t-n].

Upward seeds use the upper Bollinger; downward seeds use the lower Bollinger. Either path suffices:

1. The current gradient has the zone's direction, the current HA candle is green with no lower wick and high above the upper band (upward), or red with no upper wick and low below the lower band (downward). The uninterrupted matching-color streak reaches back through every candle AFTER a qualifying opposite-gradient reference candle. That reference candle itself can be any color. Its opposite-signed gradient magnitude must be at least the configured ratio times the magnitude of the current gradient. Search for the most recent qualifying reference; never use future data.
2. At least `exit_range_position_outside_range_zone_candles=2` consecutive matching-color, appropriate-wickless candles each breach their corresponding band, and the current band gradient has the appropriate positive/negative sign. This path does not need an opposite-gradient reference.

A seed no longer requires the old acceleration comparison or an independent prior `ranging_market=False` flag: it establishes the outside zone itself. After establishment, the existing continuation rule remains: matching color plus corresponding band breach, with no wicklessness or gradient requirement. A lost breach ends shading; a subsequent qualifying seed starts another episode. No shading is backdated before causal confirmation.

Trending-up outside zones are turquoise; trending-down outside zones are pink. Zones are computed natively for 1h and 4h display. Trading detection is fixed to the strategy's 4h anchor. Removed `outside_range_zone_timeframe` and `outside_range_zone_exit_method` from endpoints, settings and command. `plotted_outside_range_zone` remains display-only.

## Normal-range retries after opposing streak ends

Universal peaks and troughs are no longer required. An otherwise-qualified normal-range entry blocked by the opposing outside-range zone is retained after the same-color opposing HA streak breaks. Merely ending the shaded zone because the band breach fails does not release the retry while that same-color HA streak persists. An opposite-color completed 4h HA candle or doji breaks it; missing HA context does not count as a break.

Actual normal-range fills closed with `range_position_outside_range_zone` also create a retry candidate, even if the entry-block switch is false. Record candidates on actual exit fills, including extended-hours limit fills and exits deferred until a trading session; not on unfilled exit requests. A forced-exit retry uses the actual exit fill price as its reference. A blocked-entry retry uses the latest blocked market decision price.

Keep the previous price guard: long retry market price must be at or below its reference, short retry price at or above its reference. A retry may wait after the streak ends until this price guard passes. It bypasses normal range classification and Bollinger proximity while retaining sizing, exposure caps, same-side spacing, strategy mode, position-side consistency, sessions and actual execution constraints. Ordinary entries and exits continue independently.

Allow one successful retry fill per originating outside-zone episode. Canceled or unfilled limit orders do not consume it, and prices/episode validity are rechecked at fill. A new opposing outside-zone episode supersedes an older candidate. Completed/consumed retry state and pending forced-exit candidate state are retained in the live ledger snapshot. The same-episode forced-exit exemption from V12 is retained, although the retry now occurs after that opposing color streak has broken.

No new endpoint arguments. The supplied V12 command is unchanged: normal-range entry blocks and immediate forced outside exits remain true.

## Prior changes retained

Normal-range band establishment/entry/exit use `bollinger_proximity_atr_multiple=0.2` and `range_bollinger_projection_candles=1`; removed ATR/gap and current/widest-gap normal-range restrictions stay removed. Same-side spacing and exposure caps remain. `chart_labels_enabled=false` hides per-marker labels but keeps symbols and legend. All other optional blockers in the supplied command remain false.

## Validation

55 focused/regression checks passed: seed symmetry, reference color, uninterrupted streaks, interval handling, continuation, persistent blocks, causal prefix invariance, reference prices, one successful retry per episode, reset behavior, forced-exit retry prices and delayed fills, absence of universal prerequisites, actual portfolio preparation/spacing, projection and marker-label regressions, and the existing four V8 Zone 2 policy checks. Python compilation and shell syntax passed. Additional V14 checks cover batch means and boundaries, gap true ranges, partial/no previous history, confirmation timing/prefix invariance, the shared universal gate, and compressed session shading. No full historical simulation, broker-connected execution or live market validation was performed.

Run focused checks after installing into a complete project:

```bash
PYTHONPATH=app python -m unittest discover -s tests -p 'test_*v*.py' -v
bash ./run_range_cross_test.sh
```
