"""Native completed-hour trend context, independent of display selections."""
import pandas as pd
from working_timeframes import duration
from chart_data import PlotOptions,ichimoku_spans
from golden_cross_dip_recovery import build_indicator_frame
from cross_strategy_indicators import fast_moving_average_reversed
from trend_plot_zones import annotate_trend_zones


def build_hourly_trends(raw_frames,settings,options=None):
	options=options or PlotOptions()
	result={}
	for ticker,raw in raw_frames.items():
		frame=build_indicator_frame(raw.sort_index(),settings,duration(settings.lower_timeframe))
		a,b=ichimoku_spans(frame)
		frame['lower_timeframe_aligned_span_a']=a.shift(26);frame['lower_timeframe_aligned_span_b']=b.shift(26)
		points=fast_moving_average_reversed(frame,settings.lower_timeframe)
		result[ticker]=annotate_trend_zones(frame,points,
			trend_cloud_condition_enabled=options.trend_cloud_condition_enabled,
			trend_heikin_ashi_streak_condition_enabled=options.trend_heikin_ashi_streak_condition_enabled,
			trend_cloud_fast_ma_band_gap_fraction=options.trend_cloud_fast_ma_band_gap_fraction,
			trend_heikin_ashi_streak_min_candles=options.trend_heikin_ashi_streak_min_candles,
			trend_heikin_ashi_streak_max_ma_gap_atr_multiple=options.trend_heikin_ashi_streak_max_ma_gap_atr_multiple)
		from universal_plot_zones import annotate_universal_zones
		from lower_gradient_trends import annotate_lower_gradient_trends
		f=annotate_universal_zones(result[ticker],options.universal_zone_gradient_candles,points,options.universal_zone_min_fast_ma_change_atr_multiple,options.universal_zone_min_bollinger_gap_expansion_multiple,options.universal_zone_min_batch_atr_multiple,outside_range_settings=settings)
		result[ticker]=annotate_lower_gradient_trends(f,points,settings)
	return result
