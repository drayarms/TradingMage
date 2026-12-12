"""Plot-only native-timeframe calculations; never consulted by trade decisions."""
from dataclasses import dataclass,asdict
import math
import pandas as pd

SELECTORS=('plotted_range_zone','plotted_stretch_zones','plotted_fast_ma','plotted_slow_ma','plotted_bollingers','plotted_candlesticks','plotted_ichimoku_cloud','plotted_trend_and_universal_zones','plotted_outside_range_zone','plotted_turning_points')

@dataclass(frozen=True)
class PlotOptions:
	universal_zone_min_batch_atr_multiple:float=1.1
	chart_labels_enabled:bool=False
	plotted_range_zone:str='4h'
	plotted_stretch_zones:str='4h'
	plotted_fast_ma:str='4h'
	plotted_slow_ma:str='4h'
	plotted_bollingers:str='4h'
	plotted_candlesticks:str='4h'
	plotted_ichimoku_cloud:str='4h'
	plotted_trend_and_universal_zones:str='4h'
	plotted_outside_range_zone:str='4h'
	plotted_turning_points:str='4h'
	candlestick_type:str='regular'
	shade_universal_peak_trough_zones:bool=True
	universal_zone_gradient_candles:int=2
	universal_zone_min_fast_ma_change_atr_multiple:float=2.
	universal_zone_min_bollinger_gap_expansion_multiple:float=1.5
	shade_trend_zones:bool=True
	trend_cloud_fast_ma_band_gap_fraction:float=.4
	trend_cloud_condition_enabled:bool=True
	trend_heikin_ashi_streak_condition_enabled:bool=True
	trend_heikin_ashi_streak_min_candles:int=2
	trend_heikin_ashi_streak_max_ma_gap_atr_multiple:float=1.2
	def __post_init__(self):
		if isinstance(self.universal_zone_min_batch_atr_multiple,bool) or not math.isfinite(self.universal_zone_min_batch_atr_multiple) or self.universal_zone_min_batch_atr_multiple<=0:raise ValueError('universal_zone_min_batch_atr_multiple must be positive and finite')
		if type(self.chart_labels_enabled) is not bool:raise ValueError('chart_labels_enabled must be boolean')
		if isinstance(self.universal_zone_min_fast_ma_change_atr_multiple,bool) or not math.isfinite(self.universal_zone_min_fast_ma_change_atr_multiple) or self.universal_zone_min_fast_ma_change_atr_multiple<0:raise ValueError("universal_zone_min_fast_ma_change_atr_multiple must be nonnegative and finite")
		if type(self.universal_zone_gradient_candles) is not int or self.universal_zone_gradient_candles<1:raise ValueError("universal_zone_gradient_candles must be a positive integer")
		if not isinstance(self.shade_universal_peak_trough_zones,bool):raise ValueError("shade_universal_peak_trough_zones must be boolean")
		if isinstance(self.trend_cloud_fast_ma_band_gap_fraction,bool) or not math.isfinite(self.trend_cloud_fast_ma_band_gap_fraction) or self.trend_cloud_fast_ma_band_gap_fraction<0:raise ValueError("trend_cloud_fast_ma_band_gap_fraction must be nonnegative and finite")
		if not isinstance(self.trend_cloud_condition_enabled,bool):raise ValueError("trend_cloud_condition_enabled must be boolean")
		if not isinstance(self.trend_heikin_ashi_streak_condition_enabled,bool):raise ValueError("trend_heikin_ashi_streak_condition_enabled must be boolean")
		if type(self.trend_heikin_ashi_streak_min_candles) is not int or self.trend_heikin_ashi_streak_min_candles<1:raise ValueError('trend_heikin_ashi_streak_min_candles must be a positive integer')
		if isinstance(self.trend_heikin_ashi_streak_max_ma_gap_atr_multiple,bool) or not math.isfinite(self.trend_heikin_ashi_streak_max_ma_gap_atr_multiple) or self.trend_heikin_ashi_streak_max_ma_gap_atr_multiple<=0:raise ValueError('trend_heikin_ashi_streak_max_ma_gap_atr_multiple must be positive and finite')
		if not isinstance(self.shade_trend_zones,bool):raise ValueError("shade_trend_zones must be boolean")
		for name in SELECTORS:
			if getattr(self,name) not in {'1m','5m','15m','1h','4h','1d'}:raise ValueError(name+' must be 1m, 5m, 15m, 1h, 4h or 1d')
		if self.candlestick_type not in {'regular','heikin_ashi'}:raise ValueError('candlestick_type must be regular or heikin_ashi')
	def to_dict(self):return asdict(self)


def heikin_ashi(frame):
	out=frame.copy()
	if out.empty:return out
	close=frame[['open','high','low','close']].mean(axis=1)
	opens=[(float(frame.open.iloc[0])+float(frame.close.iloc[0]))/2]
	for i in range(1,len(frame)):opens.append((opens[-1]+float(close.iloc[i-1]))/2)
	out['open']=opens;out['close']=close
	out['high']=pd.concat([frame.high,out.open,out.close],axis=1).max(axis=1)
	out['low']=pd.concat([frame.low,out.open,out.close],axis=1).min(axis=1)
	return out


def ichimoku_spans(frame):
	def midpoint(n):return (frame.high.rolling(n,min_periods=n).max()+frame.low.rolling(n,min_periods=n).min())/2
	return (midpoint(9)+midpoint(26))/2,midpoint(52)


def ichimoku_cloud(frame,completed_slots):
	"""Each cloud value is sourced at its own completed candle, displaced +26 slots."""
	a,b=ichimoku_spans(frame);records=[]
	for i in range(len(frame)):
		if i+26>=len(completed_slots):break
		if pd.notna(a.iloc[i]) and pd.notna(b.iloc[i]):records.append(dict(time=pd.Timestamp(completed_slots[i+26]),source_time=pd.Timestamp(frame.completed_at.iloc[i]),span_a=float(a.iloc[i]),span_b=float(b.iloc[i])))
	return pd.DataFrame(records,columns=['time','source_time','span_a','span_b'])


def _records(frame,names):
	records=[]
	for when,row in frame.iterrows():
		r=dict(time=pd.Timestamp(when).isoformat(),completed_at=pd.Timestamp(row.completed_at).isoformat())
		for name in names:
			value=row.get(name)
			if value is None or pd.isna(value):r[name]=None
			elif isinstance(value,(bool,)) or str(getattr(value,'dtype',''))=='bool':r[name]=bool(value)
			else:r[name]=float(value) if math.isfinite(value) else None
		records.append(r)
	return records


def future_slots(api,frame,tf,cache):
	from backtest_sessions import BacktestSessions
	last=pd.Timestamp(frame.completed_at.iloc[-1]);key=(tf,last.isoformat())
	if key in cache:return cache[key]
	duration=pd.Timedelta(tf);calendar=BacktestSessions.load(api,last,last+pd.Timedelta(days=90));future=[]
	for _,bounds in sorted(calendar.days.items()):
		if tf=='1d':
			if bounds[2]>last:future.append(bounds[2].tz_convert('UTC'))
			if len(future)>=26:break
			continue
		when=bounds[0]+duration
		while when<=bounds[3]:
			if when>last:future.append(when.tz_convert('UTC'))
			when+=duration
		if len(future)>=26:break
	if len(future)<26:raise ValueError('Insufficient calendar sessions for projected '+tf+' Ichimoku cloud')
	cache[key]=future[:26];return cache[key]


def prepare_chart_data(api,settings,frames,start,end,options,hourly_frames=None):
	from golden_cross_dip_recovery import build_indicator_frame
	from cross_strategy_indicators import fast_moving_average_reversed
	from cross_entry_policy import attach_cross_turning_context
	from range_transition_zones import transition_zones
	start,end=pd.Timestamp(start),pd.Timestamp(end);result={};cache={}
	wanted={getattr(options,k) for k in SELECTORS}
	if settings.cross_exit_method=='dema5':wanted.add('4h')
	for ticker,original in frames.items():
		native={getattr(settings,'working_timeframe','4h'):original.copy()}
		from timeframe_history import TimeframeHistory
		from working_timeframes import duration
		for tf in wanted-native.keys():
			if tf==getattr(settings,'lower_timeframe','1h') and hourly_frames is not None and ticker in hourly_frames:
				native[tf]=build_indicator_frame(hourly_frames[ticker],settings,duration(tf))
			else:native[tf]=TimeframeHistory(api,settings,tf).get_frame(ticker,start,end)
			if native[tf].empty:raise ValueError('No completed native '+tf+' chart data for '+ticker)
		layers={}
		for tf in wanted:
			frame=native[tf]
			if frame.empty:continue
			points=fast_moving_average_reversed(frame,tf)
			frame=attach_cross_turning_context(frame,points)
			if tf==options.plotted_trend_and_universal_zones and options.shade_trend_zones:
				from trend_plot_zones import annotate_trend_zones
				frame=annotate_trend_zones(frame,points,trend_cloud_condition_enabled=options.trend_cloud_condition_enabled,trend_heikin_ashi_streak_condition_enabled=options.trend_heikin_ashi_streak_condition_enabled,trend_heikin_ashi_streak_min_candles=options.trend_heikin_ashi_streak_min_candles,trend_heikin_ashi_streak_max_ma_gap_atr_multiple=options.trend_heikin_ashi_streak_max_ma_gap_atr_multiple,trend_cloud_fast_ma_band_gap_fraction=options.trend_cloud_fast_ma_band_gap_fraction)
			if tf==options.plotted_trend_and_universal_zones and options.shade_universal_peak_trough_zones:
				from universal_plot_zones import annotate_universal_zones
				frame=annotate_universal_zones(frame,options.universal_zone_gradient_candles,points,universal_zone_min_fast_ma_change_atr_multiple=options.universal_zone_min_fast_ma_change_atr_multiple,universal_zone_min_bollinger_gap_expansion_multiple=options.universal_zone_min_bollinger_gap_expansion_multiple,universal_zone_min_batch_atr_multiple=options.universal_zone_min_batch_atr_multiple,outside_range_settings=settings)
			if tf==options.plotted_outside_range_zone:
				from range_outside_zone import annotate_outside_range_zones
				frame=annotate_outside_range_zones(frame,getattr(settings,'exit_range_position_outside_range_zone_candles',2),getattr(settings,'outside_range_zone_gradient_candles',1),getattr(settings,'outside_range_zone_opposite_gradient_magnitude_ratio',.6))
			visible=frame.loc[(frame.index>=start)&(frame.completed_at<=end)]
			transformed=heikin_ashi(frame) if options.candlestick_type=='heikin_ashi' and tf==options.plotted_candlesticks else frame
			candles=transformed.loc[visible.index]
			candle_rows=_records(candles,('open','high','low','close'))
			for r,(_,raw_row) in zip(candle_rows,visible.iterrows()):r['raw_close']=float(raw_row.close)
			# Seed overlays with the last completed value at the left edge.
			prior=frame.loc[frame.completed_at<=start].tail(1)
			indicator_frame=pd.concat([prior,frame.loc[(frame.completed_at>start)&(frame.completed_at<=end)]])
			names=('strong_green_streak_terminal','strong_red_streak_terminal','close','fast_moving_average','slow_moving_average','bollinger_upper','bollinger_lower','dema5','atr','high','low','ranging_market','ranging_market_type2','extreme_bullish_price_stretch','extreme_bearish_price_stretch')
			if tf==options.plotted_trend_and_universal_zones and options.shade_trend_zones:
				from trend_plot_zones import TREND_FIELDS
				names=names+TREND_FIELDS
			if tf==options.plotted_trend_and_universal_zones and options.shade_universal_peak_trough_zones:
				from universal_plot_zones import UNIVERSAL_FIELDS
				names=names+UNIVERSAL_FIELDS
			if tf==options.plotted_outside_range_zone:
				from range_outside_zone import OUTSIDE_ZONE_FIELDS
				names=names+OUTSIDE_ZONE_FIELDS
			rows=_records(indicator_frame,names)
			for r,(_,row) in zip(rows,indicator_frame.iterrows()):
				bull,bear=transition_zones(float(row.close),row,settings);r.update(bullish_transition=bool(bull),bearish_transition=bool(bear))
			cloud=[]
			if tf==options.plotted_ichimoku_cloud:
				slots=list(frame.completed_at)+future_slots(api,frame,tf,cache)
				computed=ichimoku_cloud(frame,slots)
				selected=pd.concat([computed.loc[computed.time<start].tail(1),computed.loc[computed.time>=start]])
				for r in selected.to_dict('records'):
					cloud.append(dict(time=r['time'].isoformat(),source_time=r['source_time'].isoformat(),span_a=r['span_a'],span_b=r['span_b']))
			layers[tf]=dict(candles=candle_rows,indicators=rows,ichimoku=cloud,turning_points=[p for p in points if start<=pd.Timestamp(p['confirmed_at'])<=end])
		from backtest_sessions import BacktestSessions
		axis_end=max([end]+[pd.Timestamp(r['time']) for layer in layers.values() for r in layer['ichimoku']])
		axis_key=('axis',start.isoformat(),axis_end.isoformat())
		if axis_key not in cache:
			calendar=BacktestSessions.load(api,start,axis_end)
			cache[axis_key]=[dict(start=b[0].isoformat(),regular_open=b[1].isoformat(),regular_close=b[2].isoformat(),end=b[3].isoformat()) for _,b in sorted(calendar.days.items())]
		result[ticker]=dict(options=options.to_dict(),layers=layers,start=start.isoformat(),end=end.isoformat(),sessions=cache[axis_key])
	return result
