"""Causal completed-4h market annotations and entry/exit decisions."""
import math
import pandas as pd

MARKET_FIELDS = ('dema9', 'ranging_market', 'extreme_bullish_price_stretch',
	'extreme_bearish_price_stretch', 'obvious_peak', 'obvious_trough',
	'dema9_lower_touch_slope', 'dema9_upper_touch_slope',
	'lower_bollinger_cusp_confirmed', 'upper_bollinger_cusp_confirmed')

def finite(value):
	return value is not None and math.isfinite(value)

def bollinger_cusp_context(frame, turning_points=None):
	"""Latch band-gradient cusps after the latest running minimum cycle width."""
	if turning_points is None:
		from cross_strategy_indicators import fast_moving_average_reversed
		turning_points=fast_moving_average_reversed(frame,'4h') if 'fast_moving_average' in frame else []
	confirmations=sorted({pd.Timestamp(p['confirmed_at']).value for p in turning_points})
	cursor=0; armed=False; samples=[]; lower_seen=upper_seen=False; minimum_gap=None; result=[]
	for row in frame.itertuples():
		reset=False
		while cursor<len(confirmations) and confirmations[cursor]<=pd.Timestamp(row.completed_at).value:
			armed=True;reset=True;cursor+=1
		if reset: samples=[];lower_seen=upper_seen=False;minimum_gap=None
		upper,lower=row.bollinger_upper,row.bollinger_lower
		if armed and finite(upper) and finite(lower) and upper>lower:
			gap=upper-lower
			if minimum_gap is None or gap<=minimum_gap:
				minimum_gap=gap;samples=[];lower_seen=upper_seen=False
			samples.append((upper,lower));samples=samples[-4:]
			if len(samples)==4:
				a,b,c,d=samples
				lower_seen=lower_seen or d[1]-b[1]>c[1]-a[1]
				upper_seen=upper_seen or d[0]-b[0]<c[0]-a[0]
		elif armed: samples=[]
		result.append((lower_seen,upper_seen))
	return result

def _annotate_normal_market_conditions(frame, stretch_multiple, gap_similarity_ratio=.6, min_stretch_gap_atr_multiple=3.0, max_atr_to_gap_ratio=.5, turning_points=None, bollinger_proximity_atr_multiple=.2, native_settings=None, timeframe="4h"): 
	frame=frame.copy()
	if frame.empty: return frame
	ema=frame.close.ewm(span=9,adjust=False,min_periods=9).mean()
	frame['dema9']=2*ema-ema.ewm(span=9,adjust=False,min_periods=9).mean()
	last_upper_gap=last_lower_gap=lower_dema=upper_dema=peak=trough=None
	width_valid=False
	active=False; outside_red=outside_green=False; cycle=None; type2=False; cycle_id=None; established_at=None; reference=None; cursor=0; events=[]
	if native_settings is not None and timeframe in ('1h','4h') and 'fast_moving_average' in frame:
		from cross_strategy_indicators import fast_moving_average_reversed
		from universal_plot_zones import annotate_universal_zones
		from range_outside_zone import annotate_outside_range_candles
		turning_points=fast_moving_average_reversed(frame,timeframe) if turning_points is None else turning_points
		options=getattr(native_settings,'range_zone_options',None)
		frame=annotate_universal_zones(frame,getattr(options,'universal_zone_gradient_candles',2),turning_points,getattr(options,'universal_zone_min_fast_ma_change_atr_multiple',2.),getattr(options,'universal_zone_min_bollinger_gap_expansion_multiple',1.5),getattr(options,'universal_zone_min_batch_atr_multiple',1.1),outside_range_settings=native_settings)
		frame=annotate_outside_range_candles(frame,getattr(native_settings,'outside_range_zone_gradient_candles',1),getattr(native_settings,'outside_range_zone_opposite_gradient_magnitude_ratio',.6))
		events=sorted((pd.Timestamp(pt['confirmed_at']).value,pd.Timestamp(pt['time'])) for pt in turning_points if pd.Timestamp(pt['time']) in frame.index)
	previous=None; prior_rows=[]; visited=False; released=False
	output=[]
	cusps=bollinger_cusp_context(frame,turning_points)
	for row,(lower_cusp,upper_cusp) in zip(frame.itertuples(),cusps):
		upper,lower,atr,slow=row.bollinger_upper,row.bollinger_lower,row.atr,row.slow_moving_average
		gap=upper-lower
		ready=all(finite(v) for v in (upper,lower,atr,slow)) and gap>0 and atr>0
		from range_strategy import approaching_band
		prior=prior_rows[-2] if len(prior_rows)>=2 else {}
		near_upper=ready and approaching_band(row.close,row._asdict(),'bollinger_upper',prior,bollinger_proximity_atr_multiple,getattr(native_settings,'range_bollinger_projection_candles',1))
		near_lower=ready and approaching_band(row.close,row._asdict(),'bollinger_lower',prior,bollinger_proximity_atr_multiple,getattr(native_settings,'range_bollinger_projection_candles',1))
		if getattr(row,'universal_peak',False):
			last_lower_gap=None;width_valid=False;active=False
			if not type2 and (previous is None or not getattr(previous,'universal_peak',False)):cycle='lower';type2=False;cycle_id=pd.Timestamp(row.completed_at).isoformat();established_at=None;visited=False;released=False
		if getattr(row,'universal_trough',False):
			last_upper_gap=None;width_valid=False;active=False
			if not type2 and (previous is None or not getattr(previous,'universal_trough',False)):cycle='upper';type2=False;cycle_id=pd.Timestamp(row.completed_at).isoformat();established_at=None;visited=False;released=False
		reset_upper=getattr(row,'universal_trough',False);reset_lower=getattr(row,'universal_peak',False)
		if near_upper and not reset_upper:
			width_valid=last_lower_gap is not None and gap_similarity_ratio<=gap/last_lower_gap<=1/gap_similarity_ratio
			last_upper_gap=gap
			upper_dema=row.dema9 if finite(row.dema9) else None
			trough=None
		if near_lower and not reset_lower:
			width_valid=last_upper_gap is not None and gap_similarity_ratio<=gap/last_upper_gap<=1/gap_similarity_ratio
			last_lower_gap=gap
			lower_dema=row.dema9 if finite(row.dema9) else None
			peak=None
		cling=False
		if ready and previous is not None:
			cling=(row.close<row.open and previous.close<previous.open and
				(row.low<lower or previous.low<previous.bollinger_lower)) or (
				row.close>row.open and previous.close>previous.open and
				(row.high>upper or previous.high>previous.bollinger_upper))
		ranging=ready and width_valid
		bullish=lower_cusp and ready and gap>=min_stretch_gap_atr_multiple*atr and slow<upper and row.close>=(upper+lower)/2+stretch_multiple*atr
		bearish=upper_cusp and ready and gap>=min_stretch_gap_atr_multiple*atr and slow>lower and row.close<=(upper+lower)/2-stretch_multiple*atr
		ranging=bool(ranging) # Extreme stretches no longer exclude normal ranges.
		if native_settings is not None and hasattr(row,'outside_range_ha_color'):
			from range_outside_zone import outside_range_condition,outside_range_continuation
			context=row._asdict();context['ranging_market']=ranging
			count=getattr(native_settings,'exit_range_position_outside_range_zone_candles',2)
			outside_red=outside_range_condition('long',context,count) or (outside_red and outside_range_continuation('long',context))
			outside_green=outside_range_condition('short',context,count) or (outside_green and outside_range_continuation('short',context))
			if outside_red: last_upper_gap=None;width_valid=False;ranging=False
			if outside_green: last_lower_gap=None;width_valid=False;ranging=False
			while cursor<len(events) and events[cursor][0]<=pd.Timestamp(row.completed_at).value:
				reference=frame.loc[events[cursor][1]];cursor+=1
			if type2:
				from range_zone_2_policy import band_crossed
				if band_crossed('short' if cycle=='upper' else 'long',row.close,context,prior_rows[-2] if len(prior_rows)>=2 else {}):type2=False;cycle=None
			elif cycle=='upper':
				invalid=outside_green or (reference is not None and lower>reference.bollinger_lower and row.fast_moving_average>reference.fast_moving_average)
				if invalid: cycle=None;type2=False
				else:
					from range_zone_2_policy import zone_ready
					visited,released,type2=zone_ready('short',context,prior_rows[-2] if len(prior_rows)>=2 else {},visited,released,bollinger_proximity_atr_multiple)
					if type2:established_at=pd.Timestamp(row.completed_at).isoformat()
			elif cycle=='lower':
				invalid=outside_red or (reference is not None and upper<reference.bollinger_upper and row.fast_moving_average<reference.fast_moving_average)
				if invalid: cycle=None;type2=False
				else:
					from range_zone_2_policy import zone_ready
					visited,released,type2=zone_ready('long',context,prior_rows[-2] if len(prior_rows)>=2 else {},visited,released,bollinger_proximity_atr_multiple)
					if type2:established_at=pd.Timestamp(row.completed_at).isoformat()
		active=bool(ranging)
		if bullish: peak=row.high
		if bearish: trough=row.low
		output.append(dict(adverse_fast_gradient=row.fast_moving_average-reference.fast_moving_average if reference is not None else float('nan'),adverse_lower_gradient=lower-reference.bollinger_lower if reference is not None else float('nan'),adverse_upper_gradient=upper-reference.bollinger_upper if reference is not None else float('nan'),range_zone_2_cycle_id=cycle_id if type2 else None,range_zone_2_established_at=established_at if type2 else None,range_zone_2_side=("short" if cycle=="upper" else "long") if type2 else None,ranging_market_type2=bool(type2),lower_bollinger_cusp_confirmed=bool(lower_cusp),upper_bollinger_cusp_confirmed=bool(upper_cusp),ranging_market=bool(ranging),extreme_bullish_price_stretch=bool(bullish),
			extreme_bearish_price_stretch=bool(bearish),obvious_peak=peak,obvious_trough=trough,
			dema9_lower_touch_slope=row.dema9-lower_dema if lower_dema is not None else None,
			dema9_upper_touch_slope=row.dema9-upper_dema if upper_dema is not None else None))
		previous=row;prior_rows.append(row._asdict());prior_rows=prior_rows[-2:]
	for name in MARKET_FIELDS[1:]:
		values=[r[name] for r in output]
		frame[name]=pd.Series(values,index=frame.index,dtype=bool if name in MARKET_FIELDS[1:4] else float)
	for field in ("adverse_fast_gradient","adverse_lower_gradient","adverse_upper_gradient","ranging_market_type2","range_zone_2_cycle_id","range_zone_2_established_at","range_zone_2_side"):
		frame[field]=[r[field] for r in output]
	return frame

def annotate_market_conditions(*args,**kwargs):
	frame=_annotate_normal_market_conditions(*args,**kwargs)
	settings=kwargs.get('native_settings');tf=kwargs.get('timeframe','4h')
	if frame.empty or settings is None or tf not in ('1h','4h') or 'fast_moving_average' not in frame:return frame
	from cross_strategy_indicators import fast_moving_average_reversed
	from range_z2_signals import annotate_range_z2
	points=kwargs.get('turning_points',args[5] if len(args)>5 else None)
	if points is None:points=fast_moving_average_reversed(frame,tf)
	options=getattr(settings,'range_zone_options',None)
	frame=annotate_range_z2(frame,points,getattr(options,'universal_zone_min_bollinger_gap_expansion_multiple',1.5),settings)
	frame['ranging_market_type2']=frame['range_z2_trigger_id'].notna()
	frame['range_zone_2_side']=frame['range_z2_side']
	return frame

def entry_filter_reason(side, price, snapshot, stretch_multiple, min_stretch_gap_atr_multiple=3.0, settings=None):
	range_enabled=getattr(settings,side+"_range_entry_filter_enabled",True)
	stretch_enabled=getattr(settings,side+"_extreme_stretch_entry_filter_enabled",True)
	post_extreme_enabled=getattr(settings,"long_post_peak_entry_filter_enabled" if side=="long" else "short_post_trough_entry_filter_enabled",True)
	upper,lower,atr,slow=(snapshot.get(k) for k in ('bollinger_upper','bollinger_lower','atr','slow_moving_average'))
	if not all(finite(v) for v in (upper,lower,atr,slow)) or atr<=0 or upper<=lower: return None
	if range_enabled and snapshot.get('ranging_market',False):
		if side=='long' and price>upper-.5*atr: return 'long_near_upper_band_in_range'
		if side=='short' and price<lower+.5*atr: return 'short_near_lower_band_in_range'
	mid=(upper+lower)/2
	if side=='long':
		if stretch_enabled and snapshot.get('lower_bollinger_cusp_confirmed',False) and upper-lower>=min_stretch_gap_atr_multiple*atr and slow<upper and price>=mid+stretch_multiple*atr: return 'extreme_bullish_price_stretch'
		peak,slope=snapshot.get('obvious_peak'),snapshot.get('dema9_lower_touch_slope')
		if post_extreme_enabled and finite(peak) and finite(slope) and price<peak and slope>0: return 'after_obvious_peak_with_positive_dema9_slope'
	else:
		if stretch_enabled and snapshot.get('upper_bollinger_cusp_confirmed',False) and upper-lower>=min_stretch_gap_atr_multiple*atr and slow>lower and price<=mid-stretch_multiple*atr: return 'extreme_bearish_price_stretch'
		trough,slope=snapshot.get('obvious_trough'),snapshot.get('dema9_upper_touch_slope')
		if post_extreme_enabled and finite(trough) and finite(slope) and price>trough and slope<0: return 'after_obvious_trough_with_negative_dema9_slope'
	return None

def confirmation_candle_exit(candles, events, side, opened_at):
	"""Events must have been received in either candle, at or before pair close.

	Intervals are (start, completion], assigning boundary arrivals to the closing
	candle. No adjacency across a doji or an opposite-color candle is allowed.
	"""
	if len(candles)!=2: return None
	first,second=candles.iloc[0],candles.iloc[1]
	opened_at=pd.Timestamp(opened_at)
	if pd.Timestamp(first.completed_at)<=opened_at or pd.Timestamp(second.completed_at)<=opened_at: return None
	red=side=='long'
	if not all(row.close<row.open if red else row.close>row.open for row in (first,second)): return None
	signals={'sell','sell+','sell_plus'} if red else {'buy','buy+','buy_plus'}
	for event in events:
		if event.get('timeframe') not in {'1h','4h'} or event.get('signal') not in signals: continue
		received=pd.Timestamp(event['received_dt']); signal_time=pd.Timestamp(event['dt'])
		if received<=opened_at or signal_time<=opened_at or signal_time>received: continue
		if any(pd.Timestamp(start)<received<=pd.Timestamp(row.completed_at) for start,row in candles.iterrows()):
			return '4h_two_red_candles_with_sell_signal' if red else '4h_two_green_candles_with_buy_signal'
	return None

def draw_market_shading(ax, bar_times, indicator_rows, shade_ranging_area=True):
	"""Shade each evaluated candle separately, including isolated classifications."""
	from matplotlib.patches import Rectangle, Patch
	rows={pd.Timestamp(row['time']):row for row in indicator_rows}
	colors={'Range':'#D3E85A','Bullish price stretch':'#BC95E0','Bearish price stretch':'#F4AF69'}
	used=set()
	for x,when in enumerate(bar_times):
		row=rows.get(pd.Timestamp(when),{})
		upper,lower=row.get('bollinger_upper'),row.get('bollinger_lower')
		if not all(finite(v) for v in (upper,lower)): continue
		mid=(upper+lower)/2
		areas=[]
		if shade_ranging_area and row.get('ranging_market'): areas.append(('Range',lower,upper))
		if row.get('extreme_bullish_price_stretch'): areas.append(('Bullish price stretch',mid,max(upper,row.get('high',upper))))
		if row.get('extreme_bearish_price_stretch'): areas.append(('Bearish price stretch',min(lower,row.get('low',lower)),mid))
		for label,bottom,top in areas:
			ax.add_patch(Rectangle((x-.5,bottom),1,top-bottom,facecolor=colors[label],alpha=.45,edgecolor='none',zorder=.5))
			used.add(label)
	return [Patch(facecolor=color,alpha=.45,label=label) for label,color in colors.items() if label in used]
