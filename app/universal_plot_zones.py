"""Causal completed native-timeframe universal zones shared by trading and chart overlays."""
import math
import pandas as pd

UNIVERSAL_FIELDS=('universal_peak','universal_trough')

def annotate_universal_zones(frame,gradient_candles=2,points=(),universal_zone_min_fast_ma_change_atr_multiple=2.,universal_zone_min_bollinger_gap_expansion_multiple=1.5,universal_zone_min_batch_atr_multiple=1.1,outside_range_settings=None):
	if type(gradient_candles) is not int or gradient_candles<1:raise ValueError('universal_zone_gradient_candles must be a positive integer')
	if isinstance(universal_zone_min_fast_ma_change_atr_multiple,bool) or not math.isfinite(universal_zone_min_fast_ma_change_atr_multiple) or universal_zone_min_fast_ma_change_atr_multiple<0:raise ValueError('universal_zone_min_fast_ma_change_atr_multiple must be nonnegative and finite')
	from range_outside_zone import annotate_outside_range_zones,OUTSIDE_ZONE_FIELDS
	if outside_range_settings is not None or not all(name in frame for name in OUTSIDE_ZONE_FIELDS):
		frame=annotate_outside_range_zones(frame,getattr(outside_range_settings,'exit_range_position_outside_range_zone_candles',2),getattr(outside_range_settings,'outside_range_zone_gradient_candles',1),getattr(outside_range_settings,'outside_range_zone_opposite_gradient_magnitude_ratio',.6))
	from universal_batch_atr import batch_atr_conditions
	batch=batch_atr_conditions(frame,points,universal_zone_min_batch_atr_multiple)
	out=frame.copy();n=gradient_candles
	rows=list(frame.itertuples());events=[]
	for point in points:
		confirmed=pd.Timestamp(point['confirmed_at']);evaluation=pd.Timestamp(point.get('time',confirmed-(pd.Timestamp(frame.completed_at.iloc[0])-frame.index[0])))
		if evaluation not in frame.index:continue
		index=frame.index.get_loc(evaluation)
		if pd.Timestamp(rows[index].completed_at)<=confirmed:events.append((confirmed.value,index))
	events.sort();cursor=0;reference=None;changes=[]
	for row in rows:
		while cursor<len(events) and events[cursor][0]<=pd.Timestamp(row.completed_at).value:
			reference=events[cursor][1];cursor+=1
		fast=row.fast_moving_average;anchor=rows[reference].fast_moving_average if reference is not None else None
		valid_fast=all(v is not None and pd.notna(v) and math.isfinite(v) for v in (fast,anchor))
		changes.append(fast-anchor if valid_fast else float('nan'))
	fast_change=pd.Series(changes,index=frame.index,dtype=float)
	band_conditions=[]
	for band,sign in (('bollinger_lower',1),('bollinger_upper',-1)):
		values=frame[band];latest=values-values.shift(n);previous=values.shift(n)-values.shift(2*n)
		valid=values.map(lambda v:pd.notna(v) and math.isfinite(v))
		valid=valid & valid.shift(n,fill_value=False) & valid.shift(2*n,fill_value=False)
		band_conditions.append(valid & (sign*previous<0) & (sign*(latest-previous)>0))
	atr=frame.get('atr',pd.Series(float('nan'),index=frame.index))
	valid_atr=atr.map(lambda v:pd.notna(v) and math.isfinite(v) and v>0)
	threshold=universal_zone_min_fast_ma_change_atr_multiple*atr
	# Peaks require only upper-band deceleration; troughs only lower-band acceleration.
	out['universal_peak']=(band_conditions[1] & valid_atr & (fast_change>0) & (fast_change>=threshold)).fillna(False).astype(bool)
	out['universal_trough']=(band_conditions[0] & valid_atr & (fast_change<0) & (-fast_change>=threshold)).fillna(False).astype(bool)
	if not math.isfinite(universal_zone_min_bollinger_gap_expansion_multiple) or universal_zone_min_bollinger_gap_expansion_multiple<1:raise ValueError('Invalid universal gap expansion multiple')
	for name,values in batch.items():out[name]=values
	out['universal_peak']=out['universal_peak'] & out['universal_peak_batch_atr_valid']
	out['universal_trough']=out['universal_trough'] & out['universal_trough_batch_atr_valid']
	min_peak=min_trough=float('inf'); peak_active=trough_active=False; peaks=[];troughs=[]
	for row in out.itertuples():
		gap=row.bollinger_upper-row.bollinger_lower
		valid=math.isfinite(gap) and gap>0
		if valid:min_peak=min(min_peak,gap);min_trough=min(min_trough,gap)
		peak=bool(row.universal_peak and (peak_active or valid and gap>= universal_zone_min_bollinger_gap_expansion_multiple*min_peak))
		trough=bool(row.universal_trough and (trough_active or valid and gap>= universal_zone_min_bollinger_gap_expansion_multiple*min_trough))
		if peak and not peak_active:min_trough=gap
		if trough and not trough_active:min_peak=gap
		peaks.append(peak);troughs.append(trough);peak_active=peak;trough_active=trough
	out['universal_peak']=peaks;out['universal_trough']=troughs
	return out
