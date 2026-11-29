"""Native-timeframe outside-range zones shared by execution and display."""
import math
import pandas as pd
from chart_data import heikin_ashi


def annotate_outside_range_candles(frame,gradient_candles=1):
	if type(gradient_candles) is not int or gradient_candles<1:raise ValueError("outside_range_zone_gradient_candles must be a positive integer")
	out=frame.copy();red=green=0;reds=[];greens=[];lows=[];highs=[];colors=[]
	ha=heikin_ashi(frame) if all(k in frame for k in ('open','high','low','close')) else pd.DataFrame(index=frame.index,columns=['open','high','low','close'],dtype=float)
	for row in ha.itertuples():
		valid=all(math.isfinite(v) for v in (row.open,row.high,row.low,row.close))
		tol=max(abs(row.open),abs(row.close),1.)*1e-10 if valid else 0.
		red=red+1 if valid and row.close<row.open and abs(row.high-row.open)<=tol else 0
		green=green+1 if valid and row.close>row.open and abs(row.low-row.open)<=tol else 0
		colors.append(-1 if valid and row.close<row.open else 1 if valid and row.close>row.open else 0)
		reds.append(red);greens.append(green);lows.append(row.low if valid else float('nan'));highs.append(row.high if valid else float('nan'))
	out['outside_range_ha_color']=colors
	out['outside_range_red_wickless_count']=reds;out['outside_range_green_wickless_count']=greens
	out['outside_range_ha_low']=lows;out['outside_range_ha_high']=highs
	for band in ('lower','upper'):
		values=frame.get('bollinger_'+band,pd.Series(float('nan'),index=frame.index))
		out['outside_range_'+band+'_latest_gradient']=values-values.shift(gradient_candles)
		out['outside_range_'+band+'_previous_gradient']=values.shift(gradient_candles)-values.shift(2*gradient_candles)
	return out


def outside_range_condition(side,row,candles):
	if row is None or 'ranging_market' not in row or pd.isna(row['ranging_market']) or row['ranging_market']:return False
	upper,lower=row.get('bollinger_upper'),row.get('bollinger_lower')
	if upper is None or lower is None or not math.isfinite(upper) or not math.isfinite(lower) or not upper>lower>0:return False
	count=row.get('outside_range_red_wickless_count' if side=='long' else 'outside_range_green_wickless_count',0)
	extreme=row.get('outside_range_ha_low' if side=='long' else 'outside_range_ha_high')
	band='lower' if side=='long' else 'upper'
	latest,previous=(row.get('outside_range_'+band+'_'+key+'_gradient') for key in ('latest','previous'))
	if any(v is None or not math.isfinite(v) for v in (latest,previous)):return False
	gradient_valid=latest<0 and latest<previous if side=='long' else latest>0 and latest>previous
	return gradient_valid and count>=candles and extreme is not None and math.isfinite(extreme) and (extreme<lower if side=='long' else extreme>upper)


OUTSIDE_ZONE_FIELDS=('outside_bearish_range_zone','outside_bullish_range_zone')
OUTSIDE_CONTEXT_FIELDS=OUTSIDE_ZONE_FIELDS+('outside_range_ha_color','ranging_market','bollinger_upper','bollinger_lower','outside_range_red_wickless_count','outside_range_green_wickless_count','outside_range_ha_low','outside_range_ha_high','outside_range_lower_latest_gradient','outside_range_lower_previous_gradient','outside_range_upper_latest_gradient','outside_range_upper_previous_gradient')


def outside_range_continuation(side,row):
	"""After a seed, only the same HA color and its band breach are required."""
	if row.get('outside_range_ha_color')!=(-1 if side=='long' else 1):return False
	band=row.get('bollinger_lower' if side=='long' else 'bollinger_upper')
	extreme=row.get('outside_range_ha_low' if side=='long' else 'outside_range_ha_high')
	if any(v is None or not math.isfinite(v) for v in (band,extreme)):return False
	return extreme<band if side=='long' else extreme>band


def outside_range_active(side,rows,index,candles):
	"""Scan only completed history; the newest full seed must have a valid tail."""
	for i in range(index,-1,-1):
		row=rows[i]
		if row.get('outside_range_ha_color')!=(-1 if side=='long' else 1):return False
		if outside_range_condition(side,row,candles):return True
		if not outside_range_continuation(side,row):return False
	return False


def annotate_outside_range_zones(frame,candles=2,gradient_candles=1):
	out=annotate_outside_range_candles(frame,gradient_candles)
	rows=out.to_dict('records')
	for side,field in zip(('long','short'),OUTSIDE_ZONE_FIELDS):
		active=False;values=[];seeds=[]
		for row in rows:
			seed=bool(outside_range_condition(side,row,candles));seeds.append(seed)
			active=seed or (active and outside_range_continuation(side,row))
			values.append(bool(active))
		out[field]=values;out[field+'_seed']=seeds
	return out


OUTSIDE_RANGE_FLAGS={
	'range':('force_exit_range_position_outside_range_zone','block_range_entry_position_outside_range_zone'),
	'post_stretch_range':('force_exit_range_stretch_position_outside_range_zone','block_range_stretch_entry_position_outside_range_zone'),
	'trend_long':('force_exit_trend_position_outside_range_zone','block_trend_entry_position_outside_range_zone'),
	'trend_short':('force_exit_trend_position_outside_range_zone','block_trend_entry_position_outside_range_zone'),
}
