"""Pure range decisions using current prices and completed 4h context."""
import math
import pandas as pd

GAP_REFERENCE='range_widest_bollinger_gap_since_turning_point'

def attach_turning_point_gap_reference(frame,points):
	"""Reset at each confirmed 4h turning point, including its evaluation candle."""
	frame=frame.copy()
	confirmed=sorted({pd.Timestamp(p['confirmed_at']).value for p in points})
	cursor=0;armed=False;widest=float('nan');values=[]
	for row in frame.itertuples():
		reset=False
		while cursor<len(confirmed) and confirmed[cursor]<=pd.Timestamp(row.completed_at).value:
			armed=True;reset=True;cursor+=1
		if reset: widest=float('nan')
		gap=getattr(row,'bollinger_upper',float('nan'))-getattr(row,'bollinger_lower',float('nan'))
		if armed and math.isfinite(gap) and gap>0: widest=max(widest,gap) if math.isfinite(widest) else gap
		values.append(widest)
	frame[GAP_REFERENCE]=pd.Series(values,index=frame.index,dtype=float)
	return frame

def valid(row):
	values=[row.get(k) for k in ('bollinger_upper','bollinger_lower','atr')]
	return all(v is not None and math.isfinite(v) and v>0 for v in values) and values[0]>values[1]

def approaching_band(price,row,band,previous=None,proximity_atr_multiple=.2,projection_candles=1):
	"""Current quote against current or one-candle projected completed band."""
	if not valid(row) or not math.isfinite(price) or price<=0:return False
	value=row[band];values=[value]
	old=(previous or {}).get(band)
	if old is not None and math.isfinite(old):
		values.extend(value+ahead*(value-old)/2 for ahead in range(1,projection_candles+1))
	return any(v>0 and (price<v+proximity_atr_multiple*row['atr'] if band=='bollinger_lower' else price>v-proximity_atr_multiple*row['atr']) for v in values)

def range_entry_side(price,row,min_gap_ratio=None,proximity_atr_multiple=.2,previous=None,projection_candles=1):
	# min_gap_ratio retained only as an internal legacy-call compatibility slot.
	if not row.get('ranging_market',False):return None
	if approaching_band(price,row,'bollinger_lower',previous,proximity_atr_multiple,projection_candles):return 'long'
	if approaching_band(price,row,'bollinger_upper',previous,proximity_atr_multiple,projection_candles):return 'short'
	return None

def range_exit_reason(side,price,rows,index,projection_candles=1,proximity_atr_multiple=.2):
	row=rows[index]
	if not valid(row): return None
	band='bollinger_upper' if side=='long' else 'bollinger_lower'
	def near(value):
		return price>value-proximity_atr_multiple*row['atr'] if side=='long' else price<value+proximity_atr_multiple*row['atr']
	label='upper' if side=='long' else 'lower'
	if near(row[band]): return 'range_'+label+'_band'
	if index>=2:
		previous=rows[index-2].get(band)
		if previous is not None and math.isfinite(previous):
			for ahead in range(1,projection_candles+1):
				projected=row[band]+ahead*(row[band]-previous)/2
				if projected>0 and near(projected): return 'range_projected_'+label+'_band'+('' if ahead==1 else '_'+str(ahead)+'_candles')
	return None

def range_entry_fraction(price,atr,settings):
	if not all(math.isfinite(v) and v>0 for v in (price,atr)): raise ValueError('Range price and ATR must be positive and finite')
	ratio=atr/price
	weight=max(0.,min(1.,(ratio-settings.range_sizing_low_atr_price_ratio)/(settings.range_sizing_high_atr_price_ratio-settings.range_sizing_low_atr_price_ratio)))
	return settings.range_sizing_max_entry_fraction+weight*(settings.range_sizing_min_entry_fraction-settings.range_sizing_max_entry_fraction)


def attach_post_stretch_context(frame):
	frame=frame.copy();last=None;last_index=None;directions=[];ages=[]
	for index,row in enumerate(frame.itertuples()):
		if getattr(row,'extreme_bullish_price_stretch',False):last='bullish';last_index=index
		elif getattr(row,'extreme_bearish_price_stretch',False):last='bearish';last_index=index
		directions.append(last);ages.append(index-last_index if last_index is not None else None)
	frame['post_stretch_direction']=pd.Series(directions,index=frame.index,dtype=object)
	frame['post_stretch_age']=pd.Series(ages,index=frame.index,dtype=float)
	return frame


def post_stretch_entry_side(price,row):
	if not valid(row) or not row.get('ranging_market',False):return None
	if row.get('extreme_bullish_price_stretch',False) or row.get('extreme_bearish_price_stretch',False):return None
	age=row.get('post_stretch_age');fast=row.get('fast_moving_average')
	if age is None or not math.isfinite(age) or not 1<=age<=2:return None
	if fast is None or not math.isfinite(fast) or fast<=0 or not math.isfinite(price) or price<=0:return None
	if row.get('post_stretch_direction')=='bullish' and price>fast:return 'short'
	if row.get('post_stretch_direction')=='bearish' and price<fast:return 'long'
	return None


def fast_average_streak_exit_reason(side,price,row,proximity_atr_multiple=.1):
	fast,atr=row.get('fast_moving_average'),row.get('atr')
	if any(v is None or not math.isfinite(v) or v<=0 for v in (price,fast,atr)):return None
	near=price>fast-proximity_atr_multiple*atr if side=='long' else price<fast+proximity_atr_multiple*atr
	return 'range_fast_average_after_heikin_ashi_streak' if near else None
