"""Same-color HA band-to-band ranges; outside zones are their sole terminator."""
import math
import pandas as pd
from chart_data import heikin_ashi
from range_strategy import approaching_band


def annotate_streak_ranges(frame,settings):
    out=frame.copy()
    if out.empty:return out
    ha=heikin_ashi(out);rows=out.to_dict('records')
    red_upper=green_lower=False;active=False;reset=None;values=[]
    proximity=getattr(settings,"bollinger_proximity_atr_multiple",.2);projection=getattr(settings,"range_bollinger_projection_candles",1)
    for i,row in enumerate(rows):
        candle=ha.iloc[i];color=1 if candle.close>candle.open else -1 if candle.close<candle.open else 0
        previous=rows[i-2] if i>=2 else None
        if color==1:red_upper=False
        if color==-1:green_lower=False
        if color==-1 and approaching_band(float(candle.high),row,'bollinger_upper',previous,proximity,projection):red_upper=True
        if color==1 and approaching_band(float(candle.low),row,'bollinger_lower',previous,proximity,projection):green_lower=True
        outside=bool(row.get('outside_bearish_range_zone',False) or row.get('outside_bullish_range_zone',False))
        if outside:active=False;reset=pd.Timestamp(row['completed_at']).isoformat()
        elif (red_upper and approaching_band(float(row['close']),row,'bollinger_lower',previous,proximity,projection)) or (green_lower and approaching_band(float(row['close']),row,'bollinger_upper',previous,proximity,projection)):active=True
        values.append((active,red_upper,green_lower,reset))
    for j,key in enumerate(('ranging_market','range_red_upper_valid','range_green_lower_valid','range_outside_reset_id')):out[key]=[v[j] for v in values]
    return out


def runtime_range_state(state,row,previous,price,settings):
    """Latch actual observed price approaches between working completions."""
    if state is None or state.get('reset')!=row.get('range_outside_reset_id'):
        state=dict(active=bool(row.get('ranging_market')),reset=row.get('range_outside_reset_id'))
    if row.get('outside_bearish_range_zone') or row.get('outside_bullish_range_zone'):state['active']=False
    elif bool(row.get('ranging_market')):state['active']=True
    elif price is not None and math.isfinite(price):
        args=(previous,settings.bollinger_proximity_atr_multiple,settings.range_bollinger_projection_candles)
        if (row.get('range_red_upper_valid') and approaching_band(price,row,'bollinger_lower',*args)) or (row.get('range_green_lower_valid') and approaching_band(price,row,'bollinger_upper',*args)):state['active']=True
    return state
