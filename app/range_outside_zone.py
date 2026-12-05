"""Causal native-timeframe outside zones; execution uses completed anchor candles."""
import math
import pandas as pd
from chart_data import heikin_ashi

def finite(*values):return all(v is not None and math.isfinite(v) for v in values)

OUTSIDE_ZONE_FIELDS=('outside_bearish_range_zone','outside_bullish_range_zone')

def outside_range_continuation(side,row):
    if row.get('outside_range_ha_color')!=(-1 if side=='long' else 1):return False
    band=row.get('bollinger_lower' if side=='long' else 'bollinger_upper')
    extreme=row.get('outside_range_ha_low' if side=='long' else 'outside_range_ha_high')
    return finite(band,extreme) and (extreme<band if side=='long' else extreme>band)

def annotate_outside_range_candles(frame,gradient_candles=1,opposite_gradient_magnitude_ratio=.6):
    if type(gradient_candles) is not int or gradient_candles<1:raise ValueError('outside_range_zone_gradient_candles must be a positive integer')
    if isinstance(opposite_gradient_magnitude_ratio,bool) or not finite(opposite_gradient_magnitude_ratio) or opposite_gradient_magnitude_ratio<0:raise ValueError('outside_range_zone_opposite_gradient_magnitude_ratio must be finite and nonnegative')
    out=frame.copy()
    ha=heikin_ashi(frame) if all(k in frame for k in ('open','high','low','close')) else pd.DataFrame(index=frame.index,columns=['open','high','low','close'],dtype=float)
    colors=[];red=green=0;rb=gb=0;records=[]
    for band in ('lower','upper'):
        values=frame.get('bollinger_'+band,pd.Series(float('nan'),index=frame.index))
        out['outside_range_'+band+'_latest_gradient']=values-values.shift(gradient_candles)
        out['outside_range_'+band+'_previous_gradient']=values.shift(gradient_candles)-values.shift(2*gradient_candles)
    starts={-1:0,1:0};grads={b:out['outside_range_'+b+'_latest_gradient'].tolist() for b in ('lower','upper')}
    for i,row in enumerate(ha.itertuples()):
        valid=finite(row.open,row.high,row.low,row.close)
        tol=max(abs(row.open),abs(row.close),1.)*1e-10 if valid else 0.
        color=-1 if valid and row.close<row.open else 1 if valid and row.close>row.open else 0
        if not colors or color!=colors[-1]:starts[color]=i
        colors.append(color)
        rw=color==-1 and abs(row.high-row.open)<=tol;gw=color==1 and abs(row.low-row.open)<=tol
        red=red+1 if rw else 0;green=green+1 if gw else 0
        lower=frame.iloc[i].get('bollinger_lower');upper=frame.iloc[i].get('bollinger_upper')
        rb=rb+1 if rw and finite(lower) and row.low<lower else 0
        gb=gb+1 if gw and finite(upper) and row.high>upper else 0
        refs={}
        for c,band in ((-1,'lower'),(1,'upper')):
            g=grads[band][i];ref=None
            if color==c and finite(g) and g*c>0:
                # The reference candle can precede the color streak by exactly one candle.
                for j in range(i-1,max(-1,starts[c]-2),-1):
                    old=grads[band][j]
                    if finite(old) and old*c<0 and abs(old)>=opposite_gradient_magnitude_ratio*abs(g):ref=j;break
            refs[band]=ref is not None
        records.append(dict(outside_range_ha_color=color,outside_range_red_wickless_count=red,outside_range_green_wickless_count=green,outside_range_red_breach_count=rb,outside_range_green_breach_count=gb,outside_range_ha_low=row.low if valid else float('nan'),outside_range_ha_high=row.high if valid else float('nan'),outside_range_lower_reference_valid=refs['lower'],outside_range_upper_reference_valid=refs['upper']))
    for name in ('outside_range_ha_color','outside_range_red_wickless_count','outside_range_green_wickless_count','outside_range_red_breach_count','outside_range_green_breach_count','outside_range_ha_low','outside_range_ha_high','outside_range_lower_reference_valid','outside_range_upper_reference_valid'):
        out[name]=[r[name] for r in records]
    return out

def outside_range_condition(side,row,candles):
    if row is None or not outside_range_continuation(side,row):return False
    upper,lower=row.get('bollinger_upper'),row.get('bollinger_lower')
    if not finite(upper,lower) or not upper>lower>0:return False
    band='lower' if side=='long' else 'upper';color='red' if side=='long' else 'green'
    g=row.get('outside_range_'+band+'_latest_gradient')
    if not finite(g) or not (g<0 if side=='long' else g>0):return False
    wickless=row.get('outside_range_'+color+'_wickless_count',0)>=1
    reference=bool(row.get('outside_range_'+band+'_reference_valid',False))
    return wickless and (reference or row.get('outside_range_'+color+'_breach_count',0)>=candles)

def outside_range_active(side,rows,index,candles):
    for i in range(index,-1,-1):
        if outside_range_condition(side,rows[i],candles):return True
        if not outside_range_continuation(side,rows[i]):return False
    return False

def annotate_outside_range_zones(frame,candles=2,gradient_candles=1,opposite_gradient_magnitude_ratio=.6):
    if type(candles) is not int or candles<1:raise ValueError('exit_range_position_outside_range_zone_candles must be a positive integer')
    out=annotate_outside_range_candles(frame,gradient_candles,opposite_gradient_magnitude_ratio)
    rows=out.to_dict('records')
    for side,field in zip(('long','short'),OUTSIDE_ZONE_FIELDS):
        active=False;episode=None;values=[];seeds=[];episodes=[];blocks=[]
        for i,row in enumerate(rows):
            color=-1 if side=='long' else 1
            if row.get('outside_range_ha_color')!=color:episode=None
            seed=bool(outside_range_condition(side,row,candles));seeds.append(seed)
            was=active;active=seed or (active and outside_range_continuation(side,row))
            if active and not was:episode=pd.Timestamp(row.get('completed_at',out.index[i])).isoformat()
            values.append(bool(active));episodes.append(episode);blocks.append(episode is not None)
        out[field]=values;out[field+'_seed']=seeds;out[field+'_episode']=episodes;out[field+'_entry_blocked']=blocks
    return out

OUTSIDE_CONTEXT_FIELDS=OUTSIDE_ZONE_FIELDS+tuple(f+s for f in OUTSIDE_ZONE_FIELDS for s in ('_episode','_entry_blocked'))+('outside_range_ha_color','ranging_market','bollinger_upper','bollinger_lower','outside_range_red_wickless_count','outside_range_green_wickless_count','outside_range_red_breach_count','outside_range_green_breach_count','outside_range_ha_low','outside_range_ha_high','outside_range_lower_latest_gradient','outside_range_lower_previous_gradient','outside_range_upper_latest_gradient','outside_range_upper_previous_gradient','outside_range_lower_reference_valid','outside_range_upper_reference_valid')
OUTSIDE_RANGE_FLAGS={
 'range':('force_exit_range_position_outside_range_zone','block_range_entry_position_outside_range_zone'),
 'range_zone_2':('force_exit_range_zone_2_position_outside_range_zone','block_range_zone_2_entry_position_outside_range_zone'),
 'trend_long':('force_exit_trend_position_outside_range_zone','block_trend_entry_position_outside_range_zone'),
 'trend_short':('force_exit_trend_position_outside_range_zone','block_trend_entry_position_outside_range_zone')}
