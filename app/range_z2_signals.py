"""Causal Zone 2 triggers, completed-HA confirmation and turning-point gradients."""
import math
import pandas as pd
from range_outside_zone import annotate_outside_range_zones

FIELDS=('range_z2_side','range_z2_trigger_id','range_z2_confirmed','range_z2_ha_break','range_z2_ha_low','range_z2_ha_high','range_z2_fast_gradient','range_z2_upper_gradient','range_z2_lower_gradient','range_z2_gradient_reference_at','range_z2_gradient_reference_valid')
def finite(*values):return all(v is not None and math.isfinite(v) for v in values)

def annotate_range_z2(frame,points,expansion_multiple=1.5,settings=None):
    f=annotate_outside_range_zones(frame,getattr(settings,'exit_range_position_outside_range_zone_candles',2),getattr(settings,'outside_range_zone_gradient_candles',1),getattr(settings,'outside_range_zone_opposite_gradient_magnitude_ratio',.6))
    rows=f.to_dict('records');events=[]
    for p in points:
        if pd.Timestamp(p['time']) in f.index:
            i=f.index.get_loc(pd.Timestamp(p['time']));confirmed=pd.Timestamp(p['confirmed_at'])
            if pd.Timestamp(rows[i]['completed_at'])<=confirmed:events.append((confirmed.value,i))
    events.sort();cursor=0;references=[];side=None;trigger=None;confirmed=False;previous_color=None
    previous_outside={'long':False,'short':False}
    previous_sources={k:False for k in ('long_universal','short_universal','long_outside','short_outside')};output=[]
    for i,row in enumerate(rows):
        while cursor<len(events) and events[cursor][0]<=pd.Timestamp(row['completed_at']).value:
            ref=events[cursor][1]
            if not references or references[-1]!=ref:references.append(ref)
            cursor+=1
        ref=references[-1] if references else None
        gap=row.get('bollinger_upper',float('nan'))-row.get('bollinger_lower',float('nan'))
        widths=[r.get('bollinger_upper',float('nan'))-r.get('bollinger_lower',float('nan')) for r in rows[ref:i+1]] if ref is not None else []
        valid_widths=[g for g in widths if finite(g) and g>0]
        expanded=bool(valid_widths and finite(gap) and gap>=expansion_multiple*min(valid_widths))
        sources=dict(long_universal=bool(row.get('universal_trough',False)),short_universal=bool(row.get('universal_peak',False)),long_outside=bool(row.get('outside_bearish_range_zone',False) and expanded),short_outside=bool(row.get('outside_bullish_range_zone',False) and expanded))
        starts={direction:any(sources[direction+'_'+kind] and not previous_sources[direction+'_'+kind] for kind in ('universal','outside')) for direction in ('long','short')}
        outside_now={'long':bool(row.get('outside_bearish_range_zone',False)),'short':bool(row.get('outside_bullish_range_zone',False))}
        outside_starts={k:outside_now[k] and not previous_outside[k] for k in outside_now}
        universal_starts={k:sources[k+'_universal'] and not previous_sources[k+'_universal'] for k in ('long','short')}
        # Any new universal zone resets the old cycle. Same-direction outside
        # zones preserve it; opposite outside zones invalidate it even without expansion.
        if universal_starts['long'] and universal_starts['short']:side=trigger=None;confirmed=False
        elif universal_starts['long'] or universal_starts['short']:
            side='long' if universal_starts['long'] else 'short';trigger=side+':'+pd.Timestamp(row['completed_at']).isoformat();confirmed=False
        else:
            if side and outside_starts['short' if side=='long' else 'long']:side=trigger=None;confirmed=False
            if side is None:
                if starts['long'] and not starts['short']:side='long'
                elif starts['short'] and not starts['long']:side='short'
                if side:trigger=side+':'+pd.Timestamp(row['completed_at']).isoformat();confirmed=False
        previous_outside=outside_now
        color=row.get('outside_range_ha_color');opposing=-1 if side=='long' else 1
        broken=bool(side and previous_color==opposing and color in (-1,0,1) and color!=opposing)
        if broken:confirmed=True
        gradient_ref=ref
        if gradient_ref is not None and i-gradient_ref<2:gradient_ref=references[-2] if len(references)>=2 else None
        valid_reference=gradient_ref is not None and i-gradient_ref>=2
        grads={}
        for short,field in (('fast','fast_moving_average'),('upper','bollinger_upper'),('lower','bollinger_lower')):
            a=row.get(field);b=rows[gradient_ref].get(field) if valid_reference else None
            grads[short]=a-b if finite(a,b) else float('nan')
        output.append(dict(range_z2_side=side,range_z2_trigger_id=trigger,range_z2_confirmed=confirmed,range_z2_ha_break=broken,range_z2_ha_low=row.get('outside_range_ha_low'),range_z2_ha_high=row.get('outside_range_ha_high'),range_z2_fast_gradient=grads['fast'],range_z2_upper_gradient=grads['upper'],range_z2_lower_gradient=grads['lower'],range_z2_gradient_reference_at=pd.Timestamp(rows[gradient_ref]['completed_at']).isoformat() if valid_reference else None,range_z2_gradient_reference_valid=valid_reference))
        previous_sources=sources;previous_color=color
    for field in FIELDS:f[field]=[r[field] for r in output]
    return f

def gradient_block_reason(side,row,settings):
    flags=(settings.block_range_z2_entry_on_3_gradient_rule,settings.block_range_z2_entry_on_partial_3_gradient_rule,settings.block_range_z2_entry_on_2_gradient_rule)
    if not any(flags):return None
    a,b,c=(row.get('range_z2_'+k+'_gradient') for k in ('upper','lower','fast'))
    if not row.get('range_z2_gradient_reference_valid') or not finite(a,b,c):return 'range_z2_insufficient_gradient_history'
    m=settings.min_gradient_multiplier_to_establish_full_3_gradient_trend
    if side=='long':all_three=a<0 and b<0 and c<0;dominant,other=abs(a),abs(b);two=b<0 and c<0 and a>=0
    else:all_three=a>0 and b>0 and c>0;dominant,other=abs(b),abs(a);two=a>0 and c>0 and b<=0
    if flags[0] and all_three and dominant>m*other:return 'range_z2_full_three_gradients'
    if flags[1] and all_three and dominant<m*other:return 'range_z2_partial_three_gradients'
    if flags[2] and two:return 'range_z2_two_gradients'
    return None

def entry_allowed(side,price,row,state,adding,settings):
    trigger=row.get('range_z2_trigger_id')
    if not trigger or row.get('range_z2_side')!=side or not row.get('range_z2_confirmed'):return False
    fast=row.get('fast_moving_average')
    if not finite(price,fast) or price<=0 or not (price<fast if side=='long' else price>fast):return False
    if gradient_block_reason(side,row,settings):return False
    candle=pd.Timestamp(row['completed_at']).isoformat()
    if state.get('last_fill_candle')==candle:return False
    upper,lower=row.get('bollinger_upper'),row.get('bollinger_lower')
    if not finite(upper,lower) or upper<=lower:return False
    fraction=getattr(settings,'range_z2_fast_ma_band_gap_fraction',.4)
    if side=='long' and fast>lower+fraction*(upper-lower):return False
    if side=='short' and fast<upper-fraction*(upper-lower):return False
    repeat=state.get('consumed_trigger')==trigger
    if repeat:
        if state.get('opposite_veto_candle')==candle:return False
        if not row.get('range_z2_ha_break') or not state.get('return_ready') or state.get('opposite_visited'):return False
        if state.get('visit_id')==state.get('last_fill_visit'):return False
    return True
