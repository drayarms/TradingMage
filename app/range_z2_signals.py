"""Anchor Zone 2: ordered universal/outside-zone events and causal gradients."""
from three_gradient_rules import three_gradient_kind
import math
import pandas as pd
from range_outside_zone import annotate_outside_range_zones

FIELDS=('range_z2_side','range_z2_trigger_id','range_z2_confirmed','range_z2_ha_break','range_z2_ha_low','range_z2_ha_high','range_z2_fast_gradient','range_z2_upper_gradient','range_z2_lower_gradient','range_z2_gradient_reference_at','range_z2_gradient_reference_valid','range_z2_favorable_long_break','range_z2_favorable_short_break','range_z2_bottom_wickless_green','range_z2_top_wickless_red')
def finite(*values):return all(v is not None and math.isfinite(v) for v in values)

def annotate_range_z2(frame,points,expansion_multiple=1.5,settings=None):
    f=annotate_outside_range_zones(frame,getattr(settings,'exit_range_position_outside_range_zone_candles',2),getattr(settings,'outside_range_zone_gradient_candles',1),getattr(settings,'outside_range_zone_opposite_gradient_magnitude_ratio',.6))
    rows=f.to_dict('records');events=[]
    for p in points:
        if pd.Timestamp(p['time']) in f.index:
            j=f.index.get_loc(pd.Timestamp(p['time']))
            if pd.Timestamp(rows[j]['completed_at'])<=pd.Timestamp(p['confirmed_at']):events.append((pd.Timestamp(p['confirmed_at']).value,j))
    events.sort();cursor=0;turn=None;last_universal=None;side=trigger=None;previous_color=None
    previous_zones={k:False for k in ('universal_peak','universal_trough','outside_bullish_range_zone','outside_bearish_range_zone')}
    outside_start={'short':None,'long':None};output=[]
    for i,row in enumerate(rows):
        while cursor<len(events) and events[cursor][0]<=pd.Timestamp(row['completed_at']).value:turn=events[cursor][1];cursor+=1
        starts={k:bool(row.get(k,False)) and not previous_zones[k] for k in previous_zones}
        for direction,k in [('short','outside_bullish_range_zone'),('long','outside_bearish_range_zone')]:
            if starts[k]:outside_start[direction]=i
        if starts['universal_peak'] or starts['universal_trough']:
            side=trigger=None
            if starts['universal_peak'] != starts['universal_trough']:
                candidate='short' if starts['universal_peak'] else 'long';origin=outside_start[candidate]
                # Equal candles are allowed at either boundary, but this is a
                # new universal-zone start after a distinct prior universal event.
                if last_universal is not None and origin is not None and last_universal<=origin<=i:
                    side=candidate;trigger=side+':'+pd.Timestamp(row['completed_at']).isoformat()
            last_universal=i
        valid=[]
        if turn is not None:
            valid=[j for j in range(turn,i+1) if finite(rows[j].get('bollinger_upper'),rows[j].get('bollinger_lower')) and rows[j]['bollinger_upper']>rows[j]['bollinger_lower']]
        ref=min(valid,key=lambda j:rows[j]['bollinger_upper']-rows[j]['bollinger_lower']) if valid else None
        grads={}
        for short,field in [('fast','fast_moving_average'),('upper','bollinger_upper'),('lower','bollinger_lower')]:
            a=row.get(field);b=rows[ref].get(field) if ref is not None else None
            grads[short]=a-b if finite(a,b) else float('nan')
        color=row.get('outside_range_ha_color');green=bool(color==1 and row.get('outside_range_green_wickless_count',0)>0);red=bool(color==-1 and row.get('outside_range_red_wickless_count',0)>0)
        output.append(dict(range_z2_side=side,range_z2_trigger_id=trigger,range_z2_confirmed=bool(trigger),range_z2_ha_break=bool(previous_color in (-1,1) and color in (-1,0,1) and color!=previous_color),range_z2_ha_low=row.get('outside_range_ha_low'),range_z2_ha_high=row.get('outside_range_ha_high'),range_z2_fast_gradient=grads['fast'],range_z2_upper_gradient=grads['upper'],range_z2_lower_gradient=grads['lower'],range_z2_gradient_reference_at=pd.Timestamp(rows[ref]['completed_at']).isoformat() if ref is not None else None,range_z2_gradient_reference_valid=bool(ref is not None and i>ref),range_z2_favorable_long_break=bool(previous_color==1 and color in (-1,0)),range_z2_favorable_short_break=bool(previous_color==-1 and color in (0,1)),range_z2_bottom_wickless_green=green,range_z2_top_wickless_red=red))
        previous_color=color;previous_zones={k:bool(row.get(k,False)) for k in previous_zones}
    for field in FIELDS:f[field]=[r[field] for r in output]
    return f

def gradient_block_reason(side,row,settings):
    flags=(settings.block_range_z2_entry_on_3_gradient_rule,settings.block_range_z2_entry_on_partial_3_gradient_rule,settings.block_range_z2_entry_on_2_gradient_rule)
    if not any(flags):return None
    a,b,c=(row.get('range_z2_'+k+'_gradient') for k in ('upper','lower','fast'))
    if not row.get('range_z2_gradient_reference_valid') or not finite(a,b,c):return 'range_z2_insufficient_gradient_history'
    m=settings.min_gradient_multiplier_to_establish_full_3_gradient_trend
    if side=='long':two=b<0 and c<0 and a>=0
    else:two=a>0 and c>0 and b<=0
    kind=three_gradient_kind(a,b,c,m)
    if flags[0] and kind==('negative_full' if side=='long' else 'positive_full'):return 'range_z2_full_three_gradients'
    if flags[1] and kind==('negative_partial' if side=='long' else 'positive_partial'):return 'range_z2_partial_three_gradients'
    if flags[2] and two:return 'range_z2_two_gradients'
    return None

def entry_allowed(side,price,row,state,adding,settings):
    trigger=row.get('range_z2_trigger_id')
    if not trigger or row.get('range_z2_side')!=side or state.get('consumed_trigger')==trigger:return False
    if getattr(settings,'block_range_z2_entry_on_opposite_trend_wickless_heikin_ashi',True) and row.get('range_z2_top_wickless_red' if side=='long' else 'range_z2_bottom_wickless_green',False):return False
    fast,upper,lower=(row.get(k) for k in ('fast_moving_average','bollinger_upper','bollinger_lower'))
    if not finite(price,fast,upper,lower) or price<=0 or upper<=lower:return False
    if gradient_block_reason(side,row,settings):return False
    fraction=getattr(getattr(settings,'range_zone_options',None),'trend_cloud_fast_ma_band_gap_fraction',.4)
    return (price<fast or fast<=lower+fraction*(upper-lower)) if side=='long' else (price>fast or fast>=upper-fraction*(upper-lower))

def streak_gradient_exit(side,row,entry_time=None,multiplier=.5):
    if not row.get('range_z2_favorable_'+side+'_break',False):return None
    if entry_time is not None and pd.Timestamp(row['completed_at'])<=pd.Timestamp(entry_time):return None
    grads=[row.get('range_z2_'+k+'_gradient') for k in ('upper','lower','fast')]
    if row.get('range_z2_gradient_reference_valid') and finite(*grads) and three_gradient_kind(*grads,multiplier)==('negative_full' if side=='long' else 'positive_full'):return 'favorable_streak_end_adverse_gradients'
    return None
