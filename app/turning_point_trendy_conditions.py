"""Completed working-frame cloud/MA entry guard with causal physical crosses."""
import math
import pandas as pd
from chart_data import ichimoku_spans

FLAG='block_range_turning_point_entry_on_opposing_trendy_conditions'

def finite(*v):return all(x is not None and math.isfinite(x) for x in v)

def annotate_trendy_conditions(frame,initial=None):
    out=frame.copy();a,b=ichimoku_spans(out)
    out['tp_aligned_cloud_a']=a.shift(26);out['tp_aligned_cloud_b']=b.shift(26)
    previous=None;references={'down':None,'up':None};records=[];restored=False;latest=None
    for row in out.to_dict('records'):
        fast,slow=row.get('fast_moving_average'),row.get('slow_moving_average')
        completed=pd.Timestamp(row['completed_at']);skip_cross=False
        if initial and not restored and completed>=pd.Timestamp(initial['completed_at']):
            references={k:initial.get('references',{}).get(k) for k in ('down','up')}
            previous=initial.get('previous');restored=True
            skip_cross=completed==pd.Timestamp(initial['completed_at'])
        if finite(fast,slow):
            if previous is not None and not skip_cross:
                if previous[0]>=previous[1] and fast<slow:references['down']=(fast,slow,row['completed_at'])
                if previous[0]<=previous[1] and fast>slow:references['up']=(fast,slow,row['completed_at'])
            previous=(fast,slow)
        else:previous=None
        record={}
        for direction,ref in references.items():
            record['tp_'+direction+'_cross_at']=ref[2] if ref else None
            record['tp_'+direction+'_fast_gradient']=fast-ref[0] if ref and finite(fast) else float('nan')
            record['tp_'+direction+'_slow_gradient']=slow-ref[1] if ref and finite(slow) else float('nan')
        records.append(record)
        latest=completed.isoformat()
    for key in (records[0] if records else []):out[key]=[r[key] for r in records]
    out.attrs['tp_trendy_cross_state']=dict(completed_at=latest,previous=([float(v) for v in previous] if previous is not None else None),references={k:([float(v[0]),float(v[1]),pd.Timestamp(v[2]).isoformat()] if v else None) for k,v in references.items()}) if latest else initial
    return out

def trendy_entry_block_reason(side,price,row):
    if not row:return None
    a,b,fast,slow,upper,lower=(row.get(k) for k in ('tp_aligned_cloud_a','tp_aligned_cloud_b','fast_moving_average','slow_moving_average','bollinger_upper','bollinger_lower'))
    if not finite(price,a,b,fast,slow,upper,lower) or price<=0 or upper<=lower:return None
    bottom,top=min(a,b),max(a,b)
    direction='down' if side=='long' else 'up'
    fg,sg=(row.get('tp_'+direction+'_'+k+'_gradient') for k in ('fast','slow'))
    if not finite(fg,sg):return None
    if side=='long' and fg<0 and sg<0 and top<slow:
        if upper<bottom:
            if abs(price-fast)<abs(price-lower):return 'tp_bearish_bands_below_cloud_near_fast_ma'
        elif upper<slow and abs(price-upper)<abs(price-lower):return 'tp_bearish_cloud_and_bands_below_slow_ma_near_upper_band'
    if side=='short' and fg>0 and sg>0 and bottom>slow:
        if lower>top:
            if abs(price-fast)<abs(price-upper):return 'tp_bullish_bands_above_cloud_near_fast_ma'
        elif lower>slow and abs(price-lower)<abs(price-upper):return 'tp_bullish_cloud_and_bands_above_slow_ma_near_lower_band'
    return None
