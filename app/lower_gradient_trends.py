"""Causal native-hour three-sign trends and one-shot outside-zone additions."""
from three_gradient_rules import three_gradient_kind
import math
import pandas as pd
from range_outside_zone import annotate_outside_range_zones
from range_strategy import approaching_band


def annotate_lower_gradient_trends(frame,points,settings):
    f=annotate_outside_range_zones(frame,settings.exit_range_position_outside_range_zone_candles,settings.outside_range_zone_gradient_candles,settings.outside_range_zone_opposite_gradient_magnitude_ratio)
    rows=f.to_dict('records');events=[]
    for p in points:
        if pd.Timestamp(p['time']) in f.index:
            i=f.index.get_loc(pd.Timestamp(p['time']))
            if pd.Timestamp(rows[i]['completed_at'])<=pd.Timestamp(p['confirmed_at']):events.append((pd.Timestamp(p['confirmed_at']).value,i))
    events.sort();cursor=0;turn=None;universal={'long':None,'short':None}
    previous={'long':False,'short':False};outside={'long':False,'short':False};cycles={};tokens={};out=[]
    for i,row in enumerate(rows):
        while cursor<len(events) and events[cursor][0]<=pd.Timestamp(row['completed_at']).value:
            turn=events[cursor][1];cursor+=1
        result={}
        for side,univ,zone,sign in [('long','universal_peak','outside_bullish_range_zone',1),('short','universal_trough','outside_bearish_range_zone',-1)]:
            if row.get(univ,False):universal[side]=i
            starts=[x for x in (turn,universal[side]) if x is not None]
            ref=None
            if starts:
                start=max(starts)
                valid=[j for j in range(start,i+1) if all(pd.notna(rows[j].get(k)) for k in ('bollinger_upper','bollinger_lower')) and rows[j]['bollinger_upper']>rows[j]['bollinger_lower']]
                if valid:ref=min(valid,key=lambda j:rows[j]['bollinger_upper']-rows[j]['bollinger_lower'])
            gradients=[row.get(k,float('nan'))-rows[ref].get(k,float('nan')) for k in ('bollinger_upper','bollinger_lower','fast_moving_average')] if ref is not None else []
            active=bool(len(gradients)==3 and three_gradient_kind(*gradients,getattr(settings,'min_gradient_multiplier_to_establish_full_3_gradient_trend',.5))==('positive_full' if side=='long' else 'negative_full'))
            stamp=pd.Timestamp(row['completed_at']).isoformat()
            if active and not previous[side]:cycles[side]=stamp;tokens[side]='start:'+stamp
            # A new native-hour outside zone permits exactly one full-size addition.
            on=bool(row.get(zone,False))
            if active and previous[side] and on and not outside[side]:tokens[side]='outside:'+stamp
            result.update({f'lower_gradient_{side}_trend':active,f'lower_gradient_{side}_cycle':cycles.get(side) if active else None,f'lower_gradient_{side}_entry_id':tokens.get(side) if active else None,f'lower_gradient_{side}_reference':pd.Timestamp(rows[ref]['completed_at']).isoformat() if ref is not None else None})
            previous[side]=active;outside[side]=on
        out.append(result)
    for key in (out[0] if out else []):f[key]=[r[key] for r in out]
    return f


class LowerGradientTrendPolicy:
    def lower_gradient_context(self,ticker,when):
        frame=self.hourly_trend_context.get(ticker)
        if frame is None or frame.empty:return None,None,None
        i=pd.DatetimeIndex(frame.completed_at).searchsorted(pd.Timestamp(when),side='right')-1
        if i<0:return None,None,None
        return i,frame.iloc[i].to_dict(),frame.iloc[i-2].to_dict() if i>=2 else None

