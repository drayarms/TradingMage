"""Non-overlapping batch true-range means, evaluated using confirmed history only."""
import math
import pandas as pd

def batch_atr_conditions(frame,points,multiple=1.1):
    if isinstance(multiple,bool) or not math.isfinite(multiple) or multiple<=0:raise ValueError('universal_zone_min_batch_atr_multiple must be positive and finite')
    high=frame.get('high',pd.Series(float('nan'),index=frame.index))
    low=frame.get('low',pd.Series(float('nan'),index=frame.index))
    previous=frame.get('close',pd.Series(float('nan'),index=frame.index)).shift(1)
    tr=pd.concat([high-low,(high-previous).abs(),(low-previous).abs()],axis=1).max(axis=1)
    valid=high.notna() & low.notna() & high.ge(low) & tr.map(lambda v:pd.notna(v) and math.isfinite(v) and v>=0)
    sums=[0.];counts=[0]
    for value,ok in zip(tr,valid):sums.append(sums[-1]+(float(value) if ok else 0.));counts.append(counts[-1]+int(ok))
    events=[]
    for point in points:
        if pd.Timestamp(point['time']) in frame.index:
            index=frame.index.get_loc(pd.Timestamp(point['time']))
            confirmed=pd.Timestamp(point['confirmed_at'])
            if pd.Timestamp(frame.iloc[index].completed_at)<=confirmed:events.append((confirmed.value,index))
    events.sort();cursor=0;turn=None;last={'peak':None,'trough':None};was={'peak':False,'trough':False}
    result={name:[] for name in ('universal_peak_batch_atr_valid','universal_trough_batch_atr_valid','universal_peak_current_batch_atr','universal_peak_previous_batch_atr','universal_trough_current_batch_atr','universal_trough_previous_batch_atr')}
    for i,row in enumerate(frame.to_dict('records')):
        while cursor<len(events) and events[cursor][0]<=pd.Timestamp(row['completed_at']).value:
            turn=events[cursor][1];cursor+=1
        for side,zone in (('peak','outside_bullish_range_zone'),('trough','outside_bearish_range_zone')):
            active=bool(row.get(zone,False))
            if active and not was[side]:last[side]=i
            was[side]=active
            anchors=[j for j in (turn,last[side]) if j is not None];boundary=max(anchors) if anchors else None
            current=prior=float('nan');ok=False
            if boundary is not None:
                length=i-boundary+1;begin=max(0,boundary-length);prior_length=boundary-begin
                if counts[i+1]-counts[boundary]==length:current=(sums[i+1]-sums[boundary])/length
                if prior_length and counts[boundary]-counts[begin]==prior_length:prior=(sums[boundary]-sums[begin])/prior_length
                ok=math.isfinite(current) and math.isfinite(prior) and prior>0 and current>=multiple*prior
            result['universal_'+side+'_batch_atr_valid'].append(bool(ok))
            result['universal_'+side+'_current_batch_atr'].append(current)
            result['universal_'+side+'_previous_batch_atr'].append(prior)
    return result
