"""Completed lower-timeframe universal restrictions for anchor turning entries."""
import math
import pandas as pd
from working_timeframes import MINUTES
from chart_data import heikin_ashi


def annotate_turning_point_universal_filter(hourly,anchor,settings):
    out=hourly.copy()
    lower_to_working=MINUTES[settings.lower_timeframe]/MINUTES[settings.working_timeframe]
    ha=heikin_ashi(hourly)
    times=pd.DatetimeIndex(anchor.completed_at)
    rows=anchor.to_dict('records')
    blocked={'long':False,'short':False};previous={'long':False,'short':False}
    values={side:[] for side in blocked}
    for i,row in enumerate(hourly.to_dict('records')):
        j=times.searchsorted(pd.Timestamp(row['completed_at']),side='right')-1
        for side,universal,band,extreme in [('long','universal_peak','bollinger_lower','low'),('short','universal_trough','bollinger_upper','high')]:
            active=bool(row.get(universal,False))
            if active and not previous[side]:blocked[side]=True
            previous[side]=active
            if blocked[side] and j>=0:
                current=rows[j];value=current.get(band,float('nan'));atr=current.get('atr',float('nan'));price=ha.iloc[i][extreme]
                if all(math.isfinite(v) and v>0 for v in (value,atr,price)):
                    targets=[value]
                    if j>=2:
                        old=rows[j-2].get(band,float('nan'))
                        # Existing two-anchor-candle band gradient, expressed per lower-timeframe candle.
                        if math.isfinite(old):targets.extend(value+k*(value-old)/2*lower_to_working for k in range(1,settings.range_bollinger_projection_candles+1))
                    margin=settings.bollinger_proximity_atr_multiple*atr
                    if any(v>0 and (price<=v+margin if side=='long' else price>=v-margin) for v in targets):blocked[side]=False
            values[side].append(blocked[side])
    for side in blocked:out['turning_point_universal_block_'+side]=values[side]
    return out
