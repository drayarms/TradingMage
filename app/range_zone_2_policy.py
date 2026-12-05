"""Completed native-candle exit policies for the range/trend portfolio."""
import math
import pandas as pd

def finite(*values):
    return all(v is not None and math.isfinite(v) for v in values)

def outside_trigger(method,side,price,row,multiple):
    if method=='immediate':return True
    fast=row.get('fast_moving_average')
    if not finite(price,fast):return False
    if method=='crossed_fma':return price>fast if side=='long' else price<fast
    atr=row.get('atr')
    return method=='approaching_fma' and finite(atr) and atr>0 and abs(price-fast)<multiple*atr

def ha_releases(side,row):
    color=row.get('outside_range_ha_color')
    return color in (-1,0,1) and color!=(1 if side=='long' else -1)

def projected(row,previous,band):
    a,b=row.get(band),previous.get(band)
    return a+(a-b)/2 if finite(a,b) else None

def band_crossed(side,price,row,previous):
    band='bollinger_upper' if side=='long' else 'bollinger_lower'
    return any(finite(price,v) and v>0 and (price>v if side=='long' else price<v) for v in (row.get(band),projected(row,previous,band)))

def zone_ready(side,row,previous,visited,released,multiple):
    band='bollinger_lower' if side=='long' else 'bollinger_upper'
    price,atr=row.get('close'),row.get('atr');color=row.get('outside_range_ha_color')
    def near(v):return finite(price,atr,v) and atr>0 and v>0 and (price<v+multiple*atr if side=='long' else price>v-multiple*atr)
    visited=visited or near(row.get(band))
    released=visited and color in (-1,0,1) and color!=(-1 if side=='long' else 1)
    return visited,released,released and (near(row.get(band)) or near(projected(row,previous,band)))

def zone_exit_reason(side,price,rows,index,opened_at):
    if band_crossed(side,price,rows[index],rows[index-2] if index>=2 else {}):return 'range_zone_2_opposing_bollinger'
    return None

def adverse_trigger(side,price,row):
    a=row.get('adverse_fast_gradient');b=row.get('adverse_lower_gradient' if side=='long' else 'adverse_upper_gradient')
    return finite(a,b) and (a<0 and b<0 if side=='long' else a>0 and b>0) and outside_trigger('crossed_fma',side,price,row,0)

def only_opposing(side,rows):
    return bool(rows) and all(r.get('outside_range_ha_color')==(-1 if side=='long' else 1) for r in rows)
