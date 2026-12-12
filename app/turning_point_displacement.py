"""Unconditional turning-point exits beyond a working Bollinger width fraction."""
import math

DISPLACEMENT_REASON='turning_point_max_price_displacement_outside_bollinger'
DISPLACEMENT_FLAG='_turning_point_displacement_exit'


def displacement_exceeded(side,price,row,threshold):
    upper,lower=row.get('bollinger_upper'),row.get('bollinger_lower')
    if any(v is None or not math.isfinite(v) for v in (price,upper,lower)) or price<=0 or lower<=0 or upper<=lower:return False
    return ((price-upper) if side=='long' else (lower-price))/(upper-lower)>threshold
