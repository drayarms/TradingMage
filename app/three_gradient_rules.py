"""Disjoint full/partial three-gradient classifications at a supplied reference."""
import math

def three_gradient_kind(upper,lower,fast,multiplier=.5):
    if any(v is None or not math.isfinite(v) for v in (upper,lower,fast)):return None
    if upper<0 and lower<0 and fast<0:
        return 'negative_full' if abs(upper)>=multiplier*abs(lower) else 'negative_partial'
    if upper>0 and lower>0 and fast>0:
        return 'positive_full' if abs(lower)>=multiplier*abs(upper) else 'positive_partial'
    return None
