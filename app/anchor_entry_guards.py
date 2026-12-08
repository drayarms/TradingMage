"""Completed anchor-HA wickless and mature-streak guards for all entry paths."""
import math
from range_strategy import approaching_band

FLAGS={
 'range':('block_range_entry_on_opposite_trend_wickless_heikin_ashi','block_range_entry_on_inter_range_mature_streak'),
 'range_zone_2':('block_range_z2_entry_on_opposite_trend_wickless_heikin_ashi','block_range_zone2_entry_on_inter_range_mature_streak'),
 'trend_long':('block_trend_entry_on_opposite_trend_wickless_heikin_ashi','block_trend_entry_on_inter_range_mature_streak'),
 'trend_short':('block_trend_entry_on_opposite_trend_wickless_heikin_ashi','block_trend_entry_on_inter_range_mature_streak'),
}

class AnchorEntryGuards:
    def anchor_entry_block_reason(self,owner,ticker,side,event):
        flags=FLAGS.get(owner)
        if flags is None:return None
        opposite_enabled=getattr(self.settings,flags[0],True);mature_enabled=getattr(self.settings,flags[1],True)
        if not (opposite_enabled or mature_enabled):return None
        ha=self.outside_exit_context(ticker,event['received_dt']) or {}
        green=ha.get('outside_range_ha_color')==1 and ha.get('outside_range_green_wickless_count',0)>0
        red=ha.get('outside_range_ha_color')==-1 and ha.get('outside_range_red_wickless_count',0)>0
        if opposite_enabled and (red if side=='long' else green):return 'opposite_trend_wickless_anchor_ha'
        if not mature_enabled or not (green if side=='long' else red):return None
        index,row=self.context(ticker,event['received_dt'])
        if row is None:return None
        price=event.get('_decision_price',event.get('_execution_fill_price',event.get('price')))
        band='bollinger_upper' if side=='long' else 'bollinger_lower'
        extreme=ha.get('outside_range_ha_high' if side=='long' else 'outside_range_ha_low')
        value=row.get(band);fast=row.get('fast_moving_average')
        if any(v is None or not math.isfinite(v) for v in (price,extreme,value,fast)):return None
        completely_inside=extreme<value if side=='long' else extreme>value
        previous=self.rows[ticker][index-2] if index is not None and index>=2 else None
        if completely_inside and abs(price-value)<abs(price-fast) and approaching_band(price,row,band,previous,self.settings.bollinger_proximity_atr_multiple,self.settings.range_bollinger_projection_candles):return 'inter_range_mature_anchor_ha_streak'
        return None
