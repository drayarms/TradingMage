"""Fill-based Zone 2 retries and configurable anchor-HA exit protection."""
import pandas as pd
from range_strategy import approaching_band
from range_z2_signals import gradient_block_reason


class SecondChanceRangeZ2Policy:
    def favorable_anchor_exit_allowed(self,owner,event,flag):
        if flag is not None and not getattr(self.settings,flag,True):return True
        ticker=event['ticker'];key=(owner,ticker);position=self.books[owner].positions.get(ticker)
        if position is None:return True
        color=(self.outside_exit_context(ticker,event['received_dt']) or {}).get('outside_range_ha_color')
        if color in (-1,0,1) and color!=(1 if position.side=='long' else -1):return True
        old=self.blocked_exit_intents.get(key)
        if old is None or old[1] is not position:
            self.blocked_exit_intents[key]=({k:v for k,v in event.items() if k not in {'_limit_fill','_execution_fill_price'}},position)
        pending=self.limit_orders.pending.get(key)
        if pending and pending['exit_order']:self.limit_orders.finish(key,event['received_dt'],'blocked_by_favorable_anchor_ha')
        self.limit_orders.closed_exit_intents.pop(key,None)
        return False

    def record_range_z2_exit_fill(self,ticker,side,event):
        when=event.get('received_dt',event.get('time'))
        if when is None:return
        _,row=self.context(ticker,when)
        if row is None:return
        state=self.observe_range_z2(ticker,when)
        trigger=row.get('range_z2_trigger_id')
        if not trigger or state.get('consumed_trigger')!=trigger:return
        state.update(second_chance_exit_at=pd.Timestamp(when).isoformat(),second_chance_side=side)
        for key in ('opposite_evaluated_at','opposite_failed','opposite_candle','opposite_side'):state.pop(key,None)
        # One opportunity per cycle, including after subsequent exits.
        if not state.get('second_chance_used'):state.pop('second_chance_candle',None)

    def second_chance_range_z2_ready(self,ticker,side,row,state,when):
        if not getattr(self.settings,'second_chance_range_z2_entry',True):return False
        trigger=row.get('range_z2_trigger_id')
        if not trigger or state.get('cycle_id')!=trigger or state.get('consumed_trigger')!=trigger:return False
        if state.get('second_chance_used') or state.get('second_chance_side')!=side or not state.get('second_chance_exit_at'):return False
        if ticker in self.books['range_zone_2'].positions:return False
        if not state.get('second_chance_candle'):
            completed=pd.Timestamp(row['completed_at'])
            if completed>pd.Timestamp(when) or completed<pd.Timestamp(state['second_chance_exit_at']):return False
            shape='range_z2_top_wickless_red' if side=='short' else 'range_z2_bottom_wickless_green'
            if not row.get(shape,False):return False
            state['second_chance_candle']=completed.isoformat()
        # Remember the qualifying candle even while an optional guard blocks
        # the fill; that guard must still pass at the actual entry time.
        return gradient_block_reason(side,row,self.settings) is None

    def opposite_range_z2_ready(self,ticker,side,row,state,when,price):
        if not getattr(self.settings,'enter_opposite_side_after_range_zone2_exit',True):return False
        trigger=row.get('range_z2_trigger_id')
        if not trigger or state.get('cycle_id')!=trigger or state.get('consumed_trigger')!=trigger:return False
        if state.get('opposite_used') or state.get('opposite_failed') or not state.get('second_chance_exit_at'):return False
        exited=state.get('second_chance_side')
        if exited not in ('long','short') or side==exited:return False
        if ticker in self.books['range_zone_2'].positions:return False
        index,_=self.context(ticker,when);previous=self.rows[ticker][index-2] if index is not None and index>=2 else None
        band='bollinger_lower' if side=='long' else 'bollinger_upper'
        upper=row.get('bollinger_upper');lower=row.get('bollinger_lower');fast=row.get('fast_moving_average')
        from range_z2_signals import finite
        fraction=getattr(getattr(self.settings,'range_zone_options',None),'trend_cloud_fast_ma_band_gap_fraction',.4)
        placement=finite(upper,lower,fast) and upper>lower and (fast<=lower+fraction*(upper-lower) if side=='long' else fast>=upper-fraction*(upper-lower))
        near=approaching_band(price,row,band,previous,self.settings.bollinger_proximity_atr_multiple,self.settings.range_bollinger_projection_candles)
        if not state.get('opposite_candle'):
            completed=pd.Timestamp(row['completed_at'])
            if completed>pd.Timestamp(when) or completed<pd.Timestamp(state['second_chance_exit_at']):return False
            if not row.get('range_z2_favorable_'+exited+'_break',False):return False
            # The first eligible streak-break candle is decisive. A failed
            # proximity/FMA check cannot become eligible on a later quote.
            state['opposite_evaluated_at']=completed.isoformat()
            if not (placement and near):state['opposite_failed']=True;return False
            state.update(opposite_candle=completed.isoformat(),opposite_side=side)
        # Revalidate required conditions and optional gradient guards at fill.
        return bool(placement and near and gradient_block_reason(side,row,self.settings) is None)
