"""One full-size normal-range fill per band visit; completed working HA rules."""
import math
import pandas as pd
from range_strategy import approaching_band


def normal_range_entry_allowed(side,price,row,previous,settings):
    if not row or not row.get('ranging_market',False):return False
    if row.get('range_z2_bottom_wickless_green' if side=='long' else 'range_z2_top_wickless_red',False):return False
    return approaching_band(price,row,'bollinger_lower' if side=='long' else 'bollinger_upper',previous,settings.bollinger_proximity_atr_multiple,settings.range_bollinger_projection_candles)

def normal_range_exit_reason(side,price,row,previous,settings):
    if not row:return None
    if row.get('outside_bearish_range_zone' if side=='long' else 'outside_bullish_range_zone',False):return 'range_opposing_outside_range_zone'
    if row.get('range_z2_bottom_wickless_green' if side=='long' else 'range_z2_top_wickless_red',False):return 'range_favorable_wickless_ha'
    if approaching_band(price,row,'bollinger_upper' if side=='long' else 'bollinger_lower',previous,settings.bollinger_proximity_atr_multiple,settings.range_bollinger_projection_candles):return 'range_opposite_band_approach'
    return None

class NormalRangeRulesPolicy:
    def observe_normal_range_visits(self,ticker,when,price,index,row):
        states=self.normal_range_visits.setdefault(ticker,{})
        previous=self.rows[ticker][index-2] if index is not None and index>=2 else None
        for side,band in (('long','bollinger_lower'),('short','bollinger_upper')):
            near=approaching_band(price,row,band,previous,self.settings.bollinger_proximity_atr_multiple,self.settings.range_bollinger_projection_candles)
            old=states.get(side,{})
            if near and not old.get('near'):old=dict(id=side+':'+pd.Timestamp(when).isoformat(),consumed=False)
            old['near']=near;states[side]=old
        return states

    def normal_range_base_valid(self,ticker,side,event):
        index,row=self.context(ticker,event['received_dt'])
        if row is None:return False
        price=event.get('_decision_price',event.get('price'))
        if price is None or not math.isfinite(price) or price<=0:return False
        states=self.observe_normal_range_visits(ticker,event['received_dt'],price,index,row)
        visit=states[side]
        if not visit.get('near') or visit.get('consumed') or visit.get('id')!=event.get('_normal_range_visit'):return False
        previous=self.rows[ticker][index-2] if index>=2 else None
        return normal_range_entry_allowed(side,price,row,previous,self.settings)

    def prepare_normal_range_entry(self,ticker,side,event):
        if self.settings.strategy_mode not in ('both','golden_cross' if side=='long' else 'death_cross'):return False
        own=self.books['range'].positions.get(ticker)
        if own is not None and own.side!=side:return False
        if not self.normal_range_base_valid(ticker,side,event):return False
        if self.anchor_entry_block_reason('range',ticker,side,event):return False
        if self.lower_streak_entry_blocked('range',ticker,side,event['received_dt']):return False
        if self.entry_zone_reason(side,ticker,event['received_dt'],'range'):return False
        return self.precedence_allowed('range',ticker,event)

    def normal_range_filled(self,ticker,side,event):
        visit=self.normal_range_visits.get(ticker,{}).get(side)
        if visit and visit.get('id')==event.get('_normal_range_visit'):visit['consumed']=True

    def process_normal_range(self,ticker,when,entries=False):
        if not self.active('range'):return
        index,row=self.context(ticker,when)
        if row is None:return
        book=self.books['range'];event=self.range_event(ticker,when)
        try:quote=self.bt._get_simulated_quote(book,event);price=float(quote['market'])
        except (ValueError,KeyError,TypeError):return
        visits=self.observe_normal_range_visits(ticker,when,price,index,row)
        previous=self.rows[ticker][index-2] if index>=2 else None
        pending=self.limit_orders.pending.get(('range',ticker))
        if pending and not pending['exit_order']:
            current=dict(pending['event'],received_dt=event['received_dt'],_decision_price=price)
            if not self.normal_range_base_valid(ticker,pending['side'],current):self.limit_orders.finish(('range',ticker),when,'cancelled_normal_range_visit_or_conditions_changed')
        if not entries:
            position=book.positions.get(ticker)
            if position is None:return
            reason=normal_range_exit_reason(position.side,price,row,previous,self.settings)
            if reason and self.bt._close_position(book,dict(event,exit_reason=reason)):
                if book.trade_events:book.trade_events[-1]['exit_reason']=reason
                self.sync('range')
            return
        for side in ('long','short'):
            visit=visits[side]
            if not visit.get('near') or visit.get('consumed'):continue
            execution_price=self.bt._get_execution_price(quote,'buy' if side=='long' else 'sell')
            if not math.isfinite(execution_price) or execution_price<=0:continue
            entry=dict(event,price=execution_price,_decision_price=price,_normal_range_visit=visit['id'],entry_trigger='range_band_proximity',range_context_completed_at=pd.Timestamp(row['completed_at']).isoformat())
            if not self.prepare_entry('range',ticker,side,entry):continue
            qty=self.base/execution_price
            if self.limit_orders.submit('range',entry,side,qty):return
            if self.bt._open_or_add_position(book,entry,side,qty):
                self.normal_range_filled(ticker,side,entry)
                if book.trade_events:book.trade_events[-1].update(entry_trigger=entry['entry_trigger'],range_context_completed_at=entry['range_context_completed_at'])
                self.sync('range');return
