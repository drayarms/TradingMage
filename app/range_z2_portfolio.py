"""Independent full-size Zone 2 fills with live/pending-fill revalidation."""
import math
import pandas as pd
from range_z2_signals import entry_allowed,streak_gradient_exit
from range_strategy import range_exit_reason

class RangeZone2Policy:
    def observe_range_z2(self,ticker,when,price=None):
        index,row=self.context(ticker,when)
        if row is None:return self.range_z2_states.get(ticker,{})
        state=self.range_z2_states.setdefault(ticker,{})
        trigger=row.get('range_z2_trigger_id');side=row.get('range_z2_side')
        if state.get('cycle_id')!=trigger:
            last=state.get('last_fill_candle');consumed=state.get('consumed_trigger')
            state.clear();state.update(cycle_id=trigger,last_fill_candle=last)
            if consumed==trigger:state['consumed_trigger']=consumed
        return state

    def range_z2_exit_allowed(self,event):
        return self.favorable_anchor_exit_allowed('range_zone_2',event,'block_range_z2_exit_on_favorable_trend')

    def range_z2_filled(self,ticker,event):
        state=self.range_z2_states.setdefault(ticker,{})
        _,row=self.context(ticker,event['received_dt'])
        candle=pd.Timestamp(row['completed_at']).isoformat() if row is not None else event['_range_z2_candle']
        state.update(consumed_trigger=event['_range_z2_trigger'],last_fill_candle=candle)
        if event.get('_range_z2_second_chance'):state['second_chance_used']=True
        if event.get('_range_z2_opposite'):state['opposite_used']=True

    def prepare_range_z2_entry(self,ticker,side,event):
        index,row=self.context(ticker,event['received_dt'])
        if row is None or row.get('range_z2_trigger_id')!=event.get('_range_z2_trigger'):return False
        position=self.books['range_zone_2'].positions.get(ticker)
        if self.settings.strategy_mode not in ('both','golden_cross' if side=='long' else 'death_cross'):return False
        if self.entry_zone_reason(side,ticker,event['received_dt'],'range_zone_2'):return False
        price=event.get('_decision_price',event.get('_execution_fill_price',event.get('price')))
        state=self.observe_range_z2(ticker,event['received_dt'],price)
        if event.get('_range_z2_opposite'):
            if not self.opposite_range_z2_ready(ticker,side,row,state,event['received_dt'],price):return False
        elif event.get('_range_z2_second_chance'):
            if not self.second_chance_range_z2_ready(ticker,side,row,state,event['received_dt']):return False
        elif not entry_allowed(side,price,row,state,position is not None,self.settings):return False
        return self.precedence_allowed('range_zone_2',ticker,event)

    def process_range_zone_2(self,ticker,when,entries=False):
        owner='range_zone_2'
        if not self.active(owner):return
        index,row=self.context(ticker,when)
        if row is None:return
        book=self.books[owner];position=book.positions.get(ticker);event=self.range_event(ticker,when)
        try:quote=self.bt._get_simulated_quote(book,event);market=float(quote['market'])
        except (ValueError,KeyError,TypeError):return
        state=self.observe_range_z2(ticker,when,market)
        if not entries:
            if position is None:return
            reason=range_exit_reason(position.side,market,self.rows[ticker],index,projection_candles=self.settings.range_bollinger_projection_candles,proximity_atr_multiple=self.settings.bollinger_proximity_atr_multiple)
            reason=reason or streak_gradient_exit(position.side,row,getattr(position,'entry_time',None),self.settings.min_gradient_multiplier_to_establish_full_3_gradient_trend)
            if reason and self.bt._close_position(book,dict(event,exit_reason='range_zone_2_'+reason)):
                if book.trade_events:book.trade_events[-1]['exit_reason']='range_zone_2_'+reason
                self.sync(owner)
            elif reason is None:self.process_adverse_exit(owner,ticker,when)
            return
        trigger=row.get('range_z2_trigger_id')
        if not trigger:return
        state=self.range_z2_states.get(ticker,{})
        exited=state.get('second_chance_side')
        opposite_side='long' if exited=='short' else 'short' if exited=='long' else None
        opposite=bool(opposite_side and self.opposite_range_z2_ready(ticker,opposite_side,row,state,when,market))
        retry_side=exited if exited in ('long','short') else row.get('range_z2_side')
        second=bool(retry_side and self.second_chance_range_z2_ready(ticker,retry_side,row,state,when))
        # Initial candles are mutually exclusive. If blockers have retained
        # both signals across candles, use the newer qualifying signal.
        if opposite and second and state.get('second_chance_candle')>state.get('opposite_candle'):opposite=False
        if opposite:side=opposite_side;second=False
        elif second:side=retry_side
        else:
            side=row.get('range_z2_side')
            if side not in ('long','short') or not entry_allowed(side,market,row,state,position is not None,self.settings):return
        price=self.bt._get_execution_price(quote,'buy' if side=='long' else 'sell')
        if not math.isfinite(price) or price<=0:return
        event.update(price=price,_decision_price=market,entry_trigger='range_z2_opposite_after_exit' if opposite else 'range_z2_second_chance' if second else 'range_z2_universal_sequence',_range_z2_opposite=opposite,_range_z2_second_chance=second,_range_z2_trigger=trigger,_range_z2_candle=pd.Timestamp(row['completed_at']).isoformat())
        if not self.prepare_entry(owner,ticker,side,event):return
        if self.limit_orders.submit(owner,event,side,self.base/price):return
        if self.bt._open_or_add_position(book,event,side,self.base/price):
            self.range_z2_filled(ticker,event)
            if book.trade_events:book.trade_events[-1]['entry_trigger']=event['entry_trigger']
            self.sync(owner)
