"""Independent full-size Zone 2 fills with live/pending-fill revalidation."""
import math
import pandas as pd
from range_z2_signals import entry_allowed,gradient_block_reason
from range_strategy import range_exit_reason,approaching_band

class RangeZone2Policy:
    def observe_range_z2(self,ticker,when,price=None):
        index,row=self.context(ticker,when)
        if row is None:return self.range_z2_states.get(ticker,{})
        state=self.range_z2_states.setdefault(ticker,{})
        trigger=row.get('range_z2_trigger_id');side=row.get('range_z2_side')
        if state.get('cycle_id')!=trigger:
            last=state.get('last_fill_candle');consumed=state.get('consumed_trigger')
            state.clear();state.update(cycle_id=trigger,last_fill_candle=last,visit_id=0)
            if consumed==trigger:state['consumed_trigger']=consumed
        if not trigger or side not in ('long','short'):return state
        if price is None:
            try:price=float(self.bt._get_simulated_quote(self.books['range_zone_2'],self.range_event(ticker,when))['market'])
            except (ValueError,KeyError,TypeError):return state
        previous=self.rows[ticker][index-2] if index>=2 else None
        own='bollinger_lower' if side=='long' else 'bollinger_upper'
        other='bollinger_upper' if side=='long' else 'bollinger_lower'
        horizon=self.settings.range_bollinger_projection_candles;distance=self.settings.bollinger_proximity_atr_multiple
        near=approaching_band(price,row,own,previous,distance,horizon)
        opposite=approaching_band(price,row,other,previous,distance,horizon)
        if near and not state.get('near_relevant',False):
            returned=bool(state.get('seen_relevant') and state.get('departed'))
            state['visit_id']=state.get('visit_id',0)+1
            # Freeze this return's veto BEFORE moving the relevant-band reference.
            veto=state.get('opposite_since_relevant',state.get('opposite_visited',False))
            state.update(seen_relevant=True,departed=False,return_ready=returned,opposite_visited=bool(veto),opposite_since_relevant=False)
        elif not near and state.get('seen_relevant'):
            state['departed']=True # A valid completed return may await HA confirmation.
            if state.get('opposite_visited'):state['return_ready']=False
        if opposite:state.update(opposite_visited=True,opposite_since_relevant=True,return_ready=False)
        if state.get('return_ready') and state.get('opposite_visited') and row.get('range_z2_ha_break'):
            state['opposite_veto_candle']=pd.Timestamp(row['completed_at']).isoformat()
        state['near_relevant']=near
        return state

    def range_z2_exit_allowed(self,event):
        if not self.settings.block_range_z2_exit_on_favorable_trend:return True
        owner='range_zone_2';ticker=event['ticker'];key=(owner,ticker)
        position=self.books[owner].positions.get(ticker)
        if position is None:return True
        row=self.outside_exit_context(ticker,event['received_dt']) or {}
        color=row.get('outside_range_ha_color')
        if color in (-1,0,1) and color!=(1 if position.side=='long' else -1):return True
        existing=self.blocked_exit_intents.get(key)
        if existing is None or existing[1] is not position:
            clean={k:v for k,v in event.items() if k not in {'_limit_fill','_execution_fill_price'}}
            self.blocked_exit_intents[key]=(clean,position)
        pending=self.limit_orders.pending.get(key)
        if pending and pending['exit_order']:self.limit_orders.finish(key,event['received_dt'],'blocked_by_favorable_zone2_ha')
        self.limit_orders.closed_exit_intents.pop(key,None)
        return False

    def range_z2_filled(self,ticker,event):
        state=self.range_z2_states.setdefault(ticker,{})
        _,row=self.context(ticker,event['received_dt'])
        candle=pd.Timestamp(row['completed_at']).isoformat() if row is not None else event['_range_z2_candle']
        state.update(consumed_trigger=event['_range_z2_trigger'],last_fill_candle=candle,last_fill_visit=state.get('visit_id'),return_ready=False)

    def prepare_range_z2_entry(self,ticker,side,event):
        index,row=self.context(ticker,event['received_dt'])
        if row is None or row.get('range_z2_trigger_id')!=event.get('_range_z2_trigger'):return False
        position=self.books['range_zone_2'].positions.get(ticker)
        if self.settings.strategy_mode not in ('both','golden_cross' if side=='long' else 'death_cross'):return False
        if self.entry_zone_reason(side,ticker,event['received_dt'],'range_zone_2'):return False
        price=event.get('_decision_price',event.get('_execution_fill_price',event.get('price')))
        state=self.observe_range_z2(ticker,event['received_dt'],price)
        if not entry_allowed(side,price,row,state,position is not None,self.settings):return False
        # Adds retain their confirmed-candle identity until the actual fill.
        if event.get('_range_z2_repeat') and (pd.Timestamp(row['completed_at']).isoformat()!=event.get('_range_z2_candle') or state.get('visit_id')!=event.get('_range_z2_visit')):return False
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
            reason=range_exit_reason(position.side,market,self.rows[ticker],index,projection_candles=1,proximity_atr_multiple=self.settings.bollinger_proximity_atr_multiple)
            if reason and self.bt._close_position(book,dict(event,exit_reason='range_zone_2_'+reason)):
                if book.trade_events:book.trade_events[-1]['exit_reason']='range_zone_2_'+reason
                self.sync(owner)
            elif reason is None:self.process_adverse_exit(owner,ticker,when)
            return
        side=row.get('range_z2_side');trigger=row.get('range_z2_trigger_id')
        if side not in ('long','short') or not trigger:return
        state=self.range_z2_states.get(ticker,{})
        if not entry_allowed(side,market,row,state,position is not None,self.settings):return
        price=self.bt._get_execution_price(quote,'buy' if side=='long' else 'sell')
        if not math.isfinite(price) or price<=0:return
        event.update(price=price,_decision_price=market,entry_trigger='range_z2_'+('ha_break_add' if position else 'ha_confirmed_trigger'),_range_z2_trigger=trigger,_range_z2_candle=pd.Timestamp(row['completed_at']).isoformat(),_range_z2_repeat=state.get('consumed_trigger')==trigger,_range_z2_visit=state.get('visit_id'))
        if not self.prepare_entry(owner,ticker,side,event):return
        if self.limit_orders.submit(owner,event,side,self.base/price):return
        if self.bt._open_or_add_position(book,event,side,self.base/price):
            self.range_z2_filled(ticker,event)
            if book.trade_events:book.trade_events[-1]['entry_trigger']=event['entry_trigger']
            self.sync(owner)
