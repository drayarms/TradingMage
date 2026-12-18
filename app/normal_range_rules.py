"""Normal range: spaced full-size band visits and first-fill gradient exits."""
import math
import pandas as pd
from range_strategy import approaching_band


def normal_range_entry_allowed(side,price,row,previous,settings):
    if not row or not row.get('ranging_market',False):return False
    if row.get('range_z2_bottom_wickless_green' if side=='long' else 'range_z2_top_wickless_red',False):return False
    return approaching_band(price,row,'bollinger_lower' if side=='long' else 'bollinger_upper',previous,settings.bollinger_proximity_atr_multiple,settings.range_bollinger_projection_candles)

def normal_range_gradient_kind(row,anchor,multiplier=.5):
    from three_gradient_rules import three_gradient_kind
    if not row or not anchor:return None
    fields=('bollinger_upper','bollinger_lower','fast_moving_average')
    if any(row.get(k) is None or anchor.get(k) is None or not math.isfinite(row[k]) or not math.isfinite(anchor[k]) for k in fields):return None
    upper,lower,fast=(row[k]-anchor[k] for k in fields)
    kind=three_gradient_kind(upper,lower,fast,multiplier)
    if kind:return kind
    if upper>0 and fast>0 and lower<=0:return 'positive_two'
    if lower<0 and fast<0 and upper>=0:return 'negative_two'
    return None


def normal_range_exit_reason(side,price,row,previous,settings,anchor=None):
    if not row:return None
    if approaching_band(price,row,'bollinger_upper' if side=='long' else 'bollinger_lower',previous,settings.bollinger_proximity_atr_multiple,settings.range_bollinger_projection_candles):return 'range_opposite_band_approach'
    kind=normal_range_gradient_kind(row,anchor,getattr(settings,'min_gradient_multiplier_to_establish_full_3_gradient_trend',.5))
    favorable=kind and kind.startswith('positive_' if side=='long' else 'negative_')
    if favorable and row.get('range_z2_bottom_wickless_green' if side=='long' else 'range_z2_top_wickless_red',False):return 'range_favorable_gradient_wickless_ha'
    return None

def budding_opposing_trend_witness(side,rows,index,settings):
    """Completed regular OHLC against indicator context available during each period."""
    if not getattr(settings,'block_range_entry_on_supspected_budding_opposing_trend',True) or index is None or index<0:return None
    latest=rows[index]
    shape='range_z2_top_wickless_red' if side=='long' else 'range_z2_bottom_wickless_green'
    zone='outside_bearish_range_zone' if side=='long' else 'outside_bullish_range_zone'
    if not (latest.get(shape,False) or latest.get(zone,False)):return None
    band='bollinger_upper' if side=='long' else 'bollinger_lower'
    extreme='high' if side=='long' else 'low'
    gap=getattr(settings,'phantom_bollinger_proximity_atr_multiple',.3)
    horizon=settings.range_bollinger_projection_candles
    for j in range(max(0,index-1),index+1):
        period=rows[j]
        # Within the completed candle, only its predecessor's indicators were
        # available. Its regular high/low witnesses any actual price approach.
        price=period.get(extreme)
        if j>0 and price is not None and math.isfinite(price) and approaching_band(price,rows[j-1],band,rows[j-3] if j>=3 else None,gap,horizon):
            return dict(period_completed_at=pd.Timestamp(period['completed_at']).isoformat(),indicator_completed_at=pd.Timestamp(rows[j-1]['completed_at']).isoformat(),price=float(price),source=extreme)
        # At completion, the close can also use the just-completed indicators.
        price=period.get('close')
        if price is not None and math.isfinite(price) and approaching_band(price,period,band,rows[j-2] if j>=2 else None,gap,horizon):
            return dict(period_completed_at=pd.Timestamp(period['completed_at']).isoformat(),indicator_completed_at=pd.Timestamp(period['completed_at']).isoformat(),price=float(price),source='close')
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
        book=self.books['range']
        if book.last_exit_time_by_ticker.get(ticker)==event['received_dt']:return False
        if self.anchor_entry_block_reason('range',ticker,side,event):return False
        if self.lower_streak_entry_blocked('range',ticker,side,event['received_dt']):return False
        index,row=self.context(ticker,event['received_dt'])
        if index is None or row is None:return False
        last=self.normal_range_last_fills.get(ticker,{}).get(side)
        if last is not None:
            last_index=int(self.times[ticker].searchsorted(pd.Timestamp(last).value,side='right'))-1
            if index-last_index<2:return False
        else:
            previous_index=self.last_range_entry.get((ticker,side))
            if previous_index is not None and index-previous_index<2:return False
        own=book.positions.get(ticker)
        if own is not None and own.side!=side:return False
        if not self.normal_range_base_valid(ticker,side,event):return False
        if getattr(self.settings,'block_range_entry_on_opposing_trendy_conditions',True):
            from turning_point_trendy_conditions import trendy_entry_block_reason
            if trendy_entry_block_reason(side,event.get('_decision_price',event.get('price')),row):return False
        if budding_opposing_trend_witness(side,self.rows[ticker],index,self.settings):return False
        if self.entry_zone_reason(side,ticker,event['received_dt'],'range'):return False
        return self.precedence_allowed('range',ticker,event)

    def normal_range_fma_cross_exit(self,ticker,position,when,price,row):
        from three_gradient_rules import three_gradient_kind
        fast=row.get('fast_moving_average')
        identity=pd.Timestamp(position.entry_time).isoformat() if position.entry_time is not None else None
        key=self.normal_range_fma_cross_states.get(ticker)
        gap=price-fast if fast is not None and math.isfinite(fast) and math.isfinite(price) else None
        now=pd.Timestamp(when).isoformat()
        previous=key.get('gap') if key and key.get('entry_time')==identity else None
        crossed=gap is not None and previous is not None and ((previous<=0 and gap>0) if position.side=='long' else (previous>=0 and gap<0))
        self.normal_range_fma_cross_states[ticker]=dict(entry_time=identity,observed_at=now,gap=gap)
        if not getattr(self.settings,'exit_range_crossing_fast_moving_average',True) or not crossed:return None
        if not row.get('range_z2_gradient_reference_valid',False):return None
        kind=three_gradient_kind(*(row.get('range_z2_'+k+'_gradient') for k in ('upper','lower','fast')),self.settings.min_gradient_multiplier_to_establish_full_3_gradient_trend)
        wanted='negative_full' if position.side=='long' else 'positive_full'
        return 'range_adverse_full_three_gradient_fma_cross' if kind==wanted else None

    def normal_range_anchor(self,ticker,position):
        if position.entry_time is None:return None
        identity=pd.Timestamp(position.entry_time).isoformat()
        state=self.normal_range_entry_anchors.get(ticker)
        if state and pd.Timestamp(state['entry_time'])==pd.Timestamp(position.entry_time):return state
        eligible=[r for r in self.rows[ticker] if pd.Timestamp(r['completed_at'])<=pd.Timestamp(position.entry_time)]
        if not eligible:return None
        row=eligible[-1]
        state=dict(entry_time=identity,completed_at=pd.Timestamp(row['completed_at']).isoformat())
        for key in ('bollinger_upper','bollinger_lower','fast_moving_average'):
            value=row.get(key);state[key]=float(value) if value is not None and math.isfinite(value) else None
        self.normal_range_entry_anchors[ticker]=state
        return state

    def normal_range_filled(self,ticker,side,event):
        index,row=self.context(ticker,event['received_dt'])
        if row is not None:
            self.normal_range_last_fills.setdefault(ticker,{})[side]=pd.Timestamp(row['completed_at']).isoformat()
            self.last_range_entry[ticker,side]=index
        position=self.books['range'].positions.get(ticker)
        if position is not None:
            anchor=self.normal_range_anchor(ticker,position)
            if self.books['range'].trade_events:self.books['range'].trade_events[-1]['normal_range_gradient_anchor']=dict(anchor) if anchor else None
        if position is not None and ticker not in self.normal_range_fma_cross_states and row is not None:
            self.normal_range_fma_cross_exit(ticker,position,event['received_dt'],event.get('_decision_price',event['price']),row)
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
            cross_reason=self.normal_range_fma_cross_exit(ticker,position,when,price,row)
            reason=normal_range_exit_reason(position.side,price,row,previous,self.settings,self.normal_range_anchor(ticker,position)) or cross_reason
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
