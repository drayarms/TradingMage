"""Anchor trend Bollinger visits and the latest opposing HA streak test."""
import math
import pandas as pd
from range_strategy import approaching_band,range_exit_reason


def attach_anchor_trend_streaks(frame):
    f=frame.copy();latest={-1:[],1:[]};previous=None;longs=[];shorts=[]
    for row in f.to_dict('records'):
        color=row.get('outside_range_ha_color')
        if color in (-1,1):
            if color!=previous:latest[color]=[]
            latest[color].append(row)
        def valid(direction):
            streak=latest[direction]
            if not streak:return False
            samples=streak[len(streak)//2:]
            extreme='outside_range_ha_low' if direction==-1 else 'outside_range_ha_high'
            band='bollinger_lower' if direction==-1 else 'bollinger_upper'
            return all(r.get(extreme) is not None and r.get(band) is not None and math.isfinite(r[extreme]) and math.isfinite(r[band]) and (r[extreme]>r[band] if direction==-1 else r[extreme]<r[band]) for r in samples)
        longs.append(valid(-1));shorts.append(valid(1));previous=color
    f['anchor_trend_long_streak_valid']=longs;f['anchor_trend_short_streak_valid']=shorts
    return f


class AnchorTrendPolicy:
    def observe_anchor_trend(self,owner,ticker,when,price):
        index,row=self.context(ticker,when)
        state=self.anchor_trend_states.setdefault((owner,ticker),{})
        if row is None:return state,None
        side=owner.removeprefix('trend_');band='bollinger_lower' if side=='long' else 'bollinger_upper'
        previous=self.rows[ticker][index-2] if index>=2 else None
        near=approaching_band(price,row,band,previous,self.settings.bollinger_proximity_atr_multiple,self.settings.range_bollinger_projection_candles)
        if near and not state.get('near',False):state['visit_id']=pd.Timestamp(when).isoformat()
        state['near']=near
        return state,row

    def anchor_trend_decision(self,owner,ticker,when,price):
        state,row=self.observe_anchor_trend(owner,ticker,when,price)
        side=owner.removeprefix('trend_')
        if row is None or not row.get('strong_'+side+'_trend',False) or not row.get('anchor_trend_'+side+'_streak_valid',False):return None
        token=state.get('visit_id')
        if not state.get('near') or not token or state.get('last_fill_visit')==token:return None
        return 'anchor_trend_bollinger_visit',token

    def trend_quantity(self,owner,ticker,price):return self.base/price

    def trend_exit_reason(self,owner,ticker,price,row=None,observe=False):
        index,current=self.context(ticker,self._trend_evaluation_time)
        if current is None:return None
        reason=range_exit_reason(owner.removeprefix('trend_'),price,self.rows[ticker],index,self.settings.range_bollinger_projection_candles,self.settings.bollinger_proximity_atr_multiple)
        return 'anchor_trend_'+reason if reason else None

    def trend_filled(self,owner,ticker,when):
        state=self.anchor_trend_states.setdefault((owner,ticker),{})
        state['last_fill_visit']=state.get('visit_id')
        self.last_trend_reversal[owner,ticker]=state.get('visit_id')

    def process_trend(self,ticker,when,entries=False):
        self._trend_evaluation_time=when
        for side in ('long','short'):
            owner='trend_'+side
            if not self.active(owner):continue
            book=self.books[owner];position=book.positions.get(ticker);event=self.range_event(ticker,when)
            try:quote=self.bt._get_simulated_quote(book,event);market=float(quote['market'])
            except (ValueError,KeyError,TypeError):continue
            self.observe_anchor_trend(owner,ticker,when,market)
            reason=self.trend_exit_reason(owner,ticker,market)
            if not entries:
                if position and reason and self.bt._close_position(book,dict(event,exit_reason=reason)):self.sync(owner)
                continue
            if reason or self.settings.strategy_mode not in {'both','golden_cross' if side=='long' else 'death_cross'}:continue
            decision=self.anchor_trend_decision(owner,ticker,when,market)
            if not decision:continue
            price=self.bt._get_execution_price(quote,'buy' if side=='long' else 'sell')
            if not math.isfinite(price) or price<=0:continue
            event.update(price=price,_decision_price=market,entry_trigger=decision[0],_trend_reversal_id=decision[1])
            if not self.prepare_entry(owner,ticker,side,event):continue
            qty=self.trend_quantity(owner,ticker,price)
            if self.limit_orders.submit(owner,event,side,qty):continue
            if self.bt._open_or_add_position(book,event,side,qty):self.sync(owner)
