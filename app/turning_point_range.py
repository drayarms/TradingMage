"""Separate long/short range books trading causally confirmed anchor MA turns."""
import math
import pandas as pd
from range_strategy import range_exit_reason

OWNERS=('turning_point_range_long','turning_point_range_short')


def turning_point_events(points):
    result=[]
    for point in points:
        kind=point.get('turning_point_type');confirmed=point.get('confirmed_at')
        if kind not in ('minimum','maximum') or confirmed is None:continue
        stamp=pd.Timestamp(confirmed);side='long' if kind=='minimum' else 'short'
        identity=kind+':'+stamp.isoformat()+':'+pd.Timestamp(point['time']).isoformat()
        result.append(dict(id=identity,confirmed_at=stamp,side=side,point_time=point['time']))
    return sorted({r['id']:r for r in result}.values(),key=lambda r:(r['confirmed_at'],r['id']))


def clinging_exit_reason(side,row,candles=2):
    """Counts are causal consecutive wickless HA breaches of each own band.

    Native annotations reset these counters on a doji, wrong color, wick,
    missing band or absent strict breach. No outside-zone/gradient gate applies.
    """
    color='green' if side=='short' else 'red'
    if row.get('outside_range_'+color+'_breach_count',0)>=candles:
        return 'opposite_wickless_heikin_ashis_clinging_to_bollinger'
    return None


class TurningPointRangePolicy:
    def turning_point_floor(self,ticker,when):
        if ticker not in self.turning_point_range_floors:
            _,row=self.context(ticker,when)
            floor=self.turning_point_start
            if floor is None:floor=row.get('completed_at') if row else when
            self.turning_point_range_floors[ticker]=pd.Timestamp(floor).isoformat()
        return pd.Timestamp(self.turning_point_range_floors[ticker])

    def turning_point_candidates(self,owner,ticker,when):
        floor=self.turning_point_floor(ticker,when);used=self.turning_point_range_consumed.get((owner,ticker),set())
        side='long' if owner==OWNERS[0] else 'short'
        return [p for p in self.turning_point_range_events.get(ticker,[]) if p['side']==side and floor<=p['confirmed_at']<=pd.Timestamp(when) and p['id'] not in used]

    def prepare_turning_point_range_entry(self,owner,ticker,side,event):
        expected='long' if owner==OWNERS[0] else 'short'
        if side!=expected or self.settings.strategy_mode not in ('both','golden_cross' if side=='long' else 'death_cross'):return False
        if not any(p['id']==event.get('_turning_point_range_id') for p in self.turning_point_candidates(owner,ticker,event['received_dt'])):return False
        # No inherited range, trend, wickless, spacing or exposure guards.
        return self.precedence_allowed(owner,ticker,event)

    def turning_point_range_filled(self,owner,ticker,event):
        self.turning_point_range_consumed.setdefault((owner,ticker),set()).add(event['_turning_point_range_id'])

    def process_turning_point_range(self,ticker,when,entries=False):
        for owner in OWNERS:
            if not self.active(owner):continue
            book=self.books[owner];side='long' if owner==OWNERS[0] else 'short';position=book.positions.get(ticker)
            index,row=self.context(ticker,when)
            if row is None:continue
            event=self.range_event(ticker,when)
            try:quote=self.bt._get_simulated_quote(book,event);market=float(quote['market'])
            except (ValueError,KeyError,TypeError):continue
            if not entries:
                if position is None:continue
                reason=clinging_exit_reason(side,row,self.settings.range_turning_point_clinging_heikin_ashi_candles) if self.settings.exit_range_turning_point_on_opposite_wickless_heikin_ashis_clinging_to_bollinger else None
                reason=reason or range_exit_reason(side,market,self.rows[ticker],index,self.settings.range_bollinger_projection_candles,self.settings.bollinger_proximity_atr_multiple)
                if reason and self.bt._close_position(book,dict(event,exit_reason='turning_point_'+reason)):
                    if book.trade_events:book.trade_events[-1]['exit_reason']='turning_point_'+reason
                    self.sync(owner)
                continue
            for point in self.turning_point_candidates(owner,ticker,when):
                price=self.bt._get_execution_price(quote,'buy' if side=='long' else 'sell')
                if not math.isfinite(price) or price<=0:break
                entry=dict(event,price=price,_decision_price=market,entry_trigger='turning_point_'+('minimum' if side=='long' else 'maximum'),_turning_point_range_id=point['id'],turning_point_confirmed_at=point['confirmed_at'].isoformat(),turning_point_candle_time=point['point_time'])
                if not self.prepare_entry(owner,ticker,side,entry):break
                quantity=self.base/price
                if self.limit_orders.submit(owner,entry,side,quantity):break
                if not self.bt._open_or_add_position(book,entry,side,quantity):break
                self.turning_point_range_filled(owner,ticker,entry)
                if book.trade_events:book.trade_events[-1].update(entry_trigger=entry['entry_trigger'],turning_point_confirmed_at=entry['turning_point_confirmed_at'],turning_point_candle_time=entry['turning_point_candle_time'])
                self.sync(owner)
