"""Normal-range blocked attempts and one contrarian fill per outside-zone episode."""
import math
import pandas as pd
from range_outside_zone import OUTSIDE_ZONE_FIELDS
from range_strategy import range_entry_fraction

class OutsideRangeEntryException:
    def outside_episode(self,ticker,side,when):
        row=self.outside_exit_context(ticker,when) or {}
        field=OUTSIDE_ZONE_FIELDS[0 if side=='long' else 1]
        return row.get(field+'_episode') if row.get(field+'_entry_blocked') else None

    def refresh_outside_attempt(self,ticker,side,when):
        key=(ticker,side);episode=self.outside_episode(ticker,side,when)
        state=self.outside_range_attempts.get(key)
        if state is None:return None
        if episode is not None and state['episode']!=episode:
            self.outside_range_attempts.pop(key,None);return None
        row=self.outside_exit_context(ticker,when) or {}
        color=row.get('outside_range_ha_color')
        opposing=-1 if side=='long' else 1
        # A missed band breach alone does not end the persistent opposing streak.
        if episode is None and color in (-1,0,1) and color!=opposing:
            state['retry_ready']=True
        return state

    def record_outside_attempt(self,ticker,side,event):
        when=event['received_dt'];episode=self.outside_episode(ticker,side,when)
        if not episode:return
        key=(ticker,side);old=self.refresh_outside_attempt(ticker,side,when)
        if old and old['consumed']:return
        price=float(event.get('_decision_price',event.get('_execution_fill_price',event.get('price'))))
        if not math.isfinite(price) or price<=0:return
        self.outside_range_attempts[key]=dict(episode=episode,price=price,time=pd.Timestamp(when).isoformat(),consumed=False,retry_ready=False,source='blocked_entry')
        self.refresh_outside_attempt(ticker,side,when)

    def record_outside_forced_fill(self,ticker,side,event):
        candidate=self.outside_forced_exit_candidates.pop(ticker,None)
        episode=(candidate or {}).get('episode') or self.outside_episode(ticker,side,event['time'])
        price=float(event['price'])
        if not episode or not math.isfinite(price) or price<=0:return
        self.outside_range_attempts[ticker,side]=dict(episode=episode,price=price,time=pd.Timestamp(event['time']).isoformat(),consumed=False,retry_ready=False,source='forced_exit')
        self.refresh_outside_attempt(ticker,side,event['time'])

    def outside_exception_valid(self,ticker,side,event):
        state=self.refresh_outside_attempt(ticker,side,event['received_dt'])
        if not state or state['consumed'] or not state.get('retry_ready',False):return False
        if event.get('_outside_range_exception')!=state['episode']:return False
        price=event.get('_decision_price',event.get('_execution_fill_price',event.get('price')))
        return price is not None and math.isfinite(price) and (price<=state['price'] if side=='long' else price>=state['price'])

    def outside_exception_filled(self,ticker,side,episode):
        state=self.outside_range_attempts.get((ticker,side))
        if state and state['episode']==episode:
            state['consumed']=True
            self.outside_exception_positions[ticker]=dict(side=side,episode=episode)
            self.outside_exit_armed.pop((ticker,'range'),None)

    def outside_exception_exempt(self,ticker,side,when):
        filled=self.outside_exception_positions.get(ticker)
        return bool(filled and filled['side']==side and filled['episode']==self.outside_episode(ticker,side,when))

    def process_outside_exception_entry(self,ticker,when):
        for side in ('long','short'):self.refresh_outside_attempt(ticker,side,when)
        if not self.active('range'):return False
        book=self.books['range'];key=('range',ticker)
        if key in self.limit_orders.pending:return bool(self.limit_orders.pending[key]['event'].get('_outside_range_exception'))
        index,row=self.context(ticker,when)
        if row is None:return False
        for side in ('long','short'):
            state=self.refresh_outside_attempt(ticker,side,when)
            if not state or state['consumed'] or not state.get('retry_ready',False):continue
            if self.settings.strategy_mode not in ('both','golden_cross' if side=='long' else 'death_cross'):continue
            event=self.range_event(ticker,when)
            try:
                quote=self.bt._get_simulated_quote(book,event);market=float(quote['market'])
                price=self.bt._get_execution_price(quote,'buy' if side=='long' else 'sell')
            except (ValueError,KeyError,TypeError):continue
            if not math.isfinite(price) or price<=0:continue
            event.update(price=price,_decision_price=market,_outside_range_exception=state['episode'],entry_trigger='range_outside_streak_end_retry')
            if not self.prepare_entry('range',ticker,side,event):continue
            fraction=range_entry_fraction(price,float(row['atr']),self.settings)
            amount=min(self.base*fraction,max(0.,self.base*self.settings.max_exposure_multiple-self.range_exposure(ticker,price,side)))
            if amount<=0:continue
            if self.limit_orders.submit('range',event,side,amount/price):return True
            if self.bt._open_or_add_position(book,event,side,amount/price):
                self.last_range_entry[ticker,side]=index
                self.outside_exception_filled(ticker,side,state['episode'])
                if book.trade_events:book.trade_events[-1]['entry_trigger']=event['entry_trigger']
                self.sync('range');return True
        return False
