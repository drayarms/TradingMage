"""Completed-hour HA entry guards and quote-based range take-profit exits."""
import math


class LowerRangeFilters:
    def lower_streak_entry_blocked(self,owner,ticker,side,when):
        flag={'range':'block_range_entry_on_lower_timeframe_opposite_streak','range_zone_2':'block_range_z2_entry_on_lower_timeframe_opposite_streak'}.get(owner)
        if not flag or not getattr(self.settings,flag,True):return False
        _,row,_=self.lower_gradient_context(ticker,when)
        if row is None:return False
        # The latest completed HA color establishes the current streak;
        # no minimum length or wick condition. Dojis clear the restriction.
        return row.get('outside_range_ha_color')==(-1 if side=='long' else 1)

    def process_lower_bollinger_exits(self,ticker,when):
        _,row,_=self.lower_gradient_context(ticker,when)
        if row is None:return
        for owner,flag in [('range','force_range_exit_outside_lower_timeframe_bollinger'),('range_zone_2','force_range_z2_exit_outside_lower_timeframe_bollinger')]:
            if owner=='range' or not self.active(owner) or not getattr(self.settings,flag,True):continue
            book=self.books[owner];position=book.positions.get(ticker)
            if position is None:continue
            band=row.get('bollinger_upper' if position.side=='long' else 'bollinger_lower')
            if band is None or not math.isfinite(band) or band<=0:continue
            event=self.range_event(ticker,when)
            try:price=float(self.bt._get_simulated_quote(book,event)['market'])
            except (ValueError,KeyError,TypeError):continue
            if not math.isfinite(price) or not (price>band if position.side=='long' else price<band):continue
            key=(owner,ticker);pending=self.limit_orders.pending.get(key)
            if pending:
                if pending['exit_order']:continue
                self.limit_orders.finish(key,when,'superseded_by_lower_bollinger_exit')
            if key in self.limit_orders.closed_exit_intents:continue
            event['exit_reason']=owner+'_lower_timeframe_bollinger_breach'
            # _close_position calls the owner's favorable-anchor HA blocker,
            # which remembers a deferred exit even after this breach disappears.
            if self.bt._close_position(book,event):
                if book.trade_events:book.trade_events[-1]['exit_reason']=event['exit_reason']
                self.sync(owner)
