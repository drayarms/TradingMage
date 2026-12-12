"""Independent native-1h cloud/slow-MA/Bollinger strategy and visit state."""
import math
import pandas as pd

PREFIX='lower_timeframe_trend_'
OWNERS=(PREFIX+'long',PREFIX+'short')
EXIT_REASON='lower_timeframe_alignment_broken'

def alignment(side,row):
	if row is None:return False
	slow,a,b,upper,lower=(row.get(k) for k in ('slow_moving_average','lower_timeframe_aligned_span_a','lower_timeframe_aligned_span_b','bollinger_upper','bollinger_lower'))
	if any(v is None or not math.isfinite(v) or v<=0 for v in (slow,a,b,upper,lower)):return False
	return slow<min(a,b)<lower if side=='long' else slow>max(a,b)>upper


def near_band(side,price,row,multiple):
	if row is None:return False
	band,atr=row.get('bollinger_lower' if side=='long' else 'bollinger_upper'),row.get('atr')
	if any(v is None or not math.isfinite(v) for v in (price,band,atr)) or atr<=0:return False
	distance=abs(price-band);threshold=multiple*atr
	return distance<=threshold or math.isclose(distance,threshold,rel_tol=1e-12,abs_tol=1e-12)


def entry_fraction(side,price,first_price,first_atr):
	if first_price is None:return 1.
	if any(v is None or not math.isfinite(v) for v in (price,first_price,first_atr)) or first_atr<=0:return 0.
	favorable=(price-first_price) if side=='long' else (first_price-price)
	ratio=favorable/(2*first_atr);nearest=round(ratio)
	if math.isclose(ratio,nearest,rel_tol=1e-12,abs_tol=1e-12):ratio=float(nearest)
	step=max(0,math.floor(ratio))
	return math.ldexp(1.,-step) if step<=1074 else 0.


class LowerTimeframeTrendPolicy:
	def entry_family_order(self):
		families=['range','trend','lower_timeframe_trend'];preferred=self.settings.entry_strategy_precedence
		if preferred in families:families.remove(preferred);families.insert(0,preferred)
		return tuple(families)
	def lower_context(self,ticker,when):
		cached=self.lower_hourly_indexes.get(ticker)
		if cached is None:return None
		times,rows=cached;i=times.searchsorted(pd.Timestamp(when),side='right')-1
		return rows[i] if i>=0 else None
	def lower_state(self,owner,ticker):
		return self.lower_states.setdefault((owner,ticker),dict(near=False,visit_id=0,filled_visit=None,first_price=None,first_atr=None))
	def observe_lower_visit(self,owner,ticker,price,row):
		state=self.lower_state(owner,ticker);side=owner.removeprefix(PREFIX)
		near=near_band(side,price,row,self.settings.bollinger_proximity_atr_multiple)
		if near and not state['near']:state['visit_id']+=1
		state['near']=near
		return state
	def lower_entry_allowed(self,owner,ticker,side,event):
		row=self.lower_context(ticker,event['received_dt']);price=event.get('_decision_price',event.get('price'))
		state=self.observe_lower_visit(owner,ticker,price,row)
		return (owner==PREFIX+side and self.settings.strategy_mode in {'both','golden_cross' if side=='long' else 'death_cross'} and alignment(side,row) and state['near'] and state['filled_visit']!=state['visit_id'] and (event.get('_lower_visit_id') is None or event['_lower_visit_id']==state['visit_id']))
	def lower_quantity(self,owner,ticker,price):
		if price is None or not math.isfinite(price) or price<=0:return 0.
		state=self.lower_state(owner,ticker);side=owner.removeprefix(PREFIX)
		return self.base*entry_fraction(side,price,state['first_price'],state['first_atr'])/price
	def lower_filled(self,owner,ticker,when):
		state=self.lower_state(owner,ticker);row=self.lower_context(ticker,when)
		trade=self.books[owner].trade_events[-1]
		if state['first_price'] is None:
			state['first_price']=float(trade['price']);state['first_atr']=float(row['atr'])
		state['filled_visit']=state['visit_id']
		trade.update(entry_fraction=entry_fraction(owner.removeprefix(PREFIX),float(trade['price']),state['first_price'],state['first_atr']),first_entry_price=state['first_price'],first_entry_atr=state['first_atr'],entry_visit_id=state['visit_id'])
	def lower_pending_valid(self,owner,ticker,side,when,order,bars):
		price=bars.get(ticker,{}).get('close',self.prices.get(ticker,order['event'].get('price')))
		return self.lower_entry_allowed(owner,ticker,side,dict(order['event'],received_dt=when,_decision_price=price))
	def process_lower_timeframe(self,ticker,when,entries=False):
		row=self.lower_context(ticker,when)
		for owner in OWNERS:
			if not self.active(owner):continue
			side=owner.removeprefix(PREFIX);book=self.books[owner];key=(owner,ticker);event=self.range_event(ticker,when)
			try:quote=self.bt._get_simulated_quote(book,event);market=float(quote['market'])
			except ValueError:continue
			state=self.observe_lower_visit(owner,ticker,market,row);pending=self.limit_orders.pending.get(key)
			if not entries:
				if pending and not pending['exit_order'] and not self.lower_pending_valid(owner,ticker,side,when,pending,{}):self.limit_orders.finish(key,when,'cancelled_lower_timeframe_entry_no_longer_valid');pending=None
				if ticker in book.positions and not alignment(side,row):
					self.blocked_exit_intents.pop(key,None)
					if pending and pending['exit_order'] and pending['event'].get('exit_reason')==EXIT_REASON:continue
					if pending:self.limit_orders.finish(key,when,'superseded_by_'+EXIT_REASON)
					if self.bt._close_position(book,dict(event,exit_reason=EXIT_REASON)):
						book.trade_events[-1]['exit_reason']=EXIT_REASON;self.sync(owner)
				continue
			price=self.bt._get_execution_price(quote,'buy' if side=='long' else 'sell')
			event.update(price=price,_decision_price=market,_lower_visit_id=state['visit_id'],entry_trigger='native_'+self.settings.lower_timeframe+'_band_visit')
			qty=self.lower_quantity(owner,ticker,price)
			if qty<=0:continue
			if not self.prepare_entry(owner,ticker,side,event):continue
			if self.limit_orders.submit(owner,event,side,qty):continue
			if self.bt._open_or_add_position(book,event,side,qty):self.sync(owner)
