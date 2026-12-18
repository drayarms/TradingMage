"""Live virtual strategy ledger plus separately reconciled Alpaca net inventory."""
import copy,json,logging,threading
from dataclasses import asdict
from datetime import datetime
import pandas as pd
from backtest_sessions import BacktestSessions
from timeframe_history import TimeframeHistory
from cross_strategy_indicators import fast_moving_average_reversed
from cross_entry_policy import attach_cross_turning_context
from range_strategy import attach_turning_point_gap_reference
from trend_strategy import prepare_strategy_frame
from trend_entry_guard import restore_live_cycle_ids
from range_trend_portfolio import RangeTrendPortfolio
from range_trend_netting import NetBroker

logger=logging.getLogger('tv-webhook')

def zone_identity(active,reconstructed,previous):
	if not active:return None
	# A reconstructed start after the last observed anchor proves a new zone,
	# even when both the saved and latest observations are active.
	if previous.get('active') and previous.get('id') and previous.get('completed_at'):
		if reconstructed is None or pd.Timestamp(reconstructed)<=pd.Timestamp(previous['completed_at']):return previous['id']
	return reconstructed

class RangeTrendLive:
	def __init__(self,bt,data_api,broker,redis,settings,options,base,enabled=False,tickers=()):
		self.bt,self.data_api,self.api,self.r,self.settings,self.options,self.base=bt,data_api,broker,redis,settings,options,base
		self.settings.range_zone_options=options
		self.enabled=enabled;self.prefix=None;self.tickers=set(tickers)
	def namespace(self):
		if self.prefix is None:self.prefix=('range_trend_4h:' if self.settings.working_timeframe=='4h' else 'range_trend_'+self.settings.working_timeframe+':')+str(self.api.get_account().id)+':'
		return self.prefix
	def process(self,event):
		if not self.enabled:return dict(status='live_orders_disabled')
		self.r.sadd(self.namespace()+'symbols',event['ticker'])
		return dict(status='symbol_registered_for_minute_evaluation')
	def reconcile_exits(self):
		if not self.enabled:return []
		prefix=self.namespace();lock=self.r.lock(prefix+'account_lock',timeout=120,blocking_timeout=0,thread_local=False)
		if not lock.acquire(blocking=False):return [dict(status='account_busy')]
		stop=threading.Event();lost=threading.Event()
		def renew():
			while not stop.wait(30):
				try:lock.extend(120,replace_ttl=True)
				except Exception:lost.set();return
		def check():
			if lost.is_set() or not lock.owned():raise RuntimeError('Account execution lock lost')
		thread=threading.Thread(target=renew,daemon=True);thread.start();results=[];self._evaluated_portfolios={}
		try:
			now=pd.Timestamp.now(tz='UTC')
			for ticker in self.tickers:self.r.sadd(prefix+'symbols',ticker)
			if not self.r.smembers(prefix+'symbols'):
				for ticker in self.bt._discover_tickers({self.settings.working_timeframe,self.settings.lower_timeframe}):self.r.sadd(prefix+'symbols',ticker)
			net=NetBroker(self.api,self.r,prefix,check)
			for symbol in sorted(self.r.smembers(prefix+'symbols')):
				ticker=symbol.decode() if isinstance(symbol,bytes) else symbol
				try:
					check();target=self.evaluate(ticker,now,check)
					if target is not None:results.append(dict(ticker=ticker,**net.reconcile(ticker,target,now)))
				except Exception:
					logger.exception('Range/trend evaluation or net reconciliation failed for %s',ticker)
					results.append(dict(ticker=ticker,status='reconciliation_error'))
			try:results.extend(self.process_account_catastrophe(now,check,net))
			except Exception:
				logger.exception('Account catastrophic P&L evaluation failed')
				results.append(dict(status='catastrophic_pnl_evaluation_error'))
			return results
		finally:
			stop.set();thread.join(timeout=2)
			if lock.owned():lock.release()
	def evaluate(self,ticker,now,check):
		from backtester import SimState,SimPosition
		prefix=self.namespace();key=prefix+'ledger:'+ticker;raw=self.r.get(key);saved=json.loads(raw) if raw else {}
		calendar=BacktestSessions.load(self.data_api,now,now)
		if not calendar.allows(now):return None
		# Refuse takeover of existing broker inventory or unrelated orders.
		netter=NetBroker(self.api,self.r,prefix,check)
		if not raw and (netter.position(ticker)!=0 or self.api.list_orders(status='open',symbols=[ticker])):return None
		minute=self.data_api.get_bars(ticker,self.bt.trade_records_instance._1min_time_frame,start=(now-pd.Timedelta(minutes=10)).isoformat(),end=now.isoformat(),adjustment='raw').df.copy()
		if isinstance(minute.index,pd.MultiIndex):minute.index=minute.index.get_level_values('timestamp')
		minute.index=pd.to_datetime(minute.index,utc=True);minute=minute.loc[minute.index+pd.Timedelta(minutes=1)<=now].sort_index()
		if minute.empty:return saved.get('net_target')
		completed=minute.index[-1]+pd.Timedelta(minutes=1)
		if now-completed>pd.Timedelta(seconds=90) or not calendar.same_session(minute.index[-1],now):return None
		if saved.get('evaluated_minute')==completed.isoformat():return saved['net_target']
		history=TimeframeHistory(self.data_api,self.settings,self.settings.working_timeframe)
		anchor_start=now-pd.Timedelta(days=1)
		if self.settings.range_turning_point_emergency_kill_switch:
			for owner in ('turning_point_range_long','turning_point_range_short'):
				position=saved.get('books',{}).get(owner,{}).get('position')
				if position and position.get('entry_time') and owner not in saved.get('turning_point_emergency_states',{}):anchor_start=min(anchor_start,pd.Timestamp(position['entry_time']))
		normal_position=saved.get('books',{}).get('range',{}).get('position')
		if normal_position and normal_position.get('entry_time') and not saved.get('normal_range_entry_anchor'):anchor_start=min(anchor_start,pd.Timestamp(normal_position['entry_time']))
		f=history.get_frame(ticker,anchor_start,now)
		if f.empty:return None
		points=fast_moving_average_reversed(f,self.settings.working_timeframe);f=attach_cross_turning_context(attach_turning_point_gap_reference(f,points),points)
		f=restore_live_cycle_ids(prepare_strategy_frame(f,points,self.options,self.settings),saved.get('trend_entry_guard',{}))
		# Preserve zone identity across rolling-history refreshes and process restarts.
		zones=saved.get('zone_state',{})
		for field in ('universal_peak','universal_trough'):
			active=bool(f.iloc[-1][field]);previous=zones.get(field,{})
			reconstructed=f.iloc[-1].get(field+'_zone_id') if active else None
			current_completed=pd.Timestamp(f.iloc[-1].completed_at).isoformat()
			identity=zone_identity(active,reconstructed,previous)
			zones[field]=dict(active=active,id=identity,completed_at=current_completed);f.loc[f.index[-1],field+'_zone_id']=identity
		quote=self.api.get_latest_quote(ticker);stamp=pd.Timestamp(quote.timestamp)
		if stamp.tzinfo is None or not 0<=(now-stamp).total_seconds()<=90:return None
		bid,ask=float(quote.bid_price),float(quote.ask_price)
		if not 0<bid<=ask:return None
		adapter=copy.copy(self.bt);adapter.recording_enabled=True;adapter.diagnostic_logging_enabled=False
		adapter._get_simulated_quote=lambda state,event:dict(market=float(minute.close.iloc[-1]),bid=bid,ask=ask,source_bar_time=minute.index[-1])
		s=SimState(last_price_by_ticker={ticker:float(minute.close.iloc[-1])});s.market_data=dict(close_1m={},volume_1m={},execution_sessions=calendar)
		p=RangeTrendPortfolio(adapter,self.settings,s,{ticker:f},self.base,turning_point_start=saved.get('turning_point_range_floor',f.iloc[-1].completed_at),trendy_cross_states={ticker:saved.get('trendy_cross_state')})
		# These are virtual ledger fills; only NetBroker submits real broker orders.
		p.limit_orders.submit=lambda *args,**kwargs:False
		if saved.get('books',{}).get('post_stretch_range',{}).get('position'):raise RuntimeError('Close or migrate legacy post-stretch live inventory before V7')
		for owner,data in saved.get('books',{}).items():
			if owner not in p.books:continue
			book=p.books[owner]
			if data.get('position'):
				fields=data['position']
				for name in ('entry_time','entry_signal_time','trailing_stop_source_time','last_trailing_bar_time','trailing_stop_expanded_at'):
					if fields.get(name):fields[name]=pd.Timestamp(fields[name]).to_pydatetime()
				book.positions[ticker]=SimPosition(**fields)
			book.realized_by_ticker[ticker]=data.get('realized',0.)
			if data.get('last_exit'):book.last_exit_time_by_ticker[ticker]=pd.Timestamp(data['last_exit']).to_pydatetime()
			if data.get('last_fill') and ticker in book.positions:p.last_heikin_ashi_entry[owner,ticker,book.positions[ticker].side]=(pd.Timestamp(data['last_fill']),book.positions[ticker])
		for owner in saved.get('outside_exit_armed',[]):
			members=('trend_long','trend_short') if owner=='trend' else (owner,)
			for member in members:
				if member not in {'range','range_zone_2','trend_long','trend_short'} or ticker not in p.books[member].positions:continue
				if owner=='trend' and not p.outside_range_condition(ticker,p.books[member].positions[ticker].side,now):continue
				p.outside_exit_armed[ticker,member]='triggered' if owner in saved.get('outside_exit_triggered',[]) else True
		for owner in saved.get('adverse_exit_armed',[]):
			if owner in p.books and ticker in p.books[owner].positions:p.adverse_exit_armed.add((owner,ticker))
		if saved.get('outside_forced_exit_candidate'):p.outside_forced_exit_candidates[ticker]=saved['outside_forced_exit_candidate']
		for side,state in saved.get('outside_range_attempts',{}).items():p.outside_range_attempts[ticker,side]=state
		if saved.get('outside_exception_position') and ticker in p.books['range'].positions:p.outside_exception_positions[ticker]=saved['outside_exception_position']
		for owner,state in saved.get('anchor_trend_states',{}).items():p.anchor_trend_states[owner,ticker]=state
		for owner,identities in saved.get('turning_point_range_consumed',{}).items():
			if owner in ('turning_point_range_long','turning_point_range_short'):p.turning_point_range_consumed[owner,ticker]=set(identities)
		if saved.get('turning_point_second_chances'):p.turning_point_second_chances[ticker]=saved['turning_point_second_chances']
		for owner,episode in saved.get('turning_point_entry_episodes',{}).items():
			if owner in ('turning_point_range_long','turning_point_range_short') and ticker in p.books[owner].positions:p.turning_point_entry_episodes[owner,ticker]=episode
		if saved.get('turning_point_latest_seen'):p.turning_point_latest_seen[ticker]=saved['turning_point_latest_seen']
		if saved.get('normal_range_visits'):p.normal_range_visits[ticker]=saved['normal_range_visits']
		if saved.get('normal_range_last_fills'):p.normal_range_last_fills[ticker]=saved['normal_range_last_fills']
		if saved.get('normal_range_entry_anchor'):p.normal_range_entry_anchors[ticker]=saved['normal_range_entry_anchor']
		if saved.get('normal_range_fma_cross_state'):p.normal_range_fma_cross_states[ticker]=saved['normal_range_fma_cross_state']
		for owner,state in saved.get('turning_point_emergency_states',{}).items():
			if owner in ('turning_point_range_long','turning_point_range_short') and ticker in p.books[owner].positions:p.turning_point_emergency_states[owner,ticker]=state
		for owner,state in saved.get('turning_point_cloud_states',{}).items():
			if owner in ('turning_point_range_long','turning_point_range_short') and ticker in p.books[owner].positions:p.turning_point_cloud_states[owner,ticker]=state
		if saved.get('turning_point_delay_snapshot'):p.turning_point_delay_snapshots[ticker]=saved['turning_point_delay_snapshot']
		if saved.get('normal_range_runtime'):p.normal_range_runtime[ticker]=saved['normal_range_runtime']
		if saved.get('range_z2_state'):p.range_z2_states[ticker]=saved['range_z2_state']
		if saved.get('range_zone_2_consumed'):p.range_zone_2_consumed[ticker]=saved['range_zone_2_consumed']
		for owner,state in saved.get('trend_entry_guard',{}).items():p.trend_entry_guard.states[owner,ticker]=state
		for name,identity in saved.get('last_trend_reversal',{}).items():p.last_trend_reversal[name,ticker]=identity
		for name,visit in saved.get('trend_band_visits',{}).items():
			if name in p.books and ticker in p.books[name].positions:p.trend_band_visits[name,ticker]=visit
		for side,stamp in saved.get('last_range_entry',{}).items():p.last_range_entry[ticker,side]=int(p.times[ticker].searchsorted(pd.Timestamp(stamp).value,side='right'))-1
		for owner,event in saved.get('blocked_exits',{}).items():
			if owner=='range' and not event.get('_catastrophic_pnl_exit') and event.get('exit_reason') not in {'range_opposite_band_approach','range_favorable_gradient_wickless_ha','range_adverse_full_three_gradient_fma_cross'}:continue
			if owner not in p.books:continue
			position=p.books[owner].positions.get(ticker)
			if position is not None:
				for name in ('received_dt','dt','sort_dt'):
					if event.get(name):event[name]=pd.Timestamp(event[name]).to_pydatetime()
				p.blocked_exit_intents[owner,ticker]=(event,position)
				if event.get('_catastrophic_pnl_exit'):p.catastrophic_exit_latches[owner,ticker]=(dict(event),position)
		from heikin_ashi_filter import load_hourly_runs
		lower_start=now-pd.Timedelta(days=7)
		snapshot=p.turning_point_delay_snapshots.get(ticker)
		if snapshot and snapshot.get('completed_at'):lower_start=min(lower_start,pd.Timestamp(snapshot['completed_at']))
		if any(p.cloud_exit_enabled(side) for side in ('long','short')):
			for owner in ('turning_point_range_long','turning_point_range_short'):
				position=p.books[owner].positions.get(ticker)
				if position is None or not p.cloud_exit_enabled(position.side):continue
				state=p.turning_point_cloud_states.get((owner,ticker))
				if position is not None:
					if state and state.get('cursor'):lower_start=min(lower_start,pd.Timestamp(state['cursor']))
					elif position.entry_time is not None:lower_start=min(lower_start,pd.Timestamp(position.entry_time))
		p.heikin_ashi_runs=load_hourly_runs(self.data_api,self.settings,[ticker],lower_start,now,{ticker:f})
		p.set_hourly_trends(p.heikin_ashi_runs,self.options)
		for owner,state in saved.get('lower_timeframe_states',{}).items():p.lower_states[owner,ticker]=state
		when=now.to_pydatetime();p.process_heikin_ashi_exits(ticker,when);p.process_zone_exits(ticker,when)
		p.process_exit_intents(when);p.process_range(ticker,when,False);p.process_trend(ticker,when,False);p.process_lower_timeframe(ticker,when,False)
		for family in p.entry_family_order():
			if family=='trend':p.process_trend(ticker,when,True)
			elif family=='range':p.process_range(ticker,when,True)
			else:p.process_lower_timeframe(ticker,when,True)
		p.record(when)
		if not hasattr(self,'_evaluated_portfolios'):self._evaluated_portfolios={}
		self._evaluated_portfolios[ticker]=(p,completed,saved,zones)
		return self.save_portfolio(ticker,p,completed,saved,zones,check)
	def save_portfolio(self,ticker,p,completed,saved,zones,check,writer=None,event_offset=0):
		prefix=self.namespace();key=prefix+'ledger:'+ticker;writer=writer if writer is not None else self.r
		books={}
		for owner,book in p.books.items():
			if owner=='cross':continue
			position=book.positions.get(ticker);last=p.last_heikin_ashi_entry.get((owner,ticker,position.side)) if position else None
			books[owner]=dict(position=asdict(position) if position else None,realized=book.realized_by_ticker.get(ticker,0.),last_exit=book.last_exit_time_by_ticker.get(ticker),last_fill=last[0] if last else None)
		payload=dict(normal_range_fma_cross_state=p.normal_range_fma_cross_states.get(ticker),normal_range_last_fills=p.normal_range_last_fills.get(ticker),normal_range_entry_anchor=p.normal_range_entry_anchors.get(ticker),trendy_cross_state=p.trendy_cross_states.get(ticker),normal_range_visits=p.normal_range_visits.get(ticker),turning_point_emergency_states={owner:state for (owner,t),state in p.turning_point_emergency_states.items() if t==ticker},turning_point_second_chances=p.turning_point_second_chances.get(ticker),turning_point_entry_episodes={owner:episode for (owner,t),episode in p.turning_point_entry_episodes.items() if t==ticker},turning_point_latest_seen=p.turning_point_latest_seen.get(ticker),turning_point_cloud_states={owner:state for (owner,t),state in p.turning_point_cloud_states.items() if t==ticker},turning_point_delay_snapshot=p.turning_point_delay_snapshots.get(ticker),normal_range_runtime=p.normal_range_runtime.get(ticker),turning_point_range_floor=p.turning_point_range_floors.get(ticker,saved.get('turning_point_range_floor')),turning_point_range_consumed={owner:sorted(identities) for (owner,t),identities in p.turning_point_range_consumed.items() if t==ticker},anchor_trend_states={owner:state for (owner,t),state in p.anchor_trend_states.items() if t==ticker},range_z2_state=p.range_z2_states.get(ticker),outside_forced_exit_candidate=p.outside_forced_exit_candidates.get(ticker),outside_range_attempts={side:state for (t,side),state in p.outside_range_attempts.items() if t==ticker},outside_exception_position=p.outside_exception_positions.get(ticker),adverse_exit_armed=[owner for owner,t in p.adverse_exit_armed if t==ticker],range_zone_2_consumed=p.range_zone_2_consumed.get(ticker),outside_exit_triggered=[owner for (t,owner),armed in p.outside_exit_armed.items() if t==ticker and armed=='triggered'],outside_exit_armed=[owner for (t,owner),armed in p.outside_exit_armed.items() if t==ticker and armed],lower_timeframe_states={owner:state for (owner,t),state in p.lower_states.items()},trend_entry_guard={owner:state for (owner,t),state in p.trend_entry_guard.states.items()},blocked_exits={owner:event for (owner,t),(event,position) in p.blocked_exit_intents.items()},books=books,net_target=p.net_positions.get(ticker,0.),evaluated_minute=completed.isoformat(),zone_state=zones,last_trend_reversal={owner:value for (owner,t),value in p.last_trend_reversal.items()},trend_band_visits={owner:value for (owner,t),value in p.trend_band_visits.items()},last_range_entry={side:p.rows[ticker][index]['completed_at'] for (t,side),index in p.last_range_entry.items() if 0<=index<len(p.rows[ticker])})
		check();writer.set(key,json.dumps(payload,default=lambda v:v.isoformat() if hasattr(v,'isoformat') else str(v),allow_nan=False))
		for event in p.aggregate.trade_events[event_offset:]:writer.xadd(prefix+'virtual_fills',{k:json.dumps(v,default=str) for k,v in event.items()})
		return payload['net_target']

	def process_account_catastrophe(self,now,check,net):
		from catastrophic_pnl import PnlMonitor,FLAG,working_completion_slot
		prefix=self.namespace();symbols={s.decode() if isinstance(s,bytes) else s for s in self.r.smembers(prefix+'symbols')}
		ports=getattr(self,'_evaluated_portfolios',{})
		# Held positions need synchronized fresh marks. A known flat ticker's
		# realized ledger is constant and does not require a fresh market bar.
		if not symbols or not ports:return []
		flat_values={}
		enabled=next(iter(ports.values()))[0].enabled if symbols-set(ports) else {}
		from catastrophic_pnl import group_for
		for ticker in symbols-set(ports):
			raw_ledger=self.r.get(prefix+'ledger:'+ticker)
			if not raw_ledger:return []
			ledger=json.loads(raw_ledger)
			for owner,book in ledger.get('books',{}).items():
				if not enabled.get(owner):continue
				if book.get('position'):return []
				group=group_for(owner);flat_values[group]=flat_values.get(group,0.)+book.get('realized',0.)
		completions={pd.Timestamp(v[1]) for v in ports.values()}
		if len(completions)!=1:return []
		completed=next(iter(completions));values=dict(flat_values)
		for portfolio,_,_,_ in ports.values():
			for group,value in portfolio.catastrophe_values().items():values[group]=values.get(group,0.)+value
		key=prefix+'catastrophic_pnl';raw=self.r.get(key);saved=json.loads(raw) if raw else {}
		from working_timeframes import pnl_ema_timeframe,pnl_live_ema_completion
		config=dict(retrigger_mode=getattr(self.settings,'catastrophic_pnl_retrigger_mode','while_below_threshold'),min_rise_ratio=self.settings.min_current_latest_rise_to_prev_latest_rise_ratio,working_timeframe=self.settings.working_timeframe,ema_timeframe=pnl_ema_timeframe(self.settings),ema_timeframe_selection=self.settings.ema_timefrmae_for_plotting_pnl_support_resitance,period=self.settings.catastrophic_pnl_ema_period,percent=self.settings.catastrophic_pnl_drop_percent)
		from working_timeframes import duration
		legacy_config=dict(working_timeframe=self.settings.working_timeframe,period=config['period'],percent=config['percent'])
		compatible=({k:v for k,v in (saved.get('config') or {}).items() if k not in ('min_rise_ratio','retrigger_mode')}=={k:v for k,v in config.items() if k not in ('min_rise_ratio','retrigger_mode')}) or (config['ema_timeframe_selection']=='working' and saved.get('config')==legacy_config)
		monitor=PnlMonitor(config['period'],config['percent'],saved.get('monitor') if compatible else None,working_interval=duration(config['ema_timeframe']),min_rise_ratio=config['min_rise_ratio'])
		sample=all(pnl_live_ema_completion(p,ticker,completed,self.settings) for ticker,(p,_,_,_) in ports.items())
		offsets={ticker:len(p.aggregate.trade_events) for ticker,(p,_,_,_) in ports.items()};changed=set()
		repeat_slot=working_completion_slot((p for p,_,_,_ in ports.values()),completed)
		mode=getattr(self.settings,'catastrophic_pnl_retrigger_mode','while_below_threshold')
		for group,value in values.items():
			event=monitor.observe(group,completed,value,sample,can_trigger=getattr(self.settings,FLAG,True),retrigger_mode=mode,repeat_slot=repeat_slot)
			if event:
				selected=[]
				for ticker,(p,_,_,_) in ports.items():
					items=p.select_catastrophic_positions(group,event,now)
					if items:changed.add(ticker);selected.extend(items)
				event['selected_positions']=selected
		monitor.observe('__combined__',completed,sum(values.values()),sample,can_trigger=False)
		pipe=self.r.pipeline(transaction=True);targets={}
		for ticker in changed:
			p,stamp,ledger,zones=ports[ticker];p.retry_catastrophic_exits(now);p.record(now.to_pydatetime())
			targets[ticker]=self.save_portfolio(ticker,p,stamp,ledger,zones,check,writer=pipe,event_offset=offsets[ticker])
		pipe.set(key,json.dumps(dict(config=config,monitor=monitor.snapshot(),last_events=monitor.events),allow_nan=False))
		check();pipe.execute()
		return [dict(ticker=ticker,catastrophic_pnl_exit=True,**net.reconcile(ticker,target,now)) for ticker,target in targets.items()]
