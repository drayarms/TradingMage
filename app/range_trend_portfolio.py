from catastrophic_pnl import CatastrophicPnlPolicy,PnlMonitor
from working_timeframes import duration,pnl_ema_timeframe
from normal_range_rules import NormalRangeRulesPolicy
from turning_point_trendy_conditions import annotate_trendy_conditions
"""Independent virtual inventory books, with family-level precedence."""
import pandas as pd
from strategy_portfolio import StrategyPortfolio
from range_trend_settings import STRATEGY_NAME
from trend_strategy import entry_reason,exit_reason,observe_band_visit
import math
from lower_timeframe_trend import LowerTimeframeTrendPolicy,PREFIX as LOWER_PREFIX,OWNERS as LOWER_OWNERS
from trend_entry_guard import PotentialUnprofitableTrendGuard
from range_outside_zone import annotate_outside_range_zones,outside_range_active,OUTSIDE_RANGE_FLAGS,OUTSIDE_CONTEXT_FIELDS,OUTSIDE_ZONE_FIELDS
from capital_exposure_report import NetAndLedgerExposureTracker,position_exposures

FORCED_TREND_EXIT_REASONS=frozenset({'range_lower_timeframe_bollinger_breach','range_zone_2_lower_timeframe_bollinger_breach','range_opposing_trend','range_opposing_1h_trend','trend_opposing_1h_trend','range_position_outside_range_zone','trend_position_outside_range_zone','lower_timeframe_alignment_broken','range_adverse_gradient_fma_cross','range_zone_2_adverse_gradient_fma_cross'})

from outside_range_entry_exception import OutsideRangeEntryException
from range_z2_portfolio import RangeZone2Policy

from turning_point_emergency import TurningPointEmergencyPolicy,annotate_inter_range_history
from turning_point_second_chance import TurningPointSecondChancePolicy
from turning_point_lower_filters import TurningPointLowerFilters
from turning_point_range import TurningPointRangePolicy,OWNERS as TURNING_OWNERS,turning_point_events,attach_turning_point_ha
from anchor_entry_guards import AnchorEntryGuards
from range_z2_second_chance import SecondChanceRangeZ2Policy
from anchor_trend_policy import AnchorTrendPolicy,attach_anchor_trend_streaks
from lower_range_filters import LowerRangeFilters
from lower_gradient_trends import LowerGradientTrendPolicy

class RangeTrendPortfolio(CatastrophicPnlPolicy,NormalRangeRulesPolicy,TurningPointEmergencyPolicy,TurningPointSecondChancePolicy,TurningPointLowerFilters,TurningPointRangePolicy,AnchorEntryGuards,SecondChanceRangeZ2Policy,AnchorTrendPolicy,LowerRangeFilters,LowerGradientTrendPolicy,RangeZone2Policy,OutsideRangeEntryException,LowerTimeframeTrendPolicy,StrategyPortfolio):
	def __init__(self,bt,settings,state,frames,base,turning_point_start=None,trendy_cross_states=None,prepared_context=None):
		from backtester import SimState
		from cross_strategy_indicators import fast_moving_average_reversed
		from range_z2_signals import annotate_range_z2
		frames=prepared_context.prepared_frames if prepared_context is not None else {ticker:annotate_trendy_conditions(annotate_inter_range_history(attach_turning_point_ha(frame)),(trendy_cross_states or {}).get(ticker)) for ticker,frame in frames.items()}
		self.trendy_cross_states={ticker:frame.attrs.get('tp_trendy_cross_state') for ticker,frame in frames.items()}
		self.catastrophic_monitor=PnlMonitor(settings.catastrophic_pnl_ema_period,settings.catastrophic_pnl_drop_percent,working_interval=duration(pnl_ema_timeframe(settings)),min_rise_ratio=settings.min_current_latest_rise_to_prev_latest_rise_ratio)
		self.catastrophic_group_history={}
		self.catastrophic_exit_latches={}
		self.normal_range_runtime={}
		self.normal_range_visits={}
		self.normal_range_last_fills={}
		self.normal_range_entry_anchors={}
		self.normal_range_fma_cross_states={}
		self.normal_range_observations={}
		self.turning_point_second_chances={}
		self.turning_point_entry_episodes={}
		self.turning_point_emergency_states={}
		self.turning_point_emergency_snapshots=[]
		self.turning_point_emergency_exit_events=[]
		self.turning_point_cloud_states={}
		self.turning_point_lower_indexes={}
		self.turning_point_delay_snapshots={}
		self.turning_point_latest_seen={}
		self.turning_point_start=turning_point_start;self.turning_point_range_floors={};self.turning_point_range_consumed={}
		self.turning_point_range_events=prepared_context.turning_point_range_events if prepared_context is not None else {ticker:turning_point_events(fast_moving_average_reversed(frame,settings.working_timeframe)) for ticker,frame in frames.items()}
		options=getattr(settings,'range_zone_options',None)
		frames=frames if prepared_context is not None else {ticker:attach_anchor_trend_streaks(annotate_range_z2(frame,fast_moving_average_reversed(frame,settings.working_timeframe),getattr(options,'universal_zone_min_bollinger_gap_expansion_multiple',1.5),settings)) for ticker,frame in frames.items()}
		self.prepared_frames=frames
		super().__init__(bt,settings,state,frames,base,prepared_context=prepared_context)
		self.range_z2_states={};self.anchor_trend_states={}
		self.hourly_outside_indexes={}
		self.outside_exit_armed={}
		self.adverse_exit_armed=set()
		self.range_zone_2_consumed={}
		self.outside_range_attempts={};self.outside_exception_positions={};self.outside_forced_exit_candidates={}
		self.four_hour_outside_indexes=prepared_context.four_hour_outside_indexes if prepared_context is not None else self.build_outside_indexes(frames)
		self.enabled['cross']=False
		for owner in ('trend_long','trend_short')+LOWER_OWNERS+TURNING_OWNERS:
			book=SimState();book.market_data=state.market_data;book.last_price_by_ticker=self.prices;book.execution_price_index=state.execution_price_index
			self.books[owner]=book;self.enabled[owner]=settings.range_turning_point_enabled if owner in TURNING_OWNERS else settings.lower_timeframe_based_trend_strategy_enabled if owner in LOWER_OWNERS else settings.trend_strategy_enabled;self.cursors[owner]=0
			book.exit_allowed=lambda event,owner=owner:self.exit_allowed(owner,event)
			book.on_position_closed=lambda ticker,when,owner=owner:self.position_closed(owner,ticker,when)
			book.on_entry_filled=lambda ticker,side,when,owner=owner:None if owner in TURNING_OWNERS else self.lower_filled(owner,ticker,when) if owner in LOWER_OWNERS else self.trend_filled(owner,ticker,when)
			book.defer_exit=lambda event,side,owner=owner:self.limit_orders.submit(owner,event,side,exit_order=True)
			book.defer_closed_exit=lambda event,owner=owner:self.limit_orders.defer_closed_exit(owner,event)
		self.lower_states={};self.lower_hourly_indexes={}
		self.hourly_trend_context={};self.hourly_trend_indexes={}
		self.last_trend_reversal={};self.trend_band_visits={}
		self.trend_entry_guard=PotentialUnprofitableTrendGuard();self.trend_entry_guard_events=[]
		self.exposure=NetAndLedgerExposureTracker(frames)
		self.aggregate.daily_max_exposure=self.exposure.daily_net
		self.strategy_reports={k:dict(enabled=v,overall_pnl_history=[]) for k,v in self.enabled.items() if k!='cross'}
		self.direction_reports={k:dict(overall_pnl_history=[]) for k in ('trend_long','trend_short','range_long','range_short','range_zone_2_long','range_zone_2_short')+LOWER_OWNERS+TURNING_OWNERS}
		self.realized_directions=dict.fromkeys(self.direction_reports,0.)
		from range_trend_orders import RangeTrendLimitOrders
		self.limit_orders=RangeTrendLimitOrders(self)
		if prepared_context is not None:
			from copy import deepcopy
			self.heikin_ashi_runs=prepared_context.heikin_ashi_runs
			for field in ('hourly_trend_context','hourly_trend_indexes','hourly_outside_indexes','lower_hourly_indexes'):
				setattr(self,field,dict(getattr(prepared_context,field)))
			self.turning_point_delay_snapshots=deepcopy(prepared_context.turning_point_delay_snapshots)
	@staticmethod
	def family(owner):return 'lower_timeframe_trend' if owner in LOWER_OWNERS else 'trend' if owner.startswith('trend_') else 'range'
	def active(self,owner):return owner!='cross' and (self.enabled[owner] or self.settings.disabled_strategy_virtual_positions_enabled)
	def direction(self,owner,side):return owner if owner.startswith('trend_') or owner in LOWER_OWNERS or owner in TURNING_OWNERS else owner+'_'+side
	def context(self,ticker,when):
		index,row=super().context(ticker,when)
		if row is None or 'range_red_upper_valid' not in row:return index,row
		from range_zone_definition import runtime_range_state
		previous_state=self.normal_range_runtime.get(ticker)
		if previous_state and previous_state.get('evaluated_at') and pd.Timestamp(when)<pd.Timestamp(previous_state['evaluated_at']):return index,row
		state=runtime_range_state(self.normal_range_runtime.get(ticker),row,self.rows[ticker][index-2] if index>=2 else None,self.prices.get(ticker),self.settings)
		state['evaluated_at']=pd.Timestamp(when).isoformat()
		self.normal_range_runtime[ticker]=state
		observations=self.normal_range_observations.setdefault(ticker,[])
		observation=dict(completed_at=pd.Timestamp(when).isoformat(),ranging_market=state['active'],bollinger_upper=row['bollinger_upper'] if row.get('bollinger_upper') is not None and math.isfinite(row['bollinger_upper']) else None,bollinger_lower=row['bollinger_lower'] if row.get('bollinger_lower') is not None and math.isfinite(row['bollinger_lower']) else None)
		if not observations or any(observations[-1].get(k)!=observation[k] for k in ('ranging_market','bollinger_upper','bollinger_lower')):
			if observations and observations[-1]['completed_at']==observation['completed_at']:observations[-1]=observation
			else:observations.append(observation)
		return index,dict(row,ranging_market=state['active'])
	def range_event(self,ticker,when):return dict(super().range_event(ticker,when),strategy_name=STRATEGY_NAME)
	def range_exposure(self,ticker,price,side=None):
		return sum(book.positions[ticker].num_shares*price for owner,book in self.books.items() if owner in {'range','range_zone_2'} and self.active(owner) and ticker in book.positions and (side is None or book.positions[ticker].side==side))
	def set_hourly_trends(self,runs,options=None):
		from hourly_trend_context import build_hourly_trends
		self.hourly_trend_context=build_hourly_trends(getattr(runs,'raw_frames',{}),self.settings,options)
		from turning_point_universal_filter import annotate_turning_point_universal_filter
		self.hourly_trend_context={t:annotate_turning_point_universal_filter(f,pd.DataFrame(self.rows[t]),self.settings) for t,f in self.hourly_trend_context.items()}
		self.restore_lower_delay_context()
		self.hourly_trend_indexes={t:(pd.DatetimeIndex(f.completed_at),f.lower_gradient_long_trend.to_numpy(dtype=bool),f.lower_gradient_short_trend.to_numpy(dtype=bool)) for t,f in self.hourly_trend_context.items() if not f.empty}
		self.hourly_outside_indexes=self.build_outside_indexes(self.hourly_trend_context)
		self.lower_hourly_indexes={t:(pd.DatetimeIndex(f.completed_at),f.reindex(columns=('slow_moving_average','lower_timeframe_aligned_span_a','lower_timeframe_aligned_span_b','bollinger_upper','bollinger_lower','atr')).to_dict('records')) for t,f in self.hourly_trend_context.items()}
	def build_outside_indexes(self,frames):
		result={}
		for ticker,frame in frames.items():
			annotated=annotate_outside_range_zones(frame,self.settings.exit_range_position_outside_range_zone_candles,self.settings.outside_range_zone_gradient_candles,self.settings.outside_range_zone_opposite_gradient_magnitude_ratio)
			result[ticker]=(pd.DatetimeIndex(annotated.completed_at),annotated.reindex(columns=OUTSIDE_CONTEXT_FIELDS+('fast_moving_average','atr')).to_dict('records'))
		return result
	def outside_range_condition(self,ticker,side,when):
		indexes=self.four_hour_outside_indexes
		cached=indexes.get(ticker)
		if cached is None:return False
		times,rows=cached;i=times.searchsorted(pd.Timestamp(when),side='right')-1
		if i<0:return False
		field=OUTSIDE_ZONE_FIELDS[0 if side=='long' else 1]
		if field in rows[i]:return bool(rows[i][field])
		return outside_range_active(side,rows,i,self.settings.exit_range_position_outside_range_zone_candles)
	def outside_range_entry_reason(self,owner,ticker,side,when):
		flags=OUTSIDE_RANGE_FLAGS.get(owner)
		if owner=='range' and flags and getattr(self.settings,flags[1]):
			row=self.outside_exit_context(ticker,when) or {}
			field=OUTSIDE_ZONE_FIELDS[0 if side=='long' else 1]
			if row.get(field+'_entry_blocked',False):return 'position_outside_range_zone'
		return 'position_outside_range_zone' if flags and getattr(self.settings,flags[1]) and self.outside_range_condition(ticker,side,when) else None
	def range_entry_opposing_1h_trend(self,owner,ticker,side,when):
		if owner not in {'range','range_zone_2'}:return False
		flag='block_range_zone_2_entries_on_opposing_lower_timeframe_trend' if owner=='range_zone_2' else 'block_range_entries_on_opposing_lower_timeframe_trend'
		if not getattr(self.settings,flag):return False
		return self.opposing_1h_trend(ticker,side,when)
	def trend_entry_opposing_1h_trend(self,owner,ticker,side,when):
		return False
	def opposing_1h_trend(self,ticker,side,when):
		cached=self.hourly_trend_indexes.get(ticker)
		if cached is not None:
			times,longs,shorts=cached;i=times.searchsorted(pd.Timestamp(when),side='right')-1
			return i>=0 and bool((shorts if side=='long' else longs)[i])
		frame=self.hourly_trend_context.get(ticker)
		if frame is None or frame.empty:return False
		i=pd.DatetimeIndex(frame.completed_at).searchsorted(pd.Timestamp(when),side='right')-1
		return i>=0 and bool(frame.iloc[i]['lower_gradient_'+('short' if side=='long' else 'long')+'_trend'])
	def range_opposing_trend(self,owner,ticker,side,when):
		if owner not in {'range','range_zone_2'}:return False
		_,row=self.context(ticker,when)
		return row is not None and bool(row.get('strong_'+('short' if side=='long' else 'long')+'_trend',False))
	def range_entry_opposing_trend(self,owner,ticker,side,when):
		flag='block_range_zone_2_entries_on_opposing_trend_filter_enabled' if owner=='range_zone_2' else 'block_range_entries_on_opposing_trend_filter_enabled'
		return getattr(self.settings,flag) and self.range_opposing_trend(owner,ticker,side,when)
	def entry_zone_reason(self,side,ticker,when,owner='range'):
		if owner=='range' and self.settings.do_not_enter_range_after_only_opposing_heikin_ashi_since_last_open_entry:
			previous=self.last_heikin_ashi_entry.get((owner,ticker,side))
			if previous and self.books[owner].positions.get(ticker) is previous[1]:
				from range_zone_2_policy import only_opposing
				cached=self.four_hour_outside_indexes.get(ticker)
				if cached:
					times,rows=cached; a=times.searchsorted(previous[0],side='right'); b=times.searchsorted(pd.Timestamp(when),side='right')
					if only_opposing(side,rows[a:b]):return 'only_opposing_anchor_ha_since_last_open_entry'
		if owner in LOWER_OWNERS:return None
		if reason:=self.outside_range_entry_reason(owner,ticker,side,when):return reason
		if owner.startswith('trend_'):return 'trend_opposing_1h_trend' if self.trend_entry_opposing_1h_trend(owner,ticker,side,when) else None
		if self.range_entry_opposing_trend(owner,ticker,side,when):return 'range_opposing_trend'
		if self.range_entry_opposing_1h_trend(owner,ticker,side,when):return 'range_opposing_1h_trend'
		return super().entry_zone_reason(side,ticker,when,owner)
	def exit_allowed(self,owner,event):
		if getattr(self,'catastrophic_exit_latches',None) and self.catastrophe_exit_allowed(owner,event):return True
		if owner in TURNING_OWNERS:return self.turning_point_exit_allowed(owner,event)
		if owner=='range':
			if not self.settings.block_range_exit_on_favorable_trend:return True
			key=(owner,event['ticker']);position=self.books[owner].positions.get(event['ticker'])
			if position is None:return True
			context=self.outside_exit_context(event['ticker'],event['received_dt'])
			color=(context or {}).get('outside_range_ha_color')
			# Missing completed HA context cannot establish that the streak ended.
			if color in (-1,0,1) and color!=(1 if position.side=='long' else -1):return True
			existing=self.blocked_exit_intents.get(key)
			if existing is None or existing[1] is not position:
				clean={k:v for k,v in event.items() if k not in {'_limit_fill','_execution_fill_price'}}
				self.blocked_exit_intents[key]=(clean,position)
			pending=self.limit_orders.pending.get(key)
			if pending and pending['exit_order']:self.limit_orders.finish(key,event['received_dt'],'blocked_by_favorable_4h_ha')
			self.limit_orders.closed_exit_intents.pop(key,None)
			return False
		if owner=='range_zone_2':return self.range_z2_exit_allowed(event)
		if owner in {'trend_long','trend_short'}:return self.favorable_anchor_exit_allowed(owner,event,'block_trend_exit_on_favorable_trend')
		if event.get('exit_reason') in FORCED_TREND_EXIT_REASONS:return True
		key=(owner,event['ticker']);pending=self.limit_orders.pending.get(key);closed=self.limit_orders.closed_exit_intents.get(key)
		# Preserve a forced exit's reason and intent until it can execute.
		if (pending and pending['exit_order'] and pending['event'].get('exit_reason') in FORCED_TREND_EXIT_REASONS) or (closed and closed[0].get('exit_reason') in FORCED_TREND_EXIT_REASONS):return False
		if owner.startswith('trend_') or owner in LOWER_OWNERS or event.get('exit_reason','').startswith('replaced_by_qualifying_'):return True
		return super().exit_allowed(owner,event)
	def process_opposing_1h_trend_exits(self,ticker,when):
		flags={'range':'force_range_exits_on_opposing_lower_timeframe_trend','range_zone_2':'force_range_zone_2_exits_on_opposing_lower_timeframe_trend'}
		for owner,flag in flags.items():
			if owner=='range':continue
			book=self.books[owner];key=(owner,ticker);position=book.positions.get(ticker)
			if not self.active(owner) or position is None or not getattr(self.settings,flag) or not self.opposing_1h_trend(ticker,position.side,when):continue
			self.blocked_exit_intents.pop(key,None)
			pending=self.limit_orders.pending.get(key);closed=self.limit_orders.closed_exit_intents.get(key)
			if pending and pending['exit_order'] and pending['event'].get('exit_reason') in FORCED_TREND_EXIT_REASONS:continue
			if closed and closed[0].get('exit_reason') in FORCED_TREND_EXIT_REASONS:continue
			reason='trend_opposing_1h_trend' if owner.startswith('trend_') else 'range_opposing_1h_trend'
			if pending:self.limit_orders.finish(key,when,'superseded_by_'+reason)
			self.limit_orders.closed_exit_intents.pop(key,None)
			event=dict(self.range_event(ticker,when),exit_reason=reason)
			if self.bt._close_position(book,event):
				book.trade_events[-1]['exit_reason']=reason;self.sync(owner)
	def process_range_opposing_trend_exits(self,ticker,when):
		for owner in ('range','range_zone_2'):
			if not self.active(owner):continue
			book=self.books[owner];key=(owner,ticker);position=book.positions.get(ticker)
			pending=self.limit_orders.pending.get(key)
			if pending and not pending['exit_order'] and self.range_entry_opposing_trend(owner,ticker,pending['side'],when):
				self.limit_orders.finish(key,when,'cancelled_range_opposing_trend');pending=None
			if pending and not pending['exit_order'] and self.range_entry_opposing_1h_trend(owner,ticker,pending['side'],when):
				self.limit_orders.finish(key,when,'cancelled_range_opposing_1h_trend');pending=None
			flag='force_range_zone_2_exits_on_opposing_trend_filter_enabled' if owner=='range_zone_2' else 'force_range_exits_on_opposing_trend_filter_enabled'
			if owner=='range' or position is None or not getattr(self.settings,flag) or not self.range_opposing_trend(owner,ticker,position.side,when):continue
			self.blocked_exit_intents.pop(key,None)
			if pending and pending['exit_order']:
				if pending['event'].get('exit_reason')=='range_opposing_trend':continue
				self.limit_orders.finish(key,when,'superseded_by_range_opposing_trend')
			self.limit_orders.closed_exit_intents.pop(key,None)
			event=dict(self.range_event(ticker,when),exit_reason='range_opposing_trend')
			if self.bt._close_position(book,event):
				book.trade_events[-1]['exit_reason']='range_opposing_trend';self.sync(owner)
	def outside_exit_context(self,ticker,when):
		"""Use completed 4h FMA and ATR independently of outside-zone detection."""
		indexes=self.four_hour_outside_indexes
		cached=indexes.get(ticker)
		if cached is None:return None
		times,rows=cached
		i=times.searchsorted(pd.Timestamp(when),side='right')-1
		return rows[i] if i>=0 else None
	def outside_exit_owners(self,owner):
		return ('trend_long','trend_short') if owner=='trend' else (owner,)
	def position_closed(self,owner,ticker,when):
		getattr(self,'catastrophic_exit_latches',{}).pop((owner,ticker),None)
		if owner in TURNING_OWNERS:
			self.record_turning_point_exit_fill(owner,ticker,when)
			self.turning_point_cloud_states.pop((owner,ticker),None)
			self.turning_point_emergency_states.pop((owner,ticker),None)
		super().position_closed(owner,ticker,when)
		self.adverse_exit_armed.discard((owner,ticker))
		if owner=='range':
			self.outside_exception_positions.pop(ticker,None)
			self.normal_range_entry_anchors.pop(ticker,None)
			self.normal_range_fma_cross_states.pop(ticker,None)
		self.trend_band_visits.pop((owner,ticker),None)
		if owner in LOWER_OWNERS:
			state=self.lower_state(owner,ticker);state['first_price']=None;state['first_atr']=None
		# Trend directions own distinct intents, so one side cannot liquidate
		# the other side's independent book or a later re-opened position.
		self.outside_exit_armed.pop((ticker,owner),None)
	def process_outside_range_exits(self,ticker,when):
		# Normal ranges and trends request exits on detection; Zone 2 keeps
		# its FMA approach. Owner-specific HA blockers can defer execution.
		# Arm every class before evaluating any member, independent of book order.
		for owner,flags in OUTSIDE_RANGE_FLAGS.items():
			if owner=='range':continue
			position=self.books[owner].positions.get(ticker)
			if self.active(owner) and position is not None and getattr(self.settings,flags[0]) and self.outside_range_condition(ticker,position.side,when):
				self.outside_exit_armed.setdefault((ticker,owner),True)
		for owner,flags in OUTSIDE_RANGE_FLAGS.items():
			if owner=='range':continue
			if not self.active(owner):continue
			book=self.books[owner];key=(owner,ticker);position=book.positions.get(ticker)
			pending=self.limit_orders.pending.get(key)
			if pending and not pending['exit_order'] and self.outside_range_entry_reason(owner,ticker,pending['side'],when):
				self.limit_orders.finish(key,when,'cancelled_position_outside_range_zone');pending=None
			if position is None or not getattr(self.settings,flags[0]):continue
			class_key=(ticker,owner)
			if not self.outside_exit_armed.get(class_key):continue
			if owner in {'trend_long','trend_short'}:
				reason='trend_position_outside_range_zone'
				closed=self.limit_orders.closed_exit_intents.get(key)
				if pending and pending['exit_order'] and pending['event'].get('exit_reason')==reason:continue
				if closed and closed[0].get('exit_reason')==reason:continue
				if pending:self.limit_orders.finish(key,when,'superseded_by_'+reason)
				self.limit_orders.closed_exit_intents.pop(key,None)
				event=dict(self.range_event(ticker,when),exit_reason=reason)
				if self.bt._close_position(book,event):
					if book.trade_events:book.trade_events[-1]['exit_reason']=reason
					self.sync(owner)
				continue
			context=self.outside_exit_context(ticker,when)
			if context is None:continue
			try:
				event=self.range_event(ticker,when)
				price=float(self.bt._get_simulated_quote(book,event)['market'])
			except (ValueError,KeyError,TypeError):continue
			from range_zone_2_policy import outside_trigger, ha_releases
			if not outside_trigger('approaching_fma',position.side,price,context,self.settings.fast_ma_proximity_atr_multiple):continue
			self.blocked_exit_intents.pop(key,None)
			closed=self.limit_orders.closed_exit_intents.get(key)
			if pending and pending['exit_order'] and pending['event'].get('exit_reason') in FORCED_TREND_EXIT_REASONS:continue
			if closed and closed[0].get('exit_reason') in FORCED_TREND_EXIT_REASONS:continue
			reason='trend_position_outside_range_zone' if owner.startswith('trend_') else 'range_position_outside_range_zone'
			if pending:self.limit_orders.finish(key,when,'superseded_by_'+reason)
			self.limit_orders.closed_exit_intents.pop(key,None)
			event['exit_reason']=reason
			if self.bt._close_position(book,event):
				book.trade_events[-1]['exit_reason']=reason;self.sync(owner)
	def process_heikin_ashi_exits(self,ticker,when):
		self.process_outside_range_exits(ticker,when)
		# Legacy 1h filters apply only to the two range books.
		from heikin_ashi_filter import EXIT_REASON
		from golden_cross_dip_recovery import HEIKIN_ASHI_FILTER_FLAGS
		for owner in ('range_zone_2',):
			book=self.books[owner];position=book.positions.get(ticker)
			if not self.active(owner) or position is None or not getattr(self.settings,HEIKIN_ASHI_FILTER_FLAGS[owner]['exit']):continue
			if self.heikin_ashi_runs.blocks(ticker,position.side,when):
				if self.bt._close_position(book,dict(self.range_event(ticker,when),exit_reason=EXIT_REASON)):self.sync(owner)
	def process_zone_exits(self,ticker,when,record_zone=False):
		self.process_lower_bollinger_exits(ticker,when)
		self.process_range_opposing_trend_exits(ticker,when)
		self.process_opposing_1h_trend_exits(ticker,when)
		# Legacy transition exits do not apply to these strategy books.
		trend_positions={o:b.positions for o,b in self.books.items() if self.family(o) in {'trend','lower_timeframe_trend'} or o in {'range','range_zone_2'} or o in TURNING_OWNERS}
		try:
			for o in trend_positions:self.books[o].positions={}
			super().process_zone_exits(ticker,when,record_zone)
		finally:
			for o,positions in trend_positions.items():self.books[o].positions=positions
	def entry_precedence_available(self,owner,ticker):
		if self.settings.entry_strategy_precedence in {'none',self.family(owner)}:return True
		return not any(ticker in b.positions or (o,ticker) in self.limit_orders.pending and not self.limit_orders.pending[o,ticker]['exit_order'] for o,b in self.books.items() if self.active(o) and self.family(o)==self.settings.entry_strategy_precedence and self.enabled[o]==self.enabled[owner])
	def apply_trend_entry_guard(self,owner,ticker,event,row,reversal):
		price=event.get('_execution_fill_price',event.get('price'))
		result=self.trend_entry_guard.evaluate(owner,ticker,row,price,reversal,self.settings)
		if result['new_attempt']:
			state=result['state'];self.trend_entry_guard_events.append(dict(time=pd.Timestamp(event['received_dt']).isoformat(),ticker=ticker,strategy_direction=owner,cycle_id=state['cycle_id'],reversal_id=reversal,entry_price=price,reference_price=state['reference_price'],atr=row.get('atr'),atr_multiple=self.settings.potential_unprofitable_trend_entry_atr_multiple,attempt_count=state['attempt_count'],blocked=result['block'],liquidation_requested=result['liquidate']))
		if result['liquidate']:
			book=self.books[owner]
			if ticker in book.positions:
				# An entry limit is not an exit limit; obtain an independent exit quote.
				clean={k:v for k,v in event.items() if k not in {'_limit_fill','_execution_fill_price'}}
				if self.bt._close_position(book,dict(clean,exit_reason='potential_unprofitable_trend_entry')):
					book.trade_events[-1]['exit_reason']='potential_unprofitable_trend_entry';self.sync(owner)
		return not result['block']
	def precedence_allowed(self,owner,ticker,event):
		preferred=self.settings.entry_strategy_precedence;family=self.family(owner)
		if preferred=='none':return True
		others=[(o,b) for o,b in self.books.items() if self.active(o) and self.family(o)!=family and self.enabled[o]==self.enabled[owner]]
		if family!=preferred:return not any(ticker in b.positions or (o,ticker) in self.limit_orders.pending and not self.limit_orders.pending[o,ticker]['exit_order'] for o,b in others if self.family(o)==preferred)
		for other,book in others:
			pending=self.limit_orders.pending.get((other,ticker))
			if pending and not pending['exit_order']:self.limit_orders.finish((other,ticker),event['received_dt'],'cancelled_by_preferred_entry')
			if ticker in book.positions:
				clean={k:v for k,v in event.items() if k not in {'_limit_fill','_execution_fill_price'}}
				if event.get('_limit_fill'):
					self.bt._close_position(book,dict(clean,exit_reason='replaced_by_qualifying_'+family+'_entry'))
					self.sync(other)
					return False # Reconsider the preferred entry after the independent exit fills.
				if not self.bt._close_position(book,dict(clean,exit_reason='replaced_by_qualifying_'+family+'_entry')):return False
				book.trade_events[-1]['exit_reason']='replaced_by_qualifying_'+family+'_entry'
				self.sync(other)
		return True
	def prepare_entry(self,owner,ticker,side,event):
		if getattr(self,'catastrophic_exit_latches',None) and self.catastrophe_latched(owner,ticker):return False
		if not self.active(owner) or not self.bt._execution_session_allowed(self.books[owner],event['received_dt']):return False
		if (owner,ticker) in self.limit_orders.pending and not event.get('_limit_fill'):return False
		if owner in TURNING_OWNERS:return self.prepare_turning_point_range_entry(owner,ticker,side,event)
		if owner=='range':return self.prepare_normal_range_entry(ticker,side,event)
		if self.books[owner].last_exit_time_by_ticker.get(ticker)==event['received_dt'] and not (owner=='range_zone_2' and (event.get('_range_z2_second_chance') or event.get('_range_z2_opposite'))):return False
		own=self.books[owner].positions.get(ticker)
		if own and own.side!=side:return False
		if self.anchor_entry_block_reason(owner,ticker,side,event):return False
		if self.lower_streak_entry_blocked(owner,ticker,side,event['received_dt']):return False
		if owner=='range_zone_2':return self.prepare_range_z2_entry(ticker,side,event)
		if owner in LOWER_OWNERS:return self.lower_entry_allowed(owner,ticker,side,event) and self.precedence_allowed(owner,ticker,event)
		if owner!='range' and self.outside_range_entry_reason(owner,ticker,side,event['received_dt']):return False
		if self.trend_entry_opposing_1h_trend(owner,ticker,side,event['received_dt']):return False
		if owner.startswith('trend_'):
			self._trend_evaluation_time=event['received_dt']
			price=event.get('_decision_price',event.get('_execution_fill_price',event.get('price')))
			if self.trend_exit_reason(owner,ticker,price,None):return False
			decision=self.anchor_trend_decision(owner,ticker,event['received_dt'],price)
			if not decision or decision[1]!=event.get('_trend_reversal_id'):return False
			if not self.entry_precedence_available(owner,ticker):return False
		return self.precedence_allowed(owner,ticker,event)
	def process_range(self,ticker,when,entries=False):
		self.process_turning_point_range(ticker,when,entries)
		self.process_range_zone_2(ticker,when,entries)
		self.process_normal_range(ticker,when,entries)

	def process_adverse_exit(self,owner,ticker,when):
		from range_zone_2_policy import adverse_trigger,ha_releases
		flag='exit_range_on_adverse_gradient_fma_cross' if owner=='range' else 'exit_range_zone_2_on_adverse_gradient_fma_cross'
		book=self.books[owner];position=book.positions.get(ticker);key=(owner,ticker)
		if position is None or not getattr(self.settings,flag):return False
		_,row=self.context(ticker,when);ha=self.outside_exit_context(ticker,when)
		if row is None or (owner!='range' and ha is None):return False
		event=self.range_event(ticker,when)
		try:price=float(self.bt._get_simulated_quote(book,event)['market'])
		except (ValueError,KeyError,TypeError):return False
		if adverse_trigger(position.side,price,row):self.adverse_exit_armed.add(key)
		if owner=='range':
			if not adverse_trigger(position.side,price,row):return False
		elif key not in self.adverse_exit_armed or not ha_releases(position.side,ha):return False
		reason=owner+'_adverse_gradient_fma_cross'
		pending=self.limit_orders.pending.get(key)
		if pending and pending['exit_order']:return True
		if pending:self.limit_orders.finish(key,when,'superseded_by_'+reason)
		self.blocked_exit_intents.pop(key,None)
		if self.bt._close_position(book,dict(event,exit_reason=reason)):
			if book.trade_events:book.trade_events[-1]['exit_reason']=reason
			self.sync(owner)
		return True


	def claim_entry(self,owner,ticker,side,event):pass # Independent books may fill on the same minute.
	def sync(self,owner):
		book=self.books[owner]
		for event in book.trade_events[self.cursors[owner]:]:
			position_side=event.get('position_side') or ('long' if event.get('side') in {'long','sell'} else 'short')
			if owner=='range' and event.get('event_type')=='close' and event.get('exit_reason')=='range_position_outside_range_zone':self.record_outside_forced_fill(event['ticker'],position_side,event)
			if owner=='range_zone_2' and event.get('event_type')=='close':self.record_range_z2_exit_fill(event['ticker'],position_side,event)
			event.update(strategy_type='turning_point_range' if owner in TURNING_OWNERS else 'lower_timeframe_trend' if owner in LOWER_OWNERS else 'trend' if owner.startswith('trend_') else owner,position_side=position_side,is_virtual=not self.enabled[owner],strategy_direction=self.direction(owner,position_side))
			if self.enabled[owner]:
				self.aggregate.trade_events.append(event)
				if event.get('event_type')=='close':self.realized_directions[event['strategy_direction']]+=float(event.get('realized_delta') or 0.)
			else:self.virtual_trade_events.append(event)
		self.cursors[owner]=len(book.trade_events)
	def open_positions(self,virtual=False):
		return [dict(row,strategy_type='turning_point_range' if row['strategy_type'] in TURNING_OWNERS else 'lower_timeframe_trend' if row['strategy_type'] in LOWER_OWNERS else 'trend' if row['strategy_type'].startswith('trend_') else row['strategy_type']) for row in super().open_positions(virtual)]
	def track_exposure(self,when):
		snapshot=position_exposures(self.books,self.enabled,self.prices)
		when=pd.Timestamp(when).to_pydatetime().astimezone(self.bt.tvw_helpers.eastern_tz)
		self.exposure.update(when,snapshot)
		self.net_positions=snapshot['net_positions']
		return snapshot
	def record(self,when):
		snapshot=self.track_exposure(when);timestamp=when.isoformat();self.aggregate.realized_by_ticker={}
		unrealized_by_ticker={}
		for owner,book in self.books.items():
			if not self.enabled[owner]:continue
			realized=sum(book.realized_by_ticker.values());unrealized=exposure=0.
			for ticker,value in book.realized_by_ticker.items():self.aggregate.realized_by_ticker[ticker]=self.aggregate.realized_by_ticker.get(ticker,0.)+value
			for ticker,p in book.positions.items():
				price=self.prices.get(ticker,p.avg_price_per_share);value=(price-p.avg_price_per_share)*p.num_shares*(1 if p.side=='long' else -1)
				unrealized+=value;exposure+=price*p.num_shares;unrealized_by_ticker[ticker]=unrealized_by_ticker.get(ticker,0.)+value
			report=self.strategy_reports[owner];report.update(realized_pnl=realized,unrealized_pnl=unrealized,total_pnl=realized+unrealized)
			report['overall_pnl_history'].append(dict(time=timestamp,overall_total_pnl=realized+unrealized,gross_open_exposure=exposure))
		for direction,report in self.direction_reports.items():
			unrealized=exposure=0.
			for owner,book in self.books.items():
				if not self.enabled[owner]:continue
				for ticker,p in book.positions.items():
					if self.direction(owner,p.side)==direction:
						price=self.prices.get(ticker,p.avg_price_per_share);unrealized+=(price-p.avg_price_per_share)*p.num_shares*(1 if p.side=='long' else -1);exposure+=price*p.num_shares
			realized=self.realized_directions[direction];report.update(realized_pnl=realized,unrealized_pnl=unrealized,total_pnl=realized+unrealized)
			report['overall_pnl_history'].append(dict(time=timestamp,overall_total_pnl=realized+unrealized,gross_open_exposure=exposure))
		for ticker in set(self.prices)|set(self.aggregate.realized_by_ticker):
			r=self.aggregate.realized_by_ticker.get(ticker,0.);u=unrealized_by_ticker.get(ticker,0.)
			self.aggregate.ticker_pnl_history.setdefault(ticker,[]).append(dict(time=timestamp,ticker=ticker,realized_pnl=r,unrealized_pnl=u,total_pnl=r+u))
		self.record_catastrophic_pnl(when)
		self.aggregate.overall_pnl_history.append(dict(time=timestamp,overall_total_pnl=sum(self.aggregate.realized_by_ticker.values())+sum(unrealized_by_ticker.values()),gross_open_exposure=snapshot['gross_open_exposure'],virtual_ledger_open_exposure=snapshot['gross_open_exposure'],net_open_exposure=snapshot['net_open_exposure'],capital_open_exposure=snapshot['net_open_exposure'],net_long_open_exposure=snapshot['net_long_open_exposure'],net_short_open_exposure=snapshot['net_short_open_exposure']))
