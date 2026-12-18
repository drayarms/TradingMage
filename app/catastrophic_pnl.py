"""Causal working-period P&L extrema and strategy-level liquidation selection."""
import math
import pandas as pd
from three_gradient_rules import three_gradient_kind

LEVEL_BASIS='raw_pnl_extrema_v1'
FLAG='exit_all_bad_positions_on_catastrophic_pnl_drop'
FORCE='_catastrophic_pnl_exit'
REASON='catastrophic_strategy_pnl_drop'

def group_for(owner):
    if owner.startswith('turning_point_range_'):return 'range_turning_point'
    if owner.startswith('lower_timeframe_trend_'):return 'lower_timeframe_trend'
    if owner.startswith('trend_'):return 'trend'
    return owner

def finite(x):return x is not None and math.isfinite(x)
def position_pnl(position,price):return (price-position.avg_price_per_share)*position.num_shares*(1 if position.side=='long' else -1)

def is_bad(position,price,row,settings):
    if not finite(price) or price<=0:return False
    if settings.bad_positions=='losing_positions':return position_pnl(position,price)<0
    if not row:return False
    long=position.side=='long'
    shape='range_z2_top_wickless_red' if long else 'range_z2_bottom_wickless_green'
    zone='outside_bearish_range_zone' if long else 'outside_bullish_range_zone'
    gradients=[row.get('range_z2_'+k+'_gradient') for k in ('upper','lower','fast')]
    kind=three_gradient_kind(*gradients,settings.min_gradient_multiplier_to_establish_full_3_gradient_trend) if row.get('range_z2_gradient_reference_valid') else None
    return bool(row.get(shape,False) or row.get(zone,False) or kind==('negative_full' if long else 'positive_full'))

def working_completion_slot(portfolios,when):
    """Latest known native working candle; never use phantom EMA slots."""
    stamp=pd.Timestamp(when).value;latest=None
    for portfolio in portfolios:
        for times in getattr(portfolio,'times',{}).values():
            i=int(times.searchsorted(stamp,side='right'))-1
            if i>=0:
                value=int(times[i])
                if latest is None or value>latest:latest=value
    return pd.Timestamp(latest,tz='UTC').isoformat() if latest is not None else None

class PnlMonitor:
    def __init__(self,period=12,percent=25,snapshot=None,working_interval=None,min_rise_ratio=.5):
        self.period=period;self.percent=percent;self.min_rise_ratio=min_rise_ratio
        self.interval=pd.Timedelta(working_interval) if working_interval is not None else None
        if snapshot and snapshot.get('level_basis')!=LEVEL_BASIS:snapshot=None
        self.states=(snapshot or {}).get('states',{});self.history=(snapshot or {}).get('history',{});self.levels=(snapshot or {}).get('levels',{});self.events=[]
        # Raw level history is enough to recover the preceding valid rise from
        # older snapshots without resetting the EMA or its confirmation times.
        for group,state in self.states.items():
            if 'last_completed_rise' not in state:
                support=None;rises=[]
                for level in self.levels.get(group,[]):
                    if level['kind']=='support':support=level
                    elif support and level['value']>support['value']:rises.append(level['value']-support['value'])
                if rises:state['last_completed_rise']=rises[-1]
                if state.get('latest_rise') and 'previous_latest_rise' not in state:state['previous_latest_rise']=rises[-2] if len(rises)>1 else None
            if state.get('latest_rise') and state.get('rise_support'):self._rise_budget(state)

    def _rise_budget(self,state):
        current=state['latest_rise'];previous=state.get('previous_latest_rise')
        ratio=current/previous if finite(previous) and previous>0 else None
        use_previous=ratio is not None and ratio<self.min_rise_ratio
        budget=previous if use_previous else current
        state.update(current_to_previous_rise_ratio=ratio,used_previous_latest_rise=use_previous,allowable_drop_rise=budget,threshold=state['rise_support']['value']-self.percent/100*budget)

    def snapshot(self):return dict(level_basis=LEVEL_BASIS,states=self.states,history=self.history,levels=self.levels)
    def _track_raw(self,group,when,value,available_at,phantom=False):
        s=self.states[group]
        point=dict(value=float(value),time=pd.Timestamp(when).isoformat(),available_at=pd.Timestamp(available_at).isoformat(),is_phantom=bool(phantom))
        for key,high in (('raw_interval_high',True),('raw_interval_low',False),('raw_high_since_support',True),('raw_low_since_resistance',False)):
            old=s.get(key)
            if old is None or (value>old['value'] if high else value<old['value']):s[key]=dict(point)
        return point

    def _sample(self,group,when,value,available_at,phantom=False):
        s=self.states[group];stamp=pd.Timestamp(when).isoformat();available=pd.Timestamp(available_at).isoformat()
        if s.get('sample_at') and pd.Timestamp(when)<=pd.Timestamp(s['sample_at']):return
        point=self._track_raw(group,when,value,available_at,phantom)
        previous=s.get('ema');old_at=s.get('sample_at')
        ema=float(value) if previous is None else previous+2/(self.period+1)*(value-previous)
        if previous is not None:
            direction=1 if ema>previous else -1 if ema<previous else 0;old=s.get('direction',0)
            if direction and old and direction!=old:
                kind='support' if direction>0 else 'resistance'
                opposite=s.get('resistance' if kind=='support' else 'support')
                extreme=s.get('raw_low_since_resistance' if kind=='support' else 'raw_high_since_support') if opposite else point
                extreme=extreme or point
                level=dict(kind=kind,value=extreme['value'],time=old_at,ema_value=previous,confirmed_at=available,confirmation_slot=stamp,pnl_extreme_time=extreme['time'],pnl_extreme_is_phantom=extreme['is_phantom'],level_basis=LEVEL_BASIS)
                self.levels.setdefault(group,[]).append(level)
                if kind=='support':
                    s['support']=level
                    # The new support point is the preceding EMA sample. Retain
                    # all raw prices observed from that point through confirmation.
                    s['raw_high_since_support']=dict(s['raw_interval_high'])
                else:
                    s['resistance']=level
                    s['raw_low_since_resistance']=dict(s['raw_interval_low'])
                    if s.get('support') and level['value']>s['support']['value']:
                        s['rise_support']=dict(s['support'])
                        s['previous_latest_rise']=s.get('last_completed_rise',s.get('latest_rise'))
                        s['latest_rise']=level['value']-s['support']['value']
                        s['last_completed_rise']=s['latest_rise']
                        self._rise_budget(s)
                    else:
                        for key in ('rise_support','latest_rise','threshold','previous_latest_rise','allowable_drop_rise','current_to_previous_rise_ratio','used_previous_latest_rise'):s.pop(key,None)
            if direction:s['direction']=direction
        s.update(ema=ema,sample_at=stamp,raw_interval_high=dict(point),raw_interval_low=dict(point))
        self.history.setdefault(group,[]).append(dict(time=stamp,ema_pnl=ema,raw_pnl=float(value),is_phantom=bool(phantom),available_at=available))
    def observe(self,group,when,value,sample=False,can_trigger=True,actual_mark=True,retrigger_mode='recovery_then_breach',repeat_slot=None):
        if not finite(value) or not actual_mark:return None
        stamp=pd.Timestamp(when);s=self.states.setdefault(group,dict(armed=True,direction=0))
        if s.get('last_actual_at') and stamp<pd.Timestamp(s['last_actual_at']):return None
        last_at=s.get('last_actual_at',s.get('evaluated_at'));last_value=s.get('last_actual_pnl',s.get('raw_pnl'))
        if self.interval is not None and last_at and finite(last_value) and s.get('sample_at'):
            old=pd.Timestamp(last_at)
            if stamp>old:
                slot=pd.Timestamp(s['sample_at'])+self.interval
                while slot<=old:slot+=self.interval
                # The arriving endpoint is already known. Backfill only the
                # completed missing slots behind it; never evaluate exits there.
                while slot<stamp:
                    fraction=(slot-old)/(stamp-old)
                    interpolated=last_value+(value-last_value)*fraction
                    self._sample(group,slot,interpolated,stamp,phantom=True)
                    slot+=self.interval
        if sample:self._sample(group,stamp,value,stamp)
        self._track_raw(group,stamp,value,stamp)
        threshold=s.get('threshold');event=None
        if threshold is not None:
            if value>threshold:
                if s.get('armed',True) or s.get('raw_pnl') is None or value>s['raw_pnl']:s['armed']=True
            elif value<threshold and can_trigger and (s.get('armed',True) or (retrigger_mode=='while_below_threshold' and repeat_slot is not None and s.get('last_liquidation_working_slot')!=repeat_slot)):
                repeated=not s.get('armed',True)
                s['armed']=False
                s['last_liquidation_working_slot']=repeat_slot
                event=dict(strategy=group,time=stamp.isoformat(),raw_pnl=float(value),threshold=threshold,latest_rise=s['latest_rise'],previous_latest_rise=s.get('previous_latest_rise'),allowable_drop_rise=s['allowable_drop_rise'],current_to_previous_rise_ratio=s.get('current_to_previous_rise_ratio'),used_previous_latest_rise=s.get('used_previous_latest_rise',False),support=s['rise_support'],resistance=s['resistance'])
                event.update(trigger_kind='while_below_threshold' if repeated else 'breach',retrigger_mode=retrigger_mode)
                self.events.append(event)
        s.update(raw_pnl=float(value),evaluated_at=stamp.isoformat(),last_actual_at=stamp.isoformat(),last_actual_pnl=float(value))
        return event

class CatastrophicPnlPolicy:
    def catastrophe_values(self):
        values={}
        for owner,book in self.books.items():
            if not self.enabled.get(owner):continue
            group=group_for(owner);total=sum(book.realized_by_ticker.values())
            for ticker,position in book.positions.items():total+=position_pnl(position,self.prices.get(ticker,position.avg_price_per_share))
            values[group]=values.get(group,0.)+total
        return values
    def catastrophe_latched(self,owner,ticker,position=None):
        if position is None:position=self.books[owner].positions.get(ticker)
        latch=getattr(self,'catastrophic_exit_latches',{}).get((owner,ticker))
        return bool(position is not None and latch and latch[1] is position)
    def catastrophe_exit_allowed(self,owner,event):
        ticker=event['ticker'];position=self.books[owner].positions.get(ticker)
        if not self.catastrophe_latched(owner,ticker,position):return False
        original=self.catastrophic_exit_latches[owner,ticker][0]
        event.update({k:v for k,v in original.items() if k.startswith('catastrophic_')})
        event.update(exit_reason=REASON,**{FORCE:True})
        clean={k:v for k,v in event.items() if k not in {'_limit_fill','_execution_fill_price'}}
        self.blocked_exit_intents[owner,ticker]=(clean,position)
        return True
    def select_catastrophic_positions(self,group,event,when):
        selected=[]
        for owner,book in self.books.items():
            if not self.enabled.get(owner) or group_for(owner)!=group:continue
            for ticker,position in list(book.positions.items()):
                if self.catastrophe_latched(owner,ticker,position):continue
                price=self.prices.get(ticker)
                _,row=self.context(ticker,when)
                if not is_bad(position,price,row,self.settings):continue
                key=(owner,ticker);exit_event=dict(self.range_event(ticker,when),exit_reason=REASON,catastrophic_trigger=dict(event),**{FORCE:True})
                self.catastrophic_exit_latches[key]=(exit_event,position)
                self.blocked_exit_intents[key]=(dict(exit_event),position)
                pending=self.limit_orders.pending.get(key)
                if pending:self.limit_orders.finish(key,when,'superseded_by_catastrophic_pnl_exit')
                self.limit_orders.closed_exit_intents.pop(key,None)
                selected.append(dict(strategy_direction=owner,ticker=ticker,side=position.side,entry_time=pd.Timestamp(position.entry_time).isoformat() if position.entry_time else None,unrealized_pnl=position_pnl(position,price)))
        return selected
    def retry_catastrophic_exits(self,when):
        for (owner,ticker),(original,position) in list(self.catastrophic_exit_latches.items()):
            book=self.books[owner]
            if book.positions.get(ticker) is not position:self.catastrophic_exit_latches.pop((owner,ticker),None);continue
            pending=self.limit_orders.pending.get((owner,ticker))
            if pending and pending['exit_order'] and pending['event'].get(FORCE):continue
            event=dict(original,received_dt=pd.Timestamp(when).to_pydatetime(),time=pd.Timestamp(when).isoformat())
            if self.bt._close_position(book,event):
                if book.trade_events:book.trade_events[-1]['exit_reason']=REASON
                self.sync(owner)
    def process_catastrophic_pnl(self,when,sample=False,actual_mark=True):
        values=self.catastrophe_values();monitor=self.catastrophic_monitor
        repeat_slot=working_completion_slot((self,),when)
        mode=getattr(self.settings,'catastrophic_pnl_retrigger_mode','while_below_threshold')
        for group,value in values.items():
            event=monitor.observe(group,when,value,sample,can_trigger=getattr(self.settings,FLAG,True),actual_mark=actual_mark,retrigger_mode=mode,repeat_slot=repeat_slot)
            if event:
                event['selected_positions']=self.select_catastrophic_positions(group,event,when)
        monitor.observe('__combined__',when,sum(values.values()),sample,can_trigger=False,actual_mark=actual_mark)
        self.retry_catastrophic_exits(when)
    def record_catastrophic_pnl(self,when):
        for group,value in self.catastrophe_values().items():
            self.catastrophic_group_history.setdefault(group,[]).append(dict(time=pd.Timestamp(when).isoformat(),overall_total_pnl=value))
    def catastrophic_results(self):
        monitor=self.catastrophic_monitor
        groups={g:dict(enabled=True,overall_pnl_history=h,ema_pnl_history=monitor.history.get(g,[]),pnl_support_resistance=monitor.levels.get(g,[])) for g,h in self.catastrophic_group_history.items()}
        return dict(strategy_pnl_results=groups,ema_pnl_history=monitor.history.get('__combined__',[]),pnl_support_resistance=monitor.levels.get('__combined__',[]),catastrophic_pnl_events=monitor.events,catastrophic_pnl_state=monitor.snapshot())
