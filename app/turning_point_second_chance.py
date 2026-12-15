"""Fill-based, cycle-scoped turning-point retries using completed working candles."""
from three_gradient_rules import three_gradient_kind
import math
import pandas as pd

WIN='second_chance_enter_winning_range_turning_point'
LOSE='second_chance_enter_losing_range_turning_point'

def finite(*values):
    return all(isinstance(v,(int,float)) and math.isfinite(v) for v in values)

def winning_retry_conditions(side,row,multiplier,universal_blocked=False,price=None):
    if universal_blocked or not row.get('range_z2_gradient_reference_valid'):return False
    upper,lower,fast=(row.get('range_z2_'+k+'_gradient') for k in ('upper','lower','fast'))
    ha_low,ha_high,ma=(row.get(k) for k in ('range_z2_ha_low','range_z2_ha_high','fast_moving_average'))
    band_upper,band_lower=row.get('bollinger_upper'),row.get('bollinger_lower')
    if not finite(upper,lower,fast,ha_low,ha_high,ma,price,band_upper,band_lower) or price<=0 or band_upper<=band_lower:return False
    band=band_upper if side=='long' else band_lower
    if abs(price-ma)>=abs(price-band):return False
    kind=three_gradient_kind(upper,lower,fast,multiplier)
    if side=='long':
        favorable=kind in ('positive_partial','positive_full') or (upper>0 and fast>0 and lower<=0)
        return bool(row.get('range_z2_bottom_wickless_green') and favorable and ha_low>ma)
    favorable=kind in ('negative_partial','negative_full') or (lower<0 and fast<0 and upper>=0)
    return bool(row.get('range_z2_top_wickless_red') and favorable and ha_high<ma)

def losing_retry_conditions(side,price,row,initial_price,fraction,multiplier=.5):
    fast,upper,lower=(row.get(k) for k in ('fast_moving_average','bollinger_upper','bollinger_lower'))
    if not finite(price,fast,upper,lower,initial_price) or upper<=lower:return False
    if row.get('range_z2_gradient_reference_valid'):
        gradients=[row.get('range_z2_'+k+'_gradient') for k in ('upper','lower','fast')]
        if three_gradient_kind(*gradients,multiplier)==('negative_full' if side=='long' else 'positive_full'):return False
    if side=='long':
        return bool(row.get('range_z2_favorable_short_break') and price<fast and fast<=lower+fraction*(upper-lower) and price<initial_price)
    return bool(row.get('range_z2_favorable_long_break') and price>fast and fast>=upper-fraction*(upper-lower) and price>initial_price)


class TurningPointSecondChancePolicy:
    def turning_retry_cycle(self,ticker,when):
        when=pd.Timestamp(when)
        known=[p for p in self.turning_point_range_events.get(ticker,[]) if p['confirmed_at']<=when]
        point=known[-1] if known else None
        state=self.turning_point_second_chances.get(ticker)
        if state is not None and 'winning_cycles' not in state:
            # Migrate before a new opposite point can replace the global cycle.
            prior={k:v for k,v in state.items() if k!='winning_cycles'}
            prior['sides']={k:dict(v) for k,v in state.get('sides',{}).items()}
            state['winning_cycles']={state['side']:prior}
        if point is not None and (state is None or point['confirmed_at']>pd.Timestamp(state['confirmed_at']) or point['confirmed_at']==pd.Timestamp(state['confirmed_at']) and point['id']!=state['id']):
            state=dict(id=point['id'],confirmed_at=point['confirmed_at'].isoformat(),point_time=pd.Timestamp(point['point_time']).isoformat(),side=point['side'],sides={},universal_long=False,universal_short=False,winning_cycles=state.get('winning_cycles',{}) if state else {})
            self.turning_point_second_chances[ticker]=state
        if state is None or when<pd.Timestamp(state['confirmed_at']):return None
        # Each winning side retains its own source cycle across opposite turns.
        winners=state.setdefault('winning_cycles',{})
        if state.get('sides') and state['side'] not in winners:
            # Upgrade a persisted V34 cycle without inventing discarded history.
            winners[state['side']]={k:v for k,v in state.items() if k not in ('winning_cycles','sides')}
            winners[state['side']]['sides']={k:dict(v) for k,v in state['sides'].items() if k==state['side']}
        for side in ('long','short'):
            matching=[p for p in known if p['side']==side]
            point=matching[-1] if matching else None
            previous=winners.get(side)
            if point is not None and (previous is None or point['confirmed_at']>pd.Timestamp(previous['confirmed_at']) or point['confirmed_at']==pd.Timestamp(previous['confirmed_at']) and point['id']!=previous['id']):
                winners[side]=dict(id=point['id'],confirmed_at=point['confirmed_at'].isoformat(),point_time=pd.Timestamp(point['point_time']).isoformat(),side=side,sides={})
        if state.get('reentry_pattern_version')!=1:
            # V36 armed only the profitability-matched pattern. Share that
            # recorded exit across matching cycles without inventing an exit.
            for side,winner in winners.items():
                if winner['id']!=state['id']:continue
                infos=[cycle['sides'].get(side) for cycle in (state,winner)]
                available=[info for info in infos if info and info.get('exit_at')]
                if not available:continue
                latest=max(available,key=lambda info:pd.Timestamp(info['exit_at']))
                for info in infos:
                    if info is not None:
                        for key in ('exit_at','exit_candle','outcome','last_pnl','generation'):
                            if key in latest:info[key]=latest[key]
            state['reentry_pattern_version']=1
        # point_time is the source candle's opening timestamp: a preceding
        # candle closing exactly there is outside this turning-point interval.
        # Keep the universal veto latched even when live history later rolls away.
        if state.get('universal_shape_filter_version')!=1:
            state.update(universal_long=False,universal_short=False,universal_shape_filter_version=1)
            state.pop('universal_cursor',None)
        times=self.times.get(ticker)
        if times is not None:
            cursor=state.get('universal_cursor')
            start=times.searchsorted(pd.Timestamp(cursor or state['point_time']).value,side='right')
            end=times.searchsorted(when.value,side='right')
            for row in self.rows[ticker][start:end]:
                state['universal_long']|=bool(row.get('universal_peak',False)) and not bool(row.get('range_z2_bottom_wickless_green',False))
                state['universal_short']|=bool(row.get('universal_trough',False)) and not bool(row.get('range_z2_top_wickless_red',False))
                state['universal_cursor']=pd.Timestamp(row['completed_at']).isoformat()
        return state

    def record_turning_point_entry_fill(self,owner,ticker,event):
        state=self.turning_retry_cycle(ticker,event['received_dt'])
        position=self.books[owner].positions.get(ticker)
        if state is None or position is None:return
        key=(owner,ticker);side=position.side;identity=event.get('_turning_point_range_id')
        winner=state['winning_cycles'].get(side)
        if winner is None or winner['id']!=identity:return
        actual=event.get('_execution_fill_price',event['price'])
        for cycle in (state,winner):
            if cycle['id']!=identity:continue
            info=cycle['sides'].setdefault(side,dict(initial_price=float(actual),generation=0))
            info.pop('exit_at',None);info.pop('outcome',None)
        episode=self.turning_point_entry_episodes.get(key)
        if episode is None:
            episode=dict(realized_baseline=float(self.books[owner].realized_by_ticker.get(ticker,0.)))
            self.turning_point_entry_episodes[key]=episode
        episode.update(cycle_id=identity,winning_cycle_id=winner['id'],side=side)

    def record_turning_point_exit_fill(self,owner,ticker,when):
        episode=self.turning_point_entry_episodes.pop((owner,ticker),None)
        state=self.turning_retry_cycle(ticker,when)
        if episode is None or state is None:return
        side=episode['side']
        pnl=float(self.books[owner].realized_by_ticker.get(ticker,0.))-episode['realized_baseline']
        # P&L is retained for reporting only; either pattern may use any exit.
        outcome='winning' if pnl>0 else 'losing'
        reported_pnl=pnl if math.isfinite(pnl) else None
        _,row=self.context(ticker,when)
        exit_candle=pd.Timestamp(row['completed_at']).isoformat() if row is not None else pd.Timestamp(when).isoformat()
        for cycle,identity in ((state['winning_cycles'].get(side),episode.get('winning_cycle_id',episode['cycle_id'])),(state,episode['cycle_id'])):
            if cycle is None or identity!=cycle['id']:continue
            info=cycle['sides'].get(side)
            if info is None:continue
            info.update(exit_candle=exit_candle,exit_at=pd.Timestamp(when).isoformat(),outcome=outcome,last_pnl=reported_pnl,generation=info.get('generation',0)+1)

    def turning_point_retry_ready(self,owner,ticker,when,price,expected=None):
        state=self.turning_retry_cycle(ticker,when)
        side='long' if owner.endswith('_long') else 'short'
        if state is None or ticker in self.books[owner].positions:return None
        winner=state['winning_cycles'].get(side)
        choices=[(winner,'winning',WIN),(state,'losing',LOSE)]
        for cycle,outcome,flag in choices:
            if cycle is None or not getattr(self.settings,flag):continue
            info=cycle['sides'].get(side)
            if not info or not info.get('exit_at') or pd.Timestamp(when)<pd.Timestamp(info['exit_at']):continue
            if expected and (expected.get('_turning_point_range_id')!=cycle['id'] or expected.get('_turning_point_second_chance_exit_at')!=info['exit_at'] or expected.get('_turning_point_second_chance_generation')!=info['generation'] or expected.get('_turning_point_second_chance')!=outcome):continue
            _,row=self.context(ticker,when)
            if row is None:continue
            if outcome=='winning':
                valid=winning_retry_conditions(side,row,self.settings.min_gradient_multiplier_to_establish_full_3_gradient_trend,state['universal_'+side],price=price)
            else:
                fraction=getattr(getattr(self.settings,'range_zone_options',None),'trend_cloud_fast_ma_band_gap_fraction',.4)
                valid=losing_retry_conditions(side,price,row,info['initial_price'],fraction,self.settings.min_gradient_multiplier_to_establish_full_3_gradient_trend)
                if pd.Timestamp(row['completed_at'])<pd.Timestamp(info['exit_candle']):valid=False
            if valid:return cycle,info,outcome
        return None

    def turning_point_retry_event(self,owner,ticker,when,price):
        ready=self.turning_point_retry_ready(owner,ticker,when,price)
        if ready is None:return None
        state,info,outcome=ready
        return dict(id=state['id'],confirmed_at=pd.Timestamp(state['confirmed_at']),point_time=state['point_time'],_turning_point_second_chance=outcome,_turning_point_second_chance_exit_at=info['exit_at'],_turning_point_second_chance_generation=info['generation'])

    def prepare_turning_point_second_chance(self,owner,ticker,side,event):
        price=event.get('_decision_price',event.get('price'))
        if self.turning_point_retry_ready(owner,ticker,event['received_dt'],price,event) is None:return False
        if self.settings.block_range_turning_point_entry_on_lower_timeframe_universals and self.turning_point_universal_blocked(ticker,side,event['received_dt']):return False
        if not self.settings.bypass_lower_timeframe_delay_for_range_turning_point_reentries and self.settings.delay_range_turning_point_entry_on_advanced_lower_timeframe_streak and self.lower_entry_is_delayed(ticker,side,event['received_dt']):return False
        return self.precedence_allowed(owner,ticker,event)
