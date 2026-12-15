"""Opt-in read-only observations and actual prepare-entry calls for backtests."""
from collections import Counter
from pathlib import Path
from hashlib import sha256
import math
import pandas as pd
from three_gradient_rules import three_gradient_kind
from turning_point_range import OWNERS
from turning_point_second_chance import WIN,LOSE,finite

SCHEMA='turning-point-reentry-investigation-v1'

def clean(value):
    if isinstance(value,dict):return {str(k):clean(v) for k,v in value.items()}
    if isinstance(value,(list,tuple)):return [clean(v) for v in value]
    if value is None:return None
    if value is pd.NaT or value is pd.NA:return None
    if hasattr(value,'isoformat'):return value.isoformat()
    if hasattr(value,'item'):return clean(value.item())
    if isinstance(value,float) and not math.isfinite(value):return None
    if isinstance(value,(str,int,float,bool)):return value
    return str(value)

def native_row(p,ticker,when):
    times=p.times.get(ticker)
    if times is None:return None
    i=times.searchsorted(pd.Timestamp(when).value,side='right')-1
    return p.rows[ticker][i] if i>=0 else None

def lower_row(p,ticker,when):
    frame=p.hourly_trend_context.get(ticker)
    if frame is None or frame.empty:return None
    i=pd.DatetimeIndex(frame.completed_at).searchsorted(pd.Timestamp(when),side='right')-1
    return frame.iloc[i].to_dict() if i>=0 else None

def evaluate(p,ticker,side,pattern,when,market):
    """Do not call context/ready/prepare: those methods may advance policy state."""
    owner=OWNERS[0 if side=='long' else 1];book=p.books[owner]
    row=native_row(p,ticker,when);lower=lower_row(p,ticker,when)
    state=p.turning_point_second_chances.get(ticker)
    cycle=(state or {}).get('winning_cycles',{}).get(side) if pattern=='winning' else state
    info=(cycle or {}).get('sides',{}).get(side)
    pending=p.limit_orders.pending.get((owner,ticker));position=book.positions.get(ticker)
    checks={};values={};reasons=[]
    def check(name,value):
        checks[name]=bool(value)
        if not value:reasons.append(name)
    check('strategy_active',p.active(owner))
    check('strategy_mode_allows_side',p.settings.strategy_mode in ('both','golden_cross' if side=='long' else 'death_cross'))
    from turning_point_trendy_conditions import trendy_entry_block_reason, FLAG
    trendy_reason=trendy_entry_block_reason(side,market,row) if getattr(p.settings,FLAG,True) else None
    values['opposing_trendy_block_reason']=trendy_reason
    check('no_opposing_trendy_conditions',trendy_reason is None)
    check('pattern_enabled',getattr(p.settings,WIN if pattern=='winning' else LOSE))
    check('side_flat',position is None)
    check('cycle_available',cycle is not None)
    check('original_fill_in_cycle',info is not None)
    check('completed_exit_in_cycle',bool(info and info.get('exit_at') and pd.Timestamp(info['exit_at'])<=pd.Timestamp(when)))
    check('no_pending_order',pending is None)
    check('working_context_available',row is not None)
    check('market_price_available',finite(market) and market>0)
    if row is not None:
        values.update(working_completed_at=row.get('completed_at'),ha_color=row.get('turning_point_ha_color'),ha_high=row.get('range_z2_ha_high'),ha_low=row.get('range_z2_ha_low'),fma=row.get('fast_moving_average'),bb_upper=row.get('bollinger_upper'),bb_lower=row.get('bollinger_lower'),gradient_reference_at=row.get('range_z2_gradient_reference_at'),gradient_reference_valid=row.get('range_z2_gradient_reference_valid'),upper_gradient=row.get('range_z2_upper_gradient'),lower_gradient=row.get('range_z2_lower_gradient'),fma_gradient=row.get('range_z2_fast_gradient'),current_universal_peak=row.get('universal_peak'),current_universal_trough=row.get('universal_trough'))
        a,b,c=(values[k] for k in ('upper_gradient','lower_gradient','fma_gradient'))
        kind=three_gradient_kind(a,b,c,p.settings.min_gradient_multiplier_to_establish_full_3_gradient_trend)
        values['three_gradient_kind']=kind
        ma,up,lo=values['fma'],values['bb_upper'],values['bb_lower']
        if pattern=='winning':
            check('valid_gradient_reference',bool(row.get('range_z2_gradient_reference_valid')))
            valid=finite(a,b,c)
            check('finite_gradients',valid)
            favorable=valid and ((a>0 and c>0) if side=='long' else (b<0 and c<0))
            check('favorable_two_or_three_gradients',favorable)
            shape=row.get('range_z2_bottom_wickless_green' if side=='long' else 'range_z2_top_wickless_red',False)
            check('favorable_wickless_ha',bool(shape))
            extreme=values['ha_low' if side=='long' else 'ha_high']
            check('whole_ha_on_favorable_fma_side',finite(extreme,ma) and (extreme>ma if side=='long' else extreme<ma))
            band=up if side=='long' else lo
            valid_price=finite(market,ma,up,lo) and market>0 and up>lo
            values['distance_to_fma']=abs(market-ma) if finite(market,ma) else None
            values['distance_to_exit_band']=abs(market-band) if finite(market,band) else None
            values['distance_boundary']=(ma+band)/2 if finite(ma,band) else None
            check('price_closer_to_fma_than_exit_band',valid_price and abs(market-ma)<abs(market-band))
            check('no_nonexempt_working_universal',not bool((state or {}).get('universal_'+side,False)))
        else:
            check('opposing_working_streak_ended',bool(row.get('range_z2_favorable_short_break' if side=='long' else 'range_z2_favorable_long_break',False)))
            check('price_on_required_fma_side',finite(market,ma) and (market<ma if side=='long' else market>ma))
            fraction=getattr(getattr(p.settings,'range_zone_options',None),'trend_cloud_fast_ma_band_gap_fraction',.4)
            values['fast_ma_band_gap_fraction']=fraction
            check('fma_band_placement',finite(ma,up,lo) and up>lo and (ma<=lo+fraction*(up-lo) if side=='long' else ma>=up-fraction*(up-lo)))
            initial=(info or {}).get('initial_price');values['initial_cycle_entry_price']=initial
            check('price_better_than_initial_entry',finite(market,initial) and (market<initial if side=='long' else market>initial))
            opposite='negative_full' if side=='long' else 'positive_full'
            check('no_opposing_full_three_gradient',not (row.get('range_z2_gradient_reference_valid') and kind==opposite))
            check('streak_break_not_before_exit_candle',bool(info and info.get('exit_candle') and pd.Timestamp(row['completed_at'])>=pd.Timestamp(info['exit_candle'])))
    emergency=p.turning_point_emergency_states.get((owner,ticker),{})
    values.update(emergency_status=emergency.get('status'),emergency_first_fill_price=emergency.get('first_fill_price'),emergency_average_range=emergency.get('latest_average_range'),emergency_loss_distance=emergency.get('loss_distance'))
    lower_universal=bool((lower or {}).get('turning_point_universal_block_'+side,False))
    delay_key='advanced_streak_'+side+'_entry_delayed'
    delayed=lower is None or delay_key not in lower or bool(lower[delay_key])
    check('optional_lower_universal_filter_clear',not p.settings.block_range_turning_point_entry_on_lower_timeframe_universals or not lower_universal)
    check('optional_lower_entry_delay_clear',p.settings.bypass_lower_timeframe_delay_for_range_turning_point_reentries or not p.settings.delay_range_turning_point_entry_on_advanced_lower_timeframe_streak or not delayed)
    values.update(lower_delay_bypassed_for_reentry=p.settings.bypass_lower_timeframe_delay_for_range_turning_point_reentries,lower_completed_at=(lower or {}).get('completed_at'),lower_delay_active=delayed,lower_delay_context_available=bool(lower and delay_key in lower),lower_universal_blocked=lower_universal,lower_strong_green_terminal=(lower or {}).get('strong_green_streak_terminal'),lower_strong_red_terminal=(lower or {}).get('strong_red_streak_terminal'))
    check('execution_session_allowed',p.bt._execution_session_allowed(book,pd.Timestamp(when).to_pydatetime()))
    preferred=p.settings.entry_strategy_precedence
    others=[(o,b) for o,b in p.books.items() if p.active(o) and p.family(o)!=p.family(owner) and p.enabled[o]==p.enabled[owner]]
    occupied=[o for o,b in others if ticker in b.positions or (o,ticker) in p.limit_orders.pending and not p.limit_orders.pending[o,ticker]['exit_order']]
    check('no_higher_precedence_book',preferred in ('none',p.family(owner)) or not any(p.family(o)==preferred for o in occupied))
    values['precedence_replacement_may_be_needed']=preferred==p.family(owner) and bool(occupied)
    return clean(dict(ticker=ticker,side=side,pattern=pattern,cycle_id=(cycle or {}).get('id'),latest_turning_point_id=(state or {}).get('id'),origin_confirmed_at=(cycle or {}).get('confirmed_at'),origin_point_time=(cycle or {}).get('point_time'),last_exit_at=(info or {}).get('exit_at'),last_exit_pnl=(info or {}).get('last_pnl'),last_exit_outcome_reporting_only=(info or {}).get('outcome'),checks=checks,failed_checks=reasons,can_submit_now=not reasons,pending_fill_conditions_met=bool(pending and not pending['exit_order'] and not [r for r in reasons if r!='no_pending_order']),pending_action=None if pending is None else 'exit' if pending['exit_order'] else 'entry',pending_limit=None if pending is None else pending['limit'],position_entry_time=getattr(position,'entry_time',None),position_average_price=getattr(position,'avg_price_per_share',None),market_price=market,values=values))

class ReentryInvestigation:
    def __init__(self):
        self.records=[];self.attempts=[];self.last={};self.attempt_last={}
    def attach(self,p):
        self.p=p;original=p.prepare_entry
        def observed(owner,ticker,side,event):
            allowed=original(owner,ticker,side,event)
            if owner in OWNERS:
                item=clean(dict(ticker=ticker,side=side,pattern=event.get('_turning_point_second_chance','original'),cycle_id=event.get('_turning_point_range_id'),allowed=allowed,limit_fill_revalidation=bool(event.get('_limit_fill')),first_at=event['received_dt'],last_at=event['received_dt'],calls=1,price=event.get('_decision_price',event.get('price'))))
                key=(ticker,side);signature=tuple(item.get(k) for k in ('pattern','cycle_id','allowed','limit_fill_revalidation'))
                previous=self.attempt_last.get(key)
                if previous and previous[0]==signature:
                    previous[1]['last_at']=item['last_at'];previous[1]['calls']+=1;previous[1]['price']=item['price']
                else:self.attempts.append(item);self.attempt_last[key]=(signature,item)
            return allowed
        p.prepare_entry=observed
    def sample(self,ticker,when,phase,entry_tick=True):
        p=self.p
        if not any(p.active(o) for o in OWNERS):return
        market=p.prices.get(ticker)
        # Read the same quote source the actual TP policy uses, without
        # executing prepare/ready/context or advancing policy state.
        for side,owner in zip(('long','short'),OWNERS):
            try:market=float(p.bt._get_simulated_quote(p.books[owner],p.range_event(ticker,when))['market'])
            except (ValueError,KeyError,TypeError):market=None
            for pattern in ('winning','losing'):
                item=evaluate(p,ticker,side,pattern,when,market);values=item['values']
                item['checks']['entry_market_bar_available']=bool(entry_tick)
                if not entry_tick:
                    item['failed_checks'].append('entry_market_bar_available');item['can_submit_now']=False;item['pending_fill_conditions_met']=False
                key=(ticker,side,pattern,phase)
                signature=(tuple(item['failed_checks']),item['cycle_id'],item['last_exit_at'],item['pending_action'],item['pending_limit'],item['position_entry_time'],values.get('working_completed_at'),values.get('lower_completed_at'),item['latest_turning_point_id'])
                previous=self.last.get(key);stamp=pd.Timestamp(when).isoformat()
                if previous and previous[0]==signature:
                    saved=previous[1];saved['last_at']=stamp;saved['observations']+=1;saved['last_market_price']=market
                    if finite(market):saved['minimum_market_price']=min(saved['minimum_market_price'],market) if saved['minimum_market_price'] is not None else market;saved['maximum_market_price']=max(saved['maximum_market_price'],market) if saved['maximum_market_price'] is not None else market
                else:
                    item.update(phase=phase,first_at=stamp,last_at=stamp,observations=1,last_market_price=market,minimum_market_price=market,maximum_market_price=market)
                    self.records.append(item);self.last[key]=(signature,item)
    def finish(self,start,end):
        p=self.p;totals={};near=[]
        for item in self.records:
            if item['phase']!='before_orders' or not item['checks']['side_flat']:continue
            if item['checks']['completed_exit_in_cycle'] and item['checks']['pattern_enabled']:
                key=item['ticker']+':'+item['side']+':'+item['pattern'];counts=totals.setdefault(key,Counter())
                for reason in item['failed_checks']:counts[reason]+=item['observations']
                if len(item['failed_checks'])<=2:near.append(item)
        fields=('completed_at','open','high','low','close','atr','fast_moving_average','bollinger_upper','bollinger_lower','turning_point_ha_color','range_z2_ha_high','range_z2_ha_low','range_z2_bottom_wickless_green','range_z2_top_wickless_red','range_z2_favorable_long_break','range_z2_favorable_short_break','range_z2_gradient_reference_at','range_z2_gradient_reference_valid','range_z2_upper_gradient','range_z2_lower_gradient','range_z2_fast_gradient','universal_peak','universal_trough','turning_point_inter_range_average','turning_point_inter_range_status','turning_point_inter_range_touches')
        native={};lower={}
        for ticker,rows in p.rows.items():
            native[ticker]=[{k:r.get(k) for k in fields} for r in rows if pd.Timestamp(start)<=pd.Timestamp(r['completed_at'])<=pd.Timestamp(end)]
            frame=p.hourly_trend_context.get(ticker)
            if frame is not None:
                keep=[k for k in ('completed_at','open','high','low','close','bollinger_upper','bollinger_lower','lower_timeframe_aligned_span_a','lower_timeframe_aligned_span_b','strong_green_streak_terminal','strong_red_streak_terminal','advanced_streak_long_entry_delayed','advanced_streak_short_entry_delayed','turning_point_universal_block_long','turning_point_universal_block_short') if k in frame]
                lower[ticker]=frame.loc[(pd.DatetimeIndex(frame.completed_at)>=pd.Timestamp(start)-pd.Timedelta(days=14))&(pd.DatetimeIndex(frame.completed_at)<=pd.Timestamp(end)),keep].to_dict('records')
        references={};witnesses=[];seen=set()
        for item in self.records:
            ticker=item['ticker'];ref=item['values'].get('gradient_reference_at')
            if ref:
                match=next((r for r in p.rows[ticker] if pd.Timestamp(r['completed_at'])==pd.Timestamp(ref)),None)
                if match is not None:references.setdefault(ticker,{})[ref]={k:match.get(k) for k in fields}
            key=(ticker,item['latest_turning_point_id'],item['side'])
            if 'no_nonexempt_working_universal' not in item['failed_checks'] or key in seen:continue
            seen.add(key)
            point=next((q for q in p.turning_point_range_events.get(ticker,[]) if q['id']==key[1]),None)
            if point is None:continue
            universal='universal_peak' if item['side']=='long' else 'universal_trough'
            shape='range_z2_bottom_wickless_green' if item['side']=='long' else 'range_z2_top_wickless_red'
            bad=next((r for r in p.rows[ticker] if pd.Timestamp(point['point_time'])<pd.Timestamp(r['completed_at'])<=pd.Timestamp(item['first_at']) and r.get(universal,False) and not r.get(shape,False)),None)
            if bad is not None:witnesses.append(dict(ticker=ticker,side=item['side'],latest_turning_point_id=key[1],first_veto_candle={k:bad.get(k) for k in fields}))
        hashes={name:sha256((Path(__file__).parent/name).read_bytes()).hexdigest() for name in ('turning_point_second_chance.py','three_gradient_rules.py','turning_point_range.py','range_trend_orders.py','turning_point_lower_filters.py','turning_point_reentry_diagnostics.py','turning_point_emergency.py','turning_point_trendy_conditions.py','normal_range_rules.py')}
        return clean(dict(schema=SCHEMA,activation='TRADINGMAGE_REENTRY_DIAGNOSTICS=1',records=self.records,actual_prepare_entry_calls=self.attempts,blocking_observation_counts={k:dict(v) for k,v in totals.items()},near_misses=near,working_candles=native,lower_candles=lower,gradient_reference_candles=references,universal_veto_witnesses=witnesses,confirmed_turning_points=p.turning_point_range_events,final_cycle_state=p.turning_point_second_chances,source_sha256=hashes,notes=['Read-only snapshots before orders and after entries; actual prepare calls invoke production exactly once.','Failed checks can co-occur. Counts are decision observations, not distinct missed trades.','Compressed spans keep first/last prices and price range; detailed indicator values belong to first_at.','A flat start at the requested start preserves indicator warmup, not positions from earlier runs.']))
