"""Entry-frozen actual Bollinger-contact ranges and unconditional loss exits."""
import math
import pandas as pd

FLAG='range_turning_point_emergency_kill_switch'
MULTIPLE='range_turning_point_emergency_kill_switch_range_multiple'
FORCED_FLAG='_turning_point_emergency_kill'
REASON='turning_point_emergency_kill_switch'

def finite(*values):
    return all(v is not None and isinstance(v,(int,float)) and math.isfinite(v) for v in values)

def annotate_inter_range_history(frame):
    """Each prefix retains the latest contact in each alternating band run.

    Contacts use the actual regular OHLC interval, never HA/projections. A bar
    intersecting both bands has unknowable ordering and invalidates the chain.
    """
    out=frame.copy();runs=[];averages=[];touches=[];statuses=[];problem='insufficient_preentry_touches'
    for row in out.to_dict('records'):
        low,high,lower,upper=(row.get(k) for k in ('low','high','bollinger_lower','bollinger_upper'))
        if not finite(low,high,lower,upper) or low<=0 or high<low or upper<=lower:
            runs=[];problem='invalid_contact_data'
        else:
            up=low<=upper<=high;down=low<=lower<=high
            if up and down:runs=[];problem='ambiguous_both_band_contact_order'
            elif up or down:
                touch=dict(band='upper' if up else 'lower',value=float(upper if up else lower),completed_at=pd.Timestamp(row['completed_at']).isoformat())
                if runs and runs[-1]['band']==touch['band']:runs[-1]=touch
                else:runs.append(touch);runs=runs[-3:]
        ready=len(runs)==3
        average=(abs(runs[2]['value']-runs[1]['value'])+abs(runs[1]['value']-runs[0]['value']))/2 if ready else None
        averages.append(average);touches.append([dict(t) for t in runs]);statuses.append('ready' if ready else problem)
    out['turning_point_inter_range_average']=averages
    out['turning_point_inter_range_touches']=touches
    out['turning_point_inter_range_status']=statuses
    return out

def emergency_exceeded(side,market,first_price,distance):
    if not finite(market,first_price,distance) or market<=0 or first_price<=0 or distance<0:return False
    return (first_price-market if side=='long' else market-first_price)>distance

class TurningPointEmergencyPolicy:
    def emergency_latched(self,owner,ticker,position):
        previous=self.blocked_exit_intents.get((owner,ticker))
        return bool(position is not None and previous is not None and previous[1] is position and previous[0].get(FORCED_FLAG))

    def turning_emergency_state(self,owner,ticker,position,first_price=None):
        if not getattr(self.settings,FLAG,False):return None
        entry=getattr(position,'entry_time',None)
        if entry is None:return None
        entry=pd.Timestamp(entry);key=(owner,ticker)
        state=self.turning_point_emergency_states.get(key)
        if state is not None and pd.Timestamp(state['entry_time'])==entry:return state
        if first_price is None:
            first_price=getattr(position,'entry_price',None)
            if not finite(first_price) and getattr(position,'entry_sequence_count',1)==1:first_price=position.avg_price_per_share
        times=self.times.get(ticker);i=times.searchsorted(entry.value,side='right')-1 if times is not None else -1
        row=self.rows[ticker][i] if i>=0 else None
        average=row.get('turning_point_inter_range_average') if row else None
        status=row.get('turning_point_inter_range_status','no_preentry_history') if row else 'no_preentry_history'
        if not finite(first_price) or first_price<=0:status='first_fill_price_unavailable'
        ready=status=='ready' and finite(average) and average>=0 and finite(first_price) and first_price>0
        multiple=getattr(self.settings,MULTIPLE)
        state=dict(entry_time=entry.isoformat(),side=position.side,first_fill_price=float(first_price) if finite(first_price) else None,latest_average_range=float(average) if finite(average) else None,range_multiple=multiple,loss_distance=float(average)*multiple if ready else None,touches=[dict(t) for t in row.get('turning_point_inter_range_touches',[])] if row else [],status=status if not ready else 'ready')
        self.turning_point_emergency_states[key]=state
        self.turning_point_emergency_snapshots.append(dict(strategy_direction=owner,ticker=ticker,**state))
        return state

    def emergency_exit_event(self,owner,event,position,price=None):
        key=(owner,event['ticker']);latched=self.emergency_latched(owner,event['ticker'],position)
        if latched:
            for field,value in self.blocked_exit_intents[key][0].items():
                if field.startswith('emergency_'):event.setdefault(field,value)
        if not latched and not event.get(FORCED_FLAG):
            if not getattr(self.settings,FLAG,False):return None
            state=self.turning_emergency_state(owner,event['ticker'],position)
            if not state or state['status']!='ready':return None
            if price is None:
                try:price=float(event['_decision_price']) if event.get('_limit_fill') and event.get('_decision_price') is not None else float(self.bt._get_simulated_quote(self.books[owner],event)['market'])
                except (ValueError,KeyError,TypeError):return None
            if not emergency_exceeded(position.side,price,state['first_fill_price'],state['loss_distance']):return None
            event.update(emergency_triggered_at=pd.Timestamp(event['received_dt']).isoformat(),emergency_first_fill_price=state['first_fill_price'],emergency_average_range=state['latest_average_range'],emergency_loss_distance=state['loss_distance'],emergency_trigger_price=price,emergency_entry_time=state['entry_time'])
        clean={k:v for k,v in event.items() if k not in {'_limit_fill','_execution_fill_price','_turning_point_displacement_exit'}}
        clean.update(exit_reason=REASON,**{FORCED_FLAG:True})
        previous=self.blocked_exit_intents.get(key)
        if previous is not None and previous[1] is position:previous[0].clear();previous[0].update(clean)
        else:self.blocked_exit_intents[key]=(dict(clean),position)
        event.pop('_turning_point_displacement_exit',None);event.update(exit_reason=REASON,**{FORCED_FLAG:True})
        if not latched:self.turning_point_emergency_exit_events.append(dict(strategy_direction=owner,**clean))
        pending=self.limit_orders.pending.get(key)
        if pending and not pending['event'].get(FORCED_FLAG):
            if event.get('_limit_fill') and pending['exit_order']:pending['event'].update(exit_reason=REASON,**{FORCED_FLAG:True})
            else:self.limit_orders.finish(key,event['received_dt'],'superseded_by_emergency_kill_switch')
        return dict(event)
