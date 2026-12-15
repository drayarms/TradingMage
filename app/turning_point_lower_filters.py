"""Completed native HA terminal/delay features and visually aligned cloud exits."""
import copy,math
import pandas as pd
from chart_data import heikin_ashi

CLOUD_EXIT_LONG_FLAG='force_range_turning_point_exit_long_on_lower_timeframe_based_on_ichi_moku_cloud_position_relative_to_bollinger'
CLOUD_EXIT_SHORT_FLAG='force_range_turning_point_exit_short_on_lower_timeframe_based_on_ichi_moku_cloud_position_relative_to_bollinger'
CLOUD_EXIT_FLAGS={'long':CLOUD_EXIT_LONG_FLAG,'short':CLOUD_EXIT_SHORT_FLAG}
DELAY_FLAG='delay_range_turning_point_entry_on_advanced_lower_timeframe_streak'
TERMINAL_FIELDS=('strong_green_streak_terminal','strong_red_streak_terminal')
DELAY_FIELDS=('advanced_streak_long_entry_delayed','advanced_streak_short_entry_delayed')


def annotate_advanced_streaks(frame,initial=None):
    out=frame.copy()
    if out.empty:return out
    ha=heikin_ashi(out)
    state=copy.deepcopy(initial) if initial else dict(previous_green=False,previous_red=False,long=dict(blocked=False,run=0),short=dict(blocked=False,run=0),completed_at=None)
    start=pd.DatetimeIndex(out.completed_at).searchsorted(pd.Timestamp(state['completed_at']),side='right') if state.get('completed_at') else 0
    values={key:out[key].tolist() if key in out else [False]*len(out) for key in TERMINAL_FIELDS+DELAY_FIELDS}
    # If no newer completed candle exists, the restored snapshot still governs now.
    if start:
        for side,key in zip(('long','short'),DELAY_FIELDS):values[key][start-1]=state[side]['blocked']
    for i in range(start,len(out)):
        row=out.iloc[i];candle=ha.iloc[i]
        valid=all(pd.notna(v) and math.isfinite(v) for v in (candle.open,candle.close,candle.high,candle.low))
        color=1 if valid and candle.close>candle.open else -1 if valid and candle.close<candle.open else 0
        upper,lower=row.get('bollinger_upper'),row.get('bollinger_lower')
        green=bool(color==1 and upper is not None and pd.notna(upper) and math.isfinite(upper) and candle.high>upper)
        red=bool(color==-1 and lower is not None and pd.notna(lower) and math.isfinite(lower) and candle.low<lower)
        terminal_green=bool(state['previous_green'] and not green)
        terminal_red=bool(state['previous_red'] and not red)
        for side,terminal,target,key in [('long',terminal_green,-1,DELAY_FIELDS[0]),('short',terminal_red,1,DELAY_FIELDS[1])]:
            pending=state[side]
            if terminal:pending.update(blocked=True,run=0)
            if pending['blocked']:
                if color==target:pending['run']+=1
                else:
                    if pending['run']>=2:pending['blocked']=False
                    pending['run']=0
            values[key][i]=bool(pending['blocked'])
        values[TERMINAL_FIELDS[0]][i]=terminal_green;values[TERMINAL_FIELDS[1]][i]=terminal_red
        state.update(previous_green=green,previous_red=red,completed_at=pd.Timestamp(row.completed_at).isoformat())
    for key in values:out[key]=values[key]
    out.attrs['advanced_streak_state']=state
    return out


def cloud_exit_gap(row,side):
    a=row.get('lower_timeframe_aligned_span_a');b=row.get('lower_timeframe_aligned_span_b')
    band=row.get('bollinger_lower' if side=='long' else 'bollinger_upper')
    if any(v is None or pd.isna(v) or not math.isfinite(v) for v in (a,b,band)):return None
    # Negative arms, positive triggers. Zero is neither strict side.
    return min(a,b)-band if side=='long' else band-max(a,b)


def cloud_exit_step(state,gap):
    if gap is not None:
        if gap<0:state['armed']=True
        elif gap>0 and state['armed']:state['triggered']=True
    return state


class TurningPointLowerFilters:
    def cloud_exit_enabled(self,side):return getattr(self.settings,CLOUD_EXIT_FLAGS[side])

    def turning_lower_times(self,ticker,frame):
        cached=self.turning_point_lower_indexes.get(ticker)
        if cached is None or cached[0] is not frame:
            cached=(frame,pd.DatetimeIndex(frame.completed_at))
            self.turning_point_lower_indexes[ticker]=cached
        return cached[1]

    def lower_entry_is_delayed(self,ticker,side,when):
        frame=self.hourly_trend_context.get(ticker)
        if frame is None or frame.empty:return True
        key='advanced_streak_'+side+'_entry_delayed'
        if key not in frame:return True
        i=self.turning_lower_times(ticker,frame).searchsorted(pd.Timestamp(when),side='right')-1
        return bool(frame.iloc[i][key]) if i>=0 else True

    def restore_lower_delay_context(self):
        for ticker,frame in self.hourly_trend_context.items():
            updated=annotate_advanced_streaks(frame,self.turning_point_delay_snapshots.get(ticker))
            self.hourly_trend_context[ticker]=updated
            if 'advanced_streak_state' in updated.attrs:self.turning_point_delay_snapshots[ticker]=updated.attrs['advanced_streak_state']

    def turning_cloud_state(self,owner,ticker,position):
        entry=getattr(position,'entry_time',None)
        if entry is None:return None
        entry=pd.Timestamp(entry).isoformat();key=(owner,ticker)
        state=self.turning_point_cloud_states.get(key)
        if state is not None and state.get('entry_time') is not None and pd.Timestamp(state['entry_time'])==pd.Timestamp(entry):return state
        state=dict(entry_time=entry,cursor=entry,armed=False,triggered=False)
        frame=self.hourly_trend_context.get(ticker)
        if frame is not None and not frame.empty:
            i=self.turning_lower_times(ticker,frame).searchsorted(pd.Timestamp(entry),side='right')-1
            if i>=0:
                gap=cloud_exit_gap(frame.iloc[i].to_dict(),position.side)
                state['armed']=gap is not None and gap<0
        self.turning_point_cloud_states[key]=state
        return state

    def lower_cloud_exit_reason(self,owner,ticker,position,when):
        if not self.cloud_exit_enabled(position.side):return None
        state=self.turning_cloud_state(owner,ticker,position)
        if state is None:return None
        frame=self.hourly_trend_context.get(ticker)
        if frame is not None and not frame.empty:
            times=self.turning_lower_times(ticker,frame)
            first=times.searchsorted(pd.Timestamp(state['cursor']),side='right');last=times.searchsorted(pd.Timestamp(when),side='right')
            for i in range(first,last):
                cloud_exit_step(state,cloud_exit_gap(frame.iloc[i].to_dict(),position.side))
                state['cursor']=pd.Timestamp(times[i]).isoformat()
        return 'lower_timeframe_ichimoku_cloud_bollinger_cross' if state['triggered'] else None
