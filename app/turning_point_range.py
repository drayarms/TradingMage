"""Separate long/short range books trading causally confirmed anchor MA turns."""
import math
import pandas as pd
from chart_data import heikin_ashi
from turning_point_displacement import displacement_exceeded,DISPLACEMENT_REASON,DISPLACEMENT_FLAG

OWNERS=('turning_point_range_long','turning_point_range_short')


def turning_point_events(points):
    result=[]
    for point in points:
        kind=point.get('turning_point_type');confirmed=point.get('confirmed_at')
        if kind not in ('minimum','maximum') or confirmed is None:continue
        stamp=pd.Timestamp(confirmed);side='long' if kind=='minimum' else 'short'
        identity=kind+':'+stamp.isoformat()+':'+pd.Timestamp(point['time']).isoformat()
        result.append(dict(id=identity,confirmed_at=stamp,side=side,point_time=point['time']))
    return sorted({r['id']:r for r in result}.values(),key=lambda r:(r['confirmed_at'],r['id']))



def attach_turning_point_ha(frame):
    out=frame.copy();ha=heikin_ashi(out)
    out['turning_point_ha_color']=[1 if r.close>r.open else -1 if r.close<r.open else 0 for r in ha.itertuples()]
    for side,wanted in (('long',1),('short',-1)):
        last=None;values=[]
        for when,color in zip(out.completed_at,out.turning_point_ha_color):
            if color!=wanted:last=pd.Timestamp(when)
            values.append(last)
        out['turning_point_last_break_'+side]=values
    return out


class TurningPointRangePolicy:
    def turning_point_ha_color(self,ticker,when):
        index=self.times.get(ticker)
        if index is None:return None
        i=index.searchsorted(pd.Timestamp(when).value,side='right')-1
        return self.rows[ticker][i].get('turning_point_ha_color') if i>=0 else None

    def turning_point_streak_broken_since(self,ticker,side,after,when):
        times=self.times.get(ticker)
        if times is None or after is None:return False
        i=times.searchsorted(pd.Timestamp(when).value,side='right')-1
        last=self.rows[ticker][i].get('turning_point_last_break_'+side) if i>=0 else None
        return pd.notna(last) and pd.Timestamp(last)>pd.Timestamp(after)

    def displacement_exit_event(self,owner,event,position,price=None,row=None):
        key=(owner,event['ticker']);previous=self.blocked_exit_intents.get(key)
        latched=previous is not None and previous[1] is position and previous[0].get(DISPLACEMENT_FLAG)
        triggered=bool(event.get(DISPLACEMENT_FLAG)) or bool(latched)
        if not triggered:
            if row is None:_,row=self.context(event['ticker'],event['received_dt'])
            if row is None:return None
            if price is None:
                try:price=float(event['_decision_price']) if event.get('_limit_fill') and event.get('_decision_price') is not None else float(self.bt._get_simulated_quote(self.books[owner],event)['market'])
                except (ValueError,KeyError,TypeError):return None
            triggered=displacement_exceeded(position.side,price,row,self.settings.max_price_displacement_outside_bollinger_to_bollinger_gap_ratio)
        if not triggered:return None
        clean={k:v for k,v in event.items() if k not in {'_limit_fill','_execution_fill_price'}}
        clean.update(exit_reason=DISPLACEMENT_REASON,**{DISPLACEMENT_FLAG:True})
        if not latched:
            # Upgrade any existing remembered exit in place, including callers
            # currently iterating that original intent.
            if previous is not None and previous[1] is position:
                previous[0].clear();previous[0].update(clean)
            else:self.blocked_exit_intents[key]=(clean,position)
        event.update(exit_reason=DISPLACEMENT_REASON,**{DISPLACEMENT_FLAG:True})
        pending=self.limit_orders.pending.get(key)
        if pending and not pending['event'].get(DISPLACEMENT_FLAG):
            if event.get('_limit_fill') and pending['exit_order']:
                pending['event'].update(exit_reason=DISPLACEMENT_REASON,**{DISPLACEMENT_FLAG:True})
            else:self.limit_orders.finish(key,event['received_dt'],'superseded_by_displacement_exit')
        return dict(event)

    def turning_point_exit_allowed(self,owner,event):
        key=(owner,event['ticker']);position=self.books[owner].positions.get(event['ticker'])
        if position is None:return True
        if self.emergency_exit_event(owner,event,position) is not None:return True
        if self.displacement_exit_event(owner,event,position) is not None:return True
        if not self.settings.block_range_turning_point_exit_on_favorable_working_timeframe_streak:return True
        color=self.turning_point_ha_color(event['ticker'],event['received_dt'])
        if color in (-1,0,1) and color!=(1 if position.side=='long' else -1):return True
        previous=self.blocked_exit_intents.get(key)
        if previous is None or previous[1] is not position:
            clean={k:v for k,v in event.items() if k not in {'_limit_fill','_execution_fill_price','_higher_blocked_at'}}
            self.blocked_exit_intents[key]=(clean,position)
        pending=self.limit_orders.pending.get(key)
        if pending and pending['exit_order']:self.limit_orders.finish(key,event['received_dt'],'blocked_by_favorable_working_timeframe_ha')
        self.limit_orders.closed_exit_intents.pop(key,None)
        return False

    def turning_point_universal_blocked(self,ticker,side,when):
        frame=self.hourly_trend_context.get(ticker)
        if frame is None or frame.empty:return False
        name='turning_point_universal_block_'+side
        if name not in frame:return False
        i=pd.DatetimeIndex(frame.completed_at).searchsorted(pd.Timestamp(when),side='right')-1
        return bool(frame.iloc[i][name]) if i>=0 else False

    def turning_point_floor(self,ticker,when):
        if ticker not in self.turning_point_range_floors:
            _,row=self.context(ticker,when)
            floor=self.turning_point_start
            if floor is None:floor=row.get('completed_at') if row else when
            self.turning_point_range_floors[ticker]=pd.Timestamp(floor).isoformat()
        return pd.Timestamp(self.turning_point_range_floors[ticker])

    def turning_point_candidates(self,owner,ticker,when):
        floor=self.turning_point_floor(ticker,when);used=self.turning_point_range_consumed.get((owner,ticker),set())
        side='long' if owner==OWNERS[0] else 'short'
        known=[p for p in self.turning_point_range_events.get(ticker,[]) if floor<=p['confirmed_at']<=pd.Timestamp(when)]
        # Every confirmed next point expires the previous opportunity, regardless of side.
        latest=known[-1] if known else None
        if latest is not None:
            seen=self.turning_point_latest_seen.get(ticker)
            if seen and (latest['confirmed_at']<pd.Timestamp(seen['confirmed_at']) or latest['confirmed_at']==pd.Timestamp(seen['confirmed_at']) and latest['id']!=seen['id']):return []
            self.turning_point_latest_seen[ticker]=dict(id=latest['id'],confirmed_at=latest['confirmed_at'].isoformat())
        return [latest] if latest is not None and latest['side']==side and latest['id'] not in used else []

    def prepare_turning_point_range_entry(self,owner,ticker,side,event):
        expected='long' if owner==OWNERS[0] else 'short'
        if side!=expected or self.settings.strategy_mode not in ('both','golden_cross' if side=='long' else 'death_cross'):return False
        if self.emergency_latched(owner,ticker,self.books[owner].positions.get(ticker)):return False
        if getattr(self.settings,'block_range_turning_point_entry_on_opposing_trendy_conditions',True):
            from turning_point_trendy_conditions import trendy_entry_block_reason
            _,row=self.context(ticker,event['received_dt'])
            if trendy_entry_block_reason(side,event.get('_decision_price',event.get('price')),row):return False
        if event.get('_turning_point_second_chance'):return self.prepare_turning_point_second_chance(owner,ticker,side,event)
        if not any(p['id']==event.get('_turning_point_range_id') for p in self.turning_point_candidates(owner,ticker,event['received_dt'])):return False
        point=next(p for p in self.turning_point_candidates(owner,ticker,event['received_dt']) if p['id']==event['_turning_point_range_id'])
        wanted=1 if side=='long' else -1
        if self.turning_point_ha_color(ticker,point['confirmed_at'])!=wanted or self.turning_point_ha_color(ticker,event['received_dt'])!=wanted or self.turning_point_streak_broken_since(ticker,side,point['confirmed_at'],event['received_dt']):
            self.turning_point_range_consumed.setdefault((owner,ticker),set()).add(point['id'])
            return False
        if self.settings.block_range_turning_point_entry_on_lower_timeframe_universals:
            point=next(p for p in self.turning_point_candidates(owner,ticker,event['received_dt']) if p['id']==event['_turning_point_range_id'])
            # Check both confirmation and fill time: released opportunities never revive.
            if self.turning_point_universal_blocked(ticker,side,point['confirmed_at']) or self.turning_point_universal_blocked(ticker,side,event['received_dt']):
                self.turning_point_range_consumed.setdefault((owner,ticker),set()).add(point['id'])
                return False
        if self.settings.delay_range_turning_point_entry_on_advanced_lower_timeframe_streak and self.lower_entry_is_delayed(ticker,side,event['received_dt']):return False
        # No inherited range, trend, wickless, spacing or exposure guards.
        return self.precedence_allowed(owner,ticker,event)

    def turning_point_range_filled(self,owner,ticker,event):
        self.record_turning_point_entry_fill(owner,ticker,event)
        self.turning_point_range_consumed.setdefault((owner,ticker),set()).add(event['_turning_point_range_id'])
        position=self.books[owner].positions.get(ticker)
        if position is not None:self.turning_emergency_state(owner,ticker,position,event.get('_execution_fill_price',event['price']))
        if position is not None and self.cloud_exit_enabled(position.side):self.turning_cloud_state(owner,ticker,position)

    def process_turning_point_range(self,ticker,when,entries=False):
        self.turning_retry_cycle(ticker,when)
        for owner in OWNERS:
            if not self.active(owner):continue
            book=self.books[owner];side='long' if owner==OWNERS[0] else 'short';position=book.positions.get(ticker)
            index,row=self.context(ticker,when)
            if row is None:continue
            event=self.range_event(ticker,when)
            try:quote=self.bt._get_simulated_quote(book,event);market=float(quote['market'])
            except (ValueError,KeyError,TypeError):continue
            if not entries:
                if position is None:continue
                forced=self.emergency_exit_event(owner,event,position,market) or self.displacement_exit_event(owner,event,position,market,row)
                if forced is not None:
                    if self.bt._close_position(book,forced):
                        if book.trade_events:book.trade_events[-1]['exit_reason']=forced['exit_reason']
                        self.sync(owner)
                    continue
                color=row.get('turning_point_ha_color')
                cloud_reason=self.lower_cloud_exit_reason(owner,ticker,position,when) if self.cloud_exit_enabled(position.side) else None
                reason='favorable_ha_streak_ended' if (color in (-1,0,1) and color!=(1 if side=='long' else -1)) or self.turning_point_streak_broken_since(ticker,side,getattr(position,'entry_time',None),when) else None
                reason=cloud_reason or reason
                if reason and self.bt._close_position(book,dict(event,exit_reason='turning_point_'+reason)):
                    if book.trade_events:book.trade_events[-1]['exit_reason']='turning_point_'+reason
                    self.sync(owner)
                continue
            retry=self.turning_point_retry_event(owner,ticker,when,market)
            candidates=[retry] if retry is not None else self.turning_point_candidates(owner,ticker,when)
            for point in candidates:
                price=self.bt._get_execution_price(quote,'buy' if side=='long' else 'sell')
                if not math.isfinite(price) or price<=0:break
                entry=dict(event,price=price,_decision_price=market,entry_trigger='turning_point_'+('minimum' if side=='long' else 'maximum'),_turning_point_range_id=point['id'],turning_point_confirmed_at=point['confirmed_at'].isoformat(),turning_point_candle_time=point['point_time'])
                if point.get('_turning_point_second_chance'):
                    entry.update(_turning_point_second_chance=point['_turning_point_second_chance'],_turning_point_second_chance_exit_at=point['_turning_point_second_chance_exit_at'],_turning_point_second_chance_generation=point['_turning_point_second_chance_generation'],entry_trigger='turning_point_second_chance_'+point['_turning_point_second_chance'])
                if not self.prepare_entry(owner,ticker,side,entry):
                    if point['id'] in self.turning_point_range_consumed.get((owner,ticker),set()):continue
                    break
                quantity=self.base/price
                if self.limit_orders.submit(owner,entry,side,quantity):break
                if not self.bt._open_or_add_position(book,entry,side,quantity):break
                self.turning_point_range_filled(owner,ticker,entry)
                if book.trade_events:book.trade_events[-1].update(entry_trigger=entry['entry_trigger'],turning_point_confirmed_at=entry['turning_point_confirmed_at'],turning_point_candle_time=entry['turning_point_candle_time'])
                self.sync(owner)
