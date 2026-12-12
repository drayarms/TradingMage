"""Completed native intraday and regular-exchange-session daily histories."""
import pandas as pd
from working_timeframes import api_timeframe,duration,history_days
from golden_cross_dip_recovery import build_indicator_frame


def normalize(raw,ticker):
    raw=raw.copy()
    if raw.empty:return raw
    if isinstance(raw.index,pd.MultiIndex):
        raw=raw.xs(ticker,level='symbol') if 'symbol' in raw.index.names else raw.set_axis(raw.index.get_level_values('timestamp'))
    if 'symbol' in raw:raw=raw.loc[raw.symbol==ticker]
    raw.index=pd.to_datetime(raw.index,utc=True)
    return raw.loc[~raw.index.duplicated(keep='last')].sort_index()


class TimeframeHistory:
    def __init__(self,api,settings,tf):self.api,self.settings,self.tf=api,settings,tf
    def _fetch(self,ticker,start,end):
        start,end=pd.Timestamp(start),pd.Timestamp(end)
        # Daily stocks follow the regular exchange session. Aggregate 15m RTH
        # bars instead of mixing pre/post-market native daily aggregates.
        requested='15m' if self.tf=='1d' else self.tf
        raw=normalize(self.api.get_bars(ticker,api_timeframe(requested),start=start.isoformat(),end=end.isoformat(),adjustment='raw').df,ticker)
        if raw.empty:return raw
        raw=raw.loc[(raw.index>=start)&(raw.index+duration(requested)<=end)].copy()
        if self.tf!='1d':
            raw['completed_at']=raw.index+duration(self.tf)
            return raw
        from backtest_sessions import BacktestSessions
        calendar=BacktestSessions.load(self.api,start,end)
        records=[];index=[]
        local_dates=raw.index.tz_convert('America/New_York').date
        for day,bounds in sorted(calendar.days.items()):
            opening,closing=bounds[1:3]
            if closing>end:continue
            session=raw.loc[(local_dates==day)&(raw.index>=opening)&(raw.index+duration('15m')<=closing)]
            if session.empty:continue
            records.append(dict(open=float(session.open.iloc[0]),high=float(session.high.max()),low=float(session.low.min()),close=float(session.close.iloc[-1]),volume=float(session.volume.sum()) if 'volume' in session else 0.,completed_at=closing.tz_convert('UTC')))
            index.append(opening.tz_convert('UTC'))
        return pd.DataFrame(records,index=pd.DatetimeIndex(index))
    def get_frame(self,ticker,start,end):
        start,end=pd.Timestamp(start),pd.Timestamp(end)
        if start.tzinfo is None or end.tzinfo is None or start>end:raise ValueError('Historical bounds must be ordered timezone-aware dates')
        raw=self._fetch(ticker,start-pd.Timedelta(days=history_days(self.tf,self.settings)),end)
        return build_indicator_frame(raw,self.settings,duration(self.tf))
