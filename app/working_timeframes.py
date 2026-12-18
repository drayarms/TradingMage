"""One authoritative strategy and display timeframe mapping."""
import pandas as pd

RELATIONS={'5m':('1m','15m'),'15m':('5m','1h'),'1h':('15m','4h'),'4h':('1h','1d')}
MINUTES={'1m':1,'5m':5,'15m':15,'1h':60,'4h':240,'1d':1440}
PLOT_TIMEFRAMES=tuple(MINUTES)

def duration(tf):return pd.Timedelta(minutes=MINUTES[tf])
def api_timeframe(tf):
    # Alpaca REST accepts canonical timeframe strings (also emitted by TimeFrame).
    if tf=='1d':return '1Day'
    n=MINUTES[tf]
    return str(n//60)+'Hour' if n>=60 else str(n)+'Min'
def history_days(tf,settings):
    count=max(settings.slow_period,settings.fast_period,settings.bollinger_period,52)*5+104
    bars=1 if tf=='1d' else 960/MINUTES[tf]
    return max(14,int(count/bars*7/5)+30)
def from_duration(value):
    return next((tf for tf in MINUTES if duration(tf)==value),'4h')


def pnl_ema_timeframe(settings):
    """Resolve the P&L EMA selection independently from the trade anchor."""
    read=settings.get if isinstance(settings,dict) else lambda key,default=None:getattr(settings,key,default)
    working=read('working_timeframe','4h')
    return read('lower_timeframe',RELATIONS[working][0]) if read('ema_timefrmae_for_plotting_pnl_support_resitance','lower')=='lower' else working


def pnl_ema_completion_kind(settings):
    return 'heikin_ashi_completion' if settings.ema_timefrmae_for_plotting_pnl_support_resitance=='lower' else 'anchor_completion'


def pnl_live_ema_completion(portfolio,ticker,completed,settings):
    if settings.ema_timefrmae_for_plotting_pnl_support_resitance=='lower':
        frame=getattr(portfolio,'hourly_trend_context',{}).get(ticker)
        rows=frame.tail(3).to_dict('records') if frame is not None else []
    else:rows=portfolio.rows.get(ticker,[])[-3:]
    return any(pd.Timestamp(row['completed_at'])==pd.Timestamp(completed) for row in rows)
