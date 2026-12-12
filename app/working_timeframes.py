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
