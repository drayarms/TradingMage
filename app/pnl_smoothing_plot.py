"""Overlay causal working-period EMA and confirmed support/resistance bars."""
import pandas as pd
from catastrophic_pnl import PnlMonitor

def overlay_pnl(ax,result):
    settings=result.get('strategy_settings') or {}
    period=settings.get('catastrophic_pnl_ema_period',12)
    from working_timeframes import pnl_ema_timeframe
    plot_settings=dict(settings,working_timeframe=result.get('working_timeframe',settings.get('working_timeframe','4h')))
    if 'ema_timefrmae_for_plotting_pnl_support_resitance' not in settings:plot_settings['ema_timefrmae_for_plotting_pnl_support_resitance']='working' # Pre-V47 serialized results.
    timeframe=result.get('pnl_ema_timeframe') or pnl_ema_timeframe(plot_settings)
    ema=result.get('ema_pnl_history');levels=result.get('pnl_support_resistance')
    if ema is None:
        history=sorted(result.get('overall_pnl_history') or [],key=lambda r:pd.Timestamp(r['time']))
        from working_timeframes import duration
        monitor=PnlMonitor(period,settings.get('catastrophic_pnl_drop_percent',25),working_interval=duration(timeframe),min_rise_ratio=settings.get('min_current_latest_rise_to_prev_latest_rise_ratio',.5))
        sample_times={pd.Timestamp(t).value for t in result.get('pnl_actual_sample_times',result.get('pnl_sample_times',[]))}
        for row in history:
            stamp=pd.Timestamp(row['time'])
            monitor.observe('plot',stamp,float(row['overall_total_pnl']),sample=stamp.value in sample_times,can_trigger=False)
        ema=monitor.history.get('plot',[]);levels=monitor.levels.get('plot',[])
    shadow=result.get('counterfactual_pnl_history') or []
    if shadow:
        ax.plot([pd.Timestamp(r['time']) for r in shadow],[r['overall_total_pnl'] for r in shadow],label='Catastrophe exits off',color='#8054B3',linestyle='--',linewidth=1.3)
    if not ema:
        if shadow:ax.lines[0].set_label('Running P&L');ax.legend()
        return
    ax.plot([pd.Timestamp(r['time']) for r in ema],[r['ema_pnl'] for r in ema],label=f'{timeframe} EMA {period}'+(' (interpolated gaps)' if any(r.get('is_phantom') for r in ema) else ''),color='#D48806',linewidth=1.6)
    for kind,color in [('support','#178F8F'),('resistance','#C04A83')]:
        points=[r for r in levels or [] if r['kind']==kind]
        if points:ax.plot([pd.Timestamp(r['time']) for r in points],[r['value'] for r in points],linestyle='None',marker='_',markersize=24,markeredgewidth=2,color=color,label=kind.title()+' (known later)')
    if ax.lines:ax.lines[0].set_label('Running P&L')
    ax.legend()
