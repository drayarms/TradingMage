"""Calendar-backed shading without expanding compressed non-trading gaps."""
import pandas as pd
from matplotlib.patches import Patch
EXTENDED_COLOR='#EEEEEE'
CLOSED_COLOR='#F7F7F7'

def draw_session_shading(ax,axis,sessions,start,end):
    start,end=pd.Timestamp(start),pd.Timestamp(end);used=set()
    ordered=sorted(sessions,key=lambda r:pd.Timestamp(r['start']))
    for row in ordered:
        opened,closed=row.get('regular_open'),row.get('regular_close')
        if opened is None or closed is None:continue
        for lo,hi in ((pd.Timestamp(row['start']),pd.Timestamp(opened)),(pd.Timestamp(closed),pd.Timestamp(row['end']))):
            lo,hi=max(lo,start),min(hi,end)
            if hi>lo:
                ax.axvspan(axis(lo),axis(hi),facecolor=EXTENDED_COLOR,edgecolor='none',zorder=-10)
                used.add('extended')
    for first,second in zip(ordered,ordered[1:]):
        lo,hi=pd.Timestamp(first['end']),pd.Timestamp(second['start'])
        if hi>lo and hi>start and lo<end:
            # ChartTimeAxis maps the entire closed interval to one coordinate.
            ax.axvline(axis(lo),color=CLOSED_COLOR,linewidth=3,zorder=-9)
            used.add('closed')
    return ([Patch(facecolor=EXTENDED_COLOR,label='Extended hours')] if 'extended' in used else [])+([Patch(facecolor=CLOSED_COLOR,label='Closed (compressed)')] if 'closed' in used else [])
