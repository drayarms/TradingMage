"""Count enabled strategy position episodes, merging additions into each entry."""
import math


def entry_outcomes(books,enabled,marks):
    outcomes=[];unvalued=0
    for owner,book in books.items():
        if not enabled.get(owner,False):continue
        active={}
        for event in book.trade_events:
            kind=event.get('event_type');ticker=event.get('ticker')
            if kind not in {'open','add','close','partial_close'}:continue
            qty=float(event.get('num_shares') or 0);price=float(event.get('price') or 0)
            if qty<=0 or price<=0:continue
            if kind in {'open','add'}:
                side=event.get('position_side') or ('long' if event.get('side') in {'long','buy'} else 'short')
                state=active.setdefault(ticker,dict(side=side,qty=0.,cost=0.,realized=0.))
                state['qty']+=qty;state['cost']+=qty*price
            elif ticker in active:
                state=active[ticker];closed=min(qty,state['qty']);average=state['cost']/state['qty']
                pnl=event.get('realized_delta')
                state['realized']+=float(pnl) if pnl is not None else (price-average)*closed*(1 if state['side']=='long' else -1)
                state['cost']-=average*closed;state['qty']-=closed
                if state['qty']<=1e-9:
                    outcomes.append((state['side'],state['realized']));active.pop(ticker)
        for ticker,state in active.items():
            mark=marks.get(ticker)
            if mark is None or not math.isfinite(mark):unvalued+=1;continue
            pnl=state['realized']+(mark*state['qty']-state['cost'])*(1 if state['side']=='long' else -1)
            outcomes.append((state['side'],pnl))
    groups=[]
    for side in ('long','short'):
        for profitable in (True,False):
            values=[pnl for direction,pnl in outcomes if direction==side and (pnl>0)==profitable]
            groups.append(dict(side=side,profitable=profitable,count=len(values),average_pnl=sum(values)/len(values) if values else None,total_pnl=sum(values)))
    return dict(basis='enabled strategy position episodes; additions combined; closed realized plus open marked-to-market',zero_pnl='nonprofitable',groups=groups,entry_count=len(outcomes),unvalued_open_entries=unvalued)


def outcome_report(summary):
    lines=['Entry profitability (additions combined; open positions marked to market)',f"{'Category':<24} {'Entries':>8} {'Average P&L':>16}"]
    for group in summary['groups']:
        label=('Profitable ' if group['profitable'] else 'Nonprofitable ')+('longs' if group['side']=='long' else 'shorts')
        average='n/a' if group['average_pnl'] is None else f"${group['average_pnl']:,.2f}"
        lines.append(f"{label:<24} {group['count']:>8} {average:>16}")
    if summary['unvalued_open_entries']:lines.append('Unvalued open entries excluded: '+str(summary['unvalued_open_entries']))
    return '\n'.join(lines)+'\n'
