"""One color per action; one shape per strategy and position side."""
ENTRY_COLOR='#16BDB4'
EXIT_COLOR='#E83E8C'

def position_side(event):
	return event.get('position_side') or ('long' if str(event.get('side','long')) in {'long','buy','sell'} else 'short')

def trade_marker(event):
	owner=event.get('strategy_type','trend');long=position_side(event)=='long'
	if owner=='turning_point_range' or owner.startswith('turning_point_range_'):return '*' if long else 'p'
	if owner=='lower_timeframe_trend' or owner.startswith('lower_timeframe_trend_'):return '+' if long else 'x'
	return ('d' if long else 's') if owner=='range_zone_2' else ('2' if long else '1') if owner=='range' else ('^' if long else 'v')

def legend_styles():
	for owner,label in (('turning_point_range','Turning point range'),('trend','Trend'),('range','Range'),('range_zone_2','Range Zone 2'),('lower_timeframe_trend','Lower timeframe trend')):
		for side in ('long','short'):
			for action,color in (('entry',ENTRY_COLOR),('exit',EXIT_COLOR)):
				yield label+' '+side+' '+action,trade_marker(dict(strategy_type=owner,position_side=side)),color
