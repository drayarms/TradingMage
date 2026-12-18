"""Historical data replay and independent catastrophe-off ledger reporting."""
from copy import deepcopy
import pickle

def copy_historical_response(value):
    """Deep-copy SDK entities without querying an uninitialized entity.

    Alpaca Entity.__getattr__ reads _raw. Python's ordinary deepcopy asks
    a newly allocated entity for __setstate__ before restoring _raw, which
    recurses. Seed initialized entity copies in deepcopy's memo first.
    Keep response types, raw data and cached attributes intact.
    """
    memo={}
    seen=set()
    entities=[]
    def prepare(item):
        identity=id(item)
        if identity in seen:return
        seen.add(identity)
        is_entity=any(cls.__name__=='Entity' and cls.__module__=='alpaca_trade_api.entity'
                      for cls in type(item).__mro__)
        if is_entity:
            clone=object.__new__(type(item))
            memo[identity]=clone
            attributes=object.__getattribute__(item,'__dict__')
            entities.append((clone,attributes))
            prepare(attributes)
        elif isinstance(item,dict):
            for key,child in item.items():prepare(key);prepare(child)
        elif isinstance(item,(list,tuple,set,frozenset)):
            for child in item:prepare(child)
    prepare(value)
    for clone,attributes in entities:
        object.__getattribute__(clone,'__dict__').update(deepcopy(attributes,memo))
    return deepcopy(value,memo)

class HistoricalReplayAPI:
    """Cache successful historical read calls; return private copies to each replay.

    Only used by the read-only backtest data adapter, never the live broker.
    """
    def __init__(self,api):
        self.api=api
        self.responses={}
    def __getattr__(self,name):
        value=getattr(self.api,name)
        if not callable(value):return value
        def read(*args,**kwargs):
            key=(name,pickle.dumps((args,kwargs),protocol=4))
            if key not in self.responses:
                self.responses[key]=copy_historical_response(value(*args,**kwargs))
            return copy_historical_response(self.responses[key])
        return read

def attach_counterfactual(actual,shadow):
    # Snapshot once. Overlay arrays and audit ledger may share this completed
    # snapshot; neither contains references to a running portfolio's state.
    snapshot=deepcopy(shadow)
    actual['counterfactual_pnl_history']=snapshot.get('overall_pnl_history',[])
    for section in ('strategy_pnl_results','strategy_results','direction_results'):
        for name,report in actual.get(section,{}).items():
            report['counterfactual_pnl_history']=snapshot.get(section,{}).get(name,{}).get('overall_pnl_history',[])
    actual['counterfactual_ledger']={key:snapshot.get(key) for key in (
        'strategy_settings','overall_pnl_history','ticker_pnl_history','strategy_pnl_results',
        'strategy_results','direction_results','trade_events','open_positions','realized_pnl',
        'unrealized_pnl','pending_execution_orders','pending_exit_intents','execution_order_events')}
