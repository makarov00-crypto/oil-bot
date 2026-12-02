import argparse,json,sys,statistics,math,csv
from pathlib import Path
from datetime import datetime,timedelta
from types import SimpleNamespace
import pandas as pd
parser=argparse.ArgumentParser(description='Разовая проверка мини-нефти по сохранённым данным, без запросов к брокеру')
parser.add_argument('--report-dir',type=Path,required=True)
P=parser.parse_args().report_dir.resolve()
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
import bot_oil_main as m
from strategies.reversal_1h import evaluate_signal

def load(name):return json.loads((P/'data'/name).read_text())
def value(v):return float(v['value'])
def dt(v):return datetime.fromisoformat(v.replace('Z','+00:00'))
def sweep(levels,n):
    left=n;total=0
    for level in levels:
        q=min(left,int(level['quantity']));total+=q*value(level['price']);left-=q
        if not left:return total/n
    raise ValueError('Недостаточная глубина')

result={'execution':[],'history':{},'trades':[],'signals':{}}
for symbol in ['BRF7','BMF7']:
    d=load(symbol+'.json');ins=d['future']['instrument'];book=d['book']
    multiplier=value(ins['minPriceIncrementAmount'])/value(ins['minPriceIncrement'])
    for quantity,quotes in d['quotes'].items():
        n=int(quantity);buy=sweep(book['asks'],n);sell=sweep(book['bids'],n)
        spread=(buy-sell)*n*multiplier;fees=sum(value(quotes[side]['executedCommission']) for side in ['BUY','SELL'])
        result['execution'].append({'symbol':symbol,'quantity':n,'equivalent_BR':n/(10 if symbol=='BMF7' else 1),
            'buy_price':buy,'sell_price':sell,'book_at':book['orderbookTs'],
            'margin_buy':value(quotes['BUY']['extraFuture']['initialMargin']),
            'margin_sell':value(quotes['SELL']['extraFuture']['initialMargin']),
            'book_cost':round(spread,2),'fees':round(fees,2),'total_cost':round(spread+fees,2),
            'risk_at_one_dollar_stop':round(n*multiplier,2)})

def frame(symbol):
    d=load(symbol+'.json');cs=d.get('candles',{})
    if isinstance(cs,dict):cs=cs['candles']
    rows=[dict(time=pd.Timestamp(c['time']),volume=int(c['volume']),**{k:value(c[k]) for k in ['open','high','low','close']}) for c in cs if c['isComplete']]
    return pd.DataFrame(rows).sort_values('time').drop_duplicates('time')

for standard,mini in [('BRZ6','BMZ6'),('BRF7','BMF7')]:
    a=frame(standard);b=frame(mini);joined=a.merge(b,on='time',suffixes=('_br','_bm'))
    diff=(joined.close_bm-joined.close_br).abs()
    result['history'][standard+'/'+mini]={'standard_hours':len(a),'mini_hours':len(b),'common_hours':len(joined),
        'median_price_gap':diff.median(),'p95_price_gap':diff.quantile(.95),'max_price_gap':diff.max(),
        'standard_barrels':int(a.volume.sum())*10,'mini_barrels':int(b.volume.sum()),
        'standard_median_hour_barrels':a.volume.median()*10,'mini_median_hour_barrels':b.volume.median(),
        'close_correlation':joined.close_br.corr(joined.close_bm)}

raw=load('endpoints.json');trades=load('trades.json')
for t in trades:
    row={'id':t['id'],'side':t['side'],'entry':t['entry'],'exit':t['exit'],'actual_net':t['base_net']}
    endpoints={}
    for event in ['entry','exit']:
        maps={s:{c['time']:c for c in raw[str(t['id'])][event][s]['candles'] if c['isComplete']} for s in ['BRZ6','BMZ6']}
        common=sorted(set(maps['BRZ6'])&set(maps['BMZ6']))
        common=[x for x in common if dt(t[event])<=dt(x)<=dt(t[event])+timedelta(minutes=2)]
        if not common:raise ValueError(('Missing endpoint',t['id'],event))
        at=common[0];endpoints[event]={'at':at,**{s:value(maps[s][at]['open']) for s in maps}}
    row['matched']=endpoints
    # Price-only diagnostic in dollars per 10 barrels. No ruble FX assumptions.
    row['price_difference_usd']=round(t['sign']*((endpoints['exit']['BMZ6']-endpoints['entry']['BMZ6'])-(endpoints['exit']['BRZ6']-endpoints['entry']['BRZ6']))*10,4)
    row['initial_risk_rub']=round(t['risk']*t['rub_per_point'],2)
    result['trades'].append(row)

# Replay the same current oil entry formula on each independent candle series.
# No execution, news, allocation, open-position management or PnL simulation.
a=frame('BRZ6');b=frame('BMZ6');instrument=SimpleNamespace(symbol='BRF7');signals={}
for symbol,source in [('BRZ6',a),('BMZ6',b)]:
    rows={}
    for i in range(100,len(source)):
        end=source.iloc[i].time+pd.Timedelta(hours=1)
        window=source.iloc[:i+1];window=window[window.time>=end-pd.Timedelta(hours=241)]
        assert (window.time+pd.Timedelta(hours=1)<=end).all()
        df=m.add_indicators(window,include_ema200=False)
        signal,reason=evaluate_signal(df,SimpleNamespace(),instrument,'')
        rows[source.iloc[i].time.isoformat()]={'signal':signal,'reason':reason}
    signals[symbol]=rows
times=sorted(set(signals['BRZ6'])&set(signals['BMZ6']))
active=[at for at in times if any(signals[s][at]['signal']!='HOLD' for s in signals)]
disagree=[at for at in active if signals['BRZ6'][at]['signal']!=signals['BMZ6'][at]['signal']]
result['signals']={'common_hours_after_warmup':len(times),'any_signal_hours':len(active),'disagree_hours':len(disagree),
    'standard_signals':sum(signals['BRZ6'][at]['signal']!='HOLD' for at in times),
    'mini_signals':sum(signals['BMZ6'][at]['signal']!='HOLD' for at in times),
    'both_same_signal':len(active)-len(disagree),
    'disagreements':[{'at':at,**{s:signals[s][at] for s in signals}} for at in disagree]}
result['checks']={'matched_trades':len(trades),'no_future_bars':True,'price_comparison_excludes_fees_and_funding':True}
(P/'data/results.json').write_text(json.dumps(result,ensure_ascii=False,indent=2))
print(json.dumps({**result,'signals':{k:v for k,v in result['signals'].items() if k!='disagreements'}},ensure_ascii=False,indent=2))
