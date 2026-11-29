"""Chronological comparison on the V17 hourly archive. No parameter selection."""
import argparse
from collections import defaultdict
from datetime import datetime, timezone
import json
import numpy as np

FEE = .0005
SLIP = .0005
PENETRATION = .0002


def simulate(features, prices, carry, i, side):
    reference = prices[i, 2]
    atr = features[i, 3]
    entry = reference * (1 - side * atr * .25)
    stop = entry * (1 - side * atr)
    target = entry * (1 + side * atr * 1.5)
    fill = None
    funding = 0.
    mfe = mae = 0.
    for j in range(i + 1, i + 37):
        high, low, close = prices[j]
        favorable, adverse = (high, low) if side == 1 else (low, high)
        if fill is None:
            if j > i + 3:
                break
            if side * (entry-adverse) <= entry*PENETRATION:
                continue
            fill = j
        else:
            funding -= side * carry[j] * close / entry
        if j > fill:
            mfe = max(mfe, side*(favorable/entry-1))
        mae = min(mae, side*(adverse/entry-1))
        if side*(adverse-stop) <= 0:
            kind, exit_price = 'stop', adverse*(1-side*SLIP)
            break
        if j > fill and side*(favorable-target)>target*PENETRATION:
            kind, exit_price = 'target', target
            break
    else:
        kind, exit_price = 'timeout', close*(1-side*SLIP)
    if fill is None:
        return None, i+3
    net = side*(exit_price/entry-1)-FEE*(1+exit_price/entry)+funding
    return (kind, net, j-fill, mfe, mae), j


def summarize(results):
    fills = [row for row in results if row is not None]
    values = np.array([row[1] for row in fills], dtype=float)
    equity = np.r_[1., np.cumprod(1+values)]
    wins = values[values>0]
    losses = values[values<0]
    count = len(fills)
    return dict(attempts=len(results), filled=count, unfilled=len(results)-count,
                target=sum(x[0]=='target' for x in fills), stop=sum(x[0]=='stop' for x in fills),
                timeout=sum(x[0]=='timeout' for x in fills), win_rate=len(wins)/count if count else None,
                average_net=float(values.mean()) if count else None,
                payoff=float(wins.mean()/-losses.mean()) if len(wins) and len(losses) else None,
                profit_factor=float(wins.sum()/-losses.sum()) if len(losses) else None,
                drawdown=float(np.max(1-equity/np.maximum.accumulate(equity))),
                average_hours=float(np.mean([r[2] for r in fills])) if count else None,
                average_mfe=float(np.mean([r[3] for r in fills])) if count else None,
                average_mae=float(np.mean([r[4] for r in fills])) if count else None)


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('archive')
    args=parser.parse_args()
    with np.load(args.archive) as archive:
        output={}
        for symbol in ('BTCUSDT','ETHUSDT'):
            features=archive[symbol+'_features']
            prices=archive[symbol+'_prices']
            clock=archive[symbol+'_clock']
            funding=archive[symbol+'_funding']
            settlements=(clock % (8*3600000))==0
            carry=np.where(settlements,np.nan_to_num(funding,nan=0),0.)
            cut=int(len(clock)*.7)
            for period,start,end in [('earlier',0,cut),('forward',cut,len(clock))]:
                groups=defaultdict(list)
                next_allowed=defaultdict(int)
                for i in range(max(25,start),end-36):
                    r6,_,ema,atr,_,flow=features[i]
                    if not np.isfinite([r6,ema,atr,flow]).all() or not 0<atr<.1: continue
                    if not np.all(np.diff(clock[i-24:i+37])==3600000): continue
                    if abs(ema)>=.002:
                        direction=1 if ema>0 else -1
                        candidates=[('trend',direction),('counter',-direction)]
                        candidates=[(family,side) for family,side in candidates if side*flow>=.05]
                    elif abs(ema)<=.001 and abs(r6)>=atr:
                        candidates=[('range',-1 if r6>0 else 1)]
                    else: continue
                    for family,side in candidates:
                        if i<next_allowed[family]: continue
                        trade,end_at=simulate(features,prices,carry,i,side)
                        groups[family].append(trade)
                        groups[family+'/'+('long' if side==1 else 'short')].append(trade)
                        next_allowed[family]=end_at+1
                date=lambda ts:datetime.fromtimestamp(int(ts)/1000,timezone.utc).isoformat()
                output[symbol+'/'+period]=dict(start=date(clock[start]),end=date(clock[end-1]),
                     funding_observed=int(np.count_nonzero(settlements[start:end] & np.isfinite(funding[start:end]))),results={k:summarize(v) for k,v in groups.items()})
    print(json.dumps(output,indent=2,ensure_ascii=False))


if __name__=='__main__':
    main()
