from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase, main
from unittest.mock import patch

from test_v188 import app, market


def fixture():
    row=dict(direction=-1,structure=-1,adx=31,plus_di=14,minus_di=25)
    m=market(price=100)
    m.update(symbol='ETHUSDT',support=98,resistance=102,completed_1m_close=100,
             position_levels={'f1h':{'low':[94,98],'high':[102,106]}},
             trend_frames={'f1d':row,'f4h':row,'f15m':dict(row,direction=1)},
             trend_closed_bars=[[900000,101,99,100,-.1]],last_open_ms=1)
    m['indicators']['f15m'].update(atr=.01,flow=-.1,rsi=35)
    return m


class Decision(TestCase):
    def test_trade_comparison_and_format(self):
        m=fixture()
        stamp=datetime.now(timezone.utc).isoformat()
        reply=app.trend_review(m,stamp,'normal')
        self.assertIn('조건부 대기 / 상위·단기 충돌',reply.splitlines()[1])
        for item in ('현재가 즉시 진입','지지 이탈 후 재시험','저항 반등 실패','상승 전환 확인','관망'):
            self.assertIn(item,reply)
        self.assertNotIn('EMA 20/50/200',reply)
        self.assertIn('EMA 20/50/200',app.trend_review(m,stamp,'detailed'))
        self.assertIn('성과 표시 보류',reply)
        for plan in app.trend_scenarios(m,-1):
            if plan['rr'] is not None:
                self.assertGreater(plan['side']*(plan['entry']-plan['stop']),0)
                self.assertGreater(plan['side']*(plan['target']-plan['entry']),0)

    def test_query_comparison_and_existing_data(self):
        m=fixture()
        with TemporaryDirectory() as tmp, patch.object(app,'DB',Path(tmp)/'database.sqlite'):
            app.put('positions',[{'id':1}])
            self.assertFalse(app.observe_trend(m,'test')[0])
            previous=app.observe_trend(m,'test')[0]
            m.update(last_open_ms=2,completed_1m_close=97)
            m['indicators']['f15m']['flow']=-.30
            changes=app.trend_changes(previous,app.trend_snapshot(m))
            self.assertIn('지지 하향 이탈',changes)
            self.assertIn('-30.0%',changes)
            self.assertEqual(app.get('positions'),[{'id':1}])
            self.assertFalse(app.observe_trend(m,'other')[0])

    def test_forward_confirm_then_fill_and_stop_first(self):
        m=fixture()
        state=app.trend_forward_step({},m)
        p=state['pending'][0]
        self.assertEqual(p['entry'],app.trend_strategy(m,-1)[0][1])
        a,e=p['anchor'],p['entry']
        m['trend_closed_bars']+=[[1800000,a+.02,a-1,a-.3,-.1]]
        state=app.trend_forward_step(state,m)
        self.assertIn('confirmed',state['pending'][0])
        self.assertNotIn('filled',state['pending'][0])
        m['trend_closed_bars']+=[[2700000,e+.05,e-.3,e-.1,-.1]]
        state=app.trend_forward_step(state,m)
        self.assertEqual(state['counts']['filled'],1)
        m['trend_closed_bars']+=[[3600000,p['stop']+.1,p['target']-.1,e,-.1]]
        state=app.trend_forward_step(state,m)
        self.assertEqual(state['counts'],{'filled':1,'stop':1})
        self.assertEqual(app.trend_forward_step(state,m),state)

    def test_forward_does_not_invent_fills(self):
        m=fixture()
        state=app.trend_forward_step({},m)
        p=state['pending'][0]
        a=p['anchor']
        m['trend_closed_bars']+=[[1800000,a+.3,a-.2,a+.1,.1]]
        self.assertEqual(app.trend_forward_step(state,m)['counts'],{'no_entry':1})
        m['trend_closed_bars']=[[2700000,a+.3,a-.2,a+.1,.1]]
        self.assertEqual(app.trend_forward_step(state,m)['counts'],{'gap':1})


if __name__=='__main__':
    main()
