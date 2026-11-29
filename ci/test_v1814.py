from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase, main
from unittest.mock import patch

from test_v1813 import fixture, app


def aligned():
    m=fixture()
    m.update(price=101.70,trend_closed_bars=[[900000,102,101,101.70,-.09]])
    frames=m['trend_frames']
    frames['f1h']=frames['f4h'].copy()
    frames['f15m']=frames['f4h'].copy()
    return m


class EntryDecisions(TestCase):
    def test_gates_and_side_symmetry(self):
        m=aligned()
        plan,_,reasons=app.entry_decision(m)
        self.assertEqual(plan['side'],-1)
        self.assertEqual(len(reasons),3)
        for modify in (
            lambda m:m['trend_frames']['f15m'].update(direction=1),
            lambda m:m['trend_frames']['f1h'].update(structure=0),
            lambda m:m.update(price=98),
            lambda m:m['trend_closed_bars'][0].__setitem__(-1,0),
        ):
            m=aligned()
            modify(m)
            self.assertIsNone(app.entry_decision(m)[0])
        m=aligned()
        for row in m['trend_frames'].values():
            row.update(direction=1,structure=1,plus_di=25,minus_di=14)
        m.update(price=98.3,trend_closed_bars=[[900000,99,98,98.3,.1]])
        self.assertEqual(app.entry_decision(m)[0]['side'],1)

    def test_telegram_question_preserves_positions(self):
        m=aligned()
        m['candidate']=dict(entry_status='조건부')
        report=dict(market=[m],completed_through_utc=datetime.now(timezone.utc).isoformat())
        with TemporaryDirectory() as tmp, patch.object(app,'DB',Path(tmp)/'state.sqlite'), patch.object(app,'manual_report',return_value=report) as fetch:
            app.put('positions',[{'id':12,'symbol':'ETHUSDT'}])
            result=app.handle('이더 지금 들어가?','test')
            fetch.assert_called_once_with(('ETHUSDT',))
            self.assertIn('숏 진입 조건 충족',result.splitlines()[0])
            self.assertIn('지정가',result.splitlines()[1])
            self.assertNotIn('EMA20',result)
            self.assertEqual(app.get('positions')[0]['id'],12)
            self.assertIsNone(app.get('manual_request'))

    def test_simulation_no_lookahead_and_exact_fees(self):
        m=aligned()
        plan=app.entry_decision(m)[0]
        state=app.decision_forward_step({},m,plan)
        self.assertEqual(state['counts'],{'signals':1})
        self.assertEqual(app.decision_forward_step(state,m,plan),state)
        e,s,tp=(plan[k] for k in ('entry','stop','target'))
        m['trend_closed_bars'] += [[1800000,e+.1,e-.1,e,0]]
        state=app.decision_forward_step(state,m,None)
        self.assertEqual(state['counts']['filled'],1)
        m['trend_closed_bars'] += [[2700000,s+.2,tp-.2,e,0]]
        m['trend_bar_opens']={'2700000':s+.1}
        state=app.decision_forward_step(state,m,None)
        x=(s+.1)*(1+app.live.SLIP)
        self.assertEqual(state['counts']['stop'],1)
        self.assertAlmostEqual(state['net'],(e-x)/e-app.live.FEE*(1+x/e))

    def test_unfilled_and_target(self):
        m=aligned()
        plan=app.entry_decision(m)[0]
        start=app.decision_forward_step({},m,plan)
        e,tp=plan['entry'],plan['target']
        m['trend_closed_bars'] += [[1800000,e,e-.3,e-.1,0],[2700000,e,e-.3,e-.1,0]]
        self.assertEqual(app.decision_forward_step(start,m,None)['counts']['unfilled'],1)
        m['trend_closed_bars'][1][1]=e+.1
        m['trend_closed_bars'][2][2]=tp-.1
        result=app.decision_forward_step(start,m,None)
        self.assertEqual(result['counts']['target'],1)
        self.assertAlmostEqual(result['net'],(e-tp)/e-app.live.FEE*(1+tp/e))


if __name__=='__main__':
    main()
