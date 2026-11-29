from datetime import datetime, timezone
from unittest import TestCase, main
from unittest.mock import patch
from test_v188 import app, market, position


class Trends(TestCase):
    def test_requests_are_read_only_and_symbol_scoped(self):
        self.assertEqual(app.trend_request('/trend'),app.live.SYMS)
        self.assertIsNone(app.trend_request('ETH 롱 보유 중 추세'))
        self.assertIsNone(app.trend_request('이더 롱 예약 추세'))
        for message,symbol in [('/trend btc','BTCUSDT'),('/trend eth','ETHUSDT'),
                               ('이더 추세추종 롱 어떰?','ETHUSDT'),
                               ('BTC 추세 보고 어디서 들어가는 게 좋을지 알려줘','BTCUSDT')]:
            m=market()
            m['symbol']=symbol
            report=dict(market=[m],completed_through_utc=datetime.now(timezone.utc).isoformat())
            with patch.object(app,'manual_report',return_value=report) as fetch, patch.object(app,'put') as save, patch.object(app,'get',return_value='normal'):
                self.assertIn(symbol,app.handle(message))
                fetch.assert_called_once_with((symbol,))
                save.assert_not_called()

    def test_trend_states_and_conflict(self):
        row=dict(direction=1,structure=1,adx=31,plus_di=25,minus_di=14)
        self.assertIn('부족',app.live.trend_state({})[0])
        self.assertEqual(app.live.trend_state(dict(f1d=row,f4h=row))[0],'강한 상승 추세')
        self.assertIn('전환',app.live.trend_state(dict(f1d=row,f4h=dict(row,direction=-1)))[0])
        quiet=dict(row,direction=0,adx=12)
        self.assertIn('박스',app.live.trend_state(dict(f1d=quiet,f4h=quiet))[0])

    def test_structural_plan_and_risk_priority(self):
        m=market(price=100)
        m.update(support=98,resistance=104,position_levels={'f1h':{'low':[98],'high':[104,108]}})
        m['indicators']['f15m']['atr']=.01
        plan=app.trend_strategy(m,1)[0]
        self.assertTrue(plan[2]<plan[1]<m['price']<plan[4][0][0])
        m=market(price=100)
        p=position(side=-1,entry=100,stop=101.585)
        for mode in ('simple','normal','detailed'):
            _,body=app.position_review(p,m,0,mode)
            self.assertIn('추정 손실',body.splitlines()[1])
            self.assertIn('위험 축소',body.splitlines()[0])
            if mode!='detailed': self.assertNotIn('히스토그램/가격',body)


if __name__=='__main__':
    main()
