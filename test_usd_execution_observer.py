import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace as NS
from scripts.observe_usd_execution import summarize_book, collect

NOW=datetime(2026,12,2,14,tzinfo=timezone.utc)
def q(x):
    n=round(x*1e9)
    return NS(units=n//10**9,nano=n%10**9)
def level(p,n): return NS(price=q(p),quantity=n)
def instrument(symbol="USDRUBF"):
    return NS(ticker=symbol,uid=symbol,api_trade_available_flag=True,
        min_price_increment=q(.01),min_price_increment_amount=q(10),last_trade_date=NOW+timedelta(days=10))
def book(): return NS(orderbook_ts=NOW,bids=[level(83,1),level(82.99,5)],asks=[level(83.02,5)])

class ObserverTests(unittest.TestCase):
    def test_ruble_units_and_depth(self):
        r=summarize_book(book(),instrument(),NOW)
        self.assertEqual(r['spread_rub'],20)
        self.assertEqual(r['roundtrip_book_cost_two_lots_rub'],50)

    def test_stale_crossed_and_missing_rejected(self):
        for change in [lambda b:setattr(b,'orderbook_ts',NOW-timedelta(seconds=31)),
                       lambda b:setattr(b,'asks',[]),lambda b:setattr(b,'bids',[level(84,1)]),
                       lambda b:setattr(b,'orderbook_ts',NOW+timedelta(seconds=10))]:
            b=book();change(b)
            with self.assertRaises(ValueError):summarize_book(b,instrument(),NOW)

    def test_dated_contract_ruble_units(self):
        i=instrument('SiH7');i.min_price_increment=q(1);i.min_price_increment_amount=q(1)
        b=book();b.bids=[level(84000,5)];b.asks=[level(84002,5)]
        self.assertEqual(summarize_book(b,i,NOW)['spread_rub'],2)

    def client(self):
        # This collaborator has no order-placement/cancellation methods.
        return NS(instruments=NS(future_by=lambda **kw:NS(instrument=instrument(kw['id']))),
            market_data=NS(get_order_book=lambda **kw:book(),
                get_trading_status=lambda **kw:NS(market_order_available_flag=True)),
            orders=NS(get_order_price=lambda request:NS(executed_commission=NS(units=20,nano=0,currency='rub'))))

    def test_read_only_collection(self):
        r=collect(self.client(),'test',['USDRUBF','SiH7'],lambda:NOW)
        self.assertTrue(r['comparable'])
        self.assertEqual(r['instruments']['USDRUBF']['roundtrip_cost_rub'],60)

    def test_error_does_not_expose_details_or_invalidate_other_rows(self):
        c=self.client()
        def find(**kw):
            if kw['id']=='SiH7':raise RuntimeError('private account token')
            return NS(instrument=instrument(kw['id']))
        c.instruments.future_by=find
        r=collect(c,'test',['USDRUBF','SiH7'],lambda:NOW)
        self.assertFalse(r['comparable'])
        self.assertEqual(r['instruments']['USDRUBF']['status'],'ok')
        self.assertNotIn('private',str(r))

    def test_closed_market_and_expired_contract(self):
        c=self.client();c.market_data.get_trading_status=lambda **kw:NS(market_order_available_flag=False)
        self.assertFalse(collect(c,'test',['USDRUBF'],lambda:NOW)['comparable'])
        c=self.client()
        def find(**kw):
            i=instrument();i.last_trade_date=NOW;return NS(instrument=i)
        c.instruments.future_by=find
        self.assertFalse(collect(c,'test',['USDRUBF'],lambda:NOW)['comparable'])

    def test_missing_contract_keeps_other_pair_comparable(self):
        c=self.client()
        def find(**kw):
            if kw['id']=='SiZ6': raise ValueError('expired')
            return NS(instrument=instrument(kw['id']))
        c.instruments.future_by=find
        r=collect(c,'test',['USDRUBF','SiZ6','SiH7'],lambda:NOW)
        self.assertFalse(r['comparable'])
        self.assertTrue(r['pair_comparable']['USDRUBF/SiH7'])
        self.assertFalse(r['pair_comparable']['USDRUBF/SiZ6'])

    def test_pair_age_checked_after_requests(self):
        count=0
        def clock():
            nonlocal count
            count+=1
            return NOW+timedelta(seconds=40 if count>3 else 0)
        self.assertFalse(collect(self.client(),'test',['USDRUBF'],clock)['comparable'])

if __name__=='__main__':unittest.main()
