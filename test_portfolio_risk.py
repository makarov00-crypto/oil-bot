import unittest
from types import SimpleNamespace as NS
from unittest.mock import patch

import bot_oil_main as bot
from portfolio_risk import Exposure, allowed_quantity


class PortfolioRiskTests(unittest.TestCase):
    def candidate(self, symbol, risk=500, quantity=1, score=.8):
        return dict(symbol=symbol, signal="LONG", priority_score=score,
                    entry_edge_score=.8, allocator_quantity=quantity,
                    instrument_class="базовый", requested_margin_rub=1000*quantity,
                    allocatable_margin_rub=10000, risk_per_contract_rub=risk)

    def test_best_currency_is_selected_without_disabling_other_symbols(self):
        selected, deferred = bot.rank_cycle_entry_candidates(
            [self.candidate("USDRUBF", score=.7), self.candidate("CNYRUBF", score=.8)],
            portfolio_exposures=[], group_risk_limit_rub=5000,
        )
        self.assertEqual([x['symbol'] for x in selected], ['CNYRUBF'])
        self.assertEqual(deferred[0]['defer_kind'], 'portfolio_risk')
        self.assertIn('CNYRUBF', deferred[0]['defer_reason'])

    def test_existing_currency_blocks_next_cycle_and_opposite_direction(self):
        candidate = self.candidate('CNYRUBF'); candidate['signal'] = 'SHORT'
        selected, deferred = bot.rank_cycle_entry_candidates(
            [candidate], portfolio_exposures=[Exposure('USDRUBF', 'fx', 1, 700)],
            group_risk_limit_rub=5000,
        )
        self.assertFalse(selected)
        self.assertTrue(deferred[0]['portfolio_risk_blocked'])

    def test_group_capacity_cannot_round_minimum_lot_up(self):
        q, reason = allowed_quantity('SRZ6', 'equity', 1, 601,
            [Exposure('RNZ6', 'equity', 1, 4400)], 5000)
        self.assertEqual(q, 0)
        self.assertIn('4400.00', reason)

    def test_exact_capacity_and_reduced_quantity(self):
        self.assertEqual(allowed_quantity('SRZ6','equity',3,300,
            [Exposure('RNZ6','equity',1,4400)],5000)[0],2)

    def test_unknown_risk_fails_closed_even_in_another_group(self):
        self.assertEqual(allowed_quantity('SRZ6','equity',1,300,
            [Exposure('BRF7','energy',1,0)],5000)[0],0)
        self.assertEqual(allowed_quantity('SRZ6','equity',1,float('nan'),[],5000)[0],0)

    def test_risk_blocked_candidate_cannot_rotate_an_existing_position(self):
        c=self.candidate('SRZ6',quantity=0)
        c['portfolio_risk_blocked']=True
        with patch.object(bot,'load_state') as state:
            self.assertIsNone(bot.select_capital_rotation_plan(
                [bot.InstrumentConfig('RNZ6','RN','Роснефть')], [c]))
            state.assert_not_called()

    def test_selected_equity_risk_is_reserved_for_next_candidate(self):
        selected, deferred = bot.rank_cycle_entry_candidates(
            [self.candidate('SRZ6',risk=3000), self.candidate('RNZ6',risk=3000)],
            portfolio_exposures=[],group_risk_limit_rub=5000)
        self.assertEqual(len(selected),1)
        self.assertEqual(deferred[0]['defer_kind'],'portfolio_risk')

    def test_capacity_reduction_is_used_by_subsequent_candidates(self):
        selected, deferred = bot.rank_cycle_entry_candidates(
            [self.candidate('SRZ6',risk=700,quantity=3,score=.9), self.candidate('RNZ6',risk=700)],
            portfolio_exposures=[Exposure('LKZ6','equity',1,3500)],group_risk_limit_rub=5000)
        self.assertEqual(selected[0]['allocator_quantity'],2)
        self.assertEqual(len(selected),1)


class PortfolioSnapshotTests(unittest.TestCase):
    def setUp(self):
        self.watchlist=[bot.InstrumentConfig('USDRUBF','USD','Доллар'),bot.InstrumentConfig('CNYRUBF','CNY','Юань')]
        self.states={i.symbol:bot.InstrumentState() for i in self.watchlist}
        self.config=NS(account_id='test',portfolio_risk_enabled=True,max_group_risk_pct=.01)
        self.positions=[];self.orders=[]
        self.client=NS(operations=NS(get_portfolio=lambda **kw:NS(positions=self.positions)),
                       orders=NS(get_orders=lambda **kw:NS(orders=self.orders)))
        self.patches=[patch.object(bot,'load_state',side_effect=lambda s:self.states[s]),
                      patch.object(bot,'load_cash_manager_state',return_value=bot.CashManagerState()),
                      patch.object(bot,'get_account_snapshot',return_value=NS(total_portfolio=500000))]
        for p in self.patches:p.start();self.addCleanup(p.stop)

    def position(self,figi='USD',qty=1,kind='futures'):
        return NS(figi=figi,quantity=NS(units=qty,nano=0),instrument_type=kind)

    def snapshot(self):return bot.get_portfolio_risk_snapshot(self.client,self.config,self.watchlist)[0]

    def test_partial_open_reserves_requested_quantity_once(self):
        s=self.states['USDRUBF'];s.position_qty=1;s.pending_order_action='OPEN'
        s.pending_order_id='o';s.pending_order_qty=2;s.entry_risk_rub=1000;s.last_entry_allocator_quantity=2
        self.positions=[self.position()]
        self.orders=[NS(figi='USD',order_id='o',lots_requested=2,lots_executed=1)]
        self.assertEqual(self.snapshot(),[Exposure('USDRUBF','fx',2,1000)])
        self.positions=[self.position(qty=2)]
        self.assertEqual(self.snapshot(),[Exposure('USDRUBF','fx',3,1500)])

    def test_pending_open_with_no_broker_order_yet_reserves_risk(self):
        s=self.states['USDRUBF'];s.pending_order_action='OPEN';s.pending_order_qty=1
        s.last_allocator_risk_per_contract_rub=700
        self.assertEqual(self.snapshot(),[Exposure('USDRUBF','fx',1,700)])

    def test_pending_close_does_not_release_risk(self):
        s=self.states['USDRUBF'];s.position_qty=1;s.pending_order_action='CLOSE'
        s.pending_order_id='c';s.pending_order_qty=1;s.entry_risk_rub=700
        self.positions=[self.position()];self.orders=[NS(figi='USD',order_id='c',lots_requested=1,lots_executed=0)]
        self.assertEqual(self.snapshot()[0].risk_rub,700)
        self.positions=[];s.position_qty=0;s.entry_risk_rub=0;s.last_allocator_risk_per_contract_rub=700
        self.assertEqual(self.snapshot(),[Exposure('USDRUBF','fx',1,700)])

    def test_increased_position_does_not_dilute_original_risk(self):
        s=self.states['USDRUBF'];s.position_qty=2;s.entry_risk_rub=500;s.last_entry_allocator_quantity=1
        self.positions=[self.position(qty=2)]
        self.assertEqual(self.snapshot(),[Exposure('USDRUBF','fx',2,1000)])

    def test_unknown_futures_and_unmatched_orders_block(self):
        self.positions=[self.position('OLD')]
        with self.assertRaises(ValueError):self.snapshot()
        self.positions=[];self.orders=[NS(figi='USD',order_id='manual')]
        with self.assertRaises(ValueError):self.snapshot()

    def test_unknown_risk_and_broker_error_block_entries(self):
        self.positions=[self.position()]
        with self.assertRaises(ValueError):self.snapshot()
        with patch.object(bot,'get_portfolio_risk_snapshot',side_effect=RuntimeError('offline')):
            q,note=bot.portfolio_entry_capacity(self.client,self.config,self.watchlist[1],1,100,self.watchlist)
        self.assertEqual(q,0);self.assertIn('отложен',note)

    def test_fund_does_not_consume_futures_group_risk(self):
        self.positions=[self.position('FUND',1000,'etf')]
        self.assertEqual(self.snapshot(),[])

    def test_existing_two_currencies_are_preserved(self):
        for s in self.states.values():s.position_qty=1;s.entry_risk_rub=500
        self.positions=[self.position('USD'),self.position('CNY')]
        self.assertEqual(len(self.snapshot()),2)
        self.assertTrue(all(s.position_qty==1 for s in self.states.values()))


class EntryBoundaryTests(unittest.TestCase):
    def run_entry(self,snapshots):
        from contextlib import ExitStack
        config=NS(portfolio_risk_enabled=True,max_group_risk_pct=.01,account_id='test',dry_run=False,
                  cash_manager_enabled=True,ao_canary_enabled=False)
        instrument=bot.InstrumentConfig('CNYRUBF','CNY','Юань')
        state=bot.InstrumentState()
        with ExitStack() as stack:
            values={'get_market_session':'MAIN','session_allows_new_entries':True,
                    'get_global_daily_loss_block_reason':'','get_daily_loss_recovery_entry_reason':'',
                    'recent_strategy_performance_block_reason':'','get_last_price':100,
                    'build_strategy_entry_stop_plan':{'distance':1},
                    'calculate_position_sizing_context':{'quantity':1,'money_risk_per_contract_rub':100},
                    'build_position_sizing_lines':[],'build_allocator_summary_text':'размер',
                    'initialize_reversal_exit_protection':None,'save_state':None}
            for name,value in values.items():stack.enter_context(patch.object(bot,name,return_value=value))
            stack.enter_context(patch.object(bot,'get_portfolio_risk_snapshot',side_effect=snapshots))
            release=stack.enter_context(patch.object(bot,'maybe_release_cash_fund_for_entry',return_value=''))
            order=stack.enter_context(patch.object(bot,'place_market_order'))
            bot.open_position(None,config,instrument,state,'LONG','reversal_1h',
                              cash_fund=NS(),watchlist=[instrument])
            order.assert_not_called()
            return state,release.call_count

    def test_block_before_cash_sale(self):
        state,releases=self.run_entry([([Exposure('USDRUBF','fx',1,700)],500000)])
        self.assertEqual(releases,0);self.assertEqual(state.last_allocator_quantity,0)
        self.assertIn('Валютный',state.last_error)

    def test_new_exposure_between_ranking_and_submission_blocks_order(self):
        state,releases=self.run_entry([([],500000),([Exposure('USDRUBF','fx',1,700)],500000)])
        self.assertEqual(state.last_allocator_quantity,0)
        self.assertIn('Валютный',state.last_error)


if __name__ == '__main__':
    unittest.main()
