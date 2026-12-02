import unittest
from datetime import datetime, timezone
from active_contracts import get_active_contract_symbol

from trade_quality import (
    AO_ENTRY_PATH_DELAYED,
    AO_ENTRY_PATH_FAST,
    add_trade_counterfactuals,
    build_trade_quality_overview,
    calculate_post_exit_move,
    calculate_trade_excursion,
    is_material_early_exit,
    group_strategy_hypotheses,
    pair_closed_trades,
    restore_shadow_ai_from_signal_observations,
    summarize_ao_entry_paths,
    summarize_trade_dimension,
    summarize_trade_quality,
)


class TradeQualityTests(unittest.TestCase):
    def setUp(self) -> None:
        self.entry = datetime(2026, 8, 10, 10, 15, tzinfo=timezone.utc)
        self.exit = datetime(2026, 8, 10, 13, 45, tzinfo=timezone.utc)

    def test_pairs_open_and_close_with_broker_numbers_unchanged(self) -> None:
        rows = [
            {"_dt": self.entry, "symbol": "BRU6", "side": "LONG", "event": "OPEN", "qty_lots": 2, "price": 100.0},
            {
                "_dt": self.exit,
                "symbol": "BRU6",
                "side": "LONG",
                "event": "CLOSE",
                "qty_lots": 2,
                "price": 103.0,
                "pnl_rub": 250.0,
                "commission_rub": 14.0,
            },
        ]

        pairs = pair_closed_trades(rows)

        self.assertEqual(len(pairs), 1)
        self.assertEqual(pairs[0]["pnl_rub"], 250.0)
        self.assertEqual(pairs[0]["commission_rub"], 14.0)
        self.assertEqual(pairs[0]["qty_lots"], 2)

    def test_pair_preserves_entry_ai_decision(self) -> None:
        rows = [
            {"_dt": self.entry, "symbol": "BRU6", "side": "LONG", "event": "OPEN", "qty_lots": 1, "price": 100.0, "context": {"shadow_ai": {"action": "ENTER", "confidence": 0.81, "reason": "тренд подтверждён", "risk_note": "тонкий рынок"}}},
            {"_dt": self.exit, "symbol": "BRU6", "side": "LONG", "event": "CLOSE", "qty_lots": 1, "price": 102.0, "pnl_rub": 190.0, "commission_rub": 10.0},
        ]

        trade = pair_closed_trades(rows)[0]

        self.assertEqual(trade["shadow_ai_action"], "ENTER")
        self.assertEqual(trade["shadow_ai_confidence"], 0.81)
        self.assertEqual(trade["shadow_ai_risk_note"], "тонкий рынок")
        self.assertEqual(trade["shadow_ai_source"], "trade_entry")

    def test_pair_restores_ao_entry_path_from_saved_reason(self) -> None:
        rows = [
            {
                "_dt": self.entry,
                "symbol": "SRZ6",
                "side": "SHORT",
                "event": "OPEN",
                "strategy": "ao_chaikin_1h",
                "qty_lots": 1,
                "price": 100.0,
                "reason": "Позднее подтверждение AO после пересечения нуля в сторону шорт",
            },
            {
                "_dt": self.exit,
                "symbol": "SRZ6",
                "side": "SHORT",
                "event": "CLOSE",
                "strategy": "ao_chaikin_1h",
                "qty_lots": 1,
                "price": 99.0,
                "pnl_rub": 90.0,
                "commission_rub": 10.0,
            },
        ]

        trade = pair_closed_trades(rows)[0]

        self.assertEqual(trade["entry_path"], AO_ENTRY_PATH_DELAYED)
        self.assertIn("Позднее подтверждение", trade["entry_reason"])

    def test_restores_ai_decision_from_matching_executed_signal(self) -> None:
        trade = {
            "symbol": "BRU6",
            "side": "LONG",
            "entry_time": self.entry.isoformat(),
            "shadow_ai_action": "",
        }
        observations = [
            {
                "symbol": "BRU6",
                "signal": "LONG",
                "decision": "selected",
                "observed_at": "2026-08-10T10:14:42+00:00",
                "context": {
                    "execution_status": "confirmed_open",
                    "shadow_ai": {
                        "action": "ВХОД",
                        "direction": "ЛОНГ",
                        "confidence": 0.84,
                        "reason": "движение подтверждено",
                        "risk_note": "объём умеренный",
                    },
                },
            }
        ]

        restored = restore_shadow_ai_from_signal_observations(trade, observations)

        self.assertEqual(restored["shadow_ai_action"], "ВХОД")
        self.assertEqual(restored["shadow_ai_confidence"], 0.84)
        self.assertEqual(restored["shadow_ai_risk_note"], "объём умеренный")
        self.assertEqual(restored["shadow_ai_source"], "signal_observation")

    def test_does_not_restore_ai_from_unexecuted_or_distant_signal(self) -> None:
        trade = {
            "symbol": "BRU6",
            "side": "LONG",
            "entry_time": self.entry.isoformat(),
            "shadow_ai_action": "",
        }
        observations = [
            {
                "symbol": "BRU6",
                "signal": "LONG",
                "decision": "selected",
                "observed_at": "2026-08-10T10:14:42+00:00",
                "context": {
                    "execution_status": "selection_not_executed",
                    "shadow_ai": {"action": "ВХОД", "confidence": 0.84},
                },
            },
            {
                "symbol": "BRU6",
                "signal": "LONG",
                "decision": "selected",
                "observed_at": "2026-08-10T09:00:00+00:00",
                "context": {
                    "execution_status": "confirmed_open",
                    "shadow_ai": {"action": "ВХОД", "confidence": 0.9},
                },
            },
        ]

        restored = restore_shadow_ai_from_signal_observations(trade, observations)

        self.assertEqual(restored["shadow_ai_action"], "")

    def test_counterfactuals_convert_hold_result_to_money(self) -> None:
        trade = {
            "side": "LONG",
            "pnl_rub": 190.0,
            "commission_rub": 10.0,
            "realized_price_pct": 2.0,
            "mfe_pct": 4.0,
            "post_exit_1h_pct": 1.0,
            "post_exit_2h_pct": -1.0,
        }

        result = add_trade_counterfactuals(trade)

        self.assertAlmostEqual(result["hold_1h_net_rub"], 292.0)
        self.assertAlmostEqual(result["hold_1h_delta_rub"], 102.0)
        self.assertAlmostEqual(result["hold_2h_net_rub"], 88.0)
        self.assertAlmostEqual(result["max_possible_net_rub"], 390.0)
        self.assertAlmostEqual(result["missed_profit_rub"], 200.0)

    def test_calculates_hourly_excursion_and_boundary_prices(self) -> None:
        trade = {
            "symbol": "BRU6",
            "side": "LONG",
            "entry_time": self.entry.isoformat(),
            "exit_time": self.exit.isoformat(),
            "entry_price": 100.0,
            "exit_price": 102.0,
        }
        hourly = [
            {"time": datetime(2026, 8, 10, 11, 0, tzinfo=timezone.utc), "high": 104.0, "low": 99.0},
            {"time": datetime(2026, 8, 10, 12, 0, tzinfo=timezone.utc), "high": 103.0, "low": 100.0},
        ]
        boundaries = [
            {"time": datetime(2026, 8, 10, 10, 20, tzinfo=timezone.utc), "high": 101.0, "low": 99.5},
            {"time": datetime(2026, 8, 10, 13, 30, tzinfo=timezone.utc), "high": 102.5, "low": 101.0},
        ]

        quality = calculate_trade_excursion(trade, hourly, boundaries)

        self.assertEqual(quality["mfe_pct"], 4.0)
        self.assertEqual(quality["mae_pct"], 1.0)
        self.assertEqual(quality["realized_price_pct"], 2.0)

    def test_groups_repeated_hold_hypotheses_into_one_market_move(self) -> None:
        rows = [
            {"symbol": "BRU6", "signal": "SHORT", "observed_at": "2026-08-10T10:00:00+03:00", "move_4h_pct": 0.8, "reason": "нет cross"},
            {"symbol": "BRU6", "signal": "SHORT", "observed_at": "2026-08-10T11:00:00+03:00", "move_4h_pct": 1.2, "reason": "нет cross"},
            {"symbol": "BRU6", "signal": "SHORT", "observed_at": "2026-08-10T15:00:00+03:00", "move_4h_pct": 0.6, "reason": "слабый объём"},
        ]

        grouped = group_strategy_hypotheses(rows)

        self.assertEqual(len(grouped), 2)
        self.assertEqual(grouped[1]["observation_count"], 2)
        self.assertEqual(grouped[1]["best_move_4h_pct"], 1.2)

    def test_does_not_group_hold_hypotheses_across_strategies(self) -> None:
        rows = [
            {"symbol": "BRV6", "signal": "LONG", "strategy": "reversal_1h", "observed_at": "2026-09-22T22:00:00+03:00"},
            {"symbol": "BRV6", "signal": "LONG", "strategy": "ao_chaikin_1h", "observed_at": "2026-09-22T23:00:00+03:00"},
        ]

        self.assertEqual(len(group_strategy_hypotheses(rows)), 2)

    def test_does_not_group_hold_hypotheses_across_strategy_versions(self) -> None:
        rows = [
            {
                "symbol": "BRV6",
                "signal": "LONG",
                "strategy": "reversal_1h",
                "strategy_version": "legacy",
                "observed_at": "2026-09-22T22:00:00+03:00",
                "move_4h_pct": 0.8,
            },
            {
                "symbol": "BRV6",
                "signal": "LONG",
                "strategy": "reversal_1h",
                "strategy_version": "trend-gate-v1",
                "observed_at": "2026-09-22T23:00:00+03:00",
                "move_4h_pct": -0.4,
            },
        ]

        self.assertEqual(len(group_strategy_hypotheses(rows)), 2)

    def test_grouped_hypothesis_keeps_positive_and_negative_denominator(self) -> None:
        rows = [
            {
                "symbol": "BRV6",
                "signal": "LONG",
                "strategy": "reversal_1h",
                "strategy_version": "trend-gate-v1",
                "observed_at": "2026-09-22T22:00:00+03:00",
                "move_4h_pct": 0.8,
                "move_4h_rub": 80.0,
            },
            {
                "symbol": "BRV6",
                "signal": "LONG",
                "strategy": "reversal_1h",
                "strategy_version": "trend-gate-v1",
                "observed_at": "2026-09-22T23:00:00+03:00",
                "move_4h_pct": -0.4,
                "move_4h_rub": -40.0,
            },
        ]

        grouped = group_strategy_hypotheses(rows)

        self.assertEqual(grouped[0]["positive_observation_count"], 1)
        self.assertEqual(grouped[0]["negative_observation_count"], 1)
        self.assertEqual(grouped[0]["worst_move_4h_pct"], -0.4)
        self.assertEqual(grouped[0]["worst_move_4h_rub"], -40.0)

    def test_summarizes_early_exit_only_when_direction_continued(self) -> None:
        trade = {
            "symbol": "BRU6",
            "side": "LONG",
            "entry_time": self.entry.isoformat(),
            "exit_time": self.exit.isoformat(),
            "pnl_rub": 100.0,
            "commission_rub": 10.0,
            "mfe_pct": 1.2,
            "mae_pct": 0.4,
            "post_exit_4h_pct": calculate_post_exit_move({"side": "LONG", "exit_price": 100.0}, 102.0),
        }

        summary = summarize_trade_quality([trade])

        self.assertEqual(summary[0]["early_exit_count"], 1)
        self.assertEqual(summary[0]["average_post_exit_4h_pct"], 2.0)

    def test_quality_summary_combines_contracts_after_rollover(self) -> None:
        trades = [
            {
                "symbol": "BMQ6",
                "entry_time": self.entry.isoformat(),
                "exit_time": self.exit.isoformat(),
                "pnl_rub": 100.0,
                "commission_rub": 10.0,
            },
            {
                "symbol": "BRU6",
                "entry_time": self.entry.isoformat(),
                "exit_time": self.exit.isoformat(),
                "pnl_rub": 200.0,
                "commission_rub": 12.0,
            },
        ]

        summary = summarize_trade_quality(trades)

        self.assertEqual(len(summary), 1)
        self.assertEqual(summary[0]["symbol"], get_active_contract_symbol("BRK6"))
        self.assertEqual(summary[0]["trades"], 2)
        self.assertEqual(summary[0]["net_pnl_rub"], 300.0)

    def test_overview_uses_journal_pnl_as_net_result_without_second_commission_deduction(self) -> None:
        trades = [
            {"pnl_rub": 100.0, "commission_rub": 10.0, "mfe_pct": 2.0, "realized_price_pct": 1.0},
            {"pnl_rub": -40.0, "commission_rub": 8.0, "mfe_pct": 0.2, "realized_price_pct": -0.4},
        ]

        overview = build_trade_quality_overview(trades, [])

        self.assertEqual(overview["net_pnl_rub"], 60.0)
        self.assertEqual(overview["gross_pnl_rub"], 78.0)
        self.assertEqual(overview["commission_rub"], 18.0)
        self.assertEqual(overview["profit_capture_pct"], 45.5)

    def test_early_exit_requires_meaningful_move_relative_to_atr_or_floor(self) -> None:
        self.assertFalse(is_material_early_exit({"post_exit_4h_pct": 0.2, "entry_atr_pct": 0.001}))
        self.assertFalse(is_material_early_exit({"post_exit_4h_pct": 0.7, "entry_atr_pct": 0.01}))
        self.assertTrue(is_material_early_exit({"post_exit_4h_pct": 1.1, "entry_atr_pct": 0.01}))

    def test_summarizes_quality_by_entry_dimension(self) -> None:
        result = summarize_trade_dimension(
            [
                {"market_regime": "trend", "pnl_rub": 50.0, "commission_rub": 5.0},
                {"market_regime": "trend", "pnl_rub": -10.0, "commission_rub": 2.0},
            ],
            "market_regime",
        )

        self.assertEqual(result[0]["label"], "trend")
        self.assertEqual(result[0]["net_pnl_rub"], 40.0)
        self.assertEqual(result[0]["win_rate_pct"], 50.0)

    def test_summarizes_actual_fast_and_delayed_ao_entries_after_rollout(self) -> None:
        entries = [
            {
                "_dt": datetime.fromisoformat("2026-09-28T15:00:00+03:00"),
                "event": "OPEN",
                "strategy": "ao_chaikin_1h",
                "symbol": "SRZ6",
                "reason": "Позднее подтверждение AO после пересечения нуля",
            },
            {
                "_dt": datetime.fromisoformat("2026-09-28T16:00:00+03:00"),
                "event": "OPEN",
                "strategy": "ao_chaikin_1h",
                "symbol": "GDZ6",
                "reason": "Две закрытые свечи AO подтвердили пересечение нуля",
            },
        ]
        trades = [
            {
                "strategy": "ao_chaikin_1h",
                "symbol": "SRZ6",
                "entry_time": "2026-09-28T15:00:00+03:00",
                "entry_path": AO_ENTRY_PATH_DELAYED,
                "pnl_rub": 120.0,
                "commission_rub": 20.0,
            },
            {
                "strategy": "ao_chaikin_1h",
                "symbol": "GDZ6",
                "entry_time": "2026-09-28T16:00:00+03:00",
                "entry_path": AO_ENTRY_PATH_FAST,
                "pnl_rub": -50.0,
                "commission_rub": 15.0,
            },
        ]

        summary = summarize_ao_entry_paths(trades, entries)
        delayed = next(row for row in summary["paths"] if row["path"] == AO_ENTRY_PATH_DELAYED)
        fast = next(row for row in summary["paths"] if row["path"] == AO_ENTRY_PATH_FAST)

        self.assertEqual(summary["added_delayed_entries"], 1)
        self.assertEqual(summary["closed_trades"], 2)
        self.assertEqual(summary["status"], "collecting")
        self.assertEqual(delayed["net_pnl_rub"], 120.0)
        self.assertEqual(delayed["average_net_pnl_rub"], 120.0)
        self.assertEqual(delayed["win_rate_pct"], 100.0)
        self.assertEqual(delayed["dominant_symbol"], "SRZ6")
        self.assertEqual(fast["win_rate_pct"], 0.0)


if __name__ == "__main__":
    unittest.main()
