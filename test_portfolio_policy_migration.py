import unittest
import stat
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from scripts.apply_portfolio_policy import main
from scripts.apply_portfolio_policy import prepare


class PortfolioPolicyMigrationTests(unittest.TestCase):
    def test_atomic_write_preserves_file_owner_group_and_permissions(self):
        with TemporaryDirectory() as folder:
            env=Path(folder)/'.env'
            env.write_text('OIL_CASH_MANAGER_MAX_PORTFOLIO_PCT=0.50\nOTHER=1\n')
            env.chmod(0o640)
            before=env.stat()
            with patch.object(sys,'argv',['policy','--env',str(env),'--apply']), patch('builtins.print'):
                main()
            after=env.stat()
            self.assertEqual((after.st_uid,after.st_gid,stat.S_IMODE(after.st_mode)),
                             (before.st_uid,before.st_gid,0o640))
            self.assertIn('OTHER=1\n',env.read_text())

    def test_only_approved_keys_change_and_second_run_is_idempotent(self):
        before='TOKEN=unchanged\nOIL_CASH_MANAGER_MAX_PORTFOLIO_PCT=0.50\nOTHER=1\n'
        after=prepare(before)
        self.assertIn('TOKEN=unchanged\n',after)
        self.assertIn('OTHER=1\n',after)
        self.assertIn('OIL_CASH_MANAGER_MAX_PORTFOLIO_PCT=0.70\n',after)
        self.assertIn('OIL_PORTFOLIO_RISK_ENABLED=true\n',after)
        self.assertEqual(prepare(after),after)

    def test_unexpected_settings_or_duplicates_are_not_overwritten(self):
        for text in ['OIL_CASH_MANAGER_MAX_PORTFOLIO_PCT=0.80\n',
                     'OIL_CASH_MANAGER_MAX_PORTFOLIO_PCT=0.50\nOIL_CASH_MANAGER_MAX_PORTFOLIO_PCT=0.50\n',
                     'OIL_CASH_MANAGER_MAX_PORTFOLIO_PCT=0.50\nOIL_MAX_GROUP_RISK_PCT=0.02\n']:
            with self.assertRaises(ValueError):prepare(text)
