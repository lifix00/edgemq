import unittest
from unittest.mock import patch
from deploy import recovery


class RecoveryTest(unittest.TestCase):
    def test_missing_duplicate_and_wrong_alarm_fail(self):
        local = [[1, 35, 0, 1, 0], [2, 58.5, 1, 0, 0]]
        remote = [[1, 35, 0, None], [2, 58.5, 1, "high_temperature"]]
        recovery.verify_rows(local, remote)
        for bad in (remote[:1], remote + remote[:1], [remote[0], [2, 58.5, 1, None]]):
            with self.assertRaises(ValueError):
                recovery.verify_rows(local, bad)

    @patch.object(recovery, "query", side_effect=[[], RuntimeError("snapshot failed")])
    @patch.object(recovery, "compose")
    def test_restart_on_snapshot_failure(self, compose, query):
        compose.return_value = "mysql mysql-sync influx influx-sync monitor gateway broker station"
        with self.assertRaisesRegex(RuntimeError, "snapshot"):
            recovery.run()
        compose.assert_called_with("start", "mysql")
