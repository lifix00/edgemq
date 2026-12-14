import json
import socket
import sqlite3
import struct
import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from ems import monitor, simulator, sync


class MonitorTest(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        monitor.initialize(self.db)
        self.sample = dict(ts_ms=123, voltage=512, current=-12.5, temperature=55,
                           soc=78, soh=96.5, power=-6.4, frequency=50)

    def test_duplicate_and_invalid_samples(self):
        for _ in range(2):
            self.assertEqual(monitor.store(self.db, json.dumps(self.sample)), (123, 1))
        self.assertEqual(self.db.execute("SELECT count(*) FROM samples").fetchone(), (1,))
        for value in (None, True, 101, float("nan")):
            with self.assertRaises(ValueError):
                monitor.store(self.db, json.dumps(dict(self.sample, soc=value)))

    @patch.dict("os.environ", INFLUX_URL="http://localhost:8086", INFLUX_ORG="test",
                INFLUX_BUCKET="ems", INFLUX_TOKEN="unused")
    @patch.object(monitor, "urlopen")
    def test_export_retries_only_unconfirmed_rows(self, post):
        monitor.store(self.db, json.dumps(self.sample))
        post.side_effect = TimeoutError
        with self.assertRaises(TimeoutError):
            monitor.export(self.db)
        post.side_effect = None
        post.return_value.__enter__.return_value.status = 204
        monitor.export(self.db)
        monitor.export(self.db)
        self.assertEqual(post.call_count, 2)
        self.assertIn(b"alarm=1i 123", post.call_args.args[0].data)

    def test_mysql_receipts_follow_commit_and_are_independent_of_influx(self):
        monitor.store(self.db, json.dumps(self.sample))
        monitor.store(self.db, json.dumps(dict(self.sample, ts_ms=124, temperature=35)))
        self.db.execute("UPDATE samples SET exported=1")
        remote = MagicMock()
        remote.commit.side_effect = TimeoutError
        with self.assertRaises(TimeoutError):
            sync.mysql_batch(self.db, remote)
        self.assertEqual(self.db.execute("SELECT count(*) FROM mysql_sent").fetchone()[0], 0)
        remote.commit.side_effect = None
        self.assertEqual(sync.mysql_batch(self.db, remote), 2)
        self.assertEqual(sync.mysql_batch(self.db, remote), 0)
        cur = remote.cursor.return_value.__enter__.return_value
        self.assertEqual(cur.executemany.call_args.args[1], [(123, 55.0)])

    def test_station(self):
        a, b = socket.socketpair()
        with a, b:
            a.sendall(struct.pack(">HHHBBHH", 1, 0, 6, 1, 3, 0, 7))
            a.shutdown(socket.SHUT_WR)
            simulator.Station(b, None, SimpleNamespace(temperature=585))
            with a.makefile("rb") as stream:
                frame = stream.read(23)
            self.assertEqual(struct.unpack(">HHHBBBHhhHHhH", frame),
                             (1, 0, 17, 1, 3, 14, 5120, -125, 585, 780, 965, -64, 5000))
