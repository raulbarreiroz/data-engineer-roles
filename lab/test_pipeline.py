import sqlite3
import unittest
from pipeline import init, ingest

class PipelineTests(unittest.TestCase):
    def setUp(self):
        self.conn = sqlite3.connect(":memory:")
        init(self.conn)
        self.addCleanup(self.conn.close)
    def test_replay_backfill_and_update(self):
        batch = [("a", 3, 10), ("b", 4, 20)]
        self.assertEqual(ingest(self.conn, "api", batch), (2, 30))
        self.assertEqual(ingest(self.conn, "api", batch), (2, 30))
        self.assertEqual(ingest(self.conn, "api", [("a", 1, 99), ("c", 2, 5), ("b", 5, 21)]), (3, 36))
        self.assertEqual(ingest(self.conn, "mobile", [("a", 1, 8)]), (1, 8))
    def test_transaction_rolls_back_conflict(self):
        ingest(self.conn, "api", [("a", 1, 10)])
        with self.assertRaises(ValueError):
            ingest(self.conn, "api", [("b", 2, 20), ("a", 1, 99)])
        self.assertEqual(self.conn.execute("SELECT count(*) FROM events").fetchone(), (1,))
        self.assertEqual(self.conn.execute("SELECT revision FROM checkpoints").fetchone(), (1,))
if __name__ == "__main__":
    unittest.main()
