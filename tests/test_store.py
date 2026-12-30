import os
import sqlite3
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from sourcing.store import Conflict, EventStore


def msg(second, home):
    return {"createdAt": f"07.12.2026, 21:00:{second:02d}",
            "data": {"orbistatsId": 1, "dataType": "d",
                     "score": {"totalHomeScore": home, "totalAwayScore": 0}}}


class Tests(unittest.TestCase):
    def setUp(self):
        self.s = EventStore()
        self.s.record([msg(1, 0), msg(2, 1)], 2)

    def test_history_and_time_travel(self):
        self.assertEqual(self.s.load("1:d")["score"], [1, 0])
        self.assertEqual(self.s.load("1:d", up_to=1)["score"], [0, 0])

    def test_duplicate(self):
        self.assertEqual(self.s.record([msg(2, 1)], 2)["duplicate"], 1)

    def test_late_message_adds_nothing(self):
        self.assertEqual(self.s.record([msg(0, 5)], 3)["unchanged"], 1)
        self.assertEqual(self.s.version("1:d"), 2)

    def test_conflict(self):
        with self.assertRaises(Conflict):
            self.s.append("1:d", 1, [("ScoreChanged", {"at": "x", "score": [9, 9]})])

    def test_events_are_immutable(self):
        for sql in ("DELETE FROM events", "UPDATE events SET data='{}'"):
            with self.assertRaises(sqlite3.DatabaseError):
                self.s.db.execute(sql)

    def test_projection_and_rebuild(self):
        self.assertEqual(self.s.project(), 2)
        self.assertEqual(self.s.project(), 0)
        before = self.s.query("1:d")
        self.assertEqual(self.s.rebuild(), 2)
        self.assertEqual(self.s.query("1:d"), before)

    def test_bad_message_rejected(self):
        self.assertEqual(self.s.record([None, {"data": {}}], 4)["rejected"], 2)

    def test_restart(self):
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, "e.db")
            first = EventStore(path)
            first.record([msg(1, 3)], 11)
            first.db.close()
            second = EventStore(path)
            self.assertEqual((second.cursor, second.load("1:d")["score"]), (11, [3, 0]))
            second.db.close()


if __name__ == "__main__":
    unittest.main()
