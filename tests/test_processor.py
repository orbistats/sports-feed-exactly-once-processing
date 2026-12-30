import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from exactly_once import ExactlyOnceProcessor, FeedEvent

def make_event(event_id="evt-1", stream="match-1", kind="counter_increment", payload=None):
    return FeedEvent(event_id, stream, kind, payload or {"amount": 1})

class ProcessorTests(unittest.TestCase):
    def setUp(self):
        self.p = ExactlyOnceProcessor(":memory:")

    def tearDown(self):
        self.p.close()

    def test_first_delivery_processed(self):
        result = self.p.process(make_event())
        self.assertEqual(result.status, "processed")
        self.assertTrue(result.applied)
        self.assertEqual(result.projection["counter"], 1)

    def test_redelivery_duplicate(self):
        self.p.process(make_event())
        result = self.p.process(make_event())
        self.assertEqual(result.status, "duplicate")
        self.assertFalse(result.applied)
        self.assertEqual(self.p.get_projection("match-1")["counter"], 1)

    def test_effect_applied_once(self):
        self.p.process(make_event())
        self.p.process(make_event())
        self.assertEqual(self.p.get_projection("match-1")["event_count"], 1)
        self.assertEqual(self.p.processed_count(), 1)

    def test_streams_independent(self):
        self.p.process(make_event("a", "A"))
        self.p.process(make_event("b", "B"))
        self.assertEqual(self.p.get_projection("A")["counter"], 1)
        self.assertEqual(self.p.get_projection("B")["counter"], 1)

    def test_invalid_event_id(self):
        with self.assertRaises(ValueError):
            FeedEvent("", "match", "score_update", {})

    def test_non_json_payload(self):
        with self.assertRaises(ValueError):
            FeedEvent("id", "match", "score_update", {"bad": object()})

    def test_restart_persistence(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "state.sqlite"
            first = ExactlyOnceProcessor(db)
            first.process(make_event())
            first.close()
            second = ExactlyOnceProcessor(db)
            result = second.process(make_event())
            self.assertEqual(result.status, "duplicate")
            self.assertEqual(second.get_projection("match-1")["counter"], 1)
            second.close()

    def test_failure_rolls_back(self):
        with patch.object(ExactlyOnceProcessor, "_apply_effect", side_effect=RuntimeError("fail")):
            with self.assertRaises(RuntimeError):
                self.p.process(make_event())
        self.assertEqual(self.p.processed_count(), 0)
        self.assertEqual(self.p.get_projection("match-1"), {})

if __name__ == "__main__":
    unittest.main()
