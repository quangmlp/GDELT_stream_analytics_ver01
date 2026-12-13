"""storage.gold_assembly.on_cadence: natural output cadence (ADR-012), pure rule."""
import unittest
from datetime import datetime, timedelta, timezone

from storage.gold_assembly import on_cadence

T = datetime(2026, 12, 10, tzinfo=timezone.utc)


class CadenceTests(unittest.TestCase):
    def test_natural_windows(self):
        ends = [T + timedelta(minutes=15 * k) for k in range(1, 2 * 96 + 1)]
        on = {w: [e for e in ends if on_cadence(e, w, 'natural')] for w in (15, 60, 1440)}
        self.assertEqual(len(on[15]), 192)                          # every quarter end
        self.assertEqual(len(on[60]), 48)                           # :00 only
        self.assertTrue(all(e.minute == 0 for e in on[60]))
        self.assertEqual(on[1440], [T + timedelta(days=1), T + timedelta(days=2)])   # 00:00 only

    def test_training_ends_share_the_cadence(self):
        for end in (T + timedelta(hours=7), T + timedelta(days=3)):
            for width in (60, 1440):
                if on_cadence(end, width, 'natural'):
                    self.assertTrue(all(on_cadence(end - timedelta(days=d), width, 'natural') for d in range(1, 29)))

    def test_full_and_invalid(self):
        self.assertTrue(on_cadence(T + timedelta(minutes=15), 1440, 'full'))
        with self.assertRaises(ValueError):
            on_cadence(T, 15, 'hourly')


if __name__ == '__main__':
    unittest.main()
