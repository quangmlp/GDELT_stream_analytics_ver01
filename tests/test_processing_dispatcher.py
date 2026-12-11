from threading import Event
import unittest

from processing.streaming.dispatcher import Dispatcher


class DispatcherTests(unittest.TestCase):
    def test_timer_queues_behind_batch_and_exceptions_propagate(self):
        started=Event();release=Event();order=[]
        d=Dispatcher()
        def batch():started.set();release.wait(5);order.append('batch')
        def tick():order.append('tick')
        try:
            first=d.submit(batch);self.assertTrue(started.wait(2))
            timer=d.submit(tick);self.assertFalse(timer.done());release.set()
            first.result(2);timer.result(2)
            self.assertEqual(order,['batch','tick'])
            def fail():raise ValueError('fixture')
            with self.assertRaisesRegex(ValueError,'fixture'):d.call(fail)
            self.assertEqual(d.call(lambda:42),42)
        finally:release.set();d.close()
        with self.assertRaises(RuntimeError):d.submit(tick)
