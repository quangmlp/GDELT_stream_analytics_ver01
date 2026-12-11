"""One monotonic pacing clock shared across files; zero means maximum speed."""
import math
import time


class RateLimiter:
    def __init__(self, rate, *, clock=time.monotonic, sleep=time.sleep):
        if not math.isfinite(rate) or rate < 0:
            raise ValueError("Replay rate must be finite and nonnegative")
        self.rate, self.clock, self.sleep = rate, clock, sleep
        self.next_at = clock()

    def wait(self):
        if self.rate:
            delay = self.next_at - self.clock()
            if delay > 0:
                self.sleep(delay)
            # Do not create catch-up bursts after a slow broker/batch flush.
            self.next_at = self.clock() + 1 / self.rate
