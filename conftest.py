import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))


class FakeClock:
    """Controllable time so TTL tests are instant and never flaky."""

    def __init__(self, now=1000.0):
        self.now = now

    def __call__(self):
        return self.now

    def advance(self, seconds):
        self.now += seconds
