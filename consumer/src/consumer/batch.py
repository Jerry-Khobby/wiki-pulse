"""Collects rows until the batch is full or old enough to flush."""

import time
from collections.abc import Callable

from consumer.rows import Row


class Batch:
    """Size- and age-bounded buffer. Age counts from the first row added."""

    def __init__(
        self, max_size: int, max_age_s: float, clock: Callable[[], float] = time.monotonic
    ) -> None:
        self.max_size = max_size
        self.max_age_s = max_age_s
        self._clock = clock
        self.rows: list[Row] = []
        self.messages = 0  # rows + rejected messages since the last flush
        self._started: float | None = None

    def add(self, row: Row | None) -> None:
        """Add a row, or None for a message that was rejected (still needs committing)."""
        if self._started is None:
            self._started = self._clock()
        self.messages += 1
        if row is not None:
            self.rows.append(row)

    def room(self) -> int:
        return self.max_size - self.messages

    def seconds_left(self) -> float:
        """Time until the age limit; the full interval when empty."""
        if self._started is None:
            return self.max_age_s
        return max(0.0, self.max_age_s - (self._clock() - self._started))

    def ready(self) -> bool:
        if self.messages == 0:
            return False
        return self.messages >= self.max_size or self.seconds_left() == 0.0

    def clear(self) -> None:
        self.rows = []
        self.messages = 0
        self._started = None
