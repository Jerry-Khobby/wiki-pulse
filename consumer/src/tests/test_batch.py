from consumer.batch import Batch
from consumer.rows import to_row
from tests.helpers import value


class Clock:
    def __init__(self):
        self.t = 100.0

    def __call__(self):
        return self.t


def test_empty_batch_is_never_ready():
    clock = Clock()
    b = Batch(3, 2.0, clock)
    clock.t += 1000
    assert not b.ready() and b.seconds_left() == 2.0 and b.room() == 3


def test_ready_when_full():
    b = Batch(2, 60.0, Clock())
    b.add(to_row(value("a")))
    assert not b.ready()
    b.add(to_row(value("b")))
    assert b.ready() and b.room() == 0


def test_ready_when_old_enough_counting_from_first_row():
    clock = Clock()
    b = Batch(100, 2.0, clock)
    b.add(to_row(value()))
    clock.t += 1.5
    assert not b.ready() and abs(b.seconds_left() - 0.5) < 1e-9
    clock.t += 0.5
    assert b.ready() and b.seconds_left() == 0.0


def test_rejected_messages_count_but_add_no_row():
    b = Batch(2, 60.0, Clock())
    b.add(None)
    b.add(None)
    assert b.ready() and b.rows == [] and b.messages == 2


def test_clear_resets_everything():
    clock = Clock()
    b = Batch(5, 2.0, clock)
    b.add(to_row(value()))
    clock.t += 5
    b.clear()
    assert (b.rows, b.messages, b.ready(), b.seconds_left()) == ([], 0, False, 2.0)
