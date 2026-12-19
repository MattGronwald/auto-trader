"""`ReadSequence` (WP 1.6d-2 spec 6.2): the order of type (b) read starts and full reads."""

from autotrader.risk.reads import ReadSequence


def test_full_read_after_start_supersedes() -> None:
    s = ReadSequence()
    a = s.start()
    s.full_read(7)
    assert s.superseded(7, a)


def test_full_read_before_start_does_not_supersede() -> None:
    s = ReadSequence()
    s.full_read(7)
    a = s.start()
    assert not s.superseded(7, a)


def test_other_row_does_not_supersede() -> None:
    s = ReadSequence()
    a = s.start()
    s.full_read(8)
    assert not s.superseded(7, a)


def test_unstamped_row_is_never_superseded() -> None:
    s = ReadSequence()
    assert not s.superseded(7, s.start())


def test_each_start_is_later_than_the_last_full_read() -> None:
    s = ReadSequence()
    a = s.start()
    s.full_read(7)
    b = s.start()
    assert b > a and s.superseded(7, a) and not s.superseded(7, b)


def test_forget_drops_stamps() -> None:
    s = ReadSequence()
    a = s.start()
    s.full_read(7)
    s.full_read(8)
    s.forget({8})
    assert not s.superseded(7, a)
    assert s.superseded(8, a)
