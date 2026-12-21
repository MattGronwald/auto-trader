"""The order of order reads (WP 1.6d-2 spec 6.2): a type (b) decision is dropped when another
read of its row produced a full `OrderUpdate` after the decision's own read started.

One counter orders both kinds of event, as `core/admission.py` orders its steps by an event
counter: never by clock time, so an injected clock that does not advance cannot tie. The Risk
Engine bumps it when a type (b) read starts (`start`) and stamps a row when a read of it
produced a full `OrderUpdate` (`full_read`); the ledger asks `superseded` again under the bus
lock, right before the decision's write. One instance is shared by the engine and the ledger.
In memory, per process: a restart forgets the stamps, and with them nothing it needs (the
pass that started a read is gone too). No clock, no lock, no I/O.
"""

from collections.abc import Collection


class ReadSequence:
    def __init__(self) -> None:
        self._counter = 0
        self._stamps: dict[int, int] = {}  # row id -> counter of its last full read

    def start(self) -> int:
        """A type (b) read of a row starts: the new counter value."""
        self._counter += 1
        return self._counter

    def full_read(self, row_id: int) -> None:
        """A read of `row_id` produced a full `OrderUpdate` (status and fills read)."""
        self._counter += 1
        self._stamps[row_id] = self._counter

    def superseded(self, row_id: int, read_start: int) -> bool:
        """Whether a full read of `row_id` completed after the read that started at
        `read_start`."""
        return self._stamps.get(row_id, 0) > read_start

    def forget(self, keep: Collection[int]) -> None:
        """Drop the stamps of rows not in `keep` (rows no longer unsettled)."""
        self._stamps = {k: v for k, v in self._stamps.items() if k in keep}
