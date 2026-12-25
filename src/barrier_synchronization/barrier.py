"""A cyclic barrier - built from scratch - lets a fixed number of
threads each wait at a synchronization point until every one of
them has arrived, then releases all of them together and resets
itself so the same barrier can be reused for a next round. It is
built from a single condition variable plus a generation counter,
not from counting semaphores, which is the classic approach for
this exact primitive.

## Why a "generation" counter is incremented every time the
barrier releases, and every waiting thread checks that counter
(not just the arrival count) before deciding whether it has been
legitimately released

Without a generation marker, a thread's wait would have no reliable
way to distinguish "I was actually released because everyone
arrived" from "I was spuriously woken up and the arrival count
just happens to look satisfied again because a brand-new round
already started and other threads are arriving for it." Once the
barrier resets after releasing one cohort of threads, the arrival
counter returns to a low value and starts climbing again for the
next round - a released thread that's slow to actually wake up and
recheck the counter could otherwise misinterpret the *next* round's
partial progress as its own round having finished. Binding each
wait to the specific generation number that was current when that
thread arrived, and only treating the barrier as "released for me"
once the generation has actually advanced past that number, is what
makes the distinction unambiguous regardless of timing.

## Why the last thread to arrive is the one that increments the
generation and wakes every other thread, rather than every thread
checking independently whether it's the last one and racing to do
so

Exactly one thread must perform the generation increment and the
wakeup notification - doing it twice would be harmless here, but
relying on "whichever thread happens to notice it's last" as a
race between threads is exactly the kind of test-and-act sequence a
lock exists to make atomic. Since every thread already holds the
barrier's own lock while incrementing the arrival count, the
specific thread whose increment makes the count reach the target
number is deterministically identifiable *while still holding that
same lock* - no separate race is needed, because the lock already
serializes every thread's arrival count update.

## Why a thread that times out while waiting does not simply
return silently, but instead marks the barrier as broken for every
other thread currently waiting in that same generation

If one thread times out and gives up, the remaining threads waiting
for that same generation to complete would otherwise wait forever,
since the barrier can only ever reach its target count if every
expected thread actually arrives - a thread that gave up can never
contribute its arrival. Marking the barrier broken and waking every
other waiter with an exception is what lets them discover the
failure promptly instead of hanging indefinitely for an arrival
that is now never going to happen.
"""

from __future__ import annotations

import threading

__all__ = ["CyclicBarrier", "BrokenBarrierError"]


class BrokenBarrierError(Exception):
    """Raised when a barrier is broken while a thread is waiting on it."""


class CyclicBarrier:
    """A reusable barrier for exactly `parties` threads."""

    def __init__(self, parties):
        if parties < 1:
            raise ValueError("parties must be at least 1")
        self._parties = parties
        self._condition = threading.Condition()
        self._count = 0
        self._generation = 0
        self._broken = False

    def wait(self, timeout=None):
        """Blocks until every party has called `wait()`, then
        returns the arrival index (0 for the last thread to arrive,
        counting down to `parties - 1` for the first). Raises
        `BrokenBarrierError` if the barrier is broken while
        waiting, including by a timeout in any thread."""
        with self._condition:
            if self._broken:
                raise BrokenBarrierError("barrier is broken")

            my_generation = self._generation
            self._count += 1
            index = self._parties - self._count

            if self._count == self._parties:
                self._generation += 1
                self._count = 0
                self._condition.notify_all()
                return index

            while self._generation == my_generation and not self._broken:
                if not self._condition.wait(timeout):
                    self._broken = True
                    self._condition.notify_all()
                    raise BrokenBarrierError("timed out waiting at the barrier")

            if self._broken:
                raise BrokenBarrierError("barrier is broken")

            return index

    def reset(self):
        """Breaks the current generation (waking every waiter with
        an error) and resets the barrier for a fresh generation."""
        with self._condition:
            self._broken = True
            self._condition.notify_all()
            self._count = 0
            self._generation += 1
            self._broken = False

    @property
    def parties(self):
        return self._parties

    @property
    def broken(self):
        with self._condition:
            return self._broken
