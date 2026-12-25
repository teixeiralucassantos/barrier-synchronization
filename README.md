# barrier-synchronization

A cyclic thread barrier - built entirely from scratch - lets a
fixed number of threads each wait at a synchronization point until
every one of them has arrived, then releases all of them together
and resets itself for reuse in a next round. Built from a single
condition variable plus a generation counter, not from counting
semaphores, which is the classic approach for this exact primitive.

## Decisions worth knowing

- **A "generation" counter increments every release, and every
  waiting thread checks that counter (not just the arrival count)
  before deciding it was legitimately released**: without it, a
  thread slow to wake up could mistake the *next* round's partial
  progress for its own round having finished, since the arrival
  count resets to a low value and climbs again each round. Binding
  each wait to the generation current when it arrived removes the
  ambiguity regardless of timing.
- **The last thread to arrive increments the generation and wakes
  everyone**, rather than every thread racing to detect it's last:
  since every thread already holds the barrier's lock while
  incrementing the arrival count, the thread whose increment
  reaches the target is deterministically identifiable while still
  holding that lock - no separate race is needed.
- **A thread that times out marks the barrier broken for every
  other current waiter**, rather than returning silently: the
  remaining threads can only ever complete if every expected thread
  arrives, so a silent timeout would otherwise leave them waiting
  forever for an arrival that will now never come.

## Usage

```python
from barrier_synchronization import CyclicBarrier, BrokenBarrierError

barrier = CyclicBarrier(parties=4)

def worker():
    do_phase_one_work()
    barrier.wait()  # blocks until all 4 threads arrive
    do_phase_two_work()
```

## Tests

`pytest` (4 tests, using real `threading.Thread` objects, not
simulated timing) plus an end-to-end demo of a parallel simulation
synchronizing multiple worker "regions" across several time steps.

- `test_no_thread_proceeds_until_every_party_has_arrived_across_many_rounds`
  is the strongest available correctness check: 6 real threads run
  50 rounds, each recording its own arrival under a lock
  immediately before waiting, and the counter is checked again the
  instant `wait()` returns - the exact property a barrier exists to
  guarantee, verified at the moment of release rather than assumed.

## Known limitations

- `parties` is fixed at construction; there's no API to add or
  remove parties from an already-running barrier.
- A broken barrier (from a timeout) must be explicitly `reset()`
  before it can be reused; it does not auto-recover.
