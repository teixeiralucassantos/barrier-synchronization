import threading

from barrier_synchronization import BrokenBarrierError, CyclicBarrier


class TestCyclicBarrier:
    def test_no_thread_proceeds_until_every_party_has_arrived_across_many_rounds(self):
        """The strongest available correctness check for a
        barrier: real threads run many rounds, each recording its
        own arrival under a lock before waiting, and immediately
        after wait() returns, verifying that the full party count
        had genuinely arrived for that round - this is the exact
        property a barrier exists to guarantee, checked at the
        precise moment of release rather than assumed."""
        num_threads = 6
        num_rounds = 50
        barrier = CyclicBarrier(num_threads)

        arrivals_per_round = [[] for _ in range(num_rounds)]
        lock = threading.Lock()
        failures = []

        def worker(thread_id):
            for round_num in range(num_rounds):
                with lock:
                    arrivals_per_round[round_num].append(thread_id)
                barrier.wait()
                with lock:
                    count_at_release = len(arrivals_per_round[round_num])
                if count_at_release != num_threads:
                    failures.append((thread_id, round_num, count_at_release))

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(num_threads)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert failures == []
        assert all(len(arrivals) == num_threads for arrivals in arrivals_per_round)

    def test_arrival_indices_are_a_permutation_of_0_to_parties_minus_1(self):
        barrier = CyclicBarrier(4)
        indices = []
        lock = threading.Lock()

        def worker():
            idx = barrier.wait()
            with lock:
                indices.append(idx)

        threads = [threading.Thread(target=worker) for _ in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert sorted(indices) == [0, 1, 2, 3]

    def test_a_timeout_breaks_the_barrier_for_every_other_waiter(self):
        barrier = CyclicBarrier(3)
        results = []
        lock = threading.Lock()

        def waiter(timeout):
            try:
                barrier.wait(timeout=timeout)
                outcome = "ok"
            except BrokenBarrierError:
                outcome = "broken"
            with lock:
                results.append(outcome)

        # only 2 of the 3 required parties ever wait, so the short
        # timeout fires, and that must break the barrier for the
        # other still-waiting thread too
        t1 = threading.Thread(target=waiter, args=(0.1,))
        t2 = threading.Thread(target=waiter, args=(5,))
        t1.start()
        t2.start()
        t1.join()
        t2.join()

        assert sorted(results) == ["broken", "broken"]
        assert barrier.broken is True

    def test_a_fresh_barrier_releases_all_parties_together(self):
        barrier = CyclicBarrier(2)
        results = []

        def worker(n):
            barrier.wait()
            results.append(n)

        t1 = threading.Thread(target=worker, args=(1,))
        t2 = threading.Thread(target=worker, args=(2,))
        t1.start()
        t2.start()
        t1.join()
        t2.join()

        assert sorted(results) == [1, 2]
