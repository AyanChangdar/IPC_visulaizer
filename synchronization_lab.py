"""Controlled producer-consumer and race-condition experiments."""

from dataclasses import asdict, dataclass
import argparse
import json
import math
import multiprocessing as mp
from queue import Empty
import time


def _check_int(name, value, minimum, maximum):
    if type(value) is not int or not minimum <= value <= maximum:
        raise ValueError(f"{name} must be an integer in [{minimum}, {maximum}]")


def _check_timeout(timeout):
    if (type(timeout) not in (int, float)
            or not math.isfinite(timeout) or timeout <= 0):
        raise ValueError("timeout must be finite and positive")


def _cleanup(workers):
    for worker in workers:
        if worker.pid is not None and worker.is_alive():
            worker.terminate()
    for worker in workers:
        if worker.pid is not None:
            worker.join(timeout=2)
            if worker.is_alive():
                worker.kill()
                worker.join()
        worker.close()


@dataclass(frozen=True)
class BufferEvent:
    sequence: int
    action: str
    item: int
    slot: int
    occupancy: int


@dataclass(frozen=True)
class ProducerConsumerResult:
    capacity: int
    produced: list
    consumed: list
    peak_occupancy: int
    final_occupancy: int
    producer_waits: int
    consumer_waits: int
    history: list


def _buffer_worker(producer, items, capacity, buffer, head, tail, count, sequence,
                   mutex, empty, full, waits, events, timeout):
    before, after = (empty, full) if producer else (full, empty)
    for index in range(items):
        if not before.acquire(False):
            with mutex:
                waits[0 if producer else 1] += 1
            if not before.acquire(timeout=timeout):
                raise TimeoutError("Buffer semaphore wait timed out")
        with mutex:
            if producer:
                slot = tail.value
                buffer[slot] = index
                tail.value = (slot + 1) % capacity
                count.value += 1
                item = index
            else:
                slot = head.value
                item = buffer[slot]
                head.value = (slot + 1) % capacity
                count.value -= 1
            sequence.value += 1
            event = BufferEvent(sequence.value, "produce" if producer else "consume",
                                item, slot, count.value)
            events.put(event)
        after.release()


def run_producer_consumer(items=20, capacity=4, timeout=20.0):
    """Run a real one-producer/one-consumer shared ring buffer."""

    _check_int("items", items, 1, 1000)
    _check_int("capacity", capacity, 1, 64)
    _check_timeout(timeout)

    ctx = mp.get_context("spawn")
    buffer = ctx.RawArray("i", capacity)
    head, tail, count, sequence = (ctx.RawValue("i", 0) for _ in range(4))
    waits = ctx.RawArray("i", 2)
    mutex = ctx.Lock()
    empty, full = ctx.Semaphore(capacity), ctx.Semaphore(0)
    events = ctx.Queue()
    workers = [
        ctx.Process(target=_buffer_worker,
                    args=(producer, items, capacity, buffer, head, tail, count,
                          sequence, mutex, empty, full, waits, events, timeout))
        for producer in (True, False)
    ]
    history = []
    deadline = time.monotonic() + timeout
    try:
        for worker in workers:
            worker.start()
        while len(history) < 2 * items:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("Producer-consumer experiment timed out")
            try:
                history.append(events.get(timeout=min(0.1, remaining)))
            except Empty:
                if any(w.exitcode not in (None, 0) for w in workers):
                    raise RuntimeError("Producer-consumer worker failed")
        for worker in workers:
            worker.join(timeout=max(0, deadline - time.monotonic()))
            if worker.exitcode != 0:
                raise RuntimeError("Producer-consumer worker did not exit cleanly")

        # Queue delivery order across producers is not globally guaranteed.
        history.sort(key=lambda event: event.sequence)
        produced = [e.item for e in history if e.action == "produce"]
        consumed = [e.item for e in history if e.action == "consume"]
        if (produced != list(range(items)) or consumed != produced or count.value != 0
                or any(not 0 <= e.occupancy <= capacity for e in history)):
            raise RuntimeError("Ring-buffer invariant violation")

        return ProducerConsumerResult(
            capacity, produced, consumed, max(e.occupancy for e in history),
            count.value, waits[0], waits[1], [asdict(e) for e in history],
        )
    finally:
        _cleanup(workers)
        events.close()


@dataclass(frozen=True)
class RaceResult:
    workers: int
    iterations: int
    expected: int
    unsynchronized: int
    synchronized: int
    lost_updates: int


def _race_worker(counter, barrier, mutex, iterations, synchronized, timeout):
    barrier.wait(timeout=timeout)
    for _ in range(iterations):
        if synchronized:
            with mutex:
                counter.value += 1
        else:
            previous = counter.value
            # Force a reproducible read-modify-write collision.
            barrier.wait(timeout=timeout)
            counter.value = previous + 1
            barrier.wait(timeout=timeout)


def _race_trial(workers, iterations, synchronized, timeout):
    ctx = mp.get_context("spawn")
    counter = ctx.RawValue("i", 0)
    barrier = ctx.Barrier(workers)
    mutex = ctx.Lock()
    processes = [
        ctx.Process(target=_race_worker,
                    args=(counter, barrier, mutex, iterations, synchronized, timeout))
        for _ in range(workers)
    ]
    deadline = time.monotonic() + timeout
    try:
        for process in processes:
            process.start()
        for process in processes:
            process.join(timeout=max(0, deadline - time.monotonic()))
            if process.exitcode != 0:
                raise RuntimeError("Race experiment worker failed or timed out")
        return counter.value
    finally:
        _cleanup(processes)


def run_race_condition(workers=4, iterations=100, timeout=30.0):
    """Compare an intentionally synchronized collision schedule with mutex protection."""

    _check_int("workers", workers, 2, 8)
    _check_int("iterations", iterations, 1, 1000)
    _check_timeout(timeout)
    expected = workers * iterations
    unsynchronized = _race_trial(workers, iterations, False, timeout)
    synchronized = _race_trial(workers, iterations, True, timeout)
    if unsynchronized != iterations or synchronized != expected:
        raise RuntimeError("Unexpected race experiment result")
    return RaceResult(workers, iterations, expected, unsynchronized,
                      synchronized, expected - unsynchronized)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("experiment", choices=("buffer", "race"))
    parser.add_argument("--items", type=int, default=20)
    parser.add_argument("--capacity", type=int, default=4)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--iterations", type=int, default=100)
    args = parser.parse_args()
    result = (run_producer_consumer(args.items, args.capacity)
              if args.experiment == "buffer"
              else run_race_condition(args.workers, args.iterations))
    print(json.dumps(asdict(result), indent=2))


if __name__ == "__main__":
    mp.freeze_support()
    main()
