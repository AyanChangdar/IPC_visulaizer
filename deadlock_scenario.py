"""Run deterministic deadlock scenarios using real multiprocessing locks.

Recovery cooperatively cancels one pending lock request per cyclic SCC.
No process is asked to release another worker's lock.
"""

from dataclasses import asdict, dataclass
import argparse
import json
import math
import multiprocessing as mp
from queue import Empty
import time

from diagnostics import (
    Diagnostics, LockAcquired, LockRequested, LockReleased, LockCancelled,
)


@dataclass(frozen=True)
class WorkerFinished:
    index: int
    cancelled: bool


@dataclass(frozen=True)
class ScenarioResult:
    cycle_sizes: list
    detected_components: list
    victims: list
    cancelled_workers: list
    completed_workers: list
    remaining_blocked: list
    elapsed_seconds: float
    history: list


def _plan(cycle_sizes):
    sizes = tuple(cycle_sizes)
    if not sizes or any(type(size) is not int or not 1 <= size <= 20 for size in sizes):
        raise ValueError("Each cycle size must be an integer from 1 to 20")
    if sum(sizes) > 20:
        raise ValueError("A scenario supports at most 20 workers")

    groups = []
    targets = []
    offset = 0
    for size in sizes:
        groups.append(list(range(offset, offset + size)))
        targets.extend(offset + (i + 1) % size for i in range(size))
        offset += size
    return groups, targets


def _scenario_worker(index, target, locks, barrier, cancel, events, timeout):
    own_name, target_name = f"R{index}", f"R{target}"
    own, requested = locks[index], locks[target]
    outcome = False
    acquired_other = False

    # Every worker owns a distinct first lock before requesting its next lock.
    own.acquire()
    try:
        events.put(LockAcquired(index, own_name))
        barrier.wait(timeout=timeout)
        events.put(LockRequested(index, target_name))

        deadline = time.monotonic() + timeout
        while True:
            if cancel.is_set():
                events.put(LockCancelled(index, target_name))
                outcome = True
                break
            if requested.acquire(False):
                acquired_other = True
                events.put(LockAcquired(index, target_name))
                break
            if time.monotonic() >= deadline:
                raise TimeoutError(f"P{index} did not recover")
            cancel.wait(0.01)
    finally:
        if acquired_other:
            requested.release()
            events.put(LockReleased(index, target_name))
        own.release()
        events.put(LockReleased(index, own_name))

    events.put(WorkerFinished(index, outcome))


def run_scenario(cycle_sizes=(2, 3), timeout=30.0):
    """Detect all configured cycles, cancel one victim per cycle and drain workers.

    Each group forms a separate ring of exclusive locks; size 1 demonstrates
    self-deadlock on a non-reentrant lock. This is a controlled workload, not
    a mechanism for unlocking arbitrary resources in other applications.
    """

    cycle_sizes = tuple(cycle_sizes)
    groups, targets = _plan(cycle_sizes)
    if (type(timeout) not in (int, float)
            or not math.isfinite(timeout) or timeout <= 0):
        raise ValueError("timeout must be finite and positive")

    count = len(targets)
    ctx = mp.get_context("spawn")
    locks = [ctx.Lock() for _ in range(count)]
    barrier = ctx.Barrier(count)
    cancel_events = [ctx.Event() for _ in range(count)]
    events = ctx.Queue()
    processes = [
        ctx.Process(
            target=_scenario_worker,
            args=(i, targets[i], locks, barrier, cancel_events[i], events, timeout),
        )
        for i in range(count)
    ]
    diagnostics = Diagnostics()
    history = []
    detected = []
    victims = []
    outcomes = {}
    started = time.perf_counter()
    end = time.monotonic() + timeout

    try:
        for process in processes:
            process.start()

        while len(outcomes) < count:
            remaining = end - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("Deadlock detection or recovery timed out")
            try:
                event = events.get(timeout=min(0.1, remaining))
            except Empty:
                failures = [p.exitcode for p in processes if p.exitcode not in (None, 0)]
                if failures:
                    raise RuntimeError(f"Scenario worker failed: {failures}")
                continue

            history.append({"event": type(event).__name__, **asdict(event)})
            if isinstance(event, WorkerFinished):
                if event.index in outcomes:
                    raise RuntimeError("Duplicate worker completion")
                outcomes[event.index] = event.cancelled
            else:
                diagnostics.record(event)

            if not detected and diagnostics.cycles == groups:
                detected = [list(component) for component in diagnostics.cycles]
                # Deterministic victim selection: highest index in each SCC.
                victims = [max(component) for component in detected]
                for index in victims:
                    history.append({"event": "RecoveryRequested", "index": index})
                    cancel_events[index].set()

        if not detected:
            raise RuntimeError("Expected deadlock components were never observed")
        for process in processes:
            process.join(timeout=max(0, end - time.monotonic()))
            if process.exitcode != 0:
                raise RuntimeError("A scenario worker did not finish cleanly")

        cancelled = sorted(index for index, was_cancelled in outcomes.items() if was_cancelled)
        completed = sorted(index for index, was_cancelled in outcomes.items() if not was_cancelled)
        if cancelled != victims or diagnostics.blocked or diagnostics.requests or diagnostics.owners:
            raise RuntimeError("Recovery did not clear all reported resource dependencies")

        return ScenarioResult(
            list(cycle_sizes), detected, victims, cancelled, completed,
            list(diagnostics.blocked), time.perf_counter() - started, history,
        )
    finally:
        # Failed scenarios discard all their resources; never reuse suspect locks.
        for process in processes:
            if process.pid is not None and process.is_alive():
                process.terminate()
        for process in processes:
            if process.pid is not None:
                process.join(timeout=2)
                if process.is_alive():
                    process.kill()
                    process.join()
            process.close()
        events.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cycles", default="2,3",
                        help="Comma-separated cycle sizes, e.g. 2,3")
    parser.add_argument("--timeout", type=float, default=30)
    args = parser.parse_args()
    try:
        sizes = tuple(int(value) for value in args.cycles.split(","))
        result = run_scenario(sizes, args.timeout)
    except (ValueError, TimeoutError, RuntimeError) as exc:
        parser.exit(1, f"Scenario failed: {exc}\n")
    print(json.dumps(asdict(result), indent=2))


if __name__ == "__main__":
    mp.freeze_support()
    main()
