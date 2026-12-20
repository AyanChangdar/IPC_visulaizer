"""Banker's Algorithm simulator for multiple resource types and processes."""

from dataclasses import asdict, dataclass
import argparse
import json


@dataclass(frozen=True)
class SafetyStep:
    process: int
    work_before: tuple
    need: tuple
    released: tuple
    work_after: tuple


@dataclass(frozen=True)
class SafetyResult:
    safe: bool
    sequence: tuple
    blocked: tuple
    final_work: tuple
    steps: tuple


@dataclass(frozen=True)
class RequestResult:
    granted: bool
    reason: str
    safety: SafetyResult


def _vector(values, name, size=None):
    try:
        result = list(values)
    except TypeError as exc:
        raise ValueError(f"{name} must be a sequence") from exc
    if not result or (size is not None and len(result) != size):
        raise ValueError(f"{name} has an invalid length")
    if any(type(value) is not int or value < 0 for value in result):
        raise ValueError(f"{name} must contain non-negative integers")
    return result


def _matrix(values, name, columns):
    try:
        rows = list(values)
    except TypeError as exc:
        raise ValueError(f"{name} must be a matrix") from exc
    if not rows:
        raise ValueError(f"{name} must contain at least one process")
    return [_vector(row, f"{name}[{i}]", columns) for i, row in enumerate(rows)]


def _safety(available, allocation, maximum):
    work = list(available)
    need = [
        [limit - held for limit, held in zip(maximum[i], allocation[i])]
        for i in range(len(allocation))
    ]
    finished = [False] * len(allocation)
    sequence = []
    steps = []

    while len(sequence) < len(allocation):
        progressed = False
        for i, row in enumerate(need):
            if finished[i] or any(required > free for required, free in zip(row, work)):
                continue

            before = tuple(work)
            work = [free + held for free, held in zip(work, allocation[i])]
            finished[i] = True
            sequence.append(i)
            steps.append(SafetyStep(i, before, tuple(row), tuple(allocation[i]), tuple(work)))
            progressed = True

        if not progressed:
            break

    blocked = tuple(i for i, done in enumerate(finished) if not done)
    return SafetyResult(not blocked, tuple(sequence), blocked, tuple(work), tuple(steps))


class Banker:
    """Manage a modeled resource allocation state.

    A request is evaluated on a tentative copy and committed only if safe.
    This synchronous simulator does not allocate actual operating-system locks.
    """

    def __init__(self, available, allocation, maximum):
        free = _vector(available, "available")
        held = _matrix(allocation, "allocation", len(free))
        limits = _matrix(maximum, "maximum", len(free))

        if len(held) != len(limits):
            raise ValueError("allocation and maximum must have equal process counts")
        if any(a > m for row, cap in zip(held, limits) for a, m in zip(row, cap)):
            raise ValueError("allocation cannot exceed maximum demand")

        totals = [free[j] + sum(row[j] for row in held) for j in range(len(free))]
        if any(value > totals[j] for row in limits for j, value in enumerate(row)):
            raise ValueError("maximum demand cannot exceed total resources of a type")

        self._available = free
        self._allocation = held
        self._maximum = limits
        self._total = totals

    @property
    def need(self):
        return [
            [limit - held for limit, held in zip(row, allocated)]
            for row, allocated in zip(self._maximum, self._allocation)
        ]

    def snapshot(self):
        """Return independent copies so callers cannot mutate the state."""

        return {
            "available": self._available.copy(),
            "allocation": [row.copy() for row in self._allocation],
            "maximum": [row.copy() for row in self._maximum],
            "need": self.need,
            "total": self._total.copy(),
        }

    def safety(self):
        return _safety(self._available, self._allocation, self._maximum)

    def _check_pid(self, pid):
        if type(pid) is not int or not 0 <= pid < len(self._allocation):
            raise ValueError(f"Invalid process ID: {pid}")

    def request(self, pid, values):
        self._check_pid(pid)
        request = _vector(values, "request", len(self._available))
        current = self.safety()

        if any(amount > need for amount, need in zip(request, self.need[pid])):
            return RequestResult(False, "exceeds_remaining_need", current)
        if any(amount > free for amount, free in zip(request, self._available)):
            return RequestResult(False, "insufficient_available", current)

        tentative_available = [a - r for a, r in zip(self._available, request)]
        tentative_allocation = [row.copy() for row in self._allocation]
        tentative_allocation[pid] = [
            a + r for a, r in zip(tentative_allocation[pid], request)
        ]

        result = _safety(tentative_available, tentative_allocation, self._maximum)

        if not result.safe:
            # No state was mutated: rollback is automatic.
            return RequestResult(False, "unsafe_state", result)

        self._available = tentative_available
        self._allocation = tentative_allocation
        return RequestResult(True, "granted", result)

    def release(self, pid, values):
        """Return held resources while retaining the process's maximum claim."""

        self._check_pid(pid)
        returned = _vector(values, "release", len(self._available))
        if any(amount > held for amount, held in zip(returned, self._allocation[pid])):
            raise ValueError("Cannot release more resources than the process holds")

        self._allocation[pid] = [
            held - amount for held, amount in zip(self._allocation[pid], returned)
        ]
        self._available = [
            free + amount for free, amount in zip(self._available, returned)
        ]
        return self.safety()


def example():
    return Banker(
        available=[3, 3, 2],
        allocation=[[0, 1, 0], [2, 0, 0], [3, 0, 2], [2, 1, 1], [0, 0, 2]],
        maximum=[[7, 5, 3], [3, 2, 2], [9, 0, 2], [2, 2, 2], [4, 3, 3]],
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", help="Optional JSON file with available, allocation and maximum")
    parser.add_argument("--request-pid", type=int)
    parser.add_argument("--request", help="Comma-separated request vector, e.g. 1,0,2")
    args = parser.parse_args()

    try:
        if args.state:
            with open(args.state, encoding="utf-8") as file:
                state = json.load(file)
            banker = Banker(state["available"], state["allocation"], state["maximum"])
        else:
            banker = example()

        result = {"initial_state": banker.snapshot(), "initial_safety": asdict(banker.safety())}

        if (args.request_pid is None) != (args.request is None):
            raise ValueError("--request-pid and --request must be supplied together")
        if args.request_pid is not None:
            request = [int(value) for value in args.request.split(",")]
            result["request_result"] = asdict(banker.request(args.request_pid, request))
        elif not args.state:
            # Demonstrate rejection and acceptance from the same initial state.
            result["unsafe_request"] = asdict(banker.request(4, [3, 3, 0]))
            result["safe_request"] = asdict(banker.request(1, [1, 0, 2]))

        result["final_state"] = banker.snapshot()
        print(json.dumps(result, indent=2))
    except (ValueError, KeyError, TypeError, OSError) as exc:
        parser.exit(1, f"Invalid input: {exc}\n")


if __name__ == "__main__":
    main()
