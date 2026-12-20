"""Event-driven wait-for graph for exclusive, single-owner locks."""

from dataclasses import dataclass


@dataclass(frozen=True)
class LockWait:
    """Legacy combined ownership and request event from the two-lock demo."""

    index: int
    held: str
    requested: str


@dataclass(frozen=True)
class LockAcquired:
    index: int
    resource: str


@dataclass(frozen=True)
class LockRequested:
    index: int
    resource: str


@dataclass(frozen=True)
class LockReleased:
    index: int
    resource: str


@dataclass(frozen=True)
class LockCancelled:
    index: int
    resource: str


def find_deadlock_components(graph):
    """Return cyclic SCC memberships (not ordered cycle paths).

    Tarjan's traversal is O(V+E); sorting the results makes output stable.
    A singleton is cyclic only if it has an edge to itself.
    """

    nodes = set(graph)
    for neighbours in graph.values():
        nodes.update(neighbours)

    next_index = 0
    indices = {}
    lowlink = {}
    stack = []
    on_stack = set()
    components = []

    def visit(node):
        nonlocal next_index
        indices[node] = lowlink[node] = next_index
        next_index += 1
        stack.append(node)
        on_stack.add(node)

        for target in graph.get(node, ()):
            if target not in indices:
                visit(target)
                lowlink[node] = min(lowlink[node], lowlink[target])
            elif target in on_stack:
                lowlink[node] = min(lowlink[node], indices[target])

        if lowlink[node] == indices[node]:
            component = []
            while True:
                member = stack.pop()
                on_stack.remove(member)
                component.append(member)
                if member == node:
                    break

            if len(component) > 1 or node in graph.get(node, ()):
                components.append(sorted(component))

    for node in nodes:
        if node not in indices:
            visit(node)

    return sorted(components)


class Diagnostics:
    """Maintain reported lock ownership and pending requests.

    This models exclusive, non-reentrant locks, not arbitrary OS resources.
    Ownership changes must be reported by the instrumented workload.
    """

    def __init__(self):
        self.owners = {}
        self.requests = {}
        self.waits = {}  # Compatibility with the original LockWait API.
        self.cycles = []
        self.blocked = []
        self.alert = ""

    def _discard_request(self, index, resource):
        pending = self.requests.get(index)
        if pending is not None:
            pending.discard(resource)
            if not pending:
                self.requests.pop(index, None)

        legacy = self.waits.get(index)
        if legacy is not None and legacy.requested == resource:
            self.waits.pop(index, None)

    def record(self, event):
        """Apply a supported structured lock event and refresh diagnostics."""

        if isinstance(event, LockWait):
            self.record_wait(event)
            return
        if isinstance(event, LockAcquired):
            self.owners[event.resource] = event.index
            self._discard_request(event.index, event.resource)
        elif isinstance(event, LockRequested):
            self.requests.setdefault(event.index, set()).add(event.resource)
        elif isinstance(event, LockReleased):
            # Do not remove a newer owner when an older release arrives late.
            if self.owners.get(event.resource) == event.index:
                self.owners.pop(event.resource)
        elif isinstance(event, LockCancelled):
            self._discard_request(event.index, event.resource)
        else:
            raise TypeError(f"Unsupported lock event: {type(event).__name__}")

        self.check_deadlock()

    def record_wait(self, event):
        """Preserve the existing demo's combined LockWait event contract."""

        self.owners[event.held] = event.index
        self._discard_request(event.index, event.held)

        previous = self.waits.get(event.index)
        if previous is not None and previous.requested != event.requested:
            self._discard_request(event.index, previous.requested)

        self.waits[event.index] = event
        self.requests.setdefault(event.index, set()).add(event.requested)
        self.check_deadlock()

    def retain_workers(self, alive):
        """Remove stale diagnostic records, not the actual OS locks."""

        alive = set(alive)
        self.owners = {
            resource: owner
            for resource, owner in self.owners.items()
            if owner in alive
        }
        self.requests = {
            index: pending
            for index, pending in self.requests.items()
            if index in alive
        }
        self.waits = {
            index: event for index, event in self.waits.items()
            if index in alive
        }
        self.check_deadlock()

    def wait_for_graph(self):
        """Map each waiting process to the owners of its requested locks."""

        graph = {owner: set() for owner in self.owners.values()}
        for index, pending in self.requests.items():
            targets = graph.setdefault(index, set())
            for resource in pending:
                owner = self.owners.get(resource)
                if owner is not None:
                    targets.add(owner)
        return graph

    def check_deadlock(self):
        self.cycles = find_deadlock_components(self.wait_for_graph())
        self.blocked = sorted({
            member for component in self.cycles for member in component
        })

        if not self.cycles:
            self.alert = ""
            return

        groups = []
        for component in self.cycles:
            members = set(component)
            details = []
            for index in component:
                held = sorted(r for r, owner in self.owners.items() if owner == index)
                requested = sorted(
                    r for r in self.requests.get(index, ())
                    if self.owners.get(r) in members
                )

                owns = ("Lock " if len(held) == 1 else "Locks ") + ", ".join(held)
                waits = ("Lock " if len(requested) == 1 else "Locks ") + ", ".join(requested)
                details.append(f"P{index} owns {owns} and waits for {waits}")
            groups.append(" | ".join(details))

        self.alert = "DEADLOCK: " + " || ".join(groups)
