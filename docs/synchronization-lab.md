# IPC Inspector and Synchronization Lab

These independent backend modules use the existing IPC channels and real Python multiprocessing workers. The desktop integration is deferred to the dashboard redesign.

## IPC Inspector

Run a manual send/receive demonstration with any transport:

```powershell
python ipc_inspector.py --ipc pipe
python ipc_inspector.py --ipc queue
python ipc_inspector.py --ipc shared
```

The `InspectorSession` class supports 2–20 spawned workers and a single controller caller. Use it as a context manager:

```python
from ipc_inspector import InspectorSession

if __name__ == "__main__":
    with InspectorSession("shared", 3) as session:
        session.send(0, 1, "First message")
        print(session.snapshot())
        print(session.receive(1))
```

A successful send indicates acceptance, not confirmed delivery. The inspector maintains an accepted-minus-received ledger; its queue counts are not OS-level queue sizes or guaranteed physical arrival order. The inspector applies a 64-message per-destination logical limit to Queue mode without changing the existing QueueChannel. Shared Memory snapshots additionally expose the actual synchronized ring head, tail, count and occupied slots. Pipe mode uses its existing single-credit capacity. All inspector payloads are limited to 1,024 UTF-8 bytes.

## Producer-consumer experiment

```powershell
python synchronization_lab.py buffer --items 100 --capacity 8
```

One producer and one consumer share an integer ring buffer. Empty and full semaphores enforce capacity and a mutex protects the shared indices and count. The report includes produced and consumed items, peak occupancy, wait counts and ordered event history. The experiment validates FIFO delivery and final empty state.

## Race-condition experiment

```powershell
python synchronization_lab.py race --workers 4 --iterations 100
```

The unsynchronized trial deliberately uses barriers to ensure every worker reads the same value before writing its increment. This constructs reproducible lost updates rather than relying on an accidental OS scheduling race. The synchronized trial protects the increment with a mutex. The two schedules demonstrate correctness differences, not comparative execution speed.

For 4 workers and 100 increments each, the expected result is 400: the deliberately colliding trial produces 100 and the mutex-protected trial produces 400.

## Tests

```powershell
python -m unittest discover -s tests -p "test_ipc_inspector.py" -v
python -m unittest discover -s tests -p "test_synchronization_lab.py" -v
```

Pending messages are discarded when an inspector session closes. The lab does not inspect arbitrary external processes or their OS resources.
