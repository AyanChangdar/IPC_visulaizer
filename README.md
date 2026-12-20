# IPC Nexus — Inter-Process Communication Monitoring and Visualization System

IPC Nexus is a Windows desktop application for observing communication between real operating-system processes. Python's `multiprocessing` runs the workers and carries their messages. PySide6 connects the controller to a QML dashboard, and `psutil` supplies live process measurements. The dashboard draws message paths after the receiving worker confirms delivery and highlights circular waits reported by the deadlock demonstration.

## Screenshots and application preview

![IPC Nexus dashboard with Pipe selected and four idle worker positions](docs/screenshots/dashboard.png)

*Figure 1. IPC Nexus at startup, with transport controls, the process monitor, and the event timeline.*

## Overview

Process isolation gives each process its own execution context and address space. When cooperating processes need to exchange data or coordinate access to a resource, they use inter-process communication (IPC) and synchronization primitives. IPC Nexus runs a small worker workload so students can observe those interactions alongside each worker's CPU utilization, memory use, and operating-system status. Switching transports lets users compare their communication and synchronization behavior under the same application workload.

## Key features

| Capability | What the application shows |
| --- | --- |
| Process-addressed IPC | A choice of Pipe, Message Queue, or Shared Memory. Each worker receives from its own destination inbox. |
| Live communication | An animated packet for each confirmed receive, a route for the most recent delivery, and a scrollable timeline showing the latest 2,000 event lines, with full current-run text export. |
| Process monitoring | Logical worker identifiers, OS PIDs, per-process CPU utilization, resident memory, OS status, and liveness. |
| IPC measurements | Run-to-date delivery rate and mean latency over confirmed receives. |
| Synchronization | Semaphore-based pipe backpressure, synchronized shared-memory buffers, and a two-lock demonstration coordinated by a multiprocessing barrier. |
| Reliability | Validated process IDs, bounded pipe inboxes, high-resolution timing, and automatic simulation shutdown on unexpected worker exit. |
| Deadlock and recovery | An alert and lock-ownership display for the P2/P3 circular wait. Stop ends the blocked workers and allows a fresh run. |

## System architecture

The desktop process owns the Qt event loop, the controller, and the channel setup. It passes channel handles to workers created with the multiprocessing `spawn` context. Workers exchange messages directly through their channel objects. A separate multiprocessing queue carries receive events and lock reports back to the controller.

```mermaid
flowchart LR
    User["User"] --> GUI["QML desktop interface"]
    GUI -->|"Start, Stop, demo and export slots"| Backend["PySide6 backend controller"]
    Backend -->|"Properties and signals"| GUI
    Backend -->|"Allocates destination inboxes"| Engine["IPC engine"]
    Backend -->|"Spawns workers and passes channel handles"| Workers["Multiprocessing worker processes"]
    Workers -->|"Send and receive"| Engine
    Engine --> Resources["OS-backed pipes, queues and shared memory"]
    Workers -->|"Receives and lock-wait events via log queue"| Backend
    Backend -->|"Worker IDs and liveness"| Monitor["Process monitor on Qt thread pool"]
    Monitor -->|"psutil queries"| OS["OS process counters"]
    Monitor -->|"PID, CPU, RSS, status and liveness"| Backend
    Backend -->|"Append event batches"| EventLog["Bounded timeline and temporary log"]
    EventLog -->|"Recent events and full-run export"| Backend
    Backend -->|"Demo lock-wait reports"| Diagnostics["Wait-for graph diagnostics"]
    Diagnostics -->|"Cycle and affected workers"| Backend
```

| File | Responsibility |
| --- | --- |
| [`gui.qml`](gui.qml) | Desktop controls, process graph, delivery animation, process monitor, timeline, and deadlock display. |
| [`main.py`](main.py) | Desktop entry point, Qt–Python bridge, worker lifecycle, periodic sampling, timeline aggregation, and IPC statistics. |
| [`ipc_engine.py`](ipc_engine.py) | Message records and destination inboxes for the three transports. |
| [`event_log.py`](event_log.py) | Bounded in-memory timeline, temporary full-run log storage, and streaming export. |
| [`worker.py`](worker.py) | Worker entry point, generated message workload, receive reports, and demo lock acquisition. |
| [`diagnostics.py`](diagnostics.py) | Builds a wait-for graph from reported lock waits and identifies the participating workers in a cycle. |
| [`headless_runner.py`](headless_runner.py) | Runs the same backend with a Qt core event loop and prints metrics without opening a desktop window. |
| [`build.bat`](build.bat) | Windows launcher that creates or reuses a virtual environment, checks dependencies, and starts the desktop application. |

The controller is exposed to QML as `backend`. Controls call the slots `start(processCount, ipcIndex)`, `stop()`, `toggleDeadlock()`, and `exportLog()`. IPC indices 0, 1, and 2 select Pipe, Message Queue, and Shared Memory, respectively. QML binds to Qt properties and refreshes when their notify signals fire. The `processMetrics` property is a `QVariantList` with the `processMetricsChanged` signal. The `throughput`, `latency`, `timeline`, `frozenProcesses`, and `alert` properties supply the other dashboard readings. The `dataFlow(src, dst)` signal starts an animation between the two logical worker indices.

## Application workflow

1. Launch `build.bat` from PowerShell or Command Prompt.
2. The launcher checks the environment and starts `main.py`. Python resolves the QML file relative to the application directory and exposes the backend controller.
3. Select a worker count and IPC mechanism. The desktop control accepts 2–20 workers and defaults to four.
4. On Start, the controller allocates destination inboxes, a log queue, and the demo locks and barrier if armed.
5. The controller spawns the worker processes and passes each one its channel reference and stop connection.
6. Each worker polls its own inbox and periodically sends a short generated message to another worker.
7. The receiver computes the delivery latency and reports the message to the parent through the log queue.
8. The controller samples the live worker processes using `psutil` on the Qt thread pool.
9. Qt signals update the delivery animation and notify the interface of changes to process readings, logs, and diagnostics.
10. The dashboard displays throughput, mean latency, process states, and the scrollable timeline. **Export Log** writes the complete current-run log to `ipcsync_log_<epoch-seconds>.txt` in the working directory.
11. To run the lock demonstration, stop any active run, select Shared Memory with at least four workers, and arm **Force Deadlock** before Start.
12. On Stop, the controller closes the worker stop connections and allows cooperative exits. It terminates workers that remain blocked, joins them, and releases the run's channel and monitoring resources.

```mermaid
sequenceDiagram
    actor User
    participant GUI as QML desktop interface
    participant Backend as PySide6 controller
    participant IPC as IPC engine
    participant Workers as Worker processes
    User->>GUI: Select worker count and mechanism
    User->>GUI: Click Start
    GUI->>Backend: start(count, ipcIndex)
    Backend->>IPC: Allocate destination inboxes
    Backend->>Workers: Spawn workers with channel and stop connections
    par Message delivery
        Workers->>IPC: Sender writes to the destination inbox
        Workers->>IPC: Intended receiver polls its own inbox
        IPC-->>Workers: Return the addressed message
        Workers-->>Backend: Report receive and measured latency
        Backend-->>GUI: Emit dataFlow and timelineChanged
    and Process monitoring
        Backend->>Backend: Sample worker PIDs using psutil on the Qt thread pool
        Backend-->>GUI: Emit processMetricsChanged
        Backend-->>GUI: Publish throughput and average latency
    end
    User->>GUI: Click Stop
    GUI->>Backend: stop()
    Backend->>Workers: Close stop connections and terminate workers still blocked
    Backend->>Backend: Join workers and close process handles
    Backend->>IPC: Release channel resources
    Backend-->>GUI: Clear live metrics and blocked-worker state
```

## IPC demonstrations

### Pipe

![Four-worker Pipe run with confirmed deliveries in the flow graph and timeline](docs/screenshots/pipe-communication.png)

*Figure 2. Four workers exchanging messages through destination-addressed pipes.*

### Message Queue

![Five-worker Message Queue run with a confirmed route from P1 to P2](docs/screenshots/message-queue.png)

*Figure 3. Message Queue mode showing a P1-to-P2 delivery and the corresponding receive entry.*

### Shared Memory

![Shared Memory run with a delivery from P1 to P0 while P2 and P3 wait on locks](docs/screenshots/shared-memory.png)

*Figure 4. Workers outside the circular wait continue exchanging messages through Shared Memory.*

## IPC mechanisms — technical implementation

Each transport carries a `Message` with a logical source (`src`), logical destination (`dst`), text payload (`data`), and send timestamp (`timestamp`) measured with `time.perf_counter()`, rather than a wall-clock timestamp. Logical indices such as P0 and P1 identify inboxes. OS PIDs are displayed separately. All three channels reject invalid source or destination IDs with `ValueError`.

### Pipes

The controller creates a one-way `multiprocessing.Pipe(duplex=False)` per destination and a `BoundedSemaphore(1)` for its outstanding message credit. A sender attempts to acquire the destination credit without waiting. If no credit is available, `send()` returns `False` so the worker can retain its pending message and retry. Once the destination receives a complete message, it releases the credit. Pipe payloads are limited to 1,024 UTF-8 bytes. The actual OS pipe write remains blocking; the credit scheme bounds outstanding messages and avoids repeated writes to a logically full inbox rather than providing fully non-blocking OS I/O.

### Message Queues

Each destination has a separate `multiprocessing.Queue`. A sender enqueues a message in the selected destination queue. The receiver uses `get_nowait()` on its own inbox, with an empty read returning control to the worker loop. The queue handles interprocess synchronization and transfer, and the application records delivery when the worker receives the message.

### Shared Memory

Each destination has a lock-protected ring buffer backed by `multiprocessing.RawArray` and `RawValue`. The buffer holds UTF-8 payload bytes, lengths, source indices, and timestamps. A head index and a message count identify the occupied slots. The lock protects updates to the payload and metadata during writes and reads, and the receiver reconstructs the destination index from the inbox it reads.

Each destination buffer holds **64 messages**, with up to **1,024 encoded bytes per message**. A full buffer returns a retry result, and the worker keeps the pending message for a later iteration. The channel rejects oversized payloads.

| Mechanism | Memory model | Synchronization | Characteristics |
| --- | --- | --- | --- |
| Pipe | Serialized records transferred through a connection | One bounded semaphore per destination | One outstanding message per inbox; retry when occupied; 1,024-byte UTF-8 payload limit. |
| Message Queue | Serialized records transferred through a multiprocessing queue | Queue's internal synchronization | One queue per destination. Receivers check for available messages without waiting. |
| Shared Memory | Fixed-size shared ring buffer per destination | One application lock per destination buffer | Bounded storage. Workers retry when the destination buffer is full. |

## Process monitoring and CPU interaction

![Process monitor showing worker PIDs and CPU readings, with resident memory and OS status](docs/screenshots/cpu-process-monitor.png)

*Figure 5. Sampled worker readings and run-level throughput and latency.*

| Field | Meaning |
| --- | --- |
| `index` | Logical worker index within the current run. |
| `pid` | Operating-system process ID assigned when the worker starts. |
| `cpu` | Per-process CPU utilization percentage computed by `psutil` from successive readings. |
| `memory` | Resident set size (RSS) in MiB, calculated from the resident byte count. |
| `status` | Status string reported by `psutil` for the worker. |
| `alive` | Whether the worker is still running, based on the multiprocessing handle and process checks. |

The controller requests an initial sample at startup and normally requests another about every second. CPU utilization becomes available after a prior reading establishes a baseline. The dashboard uses a dash for missing measurements. It polls the event queue on a 100 ms timer and refreshes throughput and latency on a 500 ms timer.

The operating system schedules the worker processes independently. CPU utilization summarizes CPU time used over a sampling interval. The process graph's **Waiting** label indicates participation in the reported lock cycle, and the process monitor shows the OS status independently. A blocked process may still appear as `running` in the OS status field.

Throughput is the number of confirmed receives collected by the controller divided by elapsed run time. Average latency is the arithmetic mean of the worker's send-to-receive intervals, shown in milliseconds. The receiving worker measures latency before posting the event for display. Both elapsed runtime and delivery intervals use the high-resolution monotonic `time.perf_counter()` clock, avoiding changes caused by wall-clock adjustments. Both readings depend on the generated workload, OS scheduling, and receive polling.

## Deadlock demonstration and recovery

1. Select **Shared Memory**, set the process count to four, and click **Force Deadlock** followed by **Start**.
2. P2 acquires **Lock A** and P3 acquires **Lock B**. A two-party barrier ensures both hold their first lock before either tries to take the second.
3. Each worker reports its failed attempt to acquire the other lock and then waits for that lock while continuing to hold its first lock. The controller feeds both reports into the wait-for graph.
4. The graph finds the cycle P2 → P3 → P2. The dashboard highlights the two blocked workers and shows the ownership and wait relationship for each lock.
5. Click **Stop** to terminate the blocked workers and clear the alert. Click **Start** again to launch a new run with fresh IPC resources.

| Worker | Holds | Waits for |
| --- | --- | --- |
| P2 | Lock A | Lock B, held by P3 |
| P3 | Lock B | Lock A, held by P2 |

![Lock A and Lock B ownership cards and the P2 and P3 circular-wait alert](docs/screenshots/deadlock-detection.png)

*Figure 6. The lock cards and diagnostic alert identify the owner and waiter for each lock.*

Cycle detection applies to the instrumented demo locks and participating workers. The controller draws the cycle from the events reported by those workers.

## Installation and launch

Use Windows with Python 3.10 or later available through the `py` launcher or as `python` on PATH. The runtime dependencies in [`requirements.txt`](requirements.txt) are PySide6 6.5 or later and psutil 5.9 or later. Missing packages must be available from a configured package index or pip cache.

```powershell
git clone https://github.com/AyanChangdar/IPC_visulaizer.git
cd IPC_visulaizer
.\build.bat
```

The launcher changes to its own directory, creates `.venv` if needed, installs requirements with that environment's Python, and launches `main.py`. It displays an error and pauses if environment setup, dependency installation, or startup fails. To launch directly after setup, run the following from the project directory.

```powershell
.\.venv\Scripts\python.exe -B main.py
```

## Headless runs

Run a four-worker Pipe smoke test or the Shared Memory deadlock demonstration from the project directory.

```powershell
.\.venv\Scripts\python.exe -B headless_runner.py --procs 4 --seconds 5 --ipc pipe --stdout
.\.venv\Scripts\python.exe -B headless_runner.py --procs 4 --seconds 5 --deadlock --stdout
```

The runner prints process measurements during execution. `--ipc` accepts `pipe`, `queue`, or `shared`. `--deadlock` selects Shared Memory and needs at least four workers. `--stdout` prints the final timeline to the console. With the default output option, the runner writes the complete current-run log to a log file in the working directory.

## IPC stability and reliability

- **Process ID validation:** all three channels reject invalid source and destination indices before accessing inboxes.
- **Pipe backpressure:** a per-destination semaphore limits each pipe to one outstanding message. Occupied destinations return a retry result without waiting for a credit.
- **Worker failure handling:** the controller checks worker exit codes during periodic statistics updates. An unexpected exit stops the simulation, cleans up worker and channel resources, records the failure, and displays an alert. A fresh run can be started afterward.
- **Bounded timeline:** the interface retains the latest 2,000 log lines, with an omitted-lines notice. Complete current-run events are retained in a temporary file and streamed to the export destination. Starting a new run resets the log.
- **Timing accuracy:** high-resolution monotonic performance measurements are independent of wall-clock changes; export filenames still use wall-clock time.
- **Launch robustness:** QML loading is independent of the working directory.

## Testing and validation

Run the backend suite with the existing virtual environment.

```powershell
.\.venv\Scripts\python.exe -B -m unittest discover -s tests -v
```

The 15 automated tests cover concurrent addressed delivery across all three IPC mechanisms, invalid process IDs, pipe backpressure and recovery, shared-memory buffer limits and wraparound, process measurements, unexpected worker exits, repeated Start/Stop, deadlock demonstration recovery, bounded event logs, log reset, and complete log export. For desktop verification, run each mechanism with four workers and match the animated route to the timeline. Then run the deadlock demonstration and verify that a fresh run delivers messages after Stop.

![Terminal output reporting 10 tests run and an OK result](docs/screenshots/test-results.png)

*Figure 7. Historical baseline unittest screenshot (10 passing tests before the stability improvements). The updated suite has 15 tests.*

### Stability validation

The current stability branch was tested locally on Windows:

| Test | Reported result |
| --- | --- |
| Backend and IPC unittest suite | 15/15 passed (9.719 s) |
| Pipe, 20 workers, 15 seconds | Passed |
| Message Queue, 20 workers, 15 seconds | Passed |
| Shared Memory, 20 workers, 15 seconds | Passed |
| Shared Memory deadlock demonstration, 20 workers, 15 seconds | Passed |

The four headless checks can be repeated from the project directory:

```powershell
python headless_runner.py --procs 20 --seconds 15 --ipc pipe --stdout
python headless_runner.py --procs 20 --seconds 15 --ipc queue --stdout
python headless_runner.py --procs 20 --seconds 15 --ipc shared --stdout
python headless_runner.py --procs 20 --seconds 15 --deadlock --stdout
```

These are stability smoke tests with the built-in workload, not controlled high-load benchmarks. The timings are environment-dependent.

## Scope and limitations

- The dashboard monitors workers spawned by IPC Nexus. Their message contents and destinations come from the built-in demonstration workload.
- The displayed timings describe the current run. They depend on the machine, scheduling, worker count, and message workload, so they are useful for observing behavior during a demonstration.
- Pipe and Shared Memory use bounded inboxes and retry when full. Message Queue remains unbounded. Pipe writes still use blocking OS I/O. Stop ends the run and discards channel state, including pending deliveries.
- The GUI displays the latest 2,000 event lines (plus an omitted-lines notice when applicable). Full current-run logs are held in temporary disk storage, reset on the next run, and removed on application close unless exported. Disk storage is not capped by the timeline limit.
- Unexpected worker exits stop the entire simulation; workers are not individually restarted.
- Deadlock diagnostics cover the two-lock demonstration. The process monitor reports OS counters and status on the sampling cadence described above.
