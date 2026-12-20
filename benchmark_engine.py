"""Controlled, fixed-count benchmarks of the existing IPC transports."""

from dataclasses import asdict, dataclass
import argparse
import csv
import json
import math
import multiprocessing as mp
from pathlib import Path
from queue import Empty
import statistics
import time

import psutil

from ipc_engine import PipeChannel, QueueChannel, SharedMemoryChannel


CHANNELS = {
    "pipe": PipeChannel,
    "queue": QueueChannel,
    "shared": SharedMemoryChannel,
}
MIB = 1024 * 1024


@dataclass(frozen=True)
class BenchmarkConfig:
    workers: int = 4
    messages_per_worker: int = 500
    payload_bytes: int = 128
    timeout: float = 30.0

    def __post_init__(self):
        for name, value, minimum, maximum in (
            ("workers", self.workers, 2, 20),
            ("messages_per_worker", self.messages_per_worker, 1, 10000),
            ("payload_bytes", self.payload_bytes, 8, 1024),
        ):
            if type(value) is not int or not minimum <= value <= maximum:
                raise ValueError(f"{name} must be an integer in [{minimum}, {maximum}]")
        if (type(self.timeout) not in (int, float)
                or not math.isfinite(self.timeout) or self.timeout <= 0):
            raise ValueError("timeout must be finite and positive")


@dataclass(frozen=True)
class BenchmarkResult:
    mechanism: str
    workers: int
    messages_per_worker: int
    payload_bytes: int
    expected_messages: int
    delivered_messages: int
    elapsed_seconds: float
    throughput_msg_s: float
    delivery_rate_pct: float
    latency_mean_ms: float
    latency_median_ms: float
    latency_p95_ms: float
    latency_p99_ms: float
    cpu_seconds: float
    cpu_pct_of_one_core: float
    sum_worker_sampled_peak_rss_mib: float
    retry_count: int


def percentile(values, fraction):
    """Linear interpolation, including single-element samples."""
    if not values or not 0 <= fraction <= 1:
        raise ValueError("nonempty values and a fraction in [0, 1] required")
    ordered = sorted(values)
    position = (len(ordered) - 1) * fraction
    lo = math.floor(position)
    hi = math.ceil(position)
    return ordered[lo] + (ordered[hi] - ordered[lo]) * (position - lo)


def _payload(sequence, size):
    # Eight ASCII hex digits identify each sequence, then deterministic padding.
    return f"{sequence:08x}".ljust(size, "x")


def _worker(index, config, channel, ready, begin, results):
    process = psutil.Process()
    ready.wait(timeout=30)
    if not begin.wait(timeout=30):
        raise TimeoutError("Benchmark start was not signaled")

    start = time.perf_counter()
    cpu_start = time.process_time()
    deadline = start + config.timeout
    peak_rss = process.memory_info().rss
    next_sample = start + 0.1

    sender = (index - 1) % config.workers
    destination = (index + 1) % config.workers
    sent = received = retries = 0
    latencies = []
    payload = _payload(0, config.payload_bytes)

    while sent < config.messages_per_worker or received < config.messages_per_worker:
        now = time.perf_counter()
        if now >= deadline:
            raise TimeoutError(f"P{index}: sent={sent}, received={received}")

        if now >= next_sample:
            peak_rss = max(peak_rss, process.memory_info().rss)
            next_sample = now + 0.1

        progressed = False

        if sent < config.messages_per_worker:
            if channel.send(index, destination, payload):
                sent += 1
                if sent < config.messages_per_worker:
                    payload = _payload(sent, config.payload_bytes)
                progressed = True
            else:
                retries += 1

        if received < config.messages_per_worker:
            message = channel.recv(index)
            if message is not None:
                arrived = time.perf_counter()
                if (message.src != sender or message.dst != index
                        or message.data != _payload(received, config.payload_bytes)):
                    raise RuntimeError(f"P{index}: unexpected, duplicate or misrouted message")
                latency = arrived - message.timestamp
                if latency < 0:
                    raise RuntimeError("Invalid negative message latency")
                latencies.append(latency * 1000)
                received += 1
                progressed = True

        if not progressed:
            time.sleep(0.0005)

    finished = time.perf_counter()
    cpu_seconds = time.process_time() - cpu_start
    peak_rss = max(peak_rss, process.memory_info().rss)
    results.put((index, finished, sent, latencies, retries, cpu_seconds, peak_rss))


def run_benchmark(mechanism, config):
    """Run one complete ring exchange; failed runs raise rather than report success."""
    if mechanism not in CHANNELS:
        raise ValueError(f"Unknown IPC mechanism: {mechanism}")

    ctx = mp.get_context("spawn")
    channel = CHANNELS[mechanism](config.workers, ctx)
    ready = ctx.Barrier(config.workers + 1)
    begin = ctx.Event()
    results = ctx.Queue()
    workers = [
        ctx.Process(target=_worker, args=(i, config, channel, ready, begin, results))
        for i in range(config.workers)
    ]
    observations = {}
    try:
        for worker in workers:
            worker.start()

        ready.wait(timeout=30)
        started = time.perf_counter()
        begin.set()
        deadline = started + config.timeout + 3

        while len(observations) < config.workers:
            remaining = deadline - time.perf_counter()
            if remaining <= 0:
                raise TimeoutError(f"{mechanism}: benchmark did not complete")
            try:
                record = results.get(timeout=min(0.1, remaining))
            except Empty:
                failures = [w.exitcode for w in workers if w.exitcode not in (None, 0)]
                if failures:
                    raise RuntimeError(f"{mechanism}: worker failed ({failures})")
                continue

            index = record[0]
            if index in observations or not 0 <= index < config.workers:
                raise RuntimeError("Invalid worker result")
            observations[index] = record

        for worker in workers:
            worker.join(timeout=max(0, deadline - time.perf_counter()))
            if worker.exitcode != 0:
                raise RuntimeError(f"{mechanism}: worker failed to exit cleanly")

        expected = config.workers * config.messages_per_worker
        latencies = [sample for item in observations.values() for sample in item[3]]
        sent = sum(item[2] for item in observations.values())
        if sent != expected or len(latencies) != expected:
            raise RuntimeError("Benchmark message count mismatch")
        elapsed = max(item[1] for item in observations.values()) - started
        if elapsed <= 0:
            raise RuntimeError("Invalid elapsed time")
        cpu = sum(item[5] for item in observations.values())
        return BenchmarkResult(
            mechanism, config.workers, config.messages_per_worker, config.payload_bytes,
            expected, len(latencies), elapsed, len(latencies) / elapsed,
            100 * len(latencies) / expected, statistics.mean(latencies),
            statistics.median(latencies), percentile(latencies, 0.95),
            percentile(latencies, 0.99), cpu, 100 * cpu / elapsed,
            sum(item[6] for item in observations.values()) / MIB,
            sum(item[4] for item in observations.values()),
        )

    finally:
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
        results.close()
        channel.close()


def run_suite(config, repeats=3, mechanisms=tuple(CHANNELS)):
    if type(repeats) is not int or not 1 <= repeats <= 20:
        raise ValueError("repeats must be an integer in [1, 20]")
    mechanisms = tuple(mechanisms)
    if not mechanisms or len(set(mechanisms)) != len(mechanisms):
        raise ValueError("Select distinct IPC mechanisms")
    if any(name not in CHANNELS for name in mechanisms):
        raise ValueError("Unknown IPC mechanism")
    rows = []
    for repeat in range(repeats):
        # Rotate the order to reduce systematic order effects.
        shift = repeat % len(mechanisms)
        ordered = mechanisms[shift:] + mechanisms[:shift]
        for mechanism in ordered:
            rows.append({"run": repeat + 1, **asdict(run_benchmark(mechanism, config))})
    return rows


def export_results(rows, prefix):
    if not rows:
        raise ValueError("No benchmark results to export")
    prefix = Path(prefix)
    prefix.parent.mkdir(parents=True, exist_ok=True)
    json_path = prefix.with_suffix(".json")
    csv_path = prefix.with_suffix(".csv")
    json_path.write_text(json.dumps(rows, indent=2, allow_nan=False), encoding="utf-8")
    with csv_path.open("w", newline="", encoding="utf-8") as output:
        writer = csv.DictWriter(output, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    return csv_path, json_path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--procs", type=int, default=4)
    parser.add_argument("--messages", type=int, default=500, help="Messages per worker")
    parser.add_argument("--payload", type=int, default=128, help="ASCII payload bytes")
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--timeout", type=float, default=30)
    parser.add_argument("--ipc", choices=("all", *CHANNELS), default="all")
    parser.add_argument("--output", default="benchmark_results")
    args = parser.parse_args()
    try:
        config = BenchmarkConfig(args.procs, args.messages, args.payload, args.timeout)
        modes = tuple(CHANNELS) if args.ipc == "all" else (args.ipc,)
        rows = run_suite(config, args.repeats, modes)
    except (ValueError, RuntimeError, TimeoutError) as exc:
        parser.exit(1, f"Benchmark failed: {exc}\n")
    for r in rows:
        print(f"Run {r['run']} {r['mechanism']:6} "
              f"{r['delivered_messages']}/{r['expected_messages']} delivered; "
              f"{r['throughput_msg_s']:.1f} msg/s; "
              f"mean {r['latency_mean_ms']:.3f} ms; "
              f"P95 {r['latency_p95_ms']:.3f} ms; "
              f"CPU {r['cpu_pct_of_one_core']:.1f}% of one core; "
              f"sum sampled peak RSS {r['sum_worker_sampled_peak_rss_mib']:.1f} MiB")
    csv_path, json_path = export_results(rows, args.output)
    print(f"Saved {csv_path} and {json_path}")


if __name__ == "__main__":
    mp.freeze_support()
    main()
