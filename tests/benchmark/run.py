#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Run a native QUIC loopback benchmark against a private xRelay instance."""

import argparse
import csv
import fcntl
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import signal
import socket
import statistics
import subprocess
import tempfile
import time

from quality import evaluate, parse_ids, placement, topology, variation, wait_idle
from metrics import now_us, sample, summarize

ROOT = Path(__file__).resolve().parents[2]
SERVER = ROOT / "build/relay"
LIB = ROOT / "build/src/transport/libQService.so"
CLIENT = ROOT / "build/tests/benchmark/benchmark_client"


LEVELS = {4: [8, 32, 64, 128, 192, 256, 384, 512],
          16: [8, 16, 32, 64, 80, 128, 192, 256]}
METRICS = ("cpu_pct", "rss_mib", "p99_ms", "goodput_mbps")


def options():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--bitrate", type=int, required=True, help="Mbps per subscriber (1..100)")
    group = p.add_mutually_exclusive_group(required=True)
    group.add_argument("--subscribers", help="one count or an increasing list, e.g. 8,32,64")
    group.add_argument("--scale", action="store_true", help="use the 4 or 16 Mbps subscriber sweep")
    p.add_argument("--duration", type=int, default=8, help="seconds per run (4..120)")
    p.add_argument("--repeat", type=int, default=3, help="valid runs per level before CV check")
    p.add_argument("--idle-timeout", type=int, default=120, help="seconds to wait before each attempt")
    p.add_argument("--max-retries", type=int, default=10, help="environment retries per level")
    p.add_argument("--server-cpus", type=parse_ids, help="CPU IDs, e.g. 3,5-7")
    p.add_argument("--publisher-cpu", type=int)
    p.add_argument("--receiver-cpus", type=parse_ids, help="CPU IDs, one per worker")
    p.add_argument("--output", type=Path, help="parent directory for a new <bitrate>M report")
    args = p.parse_args()
    if args.scale and args.bitrate not in LEVELS:
        p.error("--scale requires --bitrate 4 or 16")
    if not (1 <= args.bitrate <= 100 and 4 <= args.duration <= 120 and args.repeat > 0
            and args.idle_timeout >= 2 and args.max_retries >= 0):
        p.error("invalid bitrate, duration, repeat, idle timeout or retry limit")
    try:
        levels = LEVELS[args.bitrate] if args.scale else list(map(int, args.subscribers.split(",")))
        if not (levels == sorted(set(levels)) and 1 <= levels[0] <= levels[-1] < 4096):
            p.error("use distinct increasing subscriber counts from 1 to 4095")
        if len(levels) > 1 and args.repeat < 3:
            p.error("a sweep requires at least three valid runs per level")
        cpus = placement(topology(os.sched_getaffinity(0)), args.server_cpus,
                         args.publisher_cpu, args.receiver_cpus, levels[0])
    except (OSError, ValueError) as exc:
        p.error(str(exc))
    return args, levels, cpus


def save(path, data):
    path.write_text(json.dumps(data, indent=2, default=str) + "\n")


@contextmanager
def process(cmd, cwd, out, err, cpus=None):
    with out.open("w") as stdout, err.open("w") as stderr:
        child = subprocess.Popen(cmd, cwd=cwd, stdout=stdout, stderr=stderr,
                                 preexec_fn=(lambda: os.sched_setaffinity(0, cpus)) if cpus else None)
        try:
            yield child
        finally:
            if child.poll() is None:
                child.terminate()
                try:
                    child.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait()


def prepare(runtime):
    for name in ("run", "etc", "log", "cert"):
        (runtime / name).mkdir()
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
                    "-subj", "/CN=localhost", "-keyout", "cert/certificate.key",
                    "-out", "cert/certificate.pem"], check=True, cwd=runtime, stderr=subprocess.PIPE)
    config = (ROOT / "etc/relay_example.cfg").read_text()
    key = "maxConnections = 256;"
    if config.count(key) != 1:
        raise ValueError("unexpected Relay configuration template")
    (runtime / "etc/relay.cfg").write_text(config.replace(key, "maxConnections = 4096;"))


def wait_server(server, port, case):
    deadline = time.monotonic() + 10
    while server.poll() is None and time.monotonic() < deadline:
        status = subprocess.check_output(["ss", "-unlmp", "sport", "=", str(port)], text=True)
        if f"pid={server.pid}," in status:
            (case / "socket").write_text(status)
            maps = Path(f"/proc/{server.pid}/maps").read_text()
            if str(LIB.resolve()) not in maps:
                raise RuntimeError("unexpected libQService.so")
            time.sleep(0.25)
            return
        time.sleep(0.05)
    raise RuntimeError(f"relay did not bind UDP port {port}, see {case}")


def measure(args, server, client, case, cpus):
    path = case / "client.out"
    deadline = time.monotonic() + 25
    while server.poll() is None and client.poll() is None and time.monotonic() < deadline:
        lines = path.read_text().splitlines()
        if lines and lines[0].startswith("READY "):
            _, ready, begin, _ = lines[0].split()
            start = int(begin)
            if int(ready) != args.subscribers:
                raise RuntimeError("missing subscribers")
            break
        time.sleep(0.02)
    else:
        raise RuntimeError(f"client did not become ready, see {case}")
    samples = []
    for i in range(args.duration * 4 + 1):
        delay = start + i * 250_000 - now_us()
        if delay > 0:
            time.sleep(delay / 1e6)
        if server.poll() is not None or client.poll() is not None:
            raise RuntimeError(f"unexpected exit, see {case}")
        samples.append(sample(server.pid))
    save(case / "samples.json", samples)
    if client.wait(timeout=8) or server.poll() is not None:
        raise RuntimeError(f"delivery failed, see {case}")
    result = summarize(samples, path.read_text().splitlines(), start, args.duration,
                       args.subscribers, args.bitrate, len(cpus["server"]))
    return result, evaluate(samples, cpus)


def run(args, runtime, case, cpus):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    relay = [SERVER, "--ip", "127.0.0.1", "--port", str(port), "--wsPort", "0", "--relayId", "benchmark"]
    load = [CLIENT, *map(str, (port, args.subscribers, args.bitrate, args.duration,
                               cpus["publisher"], *cpus["receivers"]))]
    with process(relay, runtime / "run", case / "relay.out", case / "relay.err", cpus["server"]) as server:
        wait_server(server, port, case)
        with process(load, runtime / "run", case / "client.out", case / "client.err") as client:
            result, quality = measure(args, server, client, case, cpus)
    if server.returncode:
        raise RuntimeError(f"relay exited with {server.returncode}, see {case}")
    save(case / "result.json", result)
    save(case / "quality.json", quality)
    return result, quality


def benchmark_level(args, runtime, directory, cpus):
    runs = []
    rejected = 0
    target = args.repeat
    while len(runs) < target:
        case = directory / f"run-{len(runs) + rejected + 1}"
        case.mkdir()
        wait_idle(cpus, args.idle_timeout, case / "waiting.jsonl")
        result, quality = run(args, runtime, case, cpus)
        # A delivery failure must never be retried as environmental noise.
        if (result["p99_ms"] > 20 or result["last_us"] > args.duration * 1e6 / .99
                or abs(result["goodput_mbps"] - args.bitrate * args.subscribers) >= 1):
            raise RuntimeError(f"delivery outside benchmark limits, see {case}")
        if quality["rejected_by"]:
            rejected += 1
            print(f"Rejected {case.name} by {quality['rejected_by']}, see {case / 'quality.json'}",
                  flush=True)
            if rejected > args.max_retries:
                raise RuntimeError(f"environment retry limit exceeded, see {case}")
            continue
        runs.append(result)
        print(f"Accepted {case.name} ({len(runs)}/{target}) {json.dumps(result)}", flush=True)
        if len(runs) == args.repeat:
            initial_cv, alerts = variation(runs)
            if alerts:
                target += 2
                print(f"High variation {initial_cv}, adding two runs", flush=True)
    cv, alerts = variation(runs)
    status = "unstable" if alerts else ("stable" if cv else "unchecked")
    summary = {k: statistics.median(r[k] for r in runs) for k in METRICS}
    summary.update(bitrate=args.bitrate, subscribers=args.subscribers, accepted=len(runs),
                   rejected=rejected, status=status, cpu_cv_pct=cv.get("cpu_pct"),
                   p99_cv_pct=cv.get("p99_ms"), initial_cv_pct=initial_cv, alerts=alerts)
    save(directory / "summary.json", summary)
    return summary


def sweep(args, levels, cpus):
    root = args.output
    if root is None:
        parent = ROOT / "build_test_result/benchmark"
        parent.mkdir(parents=True, exist_ok=True)
        root = Path(tempfile.mkdtemp(dir=parent))
    output = root.resolve() / f"{args.bitrate}M"
    output.mkdir(parents=True)
    print(f"Results: {output}\nCPUs: {cpus}", flush=True)
    for key in ("LD_PRELOAD", "LD_LIBRARY_PATH"):
        os.environ.pop(key, None)
    hashes = {file.name: hashlib.sha256(file.read_bytes()).hexdigest() for file in (SERVER, LIB, CLIENT)}
    save(output / "settings.json", dict(options=vars(args), levels=levels, cpus=cpus, sha256=hashes))
    summaries = []
    with tempfile.TemporaryDirectory(prefix="xrelay-benchmark-") as tmp:
        runtime = Path(tmp)
        prepare(runtime)
        for count in levels:
            level = argparse.Namespace(**vars(args))
            level.subscribers = count
            directory = output / f"n-{count}"
            directory.mkdir()
            print(f"{args.bitrate} Mbps x {count}", flush=True)
            try:
                summary = benchmark_level(level, runtime, directory, cpus)
            except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
                save(directory / "error.json", dict(error=str(exc)))
                raise
            summaries.append(summary)
            print(f"Level: {json.dumps(summary)}", flush=True)
            with (output / "summary.csv").open("w", newline="") as f:
                writer = csv.DictWriter(f, fieldnames=[k for k in summary if k not in ("alerts", "initial_cv_pct")],
                                        extrasaction="ignore")
                writer.writeheader()
                writer.writerows(summaries)
    save(output / "summary.json", summaries)
    if any(row["alerts"] for row in summaries):
        raise SystemExit("Sweep completed with high variation, see summary.csv")


def main():
    args, levels, cpus = options()
    # Parallel sweeps can both pass preflight and then contaminate each other.
    with SERVER.open("rb") as binary:
        try:
            fcntl.flock(binary, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise SystemExit("another benchmark is using this relay build")
        sweep(args, levels, cpus)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    main()
