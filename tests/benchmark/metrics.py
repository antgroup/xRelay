# SPDX-License-Identifier: MIT
"""Linux relay samples and per-run metrics for the loopback benchmark."""

from pathlib import Path
import statistics
import time


def now_us():
    return time.monotonic_ns() // 1000


def sample(pid):
    proc = Path("/proc") / str(pid)
    stamp = now_us()
    threads = {task.name: int((task / "schedstat").read_text().split()[0])
               for task in (proc / "task").iterdir()}
    rss = next(line for line in (proc / "smaps_rollup").read_text().splitlines()
               if line.startswith("Rss:"))
    return dict(t=stamp, relay=threads, rss_kib=int(rss.split()[1]), cores=cpu_ticks())


def cpu_ticks():
    # Preserve Linux CPU IDs even if some processors are offline.
    return {int(row[0][3:]): list(map(int, row[1:9]))
            for row in map(str.split, Path("/proc/stat").read_text().splitlines())
            if row and row[0].startswith("cpu") and row[0][3:].isdigit()}


def summarize(samples, lines, start, duration, subscribers, bitrate, cpu_count):
    """Exclude the first and last seconds from resource and goodput samples."""
    result = [line.split()[1:] for line in lines if line.startswith("RESULT ")]
    if len(result) != 1:
        raise ValueError("missing or duplicate client result")
    stats = {k: int(v) for k, v in (pair.split("=") for pair in result[0])}
    seconds = {}
    for line in lines:
        if line.startswith("SEC "):
            index, size = map(int, line.split()[1:3])
            if index != len(seconds) or size < 0:
                raise ValueError("invalid per-second payload")
            seconds[index] = size
    if len(seconds) < duration:
        raise ValueError("missing per-second payload")
    if not (stats["ok"] == 1 and stats["ready"] == stats["complete"] == subscribers
            and stats["frames"] == subscribers * duration * 100
            and stats["bytes"] == subscribers * duration * bitrate * 125000
            and sum(seconds.values()) == stats["bytes"]):
        raise ValueError("incomplete media delivery")

    begin = start + 1_000_000
    end = start + (duration - 1) * 1_000_000
    first, last = [min(samples, key=lambda s: abs(s["t"] - point)) for point in (begin, end)]
    if (abs(first["t"] - begin) > 125_000 or abs(last["t"] - end) > 125_000
            or any(b["t"] - a["t"] > 500_000 for a, b in zip(samples, samples[1:]))):
        raise ValueError("incomplete sampling window")
    if first["relay"].keys() != last["relay"].keys():
        raise ValueError("relay thread set changed during measurement")
    elapsed_ns = (last["t"] - first["t"]) * 1000
    cpu_ns = sum(last["relay"].values()) - sum(first["relay"].values())
    if cpu_ns <= 0:
        raise ValueError("no thread CPU accounting in /proc/PID/task/TID/schedstat")
    rss = statistics.median(s["rss_kib"] for s in samples if begin - 20_000 <= s["t"] <= end + 20_000)
    payload = sum(seconds[i] for i in range(1, duration - 1))
    return dict(cpu_pct=100 * cpu_ns / elapsed_ns / cpu_count, rss_mib=rss / 1024,
                p99_ms=stats["p99"] / 1000, goodput_mbps=payload * 8 / 1e6 / (duration - 2),
                frames=stats["frames"], payload_bytes=stats["bytes"], last_us=stats["last_us"])
