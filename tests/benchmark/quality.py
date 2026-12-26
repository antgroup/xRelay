# SPDX-License-Identifier: MIT
"""CPU placement and quality checks for Linux loopback benchmarks."""

import json
from pathlib import Path
import statistics
import time

from metrics import cpu_ticks


CV_LIMITS = {"cpu_pct": 5, "p99_ms": 15}


def parse_ids(text):
    ids = []
    for part in text.strip().split(","):
        start, sep, end = part.partition("-")
        lo, hi = int(start), int(end if sep else start)
        if not 0 <= lo <= hi or hi - lo > 65535:
            raise ValueError("invalid CPU range")
        ids.extend(range(lo, hi + 1))
    if len(ids) != len(set(ids)):
        raise ValueError("duplicate CPU IDs")
    return ids


def topology(allowed):
    root = Path("/sys/devices/system/cpu")
    return {cpu: set(parse_ids((root / f"cpu{cpu}/topology/thread_siblings_list").read_text()))
            for cpu in allowed}


def placement(groups, server, publisher, receivers, subscribers):
    """Use at most one logical CPU per physical core, including client threads."""
    server = server or []
    receivers = receivers or []
    used = set()
    for cpu in server + receivers + ([] if publisher is None else [publisher]):
        if cpu not in groups or cpu in used:
            raise ValueError(f"CPU {cpu} unavailable or shares a physical core with another worker")
        used.update(groups[cpu])
    free = []
    for cpu in sorted(groups):
        if cpu not in used:
            free.append(cpu)
            used.update(groups[cpu])
    if publisher is None and free:
        publisher = free.pop(0)
    if not server:
        count = min(4, len(free) if receivers else max(0, len(free) - 1))
        server, free = free[:count], free[count:]
    if not receivers:
        receivers = free[:min(8, subscribers)]
    if not server or publisher is None or not receivers:
        raise ValueError("need separate physical cores for relay, publisher and receiver")
    if len(receivers) > subscribers:
        raise ValueError("more receiver CPUs than subscribers at the smallest level")
    test = server + [publisher] + receivers
    siblings = set().union(*(groups[cpu] for cpu in test)) - set(test)
    return dict(server=server, publisher=publisher, receivers=receivers, test=test,
                siblings=sorted(siblings))


def load(before, after, cpus):
    if before.keys() != after.keys() or not set(cpus["test"] + cpus["siblings"]) <= after.keys():
        raise ValueError("online CPU set changed or missing counters for selected CPUs or siblings")
    busy = {}
    for cpu, row in after.items():
        ticks = sum(row) - sum(before[cpu])
        idle = row[3] - before[cpu][3]
        if ticks <= 0 or not 0 <= idle <= ticks:
            raise ValueError(f"invalid CPU counters for CPU {cpu}")
        busy[cpu] = 100 * (ticks - idle) / ticks
    other = busy.keys() - set(cpus["test"])
    test = max(cpus["test"], key=busy.get)
    smt = max(cpus["siblings"], key=busy.get, default=None)
    return dict(idle=100 - statistics.mean(busy.values()),
                test=busy[test], test_cpu=test, smt=busy.get(smt, 0), smt_cpu=smt,
                other=sum(busy[c] for c in other) / 100)


def wait_idle(cpus, timeout, log):
    before = cpu_ticks()
    streak = 0
    deadline = time.monotonic() + timeout
    with log.open("w") as out:
        while time.monotonic() < deadline:
            time.sleep(1)
            after = cpu_ticks()
            v = load(before, after, cpus)
            quiet = v["idle"] >= 98 and v["test"] < 15 and v["smt"] < 10
            streak = streak + 1 if quiet else 0
            print(json.dumps(dict(v, at=time.time(), streak=streak)), file=out, flush=True)
            if streak == 2:
                return
            before = after
    raise TimeoutError(f"host did not become idle within {timeout}s, see {log}")


def evaluate(samples, cpus):
    # Four 250 ms intervals per rolling window. Include warmup and cooldown.
    cores = [s["cores"] for s in samples]
    windows = [load(a, b, cpus) for a, b in zip(cores, cores[4:])]
    whole = load(cores[0], cores[-1], cpus)
    values = dict(idle=min(w["idle"] for w in windows), other=max(w["other"] for w in windows),
                  smt_mean=whole["smt"], smt_mean_cpu=whole["smt_cpu"], other_mean=whole["other"])
    for key in ("test", "smt"):
        peak = max(windows, key=lambda w: w[key])
        values[key] = peak[key]
        values[key + "_cpu"] = peak[key + "_cpu"]
    checks = dict(idle=values["idle"] >= 88, test=values["test"] < 60,
                  smt=values["smt"] < 15, smt_mean=values["smt_mean"] < 5,
                  other=values["other"] <= 1, other_mean=values["other_mean"] <= .5)
    return dict(values, rejected_by=[k for k, ok in checks.items() if not ok])


def variation(runs):
    cv = {}
    if len(runs) > 1:
        for key in CV_LIMITS:
            data = [r[key] for r in runs]
            mean = statistics.mean(data)
            cv[key] = 100 * statistics.stdev(data) / mean if mean else 0
    return cv, [k for k in cv if cv[k] > CV_LIMITS[k]]
