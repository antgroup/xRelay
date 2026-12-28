# Native QUIC forwarding benchmark

This Linux loopback benchmark runs one publisher and N subscribers against a
private Release relay. It uses the shared MoQT draft-22 test client and public
xquic APIs. See the [build guide](../../docs/Build.md) for prerequisites.
The runner needs Python 3.8+, OpenSSL, iproute2, readable Linux process
statistics and CPU topology in sysfs. Use at least three physical cores.
Check container CPU quotas and run on a quiet host.

## Build and run

From the repository root:

```sh
BUILD_MODE=release ENABLE_ASAN=OFF JOBS=8 ./build.sh
cmake -S tests/benchmark -B build/tests/benchmark -DCMAKE_BUILD_TYPE=Release -DENABLE_ASAN=OFF
cmake --build build/tests/benchmark --parallel 4
python3 -B -m unittest discover -s tests/benchmark
```

For a quick delivery check without a variation estimate:

```sh
python3 -B tests/benchmark/run.py --bitrate 4 --subscribers 2 --duration 4 --repeat 1
```

Run the two sweeps separately, one at a time. Choose a fresh report directory
for each experiment. Both rates can use the same parent directory.

```sh
python3 -B tests/benchmark/run.py --bitrate 4 --scale --output build_test_result/series
python3 -B tests/benchmark/run.py --bitrate 16 --scale --output build_test_result/series
```

| Mbps per subscriber | Subscriber counts | Report |
| --- | --- | --- |
| 4 | 8, 32, 64, 128, 192, 256, 384, 512 | `4M/summary.csv` |
| 16 | 8, 16, 32, 64, 80, 128, 192, 256 | `16M/summary.csv` |

Use `--subscribers 192` for a single level or `--subscribers 8,80,256`
for a custom sweep in place of `--scale`. Counts must increase. The default
duration is 8 seconds per attempt. Each attempt starts a fresh relay bound
to 127.0.0.1 on a free UDP port with WebSocket disabled. The runner creates
a temporary certificate and copies the sample configuration with a 4096
connection limit. A second sweep using the same relay binary cannot run
concurrently.

## Placement and interference

The runner reads the affinity mask and Linux `thread_siblings_list`.
It assigns one logical CPU per physical core, reserving one for the
publisher, up to four for the relay and up to eight for receiver workers.
The placement stays fixed across levels. Each worker handles multiple
subscriptions using poll. Optional explicit placement on a suitable host:

```text
--server-cpus 3,5-7 --publisher-cpu 0 --receiver-cpus 8-15
```

Choose disjoint physical cores. The receiver count must fit the smallest
subscriber count. Pinning threads does not reserve those CPUs for exclusive use.
On systems without visible SMT siblings, the sibling list is empty.

The runner computes busy percentages from the first eight CPU counters in
`/proc/stat`, counting only the idle field as idle. Host idle is the mean
idle percentage across online logical CPUs. Test CPUs include the publisher,
receivers and relay. Other load is the sum of busy fractions on all remaining
logical CPUs, including siblings, in units of one fully busy logical CPU.

| Check | Before each attempt, two consecutive seconds | During the run, rolling 1 s windows | Whole run |
| --- | --- | --- | --- |
| Host idle | ≥ 98% | ≥ 88% | |
| Busiest test CPU | < 15% | < 60% | |
| Busiest sibling of a test CPU | < 10% | < 15% | < 5% |
| Other load | | ≤ 1.0 | ≤ 0.5 |

A busy host can delay startup for up to `--idle-timeout` seconds (default
120 per attempt). A failed in-run check excludes the attempt and triggers
a replacement, up to `--max-retries` per level (default 10). These checks
include the benchmark's own load. A small host can exceed the limits even
when no other jobs are active. Inspect the rejection reason before comparing
results. The runner never suspends other processes.

## Measurements and validity

Once subscriptions and forwarding updates are ready, the publisher sends
audio (80 bytes), video (remaining bytes) and data (256 bytes) every 10 ms.
The specified Mbps includes all three tracks. Each receiver checks every
object's sequence, length and payload and requires FIN on every track.

- `cpu_pct` is the relay's scheduled CPU time divided by elapsed time and
  the number of server CPUs. One busy core out of four means 25%.
- `rss_mib` is the median relay RSS from 250 ms samples.
- `goodput_mbps` counts received application bytes across all subscribers.
  These three metrics exclude the first and last seconds of the send window.
- `p99_ms` is the nearest-rank P99 over all subscriber video frames in a run,
  from immediately before the publisher writes the object to the receive
  callback containing its last byte. This includes both clients and the relay.

Invalid delivery or missing samples stop the test. The sweep also stops if
P99 exceeds 20 ms, the last arrival takes longer than duration / 0.99, or
steady-state goodput differs from offered load by at least 1 Mbps. These
are workload limits and cannot be retried as environmental interference.

Each level reports metric medians from `--repeat` valid rounds (default 3,
minimum 3 for sweeps). The coefficient of variation (CV) is the sample
standard deviation divided by the mean, expressed as a percentage. If CPU
CV exceeds 5% or P99 CV exceeds 15%, the runner adds two rounds once and
recalculates over **all** valid rounds. A level still over either limit is
marked `unstable`. The sweep continues but exits nonzero after writing the
reports. A single run is marked `unchecked`.

Without `--output`, results go into a new directory under
`build_test_result/benchmark/`. Existing rate directories are never overwritten.
Each rate directory contains:

- `settings.json` with CPU placement, requested counts and binary hashes.
- `summary.csv` updated after each finished level and `summary.json` after
  all levels finish. Check the status before using a row as a baseline.
- `n-*/summary.json` with initial and final variation, or `error.json` if
  a level failed. Each `run-*/` retains its preflight log, process output,
  socket details and available samples. Completed attempts also include
  `result.json` and `quality.json`, including any rejection reasons.
