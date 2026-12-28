# Native QUIC forwarding performance

English | [简体中文](Performance.zh-CN.md)

How does a single xRelay process handle more subscribers to the same three tracks?
This benchmark sends synthetic audio, video and data from one publisher over
MoQT draft-22 on Linux loopback.

On this host, **512 subscribers at 4 Mbps** received **2.048 Gbps** in aggregate with **3.382 ms** video P99. With **256 subscribers at 16 Mbps**, aggregate goodput reached **4.096 Gbps** with **4.066 ms** video P99.

The subscriber counts below are the points we tested. The runs lasted eight
seconds each, with no external network hop. They do not establish a connection
limit, sustained capacity or Internet latency.

## Results

Each row gives the median of the accepted runs for that workload. **Runs**
shows accepted attempts out of all measured attempts. **CPU** uses a budget
of four logical CPUs, so 25% means one fully busy logical CPU across all
relay threads. **Goodput** counts payload bytes delivered to all subscribers.

The runner retained 52 of 82 attempts and excluded 30 for environmental interference. CV shows the coefficient of variation across accepted runs for CPU and video P99, respectively. A dagger (†) marks levels that still exceeded the variation limits after five accepted runs. Treat these as observations only.

### 4 Mbps per subscriber

| Subscribers | Goodput (Mbps) | CPU | RSS (MiB) | Video P99 (ms) | Runs | CV (CPU / P99) |
|:---:|:---:|:---:|:---:|:---:|:---:|:---:|
| 8 † | 32 | 0.66% | 17.93 | 0.147 | 5/10 | 5.60% / 6.00% |
| 32 | 128 | 1.84% | 22.32 | 0.330 | 3/5 | 1.81% / 0.76% |
| 64 | 256 | 3.38% | 28.00 | 0.561 | 3/6 | 0.85% / 5.44% |
| 128 | 512 | 6.10% | 39.20 | 0.942 | 3/8 | 2.46% / 9.28% |
| 192 | 768 | 9.23% | 50.02 | 1.450 | 3/4 | 1.58% / 6.81% |
| 256 | 1,024 | 11.94% | 61.84 | 1.845 | 3/5 | 0.71% / 4.88% |
| 384 | 1,536 | 18.06% | 87.25 | 2.556 | 3/5 | 0.74% / 2.35% |
| 512 | 2,048 | 24.45% | 113.27 | 3.382 | 3/5 | 0.05% / 1.48% |

### 16 Mbps per subscriber

| Subscribers | Goodput (Mbps) | CPU | RSS (MiB) | Video P99 (ms) | Runs | CV (CPU / P99) |
|:---:|:---:|:---:|:---:|:---:|:---:|:---:|
| 8 † | 128 | 1.38% | 18.22 | 1.220 | 5/8 | 13.66% / 52.70% |
| 16 | 256 | 2.52% | 19.82 | 1.357 | 3/4 | 4.09% / 1.38% |
| 32 | 512 | 4.54% | 23.21 | 1.645 | 3/3 | 2.96% / 5.05% |
| 64 | 1,024 | 8.12% | 29.51 | 1.993 | 3/3 | 2.16% / 3.84% |
| 80 | 1,280 | 9.46% | 32.84 | 2.112 | 3/5 | 1.80% / 3.39% |
| 128 | 2,048 | 13.76% | 42.98 | 2.599 | 3/4 | 0.91% / 2.67% |
| 192 | 3,072 | 19.46% | 58.06 | 3.321 | 3/4 | 0.72% / 6.23% |
| 256 | 4,096 | 25.11% | 73.29 | 4.066 | 3/3 | 0.96% / 3.12% |

Only the eight-subscriber level exceeded the variation limits at both rates.
At 4 Mbps the CPU CV was 5.60%. At 16 Mbps both CPU and video P99 exceeded
the limits. Video P99 ranged from 0.268 to 1.286 ms over five accepted runs.
For comparisons, use levels marked `stable` in both builds.

## Comparing equal aggregate rates

At 2,048 Mbps in aggregate, 512 subscribers at 4 Mbps used 24.45% relay CPU and 113.27 MiB RSS. With 128 subscribers at 16 Mbps, the relay used 13.76% CPU and 42.98 MiB RSS.

Both cases deliver the same number of payload bytes per second. The first
maintains four times as many downstream connections and delivers 153,600
objects per second versus 38,400. For resource estimates, consider subscriber
count alongside bitrate.

![Relay CPU, RSS and video P99 at matched aggregate rates](benchmarks/goodput.png)

Each step on the horizontal axis doubles the aggregate payload rate (Mbps).
The legend gives the rate per subscriber. Hollow markers indicate high variation.

## What the benchmark measures

```text
1 publisher  ── native QUIC ──►  xRelay  ── N native QUIC connections ──►  N subscribers
```

Each subscriber receives every object on all three tracks. Every 10 ms the
publisher writes an 80-byte audio object, a video object and a 256-byte data
object, in that order. Video carries 4,664 bytes at 4 Mbps or 19,664 bytes
at 16 Mbps. Both workloads produce **300 objects per second per subscriber**.
The rates include all three tracks and exclude protocol overhead.

The [client](../tests/benchmark/BenchmarkClient.cpp) starts timing after all
subscriptions and forwarding updates are ready. It verifies object sequence,
length, payload and stream completion. For example, 192 subscribers at 4 Mbps
must receive 153,600 video objects and 768,000,000 bytes across all tracks
in eight seconds.

| Metric | Measurement |
|---|---|
| Relay CPU | Sum of per-thread scheduled time from Linux `schedstat`, divided by elapsed time and four logical CPUs. Excludes the load generator. |
| Relay RSS | Median resident memory of the relay process from `smaps_rollup`, in MiB. |
| Video P99 | Nearest-rank 99th percentile across all subscribers’ video objects in one run. Starts just before the publisher writes to QUIC and ends at the receive callback containing the last byte. Includes both clients, the relay and local scheduling. |
| Goodput | Sum of application payload bytes received, converted to decimal Mbps. Payload is counted once even if retransmitted. Protocol headers are excluded. |

CPU, RSS and goodput cover the middle six seconds. The runner samples the
relay every 250 ms. Video P99 covers all eight seconds. The table reports
the median of per-run P99 values. No codecs, rendering, WAN, WebTransport
or WebSocket traffic participate in this test.

## Test environment

| Component | Configuration |
|---|---|
| Test date | 2026-12-25 |
| Server source | xRelay `ab3b37d5f07d459c98504a8466a7685b90ad6bc1`, xquic `5d440dde4123dd68c3add34dfd1f0924d8764d78` |
| Load generator | [Benchmark client and runner](../tests/benchmark/) and [shared client](../tests/common/) from the tree containing this report |
| Host | AMD Ryzen 9 9950X, 16 physical cores, 32 logical CPUs, SMT enabled, one NUMA node, 60.48 GiB visible RAM |
| Runtime | Ubuntu 20.04.6 container on Linux 6.8.0-136-generic, x86-64, no cgroup CPU quota |
| Build | GCC 9.4.0, CMake 3.31.6, Release (`-O3 -DNDEBUG`), ASan off, Python 3.8.10 |
| Transport | 4 QUIC workers. Linux reported 416 KiB each for the UDP socket receive and send buffers (`ss -m`). |
| Placement | Relay CPUs 3, 5, 6, 7. Publisher CPU 0. Receivers on CPUs 8–15. Each uses a distinct physical core. |

The runner starts a fresh relay per attempt, using a temporary certificate
and a copy of the [example configuration](../etc/relay_example.cfg) with
`maxConnections = 4096`. It selects a free UDP port on `127.0.0.1` and
disables WebSocket. The publisher and eight receiver threads run in a
separate client process on the same host.

## Reproduce the measurements

The runner needs Python 3.8+, OpenSSL, iproute2 and read access to Linux
process statistics and CPU topology. Follow the [Linux build guide](Build.md) for dependencies. Use a checkout
that includes [the benchmark](../tests/benchmark/README.md). From the
repository root, build the relay and the benchmark client.

```bash
BUILD_MODE=release ENABLE_ASAN=OFF JOBS=8 RELAY_JOBS=6 ./build.sh
cmake -S tests/benchmark -B build/tests/benchmark -DCMAKE_BUILD_TYPE=Release -DENABLE_ASAN=OFF
cmake --build build/tests/benchmark --parallel 4
python3 -B -m unittest discover -s tests/benchmark
```

Run the sweeps **one at a time**. These CPU IDs match the test host.
On a different machine, remove the three CPU placement options to let the
runner select distinct physical cores, or choose IDs using
`lscpu -e=CPU,CORE,SOCKET`. CPU percentages are comparable only with the
same server CPU budget.

```bash
python3 -B tests/benchmark/run.py --bitrate 4 --scale --duration 8 --repeat 3 \
  --server-cpus 3,5,6,7 --publisher-cpu 0 --receiver-cpus 8-15 \
  --max-retries 20 --idle-timeout 600 --output build_test_result/forwarding
```

```bash
python3 -B tests/benchmark/run.py --bitrate 16 --scale --duration 8 --repeat 3 \
  --server-cpus 3,5,6,7 --publisher-cpu 0 --receiver-cpus 8-15 \
  --max-retries 20 --idle-timeout 600 --output build_test_result/forwarding
```

The `4M/` and `16M/` directories each contain `summary.csv` and `summary.json`. Choose a fresh directory for the next experiment. To test one
point, replace `--scale` with `--subscribers 192`.

### When to use a result

- Before each attempt, the runner waits for two consecutive seconds with
  at least 98% host idle time, less than 15% load on each test CPU and less
  than 10% on its SMT siblings.
- During the run, rolling one-second windows check host idle time (at least
  88%), test CPU load (below 60%), sibling load (below 15%) and other CPU
  load. The [runner guide](../tests/benchmark/README.md#placement-and-interference)
  lists all thresholds. Rejected attempts remain in the output.
- The sweep stops on failed delivery checks, missing samples, video P99
  above 20 ms, a last arrival later than the send duration divided by 0.99,
  or a goodput deviation of at least 1 Mbps from the target.
- Each level starts with three accepted runs. If the sample coefficient of
  variation (CV) exceeds 5% for CPU or 15% for P99, the runner adds two runs
  and recomputes both CVs across all five. A persistent breach marks the
  level `unstable`. The remaining levels still run, and the command exits
  nonzero after writing the report. Inspect the status before comparing builds.

[Download the per-attempt measurements](benchmarks/native-quic.csv).
Filter by bitrate and subscriber count, then select `accepted=1` to reproduce
the medians. The CSV retains excluded attempts and their reasons.
