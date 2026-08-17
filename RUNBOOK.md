# Build, Run, Benchmark, And Profile

Run all commands from the repository root.

## Prerequisites

Required:

```text
CMake 3.16+
GCC or Clang with C++20 support
POSIX threads
Linux perf (optional)
```

Typical Ubuntu/WSL packages:

```sh
sudo apt update
sudo apt install build-essential cmake nlohmann-json3-dev linux-tools-common linux-tools-generic
```

The build uses the packaged nlohmann JSON header and does not download
dependencies during CMake configuration.

## Build

Use a Release build for performance comparisons:

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
```

Produced executables:

```text
build/pubsub_server
build/pubsub_epoll_server
build/pubsub_client
build/pubsub_benchmark
```

Do not compare Debug and Release results.

## Run The Primary Server

Terminal 1:

```sh
./build/pubsub_server 8080
```

The port defaults to `8080` when omitted.

## Use Interactive Clients

Terminal 2:

```sh
./build/pubsub_client alice
```

Terminal 3:

```sh
./build/pubsub_client bob
```

Client commands:

```text
sub prices orders
unsub orders
pub prices {"symbol":"AAPL","price":219.40}
quit
```

The interactive client sends JSON commands and displays JSON or binary
deliveries.

## Run The Epoll Experiment

Stop the primary server before binding the same port, then run:

```sh
./build/pubsub_epoll_server 8080
```

Use the same client and benchmark commands. Do not run both servers on port
`8080` simultaneously.

## Benchmark Scenarios

Start one server in terminal 1 and run these from terminal 2.

### Unloaded Latency

```sh
./build/pubsub_benchmark \
  --scenario latency \
  --data-plane binary \
  --messages 10000 \
  --warmup 1000 \
  --payload-size 64
```

### Pipelined Throughput

```sh
./build/pubsub_benchmark \
  --scenario throughput \
  --data-plane binary \
  --messages 1000000 \
  --payload-size 64
```

### Concurrent Closed-Loop Latency

```sh
./build/pubsub_benchmark \
  --scenario concurrent \
  --data-plane binary \
  --concurrent-pairs 16 \
  --messages 10000 \
  --warmup 1000 \
  --payload-size 64
```

### Compare JSON And Binary

Keep the server and workload identical:

```sh
./build/pubsub_benchmark \
  --scenario throughput \
  --data-plane json \
  --messages 1000000 \
  --payload-size 64

./build/pubsub_benchmark \
  --scenario throughput \
  --data-plane binary \
  --messages 1000000 \
  --payload-size 64
```

### Scaling Matrix

```sh
for pairs in 1 2 4 8 16 32; do
  ./build/pubsub_benchmark \
    --scenario concurrent \
    --data-plane binary \
    --concurrent-pairs "$pairs" \
    --messages 10000 \
    --warmup 1000 \
    --payload-size 64
done
```

Repeat important measurements five times:

```sh
for run in 1 2 3 4 5; do
  ./build/pubsub_benchmark \
    --scenario concurrent \
    --data-plane binary \
    --concurrent-pairs 16 \
    --messages 10000 \
    --warmup 1000 \
    --payload-size 64
done
```

Report the median for throughput, p50, p90, p99, and p99.9. Keep maximum
latency visible, but do not use it as the only tail statistic.

## CPU Pinning

The measured machine exposes logical CPUs `0-7`. Pin the server to `0-3`:

```sh
taskset -c 0-3 ./build/pubsub_server 8080
```

Run the benchmark on `4-7`:

```sh
taskset -c 4-7 ./build/pubsub_benchmark \
  --scenario concurrent \
  --data-plane binary \
  --concurrent-pairs 16 \
  --messages 10000 \
  --warmup 1000 \
  --payload-size 64
```

Adjust ranges for the target machine. Use `lscpu -e` to inspect topology; two
logical CPUs may be sibling threads on one physical core.

## Profile With Perf

Use a long workload so sampling overlaps active broker work.

Terminal 1:

```sh
./build/pubsub_server 8080
```

Terminal 2:

```sh
perf record \
  -e cycles:u \
  -F 500 \
  -g \
  -p "$(pidof pubsub_server)" \
  -- sleep 30
```

Immediately start a long workload in terminal 3:

```sh
./build/pubsub_benchmark \
  --scenario throughput \
  --data-plane binary \
  --messages 10000000 \
  --payload-size 64
```

Inspect the hottest symbols:

```sh
perf report --stdio --percent-limit 1 | head -80
```

Collect hardware counters during another long run:

```sh
perf stat \
  -e cycles,instructions,branches,branch-misses,cache-references,cache-misses \
  -p "$(pidof pubsub_server)" \
  -- sleep 30
```

If `perf` reports a permissions error, use `sudo` or inspect the host's
`kernel.perf_event_paranoid` policy. A warning that 999 Hz was reduced to 500
Hz is not a failed profile; this runbook requests 500 Hz directly.

## Measurement Checklist

Keep these constant across comparisons:

- machine and operating environment;
- server architecture;
- compiler and Release flags;
- payload size and data-plane format;
- publisher/subscriber count;
- warmup and measured message counts;
- CPU affinity and background load;
- acknowledgement semantics.

Do not compare publishes per second with fan-out deliveries per second. The
current benchmark uses one subscriber per publisher, so those counts are equal.

## Troubleshooting

### Address Already In Use

Stop the existing server with `Ctrl+C`, or select another port:

```sh
./build/pubsub_server 18080
./build/pubsub_benchmark --port 18080 --scenario latency
```

### Benchmark Cannot Connect

Confirm that the server is running and that benchmark `--port` matches it.

### Benchmark Appears Slow

Rebuild both binaries and restart the running server. The original split-write
baseline took approximately 44 ms per message; the current implementation
should not.

### No Useful Perf Samples

The workload probably completed before the sample window. Increase
`--messages`, start `perf` first, and launch the benchmark immediately.
