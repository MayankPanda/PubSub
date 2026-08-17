# Low-Latency TCP Pub/Sub Broker

A C++20 publish/subscribe broker built as a profiling-driven systems project.
The repository retains two server architectures and two data-plane formats so
the performance claims can be reproduced instead of inferred from isolated
microbenchmarks.

The primary server uses blocking client threads, compact binary publish frames,
allocation-aware routing, and 64 independently locked topic shards. A separate
single-threaded `epoll` server records the throughput/latency tradeoff of an
event-driven design.

> Results below were measured over WSL2 loopback on an Intel Core i5-10300H
> (4 physical cores, 8 logical CPUs), with Release builds and 64-byte payloads.
> They are development results, not bare-metal production claims.

## Results At A Glance

| Optimization | Workload | Before | After | Result |
|---|---|---:|---:|---:|
| Single vectored frame write | Unloaded p50 | 44,265.9 us | 79.5 us | 557x faster |
| Single vectored frame write | Unloaded p99 | 45,114.7 us | 155.6 us | 290x faster |
| Binary publish data plane | Pipelined throughput | 87,368 msg/s | 140,525 msg/s | +60.8% |
| Allocation-aware routing | 16-pair throughput | 154,147 msg/s | 174,107 msg/s median | +13.0% |
| Allocation-aware routing | 16-pair p99 | 329.5 us | 206.7 us median | -37.3% |
| 64-way sharded routing | 16-pair throughput | 174,107 msg/s | 199,301 msg/s median | +14.5% |
| 64-way sharded routing | 16-pair p99 | 206.7 us | 177.9 us median | -13.9% |
| Single-reactor `epoll` experiment | Pipelined throughput | 209,375 msg/s | 322,025 msg/s | +53.8% |

The sharded server's p99.9 increased from `856.3 us` to `1,216.7 us` in the
16-pair median results. The higher extreme tail is reported explicitly rather
than hidden behind the improved throughput and p99.

## Architecture

### Primary Low-Latency Server

`pubsub_server` uses one blocking thread per connection. This deliberately
simple design performed best for the tested closed-loop latency workload.

```text
publisher socket
      |
length-prefixed binary frame
      |
hash(topic) -> one of 64 routing shards
      |
direct weak references to subscribed clients
      |
binary delivery frame -> subscriber socket
```

Each shard owns a separate mutex and topic map. Unrelated topics route
concurrently, while weak references prevent subscriptions from extending a
disconnected client's lifetime.

### Epoll Experiment

`pubsub_epoll_server` uses one nonblocking event loop for every connection.
Each client has an incremental input buffer and a queued partial-write buffer.
It is intentionally a single reactor, not a multi-reactor worker pool.

| 16-pair binary workload | Sharded threaded server | Single-reactor epoll |
|---|---:|---:|
| Throughput | 199,301 msg/s median | 35,296 msg/s |
| p99 latency | 177.9 us median | 879.0 us |

The event loop improved pipelined throughput but serialized closed-loop
request/response chains. The threaded server therefore remains the primary
low-latency implementation. The epoll server is retained as a measured
architecture experiment and an example of rejecting a change when it misses
the target workload.

## Protocol

Every TCP frame begins with a four-byte network-order length. The high bit is
the binary-frame flag; the remaining 31 bits contain the body length. Frames
are limited to 1 MiB.

JSON is retained for low-frequency control operations:

```json
{"type":"CONNECT","client_id":"alice"}
{"type":"SUBSCRIBE","topics":["prices","orders"]}
{"type":"UNSUBSCRIBE","topics":["orders"]}
{"type":"DISCONNECT"}
```

The publish hot path supports JSON and a compact binary format. Multi-byte
fields use network byte order.

```text
PUBLISH      [type:u8][topic_size:u16][topic][opaque payload]
MESSAGE      [type:u8][topic_size:u16][sender_size:u16][topic][sender][opaque payload]
PUBLISH_ACK  [type:u8]
```

Both paths remain available in the same executable for direct
`--data-plane json` versus `--data-plane binary` comparisons.

## Optimization Progression

### 0. Measured Baseline

The initial broker used JSON for every operation, one global routing mutex, and
two `send` calls per frame: one for the length and one for the body. It measured
roughly 44 ms p50 publish-to-delivery latency.

### 1. Submit Each Frame In One System Call

The length and body were submitted together with `sendmsg`, removing a
Nagle/delayed-ACK interaction caused by the split writes.

```text
p50: 44,265.9 us -> 79.5 us   (557x faster)
p99: 45,114.7 us -> 155.6 us  (290x faster)
```

This was a transport-framing correction, not a CPU optimization.

### 2. Add A Profile-Guided Binary Data Plane

The JSON-path `perf` profile was dominated by object construction/destruction,
`malloc`/`free`, parsing, and escaping. Control messages remained JSON, while
publish and delivery moved to fixed binary envelopes with opaque payloads.

```text
JSON:     87,368 messages/s
Binary:  140,525 messages/s
Change:    +60.8%
```

An attempted switch to nlohmann JSON's ordered representation regressed both
throughput and p99, so that experiment was reverted.

### 3. Remove Per-Publish Routing Allocations

The binary profile moved the cost into `Broker::publish_binary`, including
temporary topic construction and recipient-vector allocation. Transparent
`string_view` lookup removed the topic copy, while thread-local recipient
storage retained capacity between publishes.

Median of five 16-pair runs after the change:

```text
Throughput: 174,107 messages/s
p50:         65.5 us
p90:        106.5 us
p99:        206.7 us
p99.9:      856.3 us
```

### 4. Shard Subscription Routing

The broker-wide routing mutex serialized unrelated topics. Routing was split
into 64 independently locked shards, and each topic began storing direct weak
client references instead of IDs requiring a second registry lookup.

Median of five 16-pair runs:

| Metric | Before | After | Change |
|---|---:|---:|---:|
| Throughput | 174,107 msg/s | 199,301 msg/s | +14.5% |
| p50 | 65.5 us | 60.7 us | -7.3% |
| p90 | 106.5 us | 83.7 us | -21.4% |
| p99 | 206.7 us | 177.9 us | -13.9% |
| p99.9 | 856.3 us | 1,216.7 us | +42.1% |

The p99.9 regression is consistent with scheduler pressure: the test creates 32
server connection threads and 16 benchmark workers on eight logical CPUs.

### 5. Evaluate A Single Epoll Reactor

The alternative server replaced connection threads with nonblocking sockets,
incremental parsing, `epoll_wait`, and buffered partial writes. It improved the
pipelined workload by about 54% but performed poorly in the 16-pair closed-loop
test. A multi-reactor design was deliberately not added because its cross-thread
ownership and queues would substantially increase complexity.

## Benchmark Methodology

| Scenario | Meaning |
|---|---|
| `latency` | One publisher/subscriber; each publish waits for delivery and ACK |
| `throughput` | One publisher pipelines while separate readers drain delivery and ACK frames |
| `concurrent` | N independent publisher/subscriber pairs publish concurrently |

Latency uses `std::chrono::steady_clock` around publish-to-delivery. Warmup
samples are excluded. Concurrent `--messages` is the count per pair. Repeated
results use the median of five runs for each metric.

Early framing, JSON/binary, allocation, and epoll comparisons include
representative single runs collected during the optimization cycle. Results
explicitly marked `median` use five repeated runs. The raw environment was not
an isolated benchmark host, so rerun the documented matrix before quoting the
figures externally.

See [RUNBOOK.md](RUNBOOK.md) for build, usage, complete benchmarks, CPU pinning,
and `perf` profiling.

## Repository Layout

```text
benchmark/benchmark.cpp       latency and throughput harness
include/pubsub_protocol.hpp   JSON/binary framing and socket helpers
src/server.cpp                sharded thread-per-connection broker
src/epoll_server.cpp          single-reactor nonblocking experiment
src/client.cpp                interactive command-line client
CMakeLists.txt                build targets
RUNBOOK.md                    execution and profiling instructions
```

## Scope And Limitations

- Rerun the WSL2 results on pinned, bare-metal Linux cores before presenting
  them as production-grade figures.
- This is an experimental transport, not a production trading system.
- Authentication, persistence, replication, delivery guarantees, schema
  negotiation, and kernel-bypass networking are out of scope.
- Per-message ACKs remain enabled so JSON and binary comparisons have equivalent
  semantics.
- Slow-subscriber queue limits and an explicit drop/disconnect policy remain
  future work for the epoll server.

The project follows a defensible workflow: establish a baseline, profile,
change one bottleneck, repeat the same workload, report regressions, and retain
only changes that match the stated objective.
