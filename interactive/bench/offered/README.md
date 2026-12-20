# Offered load

Measure how the server responds when updates arrive faster than one round
can finish. Each run starts a fresh server, loads state, subscribes to a
binary output tail and checks the answers at every logical time. The driver
requires Python 3.10 or later and uses the standard library and the sibling
LDBC frame codec. All inputs are generated locally.

## Quick start

Run from the repository root. Substitute another release binary to compare builds.

```sh
cargo build --release -p ddir-server
server="${CARGO_TARGET_DIR:-target}/release/ddir_server"
bench=interactive/bench/offered
DDIR_TEST_SERVER="$server" python3 "$bench/test_offered.py"
python3 "$bench/offered.py" "$server" --interval-us 125 --repeat 3
```

Each trial writes one JSON object to stdout after validating the output.
Keep stderr for server diagnostics. The default run offers 256 probes every
125 µs for 2,048 times when invoked as above, or 2.048 million probes/s.
Without an interval the entire stream is due immediately.

## Compare the same work

Hold the probe order, total number of probes and state size fixed. These
examples each submit 32,768 probes. Use `--repeat 3` for independent trials.

| Workload | Arguments after the server path |
|---|---|
| One batch | `--times 1 --keys 32768` |
| Batch iteration | `--query reach --times 1 --keys 32768 --size 65536` |
| Open loop | `--times 128 --keys 256 --interval-us 125` |
| Closed loop | `--times 128 --keys 256 --mode closed` |
| Streaming iteration | `--query half --times 128 --keys 256 --size 65536 --interval-us 125` |

For a rate sweep, redirect the loop's stdout to a fresh JSONL file.

```sh
for interval in 500 125 50 25 0; do
  python3 "$bench/offered.py" "$server" --interval-us "$interval" --repeat 3
done
```

For a granularity sweep at the same offered rate, double both `--keys` and
`--interval-us` and halve `--times`. At a fixed granularity use the following
controls to distinguish sharing across times from changing timestamps.

| Mode | When to seal | When to submit the next time |
|---|---|---|
| `open` (default) | Every time | On a fixed clock, immediately if late |
| `closed` | Every time | After the server completes a spin |
| `wait` | Every time | When the open-loop receiver observes completion |
| `group` | Once at the end | Immediately, preserving each timestamp |

The `join` workload probes a static integer arrangement. Every probe has
one match. The checker validates the count at each time, including its
request label. It cannot distinguish different keys with the same label.
The `reach` and `half` workloads compute reachability using JOIN or two
HALFJOINs per round. Each root activates a disjoint path of `--depth`
edges (default four). The checker verifies each reached node and time.
These positive updates exercise scheduling without cycles or retractions.

`--size` is the number of table rows or independent paths. Use a power of
two at least as large as `--keys` times `--times`. The default is 1,048,576.
`--pattern` selects consecutive probes (`sequential`), a fixed odd stride
(`scatter`, default), or alternating consecutive and scattered probes into
separate halves (`mixed`). This controls key order. It cannot guarantee a
physical storage access pattern.

## Read the results

* `probes_per_s` counts input probes through the last output frontier,
  including drain time. A short run can accumulate backlog. Use longer
  streams and inspect `peak_pending_times` and `drain_ms` before inferring
  sustainable throughput.
* `scheduled_us` measures due time to observed completion. `late_us` measures
  delay before the sender starts a write. `from_send_us` includes the write,
  processing and the return path. `write_us` measures the write alone.
  Percentiles are calculated independently. The sender can wake late.
* `progress` counts output frontier advances. One advance can complete
  several times. It does not count operator invocations.

State load and input preparation precede the timer. The client buffers input
frames and output changes in memory, then validates after timing. Account
for client memory when studying memory pressure. Use `--workers` to select
worker count and `--timeout` for the whole trial in seconds (default 120).
Record the server revision, settings and host when comparing results.
