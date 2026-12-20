"""Measure throughput and latency for separately timestamped DDIR probes."""
import argparse
from bisect import bisect_right
import collections
import json
import math
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ldbc"))
from client import _Words, encode_frame

# Both recursive versions implement the same disjoint paths. See tests/half_join.rs.
PROGRAMS = {
    "join": """
let data = input 0 : (int, ());
let probes = input 1 : (int, int);
let stored = data | arrange;
output "answer" = probes | join(stored, (k, (q, ())) -> (q, ()));
""",
    "reach": """
    let step = reach | join(edges, (_, ((), dst)) -> (dst, ()));
""",
    "half": """
    let fwd = reach | lift | half_join(edges, 0, (_, (((), dst), t)) -> (dst, ((), t)));
    let rev = edges | lift | half_join(reach, 1, (_, ((dst, ()), t)) -> (dst, ((), t)));
    let step = (fwd + rev) | delay((_, (_, t)) -> t) | map((n, _) -> (n, ()));
""",
}
LOOP = """
let edges = input 0 : (int, int);
let roots = input 1 : (int, ());
closure: {
    STEP
    set reach = roots + step | distinct;
}
output "answer" = closure::reach;
"""


def frame(slot, stamp, keys, values=None):
    shape = ("int", "int" if values is not None else "unit")
    data = encode_frame(shape, keys, [1] * len(keys), values)
    return f"f feed g {slot} time={stamp} frame {len(data)}\n".encode() + data


def state(args):
    # Stay well below the server frame limit. Chain nodes are numbered
    # depth * size + root, so adjacent roots remain adjacent at each step.
    for depth in range(args.depth if args.query != "join" else 1):
        for start in range(0, args.size, 1 << 17):
            lo = depth * args.size + start
            keys = range(lo, min(lo + (1 << 17), (depth + 1) * args.size))
            vals = None if args.query == "join" else range(lo + args.size, keys.stop + args.size)
            yield frame(0, 0, keys, vals)


def key(i, size, pattern):
    if pattern == "scatter":
        return (764123 * i + 927) % size
    if pattern == "mixed":
        # Half contiguous, half strided, in disjoint halves of the domain.
        half = size // 2
        return i // 2 if i % 2 == 0 else half + key(i // 2, half, "scatter")
    return i


def offers(args):
    for t in range(1, args.times + 1):
        start = (t - 1) * args.keys
        # A large logical time can span several wire frames.
        commands = []
        for offset in range(start, start + args.keys, 1 << 19):
            end = min(offset + (1 << 19), start + args.keys)
            keys = [key(i, args.size, args.pattern) for i in range(offset, end)]
            commands.append(frame(1, t, keys, [t] * len(keys) if args.query == "join" else None))
        command = b"".join(commands)
        if args.mode != "group" or t == args.times:
            command += f"s seal g 1 {t + 1}\n".encode()
        yield command


def check(args, frames):
    actual = collections.Counter()
    for payload in frames:
        words = _Words(payload)
        rows, lanes, ks, vs = words.words(4)
        if lanes != 1:
            raise ValueError("expected a scalar tail")
        keys = words.column(ks, rows)
        words.column(vs, rows)
        for k, diff, t in zip(keys, words.words(rows, 'q'), words.words(rows)):
            actual[t, k] += diff
    for t in range(1, args.times + 1):
        if args.query == "join":
            if actual.pop((t, t), 0) != args.keys:
                raise AssertionError(f"wrong count at time {t}")
        else:
            for i in range((t - 1) * args.keys, t * args.keys):
                root = key(i, args.size, args.pattern)
                for depth in range(args.depth + 1):
                    if actual.pop((t, depth * args.size + root), 0) != 1:
                        raise AssertionError(f"wrong node at {t=} {root=} {depth=}")
    if any(actual.values()):
        raise AssertionError("unexpected tail records")


def percentiles(samples):
    values = sorted(samples)
    return {f"p{p}": round(values[math.ceil(len(values)*p/100)-1] / 1000, 2)
            for p in (50, 95, 99)}


def summarize(stamps, progress, keys):
    # Progress can leap over many logical times, even if every time was sealed.
    finished = []
    for upper, observed in progress:
        while len(finished) < upper - 1:
            finished.append(observed)
    if len(finished) != len(stamps):
        raise ValueError("output did not reach the final frontier")
    due, sent, written = zip(*stamps)

    def delta(a, b):
        return percentiles(x - y for x, y in zip(a, b))

    # Count scheduled but incomplete times, including any backlog at the sender.
    peak = max(i - bisect_right(finished, t) for i, t in enumerate(due, 1))
    elapsed = finished[-1] - due[0]
    return dict(progress=len(progress), peak_pending_times=peak, elapsed_ms=round(elapsed/1e6, 3),
                drain_ms=round(max(0, finished[-1]-written[-1])/1e6, 3),
                probes_per_s=round(len(stamps)*keys*1e9/elapsed),
                late_us=delta(sent, due), write_us=delta(written, sent),
                from_send_us=delta(finished, sent), scheduled_us=delta(finished, due))


def trial(args, proc, path, inputs):
    progress, frames, errors = [], [], []
    clock = time.perf_counter_ns
    changed = threading.Condition()

    def send(data):
        proc.stdin.write(data)
        proc.stdin.flush()

    def receive():
        while line := proc.stdout.readline():
            now = clock()
            fields = line.split()
            if fields[1] == b"err":
                raise RuntimeError(line.decode().strip())
            if fields[1] == b"frame":
                data = proc.stdout.read(int(fields[3]))
                if fields[2] == b"progress":
                    upper = int.from_bytes(data, "little") if data else args.times + 1
                    progress.append((upper, now))
                    if args.mode == "wait":
                        with changed:
                            changed.notify()
                elif fields[2] == b"data":
                    frames.append(data)
            if fields[:2] == [b"done", b"ok"]:
                return
        raise EOFError("server exited before spin")

    def background():
        try:
            receive()
        except Exception as error:
            errors.append(error)
            proc.kill()
            with changed:
                changed.notify()

    # Start the reader before loading, so that even large loads can drain replies.
    reader = threading.Thread(target=background, daemon=True)
    reader.start()
    send(f"l load g from {path}\n".encode())
    for batch in state(args):
        send(batch)
    send(b"e seal g 0 []\ns seal g 1 1\nt tail g::answer as corgi\ndone spin\n")
    reader.join()
    if errors:
        raise errors[0]
    if not progress or progress[-1][0] != 1 or frames:
        raise AssertionError("unexpected initial output")
    progress.clear()
    if args.mode != "closed":
        reader = threading.Thread(target=background, daemon=True)
        reader.start()
    stamps = []
    start = clock()
    for i, batch in enumerate(inputs):
        if args.mode in ("closed", "wait"):
            due = clock()
        else:
            due = start + round(i * args.interval_us * 1000)
            wait = due - clock()
            if wait > 0:
                time.sleep(wait / 1e9)
        sent = clock()
        send(batch)
        stamps.append((due, sent, clock()))
        if args.mode == "closed":
            send(b"done spin\n")
            receive()
        if args.mode == "wait":
            with changed:
                changed.wait_for(lambda: errors or (progress and progress[-1][0] > i + 1))
            if errors:
                raise errors[0]
    if args.mode != "closed":
        send(b"done spin\n")
        reader.join()
        if errors:
            raise errors[0]
    result = summarize(stamps, progress, args.keys)
    send(b"z stop t\nx exit\n")
    proc.stdin.close()
    if proc.wait():
        raise RuntimeError("server exit failure")
    check(args, frames)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("server", type=Path)
    parser.add_argument("--query", choices=PROGRAMS, default="join")
    parser.add_argument("--mode", choices=["open", "closed", "wait", "group"], default="open")
    parser.add_argument("--interval-us", type=float, default=0,
                        help="scheduled microseconds between open-loop offers (0 for a burst)")
    parser.add_argument("--size", type=int, default=1 << 20, help="table rows or paths")
    parser.add_argument("--keys", type=int, default=256, help="probes per logical time")
    parser.add_argument("--times", type=int, default=2048)
    parser.add_argument("--depth", type=int, default=4)
    parser.add_argument("--workers", type=int, default=1)
    parser.add_argument("--pattern", choices=["sequential", "scatter", "mixed"], default="scatter")
    parser.add_argument("--repeat", type=int, default=1)
    parser.add_argument("--timeout", type=int, default=120)
    args = parser.parse_args()
    if min(args.size, args.keys, args.depth, args.workers, args.times, args.repeat, args.timeout) <= 0:
        parser.error("counts must be positive")
    if args.size & (args.size - 1) or args.size < 2 or args.keys * args.times > args.size:
        parser.error("use a power of two for size, at least two and at least keys * times")
    if not math.isfinite(args.interval_us) or args.interval_us < 0 or (args.interval_us and args.mode != "open"):
        parser.error("only open mode accepts a nonzero, positive interval")
    env = dict(os.environ, DDIR_WORKERS=str(args.workers),
               DDIR_BIND="127.0.0.1:0", DDIR_WS_BIND="127.0.0.1:0")
    program = PROGRAMS[args.query]
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "offered.ddp"
        path.write_text(program if args.query == "join" else LOOP.replace("STEP", program))
        inputs = list(offers(args))
        for rep in range(args.repeat):
            with subprocess.Popen([args.server.resolve()], env=env,
                                  stdin=subprocess.PIPE, stdout=subprocess.PIPE) as proc:
                timer = threading.Timer(args.timeout, proc.kill)
                timer.start()
                try:
                    result = trial(args, proc, path, inputs)
                finally:
                    timer.cancel()
                    if proc.poll() is None:
                        proc.kill()
            print(json.dumps(dict(vars(args), trial=rep, **result), default=str), flush=True)


if __name__ == "__main__":
    main()
