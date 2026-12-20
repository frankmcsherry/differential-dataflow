# DDIR pager design review

This branch adds three steps to the bounded reads in #1164. The question for
review is whether the ownership and read contracts work for all three.
The replacement policy, codec and on-disk format are experiments.

1. **RAM**. In `runtime/chunk/pager.rs`, follow `seal`, `open` and
   `Lease::drop`. Settling enrolls a chunk once. The worker tracks idle
   entries by weak reference. Reading protects the columns until the last
   pin drops. Which of these transitions need to be visible to operators?
2. **Spill**. Follow `evict` and the extent allocator in `pager/disk.rs`.
   The first eviction creates backing. A clean eviction reuses it. A
   short-lived resident chunk can disappear without ever being encoded.
   Can the allocator reuse space while a read still needs it?
3. **Blocks**. In `pager/blocks.rs`, read `Directory::select` and
   `Directory::read`. One chunk occupies a contiguous extent. A keyed
   read can omit blocks, but must cover every update at shared boundaries.
   Each guard owns stable row positions. Is assembling one set of columns
   per selection worth the copy?

Start in `interactive/src`. The reduce change is a test fixture that
reproduces deliberate hash collisions when routing ids are reconstructed.
The later integer codecs, byte grading and concurrent readers live separately.

## Where each decision belongs

| Component | Proposed responsibility |
|---|---|
| Operator | Identify the work it can finish together. Hold pins while any row positions into them remain live. |
| Chunk | Retain row count and identifier bounds. A keyed pin may include extra rows but covers all updates of every requested identifier, including those on both sides of a cut. |
| Pager | Account for each live payload once, protect active pins, pick idle victims and release backing when it is no longer needed. |
| Block directory | Select candidate blocks from resident bounds. Prefer cuts between identifiers. Permit a large run to cross boundaries. |
| Storage | Fetch byte ranges for an immutable extent and return the bytes in request order. Coalescing, read-ahead, concurrency and OS caching can change independently of pin lifetimes. |

The operator and pager interfaces here are synchronous. If reads eventually
outlive a worker activation, an outstanding request must keep its backing
alive until completion, including cancellation. A caller may use positions
only within its original pins.

### Sizing and scheduling

This branch keeps grading by row count. [#1165](https://github.com/TimelyDataflow/differential-dataflow/pull/1165)
proposes separate units for sizing settled chunks. Merge scheduling still
counts updates. The pager estimates bytes for the materialized payload,
independently of the grade or the compressed file size.

Decoded bytes are a promising sizing measure for wide rows. A remaining
question is how to handle changes during concatenation. In a separate
experiment, a single time with 64 coordinates widened the time columns
of 131,072 one-coordinate rows. The sum of input estimates was 131,088
work units. Measuring the output gave 1,756,380 units. Simply carrying
the input sum forward can understate the resident cost.

### Evidence for accepting a list of reads

A separate experiment used a one-worker scatter join on an M4 with
macOS 26.1. At 128 keys, the median first probe on a newly synced spill
file took 5.24 ms with one reader, 2.79 ms with eight readers, and
2.10 ms with targeted macOS advice followed by one reader. All three
incurred the same median disk bytes. Each used 15 fresh processes and
files. The first probe includes helper startup.

Repeated reads tell a different story. With 256 individually acknowledged
times, advice reduced disk reads from 468 MB to 2.1 MB, about one
encoded copy of the arrangement. OS caching can change the working set
outside the pager's budget. These measurements support exposing the
ranges together. They do not settle a default I/O policy. This review
branch uses the ordinary synchronous spill reader.

## Exercising eviction

With no configuration the pager is off. Set a per-worker budget in bytes
for decoded payloads and in-memory images. Add a scratch directory to spill
on eviction, and a target decoded block size to enable selective reads.

```sh
cargo test --release -p interactive --lib runtime::chunk::pager
DDIR_RAM_BUDGET=0 DDIR_SPILL_DIR="${TMPDIR:-/tmp}" DDIR_BLOCK_BYTES=16384 \
  cargo test --release -p interactive --lib
```

The budget is a target. Active pins, oversized identifiers and the minimum
encoded footprint in RAM-only mode can exceed it. Directories, allocator
overhead, unsettled input and operator scratch space are separate. Only
DDIR's concrete diff type participates. I/O is synchronous, errors can
panic and the temporary file has no recovery protocol. Repeated pins
can reload data. These limits matter when evaluating a production design.
