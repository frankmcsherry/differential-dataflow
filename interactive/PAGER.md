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
   Should a reader ever outlive its backing extent?
3. **Blocks**. In `pager/blocks.rs`, read `Directory::select` and
   `Directory::read`. One chunk occupies a contiguous extent. A keyed
   read can omit blocks, but must cover every update at shared boundaries.
   Each guard owns stable row positions. Is assembling one set of columns
   per selection worth the copy?

Start in `interactive/src`. The reduce change is a test fixture that
reproduces deliberate hash collisions when routing ids are reconstructed.
The later integer codecs, byte grading and concurrent readers live separately.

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
