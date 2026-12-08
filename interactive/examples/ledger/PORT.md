# Porting the ledger spike to master-next

The spike `ddir-ledgers-roles` (98f35b33) runs on master-next 697cd04a with no server changes: master-next's verbs fit.
Every check passes: `tests/ledger_system.rs` 5 of 5, the keeper's self test 80 of 80, and `live.py` 43 of 43, including its restart from the register and the blobs alone.
Nothing in the Python had to stop for want of a verb.
What the port did need were language changes in the programs and one place in the Python that says the spike's `tick` in master-next's verbs.
The gaps that remain are the ones the spike already listed, less those #1092 resolved, plus one new one: nothing compacts traces now unless a client trims them.

Measured 2026-12-08 on mini-03, with etcd and SeaweedFS in OrbStack containers at 127.0.0.1, stores emptied first.

## Results

| Check | Result |
| --- | --- |
| `cargo test --release -p interactive --test ledger_system` | 5 of 5, the test file unchanged |
| frontier unit tests, `cargo test --release -p interactive --lib frontiers` | 5 of 5 |
| `python3 interactive/examples/ledger/keeper.py` | 80 of 80 |
| `python3 interactive/examples/ledger/live.py` | 43 of 43 |
| `python3 interactive/examples/ledger/from_empty.py` | runs to the end; no rule of 29 broken |

`live.py`'s restart checks pass: a second keeper finds the register moved and does not write; with every process stopped, a new follower rebuilds 215 entries from the register and blobs in 0.2 s, a new keeper rebuilds 61 entries and 47 rows in 0.2 s, and the system carries on.
`demo.py`, `fleet.py`, `steady.py` and `watch.py` were not run; the first three use other machines or run until stopped.

## What the port changed

### The programs, for language changes since November 14

- A join fragment needs a head (#1115). Each of the 109 fragments in the programs, and 3 in the Python, now ends `|- ((vars), ())`: every bound variable once, in order of first appearance, which is the row a fragment gave before.
- A join's lambda takes `(key, (left, right))` (#1103). Each of the 128 joins in the programs, and 4 in DDIR text inside the Python, is rewritten to that.
- A host kernel is written against corgi's arena (the flat evaluator, #1120). `lambda/frontiers.rs` converts its input out of the arena and its output back through `corgi::flat::bridge`, and keeps its code over `Value`.

### The Python, in `plumbing.Server`

- The server stops at the end of its stdin (#1097), so `Server` starts it with a stdin the caller holds open.
- `Server.requests` says the spike's requests in master-next's verbs, in one place, so no caller changed:
  - `tick` is a `seal` of each input this connection feeds to the next epoch, then a `spin`.
  - A `feed` with no time is at the epoch, or at `time=now` for a piloted program. A frame with times keeps them.
  - `advance P I T` is `seal P I T`.
  - `load … inputN=trace` is `load … N=trace`, and the word `piloted` is kept by the connection and not sent.
- The connection keeps the epoch, and each program's fed inputs and whether it is piloted, read from the program's text at load (`input N :` less the bound labels).

## Gaps: what the spike needs that master-next lacks

| Gap | Where the spike needs it |
| --- | --- |
| Nothing compacts a trace unless a client trims it. The spike's `tick` compacted every trace one epoch back, and the port sends no `trim`, so each output keeps its whole history and a new `tail` replays from time 0. I did not measure what this costs. | every ticked program: `plumbing.Server.requests` (`tick`), and the tails of `follower.py` (`tail`, about line 312) and `runner.py` |
| A tail at one key, from a view's index. | `follower.py` loads a filter program and tails it for each reader (about line 309) |
| A feed that moves a frame's times up to a frontier. `feed … time=T from <trace>` restamps a trace snapshot, but nothing does this for a frame. | `plumbing.raised` and `plumbing.shifted`, called from `runner.py` and `steward.py` (`Merger`) |
| A tail of an output with times of more than one coordinate. `tail` is scalar only, and a `progress` frame is one u64. | every ledger here has times of one int; a ledger with product times could not be read by a tail |
| One request that seals every input a client feeds. A client that steps many programs together sends a `seal` for each. | `plumbing.Server.requests`, at `tick` |

## What master-next offers that the spike does not use

- `list` reports each program's fed inputs (`inputs=[0]`) and its imports, so `Server` could ask rather than read program text.
- `seal P I []` closes an input for good. The runner seals the held input of what is owed to `FAR` (`runner.py`, about line 359), which could close it instead.
- `trim P::OUT T` releases history. A ticked program could be trimmed to the epoch after each step, as `tick` did, and the follower's views to what their readers have read.
- `open` … `shut` runs a group of `feed`, `seal`, `trim` and `spin` as one request, with no other session's command between. The keeper's round (its feeds and the step after them) could be one group.
- `peek … as-of T` reads a retained time. A follower could answer a reader at a log record's number, not only at the latest.
- Feeds and seals take times of up to 64 coordinates and antichain frontiers, which ledgers with product times need.
- Inputs by name (`input "entries"`), bound at load, in place of positions.
- `var` and `set` at a program's root carry state from one time to the next.

## BACKLOG.md, against master-next

Resolved by #1092 and the commits beside it:
- **An input should take a span**: a frame with a time per row, and `seal` moving one input, are on master-next, and the port uses them.
- **Two kinds of program** (debt): the server has one kind, moved by its client. What is left is in the Python: `Server` still knows which programs are piloted, to leave their inputs out of a tick.
- **`advance` waited for outputs** (debt): `seal` is answered at once, and `spin` waits.
- **What `tick` also did**: `bind`, the built-in clock and churning sources are gone (#1093), and diagnostics have `diag`.
- **A way to say an input is closed** (asked for by the merge trial): `seal … []`.
- **Times of more than one coordinate in a frame**: frames hold up to 64 time lanes. Tails do not yet (see Gaps).

Remaining:
- **The state is moved by `tick`** (debt): now a client's epoch, in `Server`. Feeding each log record at its number, and sealing to the next, is possible with today's verbs and is not done.
- **Python writes a frame's times** (debt): `raised`, `untimed`, `shifted` and `latest` remain.
- **A feed that moves times up to a frontier**, **a tail at a key**, and **a text tail that marks the end of a step**: not on master-next.
- **A frame's fixed size**: not measured again.
- **The meet of two frontiers is not used** in `compact.ddp` and the instance: unchanged.
- Everything in "What is not done in the spike": unchanged; the port changed no logic.

## Notes

- `README.md`, `DEMO.md`, `BACKLOG.md` and the docstrings still describe `tick`, `piloted` and `advance` as the spike's server had them.
- `lambda/frontiers.rs` works a row at a time and builds an antichain for each row, as it did on the spike. The port copies each call's input out of the arena and its output back in. Both are left as they were, for a port.
- The store: SeaweedFS's container was full with the November runs. On the owner's word its volume was replaced with an empty one (28.3 GB free in it afterwards). `live.py` and `from_empty.py` were run with `LEDGER_LOG_SPACE=port-log LEDGER_BLOB_SPACE=port-blobs`.
