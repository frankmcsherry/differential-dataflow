# Porting the ledger spike to master-next

Interim, 2026-12-08: the port of `ddir-ledgers-roles` (98f35b33) onto master-next 697cd04a is part done.

## Where it stands

`tests/ledger_system.rs` passes on master-next, 5 of 5, unchanged.
The keeper's self test (`python3 interactive/examples/ledger/keeper.py`) passes, 80 of 80, against the stock master-next server.
`live.py` has not run: SeaweedFS on this machine is full (its container's disk is 37.4 GB of 37.4 GB, all from the November runs), so the keeper's first log write failed with HTTP 500.
Nothing was deleted from the store; that is the owner's call.

## What the port changed

The programs, for language changes since November 14:
- Join fragments need a head (#1115). Each fragment now ends `|- ((vars), ())`, every bound variable once in order of first appearance, which is the row a fragment gave before.
- A join's lambda takes `(key, (left, right))` (#1103). All 128 joins in the programs, and 4 in Python strings, are rewritten to it.
- Host kernels are written against corgi's arena (the flat evaluator, #1120). `lambda/frontiers.rs` converts in and out through `corgi::flat::bridge` and keeps its code over `Value`.

The Python, in `plumbing.Server` only:
- The server stops at the end of its stdin (#1097), so it is started with a stdin the caller holds open.
- `Server.requests` writes the spike's requests in master-next's verbs, in one place:
  - `tick` is a `seal` of each input this connection feeds to the next epoch, then `spin`. The connection keeps the epoch, and each program's fed inputs, read from the program's text at load.
  - A `feed` with no time is at the epoch; for a piloted program, at `time=now`. A frame with times keeps them.
  - `advance P I T` is `seal P I T`.
  - `load … inputN=trace` is `load … N=trace`, and the word `piloted` is kept by the connection, not sent.

## Gaps found so far

- No verb seals "every input I feed": a client that steps many programs together must know each program's fed inputs, here by reading its text for `input N :`.
- Nothing trims: the spike's `tick` compacted every trace one epoch back, and now each output keeps its whole history unless a client sends `trim` for it. The port sends none yet, so a new `tail` replays from time 0.

## Still to do

- Run `live.py`, including its restart from the register and the blobs alone, once the store has room.
- The BACKLOG.md items #1092 resolved, and those that remain.
- What master-next offers that the spike did not use (`open`/`shut` groups, `trim`, `peek … as-of`, `seal []`, root `var`/`set`).
