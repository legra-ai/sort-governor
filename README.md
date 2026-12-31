# sort-governor

[![Crates.io][crates-badge]][crates-url]
[![Documentation][docs-badge]][docs-url]
[![CI][ci-badge]][ci-url]
[![License][license-badge]][license-url]
[![Downloads][downloads-badge]][downloads-url]

A process-wide governor for bounded asynchronous sorting.

Every sort in a process shares one `SorterHandle`. The governor plans from
estimates, but actual retained rows and codec allocations are also reserved
against a shared byte ceiling. Unknown and underestimated inputs spill. File
permits cover actual operations and are released before a consumer pauses, so
nested sorts and replay readers can make progress under the same descriptor cap.

## Why a governor?

Constructing an external sort ad hoc at every call site produces four
independent failures once sorts run concurrently or inputs get large:

1. **Unbounded merge fan-in.** Keeping one file open per spilled run exhausts
   the process descriptor table (`EMFILE`) as soon as run count exceeds the
   soft limit.
2. **Two budgets that fight.** A memory limit that shrinks the run buffer
   inflates the run count — and therefore the descriptor count. Only a
   component that sees *both* budgets can size a run buffer *against* the
   fan-in instead of letting one knob sabotage the other.
3. **Blocking I/O on the async runtime.** A synchronous reader driven from
   an async stream stalls the executor's worker threads.
4. **No global admission.** Even with every sort individually bounded, `N`
   concurrent sorts collectively exhaust the process.

One actor owns the shared budgets; row data stays in the calling task. The
engine uses fully asynchronous [`async-fs-io`](https://crates.io/crates/async-fs-io)
operations and a bounded merge frontier. A sort keeps up to sixty-four spilled files, and
merges adjacent ones while rows arrive only when it spills more. When the input
ends, files are merged first only if there are more than the final merge may
open, and then as few and as small ones as possible. The read
buffers of a merge together take at most 16 MiB and a quarter of the free memory
budget, or one row for each file if that is more. Beside a very long row every
file still gets 16 KiB to read ahead: a merge opens fewer files when the memory
budget has no room for that. So a merge of many files
leaves room for other sorts while its reader is slow. Readers retain positions and checked row counts,
rather than open files, between pulls. So a merge can read up to sixty-four files
with any number of descriptors and any number of other sorts.

## Usage

```rust
use std::sync::Arc;

use futures_util::StreamExt;
use sort_governor::{MemoryPressure, SortSpec, SorterConfig, SorterError, SorterHandle, StaticPressure};

#[tokio::main]
async fn main() -> Result<(), SorterError> {
    // Wire in your process memory governor here; a fixed reading works for
    // processes without one.
    let pressure: Arc<dyn MemoryPressure> = Arc::new(StaticPressure::new(1 << 30, 0));
    let scratch_root = std::env::temp_dir().join("sort-governor-example");

    // 256 usable descriptors, of which the governor may ration 160.
    let sorter = SorterHandle::spawn(SorterConfig::from_fd_limit(256), 160, pressure, scratch_root);

    // Admission shares the process budget; it reserves no idle descriptors.
    let lease = sorter.submit(SortSpec::new(5, 5 * 16).labelled("example")).await?;
    let mut session = lease.into_session::<u32, String>(false);
    for key in [5_u32, 1, 4, 2, 3] {
        let value = format!("row {key}");
        let retained = std::mem::size_of::<(u32, String)>() + value.capacity();
        session.push_with_size(key, value, retained).await?;
    }

    // Values stream out in key order; the lease and any scratch directory are
    // released when the stream is fully consumed or dropped.
    let mut stream = session.finish().await?;
    for expected in 1..=5 {
        assert_eq!(stream.next().await.expect("one result")?, format!("row {expected}"));
    }
    assert!(stream.next().await.is_none());
    Ok(())
}
```

## How it decides

| Type              | Role                                                                                                   |
| ----------------- | ------------------------------------------------------------------------------------------------------ |
| `SortSpec`        | The caller's estimate: rows, bytes, dedup, label. The planner never sees the rows themselves.          |
| `SorterConfig`    | Planner caps: in-memory threshold, maximum head fan-in and run-buffer sizes. Also the disk reserve.    |
| `MemoryPressure`  | Live memory readings (effective target, resident bytes). Implement it over your memory governor.       |
| `SorterSnapshot`  | One point-in-time view of memory *and* descriptor pressure — the input the planner reconciles.         |
| `SortPlanner`     | Pure and stateless: `(spec, snapshot, config) → SortPlan`. Exhaustively unit-testable.                 |
| `SortPlan`        | `InMemory`, or `External { run_buffer_bytes, max_fan_in }`.                                            |
| `SorterHandle`    | Cloneable client of the one governor actor; `submit` returns a lease, `stats` reports counters.        |
| `SortLease`       | The admitted sort: its plan, private scratch directory, shared resource budgets and activity lifetime.  |
| `SortSession`     | Push rows, then borrow with `finish` to publish sorted values or await `abort` to clean up. |
| `SortOutput`      | Sorted `Stream` with awaited `close` / `abort` for an unread suffix. |

A nonzero estimate below the in-memory threshold starts without disk I/O.
A zero-byte estimate means unknown size and selects a spill-capable plan.
Actual retained-byte thresholds apply to both plans: underestimation cannot
leave an unbounded in-memory relation. Stable ordinal tie-breaking permits an
in-place unstable sort without allocating another run-sized sorting buffer.
Runs that reach their local byte threshold spill before `push_with_size`
returns, while their rows remain charged throughout the write.

Every new reservation uses the smaller of the configured maximum run buffer
and the pressure source's currently observed available target. Existing owned
rows are not magically reclaimed when the target shrinks; new allocations fail
until enough reservations are released. Deferred cleanup keeps its metadata
reservation until its filesystem work completes, bounding the cleanup backlog
with the same byte budget. Scratch identities are unique across governor
lifetimes even when callers share a temporary root.

`push_with_size` and `append_with_size` require the caller's actual retained
key/value size, including owned capacities and nested data. Shared backing may
be conservatively overcounted. `push` is for values without owned heap data.
The engine separately charges row-vector capacities, cloned merge keys, bounded
frontier/path metadata, measured row frames, file-buffer working space and
in-flight operation bookkeeping. A record that cannot fit fails with a typed
budget error before its frame allocation. Returned values transfer to their
consumer, which must account for any values it retains. Reservations are not a
measurement of allocator bookkeeping, runtime stacks, RSS or consumer memory.
Cloned merge keys conservatively reserve the whole row's declared retained
size because the input contract does not provide a separate key weight. A
large value with a small key can therefore require substantially more merge
headroom than its own retained bytes. Full local runs are released eagerly;
this does not guarantee admission when another buffer, live pressure, merge
heads or codec working space exhausts the shared cap.

### Guaranteed memory

Without a guarantee, a sort fails with `SorterError::MemoryBudget` when the
others leave no memory for its next step. For work that must finish,
`SortSpec::with_guaranteed_memory(bytes)` sets a part of the shared budget aside
for one sort, from admission until its session and its output are gone. That
sort borrows what is free, so it is as fast as any other while there is room.
When there is none, it writes what it holds to a file and goes on with its own
part. 2 MiB is enough for rows of up to 8 KiB.

If the budget hasn't got that part now, `submit` returns
`SorterError::MemoryBudget` before any work, and the caller can try again
later. `with_largest_run_buffer(bytes)` limits what one sort takes when memory
is free.

### Room left on the disk

`SorterConfig::with_disk_reserve(DiskReserve::new(bytes, percent))` keeps the
larger of both free on the filesystem of the temporary files. Before each write
the sorter reads how much is really free, so the reserve also holds when another
program fills the disk. A write that would use it gives
`SorterError::DiskReserve`, with the three numbers, instead of a full disk. The
default is no reserve. A sort or replay writer without a governor takes its own
with `with_disk_reserve`. `SorterHandle::check_disk_room` asks before a sort, and
`DiskReserve::check` for files that a program writes itself.

### Awaited sort cleanup

`session.finish().await` borrows the session. A failed or cancelled finish
invalidates publication while retaining the original scratch owner, pending I/O,
and admission lease. Call `session.abort().await?` before releasing that owner.
A successful finish transfers ownership to `SortOutput`; the session cannot be
reused. Dropping the now-empty session does not affect its published output.

Output exhaustion awaits cleanup before EOF. For early termination or a stream
error, call `output.close().await?` (or `output.abort().await?`) without draining
remaining values. Cancelling either method preserves its cleanup state for a
later call. Completion means pending original I/O has finished, scratch has been
removed, and retained row charges and the admission lease have been released.
Drop remains best-effort asynchronous cleanup and is not an awaited guarantee.

### Replaying rows

For demand-driven input, call `writer.prefix_cursor()?` before sealing and use
`cursor.next_committed().await?`. `ReplayStep::Item(value)` yields one complete
frame. `AwaitingAppend` means the current prefix ended: the caller drives one
more upstream row and appends it, then continues at the same cursor position.
`Exhausted` is final EOF and appears only after the writer seals. Checkpoint
clones retain independent positions while observing newly committed appends.
No input relation must be drained merely to expose its first prefix value.

The watermark advances after an entire frame is written and flushed. An error,
cancelled append/seal, or dropped unsealed writer invalidates publication and
wakes readers with a typed source failure; an incomplete tail never becomes a
row or final absence. Cursors revalidate source state after an awaited read.


`sorter.replay_writer::<V>().await?` opens a sequential append sink using the
same run codec, scratch lifecycle and shared budgets. Append with
`writer.append_with_size(value, retained_bytes).await?`, then
`writer.seal().await?` to obtain immutable `Replay<V>`. Sealing borrows the
mutable writer and transfers its scratch owner only on success; failed or
cancelled sealing leaves that owner available to `abort`. The sealed writer
rejects new appends and cursor creation. A replay cursor's
`next().await?` yields one owned value. Cloning a cursor checkpoints its current
position; `rewind()` returns it to the beginning. Duplicate rows and insertion
order are preserved. Cursors share storage ownership, allocate no row buffers
when cloned, and retain no descriptor or decoded row between calls. Drop all
cursors and call `replay.close().await?` when a group/relation is finished to
complete cleanup in-band before constructing the next group. Closing while a
cursor still owns storage returns a typed error; early-drop cleanup preserves
that cursor's ownership.

For an append or seal that failed or was cancelled, drop its prefix cursors and await
`writer.abort().await?` before dropping the writer. Abort invalidates publication
and removes scratch through the same owner; it never tries to seal a failed
stream. A retained cursor produces `ReplayInUse`, so drop it and retry. Repeated
abort is safe, including after cancellation of an earlier abort future: cleanup
still waits for the original filesystem operations and retains their budgets.

The standalone `SortSession::with_temp_dir` and
`ReplayWriter::with_temp_dir(root, byte_cap)` use this same engine with local
budgets. Aggregate process governance requires sharing one `SorterHandle`.

### Fixed-width rows

Rows that are a fixed number of integers have a sorter of their own. A
`ColumnSession` sorts full buffers on several tasks while more rows arrive, and
merges the results on several tasks too. Its result is a `ColumnRun`, which can
be read many times and from any row.

```rust
use sort_governor::{ColumnSession, SortPlan, SorterError};

# async fn example() -> Result<(), SorterError> {
let mut session = ColumnSession::<[u64; 3], 3>::with_temp_dir(
    SortPlan::InMemory,
    &std::env::temp_dir(),
    64 << 20,
)
.distinct()
.with_workers(4);
session.extend(&[[2, 1, 1], [1, 9, 4], [2, 1, 1]]).await?;
let run = session.finish().await?;
assert_eq!(run.rows(), 2);

let mut cursor = run.range([2, 0, 0]..);
assert_eq!(cursor.next().await?, Some(&[[2, 1, 1]][..]));
# Ok(())
# }
```

A run holds blocks of 4096 rows, column by column. Each group of 128 numbers
takes the shortest of three encodings and can be unpacked alone, so a seek reads
one block and unpacks one group. For a sorted series of lookups, call `seek` on
one cursor: it moves forward only, and passes over the blocks in between. `split`
divides a range of rows between tasks, and `estimate` tells how many rows a range
has at most without reading any. A run takes a few dozen bytes of memory for each
block, wherever its rows are.

`push_run` merges existing runs without sorting them again, and `without` leaves
out the rows of a run. Together they compute only what is new in a round of a
fixpoint. Tasks that find rows independently each fill a `fork` of the session,
which then `join`s it. Implement `ColumnRow` to give a type its own columns.

Under a governor, `SortLease::into_column_session` uses the scratch directory and
budgets of the lease. A program that has its own files and accounting can
implement `ColumnStorage` instead: it then decides for each segment of a run
whether that stays in memory, and gets its own errors back.

## Guarantees

- **Bounded retention.** Input magnitude does not grow the run frontier, merge
  fan-in or replay cursor state. Byte reservations cover live engine data and
  fail rather than silently exceed the shared cap.
- **Bounded descriptors.** Every actual file operation acquires one shared
  permit. No admitted session or paused output holds an idle descriptor;
  nested sort/replay combinations work even with a one-descriptor budget.
- **Asynchronous throughout.** All spill and merge I/O is awaited over
  `async-fs-io`; no blocking calls run on Tokio worker threads.
- **Deterministic order.** Equal keys are emitted in run order; with dedup,
  the first row of each equal-key group survives.
- **Encrypted files.** Temporary files that this crate writes are always
  encrypted, with a random key for each file that is kept only in memory. A
  program that supplies its own storage encrypts it itself. A file that was
  changed gives `SorterError::FileChanged`, never a wrong row.
- **Self-cleaning.** Scratch is armed before asynchronous directory creation,
  owned through output/replay lifetimes and removed on completion or drop.
  A cancelled caller leaves only its bounded, inherently non-cancellable OS
  operation running; that operation retains its permits and frame reservations.
  Cleanup waits for this scratch directory's operations before removing it.
- **Fail fast.** I/O, encode, and decode failures surface as typed
  `SorterError` variants; there are no silent fallbacks. Run-counter exhaustion
  fails before creating another file. A failed or cancelled spill invalidates
  the session so later calls cannot produce partial results.

Row keys and values must implement `serde::Serialize` and
`serde::de::DeserializeOwned`; spilled runs are framed `MessagePack`, with the
field names of your types, so every Serde attribute works as it does in a
format with names. One value is lost on the way: `Some(None)` and `Some(())`
come back as `None`. A row that nests deeper than 256 arrays, maps and enums is
a decode error.

## License

Licensed under either of:

- Apache License, Version 2.0 ([`LICENSE-APACHE`](LICENSE-APACHE));
- MIT License ([`LICENSE-MIT`](LICENSE-MIT)).

## Links

[crates-badge]: https://img.shields.io/crates/v/sort-governor.svg
[crates-url]: https://crates.io/crates/sort-governor
[docs-badge]: https://docs.rs/sort-governor/badge.svg
[docs-url]: https://docs.rs/sort-governor
[ci-badge]: https://github.com/legra-ai/sort-governor/actions/workflows/ci.yml/badge.svg
[ci-url]: https://github.com/legra-ai/sort-governor/actions/workflows/ci.yml
[license-badge]: https://img.shields.io/crates/l/sort-governor.svg
[license-url]: https://github.com/legra-ai/sort-governor/blob/main/LICENSE-APACHE
[downloads-badge]: https://img.shields.io/crates/d/sort-governor.svg
[downloads-url]: https://crates.io/crates/sort-governor
