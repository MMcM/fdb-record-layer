# TLA+ specifications: FDB transaction model

TLA+ specifications that model FoundationDB transaction semantics (read versions,
conflict detection, commit versions). Later specs for the Record Layer protocol
build on this model via `INSTANCE FDBTransaction`.

A commit with no writes always succeeds, gets no commit version, and never
conflicts, matching a read-only transaction in real FDB. A commit whose only
writes are explicit write-conflict keys (`AddWriteConflict`, no value change)
still gets a commit version, since it can still conflict with other
transactions.

A writing commit can also end with an unknown result, FDB's
`commit_unknown_result` (error 1021). `CommitUnknownApplied` applies the
commit (only when it has no conflict) and `CommitUnknownNotApplied` does not;
`CommitUnknown` is either one. Both leave the transaction in status
"unknown", from which `Retry` restarts it, as the Record Layer's runner does:
`FDBDatabaseRunnerImpl` retries any `FDBException` whose `isRetryable()` is
true, which includes the maybe-committed errors, and `FDBExceptions` maps a
maybe-committed error to `FDBStoreMaybeCommittedException`, a subclass of the
retriable `FDBStoreRetriableException`. So a retried body can commit twice.
These actions are only in `SpecWithUnknownCommits`, not in `Next`/`Spec`, so
`Spec` and every spec that instantiates this module never reach "unknown" and
explore the same states as before. The model applies an unknown commit
atomically, before the client sees the result; it has no commit still in
flight after the client has retried. A read-only commit never gets an
unknown result, since it never reaches the cluster.

Keys are ordered by the `KeyOrder` constant, a sequence listing every key once.
`RangeRead` and `SnapshotRangeRead` read a range `[lo, hi]`, closed over the
tracked keys. This corresponds to FDB's half-open `[begin, end)`, where `end`
is the key after `hi` in `KeyOrder` (or the end of the key space for the last
key). `RangeRead` adds every key in `[lo, hi]` to the read-conflict set.
`ClearRange` clears a range and adds every key in it to the write-conflict
set, corresponding to FDB's `clear_range` over the equivalent half-open
range. `AddReadConflict` and `AddWriteConflict` add a range to the read- or
write-conflict set with no read or write, matching FDB's
`addReadConflictRange`/`addReadConflictKey` and `addWriteConflictRange`.

Each transaction's `Read`, `SnapshotRead`, and range reads record what they
saw in the `observed` variable. `SnapshotConsistency` checks that recorded
value against the stored snapshot at the transaction's read version, or
against its own write buffer when the read was a read-your-write. This is
what makes a wrong read version computation visible to TLC: see "Properties
checked" below.

## Prerequisites

- JDK 21 (already required to build this repository). The counts in this
  file were recorded with AppleJDK-21.0.9.10.1.
- `tla2tools.jar`, the TLA+ tools distribution that provides the TLC model
  checker. The counts in this file were recorded with TLC2 Version
  2026.11.28.004411 (rev: 40a7882); a different TLC version can produce
  different state counts for the same model, even with no error found.

## Install the TLA+ tools

Download `tla2tools.jar` from the TLA+ project's GitHub releases. Do not commit it to
this repository; the repository's root `.gitignore` already excludes `*.jar`.

```sh
curl -L -o tla2tools.jar https://github.com/tlaplus/tlaplus/releases/latest/download/tla2tools.jar
```

That URL always resolves to the newest release, so a re-download later can pick
up a different TLC version than the one that produced the counts in this file.
To pin the version these counts were recorded with, download a specific
release tag's asset instead of `latest`, for example
`https://github.com/tlaplus/tlaplus/releases/download/<tag>/tla2tools.jar`;
find the tag matching TLC2 Version 2026.11.28.004411 (rev: 40a7882) on the
project's releases page.

Verify the download runs under the repository's required JDK, and check which
TLC version it provides:

```sh
java -cp tla2tools.jar tlc2.TLC -help
java -cp tla2tools.jar tlc2.TLC   # first line of the error output is the version banner
```

## Run TLC

```sh
java -XX:+UseParallelGC -Xmx<RAM>g -cp tla2tools.jar tlc2.TLC \
    -workers auto -config FDBTransaction.cfg FDBTransaction.tla
```

Set `<RAM>` to the heap size TLC may use; TLC's own guidance scales this with the
expected state count. `-workers auto` uses all available cores for the search.

Each whole-model `.cfg` file below declares `Keys`, `Values`, and `Txns` as
set expressions (for example `Keys = {k1, k2}`); TLC builds the model values
`k1`, `k2`, and so on straight from those sets, and `SYMMETRY` still accepts
them. Named scenario `.cfg` files (see "Named scenario tests" below) keep
individual `k1 = k1`-style lines instead, since their scripts name specific
keys and transactions directly, not just inside a set. Each of the seven
whole-model `.cfg` files also binds `KeyOrder` with `KeyOrder <- AnyKeyOrder`:
TLC's `.cfg` syntax has no literal for a sequence, so the config points to
an operator defined in `FDBTransaction.tla` instead; `AnyKeyOrder` picks
some fixed order, since these configs check properties that hold under any
order. A named scenario `.cfg` file binds `KeyOrder` to its own fixed order
instead (see "Named scenario tests" below), since its script names
specific keys. Every exhaustive config sets `CHECK_DEADLOCK FALSE`: under
`Spec`, a transaction commits at most once, since
`Commit` makes "committed" terminal, so every run ends in a terminal state
once each transaction has committed or aborted, and that terminal state is
not a deadlock to report. Under `SpecWithUnknownCommits`, runs still end,
since every unknown result counts toward the abort bound.

### Properties checked

- `TypeOK` — every variable holds a value of its declared shape.
- `MonotonicVersions` — `store` always holds exactly one more version than
  `history` has commits.
- `NoLostUpdate` — two commits from the same read version never both read
  and write the same key.
- `HistoryReplaysWrites` — the store equals the commit history replayed, one
  write set at a time, in commit-version order. This checks that `store` is
  built correctly from `history`; it does not check `HasConflict` (see
  `SerializableHistory`, next).
- `SerializableHistory` — the commit history is serializable in
  commit-version order: every commit's read set (including range reads and
  explicit read conflicts) saw the value its read version held, undisturbed
  by any commit that landed between that read version and the commit's own
  position. Unlike `HistoryReplaysWrites`, this reads `readVersion` and
  `readSet`, so a `HasConflict` that misses a real conflict shows up here as
  a violation, not just as a wrong `store`. Confirmed by temporarily
  weakening `HasConflict` to ignore the read set: TLC then finds a
  `SerializableHistory` counterexample (two transactions reading and writing
  the same key with no abort); reverted afterward.
- `SnapshotConsistency` — every value a `Read`, `SnapshotRead`, or range read
  recorded in `observed` matches `store` at the transaction's read version,
  or its own write buffer when the read was a read-your-write. Confirmed by
  temporarily changing `ReadValue` to read `store[Len(store)]` instead of
  `store[txn[t].readVersion]`: TLC then finds a `SnapshotConsistency`
  counterexample (a transaction's read reflects a commit that happened after
  its read version); reverted afterward.
- `StoreIsAppendOnly` — a committed version, once appended, never changes.
  This is an action property (a property of successive states, not of one
  state), so it is checked only by `FDBTransactionAppendOnly.cfg` and
  `FDBTransactionSimulate.cfg`; TLC's `SYMMETRY` reduction is unsound for
  action properties, so a config checking it must omit `SYMMETRY`.
- `CommitsAtMostOnce` — a transaction id appears in `history` at most once,
  checking the module header's claim that, under `Spec`, a transaction
  commits only once. Confirmed by temporarily letting `Commit` fire again on
  an already "committed" transaction: TLC then finds a `CommitsAtMostOnce`
  counterexample; reverted afterward. It does not hold under
  `SpecWithUnknownCommits`: `FDBTransactionWitnessDoubleCommit.cfg` below
  finds a transaction whose unknown-result commit applied, then retried and
  committed again. `FDBTransactionUnknownCommit.cfg` omits it and checks
  every other invariant above.

### Exhaustive and simulation configs

TLC's parallel search can report a different depth, and sometimes a
different generated-state count, from one run to the next, even with the
same distinct-state count; the figures below are from one run of each
config.

- `FDBTransaction.cfg` — the default, exhaustive check. Small constants (two
  transactions, two keys, one value) and `SYMMETRY Perms`, which lets TLC
  treat permutations of `Txns` as equivalent and skip the redundant states.
  `Keys` is excluded from `Perms`: `KeyOrder` fixes their order, so
  permuting `Keys` is not a symmetry once a range action's result depends on
  which key comes first. `Values` is excluded from `Perms` too, since this
  config declares only one value, and permuting a single-element set is a
  no-op; a config with more than one value uses `PermsAndValues` instead
  (see `Perms` in `FDBTransaction.tla`, and `FDBTransactionLarge.cfg`
  below). Including the one-element `Values` here would make no difference:
  TLC accepts a single-element symmetry set silently, and `SYMMETRY
  PermsAndValues` gives the same state counts as `SYMMETRY Perms` does on
  this config (confirmed by rerunning with `PermsAndValues`). TLC's "less
  than two elements" warning fires only when that single-element set is
  declared as its own standalone symmetry set, not when combined into
  `PermsAndValues`. Checks every property above except `StoreIsAppendOnly`.
  Result: 9,187,203 states generated, 903,187 distinct, depth 19, no error
  found. (Before `observed` existed, this was 318,063 states generated,
  22,807 distinct, depth 16: `SnapshotRead` and `SnapshotRangeRead` used to
  be pure stutter steps with no effect on the state, so TLC collapsed them
  into the state already reached; now they record what was read, so each
  one reaches a genuinely new state. Dropping the `Read`, `SnapshotRead`,
  and `Clear` disjuncts from `Next` cut generated states further, since the
  range actions with `lo = hi` already reached every state those three
  point actions did; distinct states are unchanged.)
- `FDBTransactionAppendOnly.cfg` — checks `StoreIsAppendOnly` with the same
  small constants, but no `SYMMETRY` (see "Properties checked" above), plus
  every other property. Result: 18,352,353 states generated, 1,805,446
  distinct, depth 20, no error found. (Before `observed`: 631,299 states
  generated, 45,457 distinct, depth 16; same cause as `FDBTransaction.cfg`.
  Dropping `Read`, `SnapshotRead`, and `Clear` from `Next` cut generated
  states further, for the same reason as `FDBTransaction.cfg`; distinct
  states are unchanged.)
- `FDBTransactionLarge.cfg` — an exhaustive check with one more value than
  `FDBTransaction.cfg` declares (two transactions, two keys, two values).
  `SYMMETRY PermsAndValues` covers `Txns` and `Values`; `Values` is sound to
  permute here, unlike `Keys` (see `Perms` in `FDBTransaction.tla`).
  `BoundedAborts` is kept. Result: 20,516,223 states generated, 1,796,527
  distinct, depth 19, no error found; run time varies by machine — this run
  took 35 seconds.

  This does not reach the target three-transaction, two-key, two-value
  model: a third transaction made the state space too large to
  finish exhaustively within the 15-minute budget. Two separate attempts
  were tried and stopped at the 15-minute mark, both still growing: three
  transactions with two keys and two values reached 459,710,564 states
  generated, 43,931,548 distinct, with 32,518,874 states still on the queue
  and growing at around 2.7 million distinct states per minute; dropping
  back to one value (three transactions, two keys, one value) reached
  419,972,840 states generated, 36,935,342 distinct, with 24,200,426 still
  on the queue, growing at a similar rate. Neither is a usable bound — both
  were still expanding, not converging, when stopped. `FDBTransactionLarge.cfg`
  above is the largest exhaustive check that finished within the budget;
  the full three-transaction, two-key, two-value model is checked only by
  simulation, via `FDBTransactionSimulate.cfg` below.
- `FDBTransactionExplicitConflicts.cfg` — checks `AddReadConflict` and
  `AddWriteConflict` exhaustively, via `SpecWithExplicitConflicts` rather than
  `Spec`. These two actions are not folded into the main `Next`/`Spec`: doing
  so would change what `FDBTransaction.cfg` and `FDBTransactionAppendOnly.cfg`
  explore, so they get this separate config and spec formula instead, and the
  two main configs' state counts above are unaffected by these actions.
  Small constants (two transactions, two keys, one value),
  `SYMMETRY Perms`. Result: 283,110,403 states generated, 18,685,145
  distinct, depth 20, no error found, in 9 minutes 37 seconds (under the
  15-minute budget).
- `FDBTransactionUnknownCommit.cfg` — checks `CommitUnknown` exhaustively,
  via `SpecWithUnknownCommits` rather than `Spec`, for the same reason
  `FDBTransactionExplicitConflicts.cfg` has its own spec formula. Small
  constants (two transactions, two keys, one value), `SYMMETRY Perms`.
  Checks every invariant above except `CommitsAtMostOnce` (see "Properties
  checked"): an applied unknown commit followed by a retry still leaves a
  serializable history and consistent snapshots. Bounded by
  `CONSTRAINT BoundedOneAbort` (at most one abort or unknown result per
  trace) instead of `BoundedAborts`: an applied unknown commit adds a store
  version and a retry is then a whole new transaction on top of it, so the
  model grows much as a third transaction does. Under `BoundedAborts` the
  run was stopped after about 15 minutes, still growing: 264,472,301 states
  generated, 42,717,364 distinct, 27,187,750 on the queue. Under
  `BoundedOneAbort`: 324,908,067 states generated, 23,298,958 distinct,
  depth 21, no error found, in 23 minutes 31 seconds, on a machine shared
  with other TLC runs; it should take less on an idle machine.
- `FDBTransactionWitnessDoubleCommit.cfg` — a reachability witness, expected
  to fail: `SpecWithUnknownCommits` with the same constants and bound, and
  `INVARIANT CommitsAtMostOnce` only. TLC's counterexample is one
  transaction alone: `Begin`, a write, `CommitUnknownApplied`, `Retry`, a
  write, `Commit` (the exact actions vary from run to run with the parallel
  search); a transaction whose unknown-result commit applied retries and
  commits again. Result: `CommitsAtMostOnce` violated, after 53,545 states
  generated, 16,387 distinct, in about one second.
- `FDBTransactionSimulate.cfg` — larger constants (three transactions, two
  keys, two values) for random simulation, not exhaustive search, bounded
  by `CONSTRAINT BoundedAborts` the same as the exhaustive configs. This is
  the only config that reaches the target three-transaction, two-key,
  two-value model, and it covers that model only by simulation,
  not exhaustively (see `FDBTransactionLarge.cfg` above). Run it with:

  ```sh
  java -XX:+UseParallelGC -Xmx<RAM>g -cp tla2tools.jar tlc2.TLC \
      -workers auto -simulate -depth 30 \
      -config FDBTransactionSimulate.cfg FDBTransaction.tla
  ```

  `-simulate` checks random traces rather than the full state graph, so it
  gives no state-count guarantee and is not meant to replace the exhaustive
  checks above. A roughly 2-minute run, stopped with `SIGTERM`, checked
  70,333,960 states across 2,439,342 traces with no error found; a
  different run reports a different count, since simulation picks traces
  at random. (Before `observed` existed: 185,095,835 states across
  6,285,915 traces in the same 2 minutes; each step now does more work, so
  simulation covers fewer states per minute.)

`FDBTransaction.cfg`, `FDBTransactionAppendOnly.cfg`, `FDBTransactionLarge.cfg`,
`FDBTransactionExplicitConflicts.cfg`, and `FDBTransactionSimulate.cfg` also
bound `Retry` with `CONSTRAINT BoundedAborts`, which stops TLC from
exploring past two aborts per trace. `FDBTransactionUnknownCommit.cfg` and
`FDBTransactionWitnessDoubleCommit.cfg` use `CONSTRAINT BoundedOneAbort`
instead, which stops at one abort or unknown result per trace.

## Named scenario tests

`FDBTransactionTests.tla` pins each scenario to a fixed script of
`FDBTransaction` actions, run deterministically with a step counter,
and checks the scripted outcome with an invariant guarded by `step = <final
step>`. Every scenario's `Spec` starts from the same `TestInit` (the model's
`Init` with `step = 0`). Because a guarded invariant holds vacuously if the
script never reaches its final step, each scenario's `Spec` also adds weak
fairness (`WF_TestVars(<scenario>Next)`) over its own script, and each config
adds a `PROPERTY <scenario>ReachesEnd` checking `<>(step = <final step>)`;
see "Scenarios reach their final step" below. Each two-key scenario's config
binds `KeyOrder` with `KeyOrder <- KeyOrderDef`, an operator in
`FDBTransactionTests.tla` fixing `k1` before `k2`, since these scripts name
specific keys and need a known order; the three-key `RangeBoundsConflict`
and `RangeBoundsLowerConflict` scenarios bind it to `KeyOrderDef3` instead,
fixing `k1`, then `k2`, then `k3`. Each scenario has its own `.cfg` file,
run the same way as above, for example:

```sh
java -XX:+UseParallelGC -Xmx<RAM>g -cp tla2tools.jar tlc2.TLC \
    -workers auto -config FDBTransactionTestsLostUpdate.cfg FDBTransactionTests.tla
```

| Config | Scenario | Result |
| --- | --- | --- |
| `FDBTransactionTestsLostUpdate.cfg` | Two transactions read and write the same key from the same read version; the second commit must be rejected. | 9 states, no error. |
| `FDBTransactionTestsReadOnlyCommit.cfg` | A transaction with no writes commits after a concurrent transaction commits a conflicting write to a key it read; the read-only commit still succeeds and adds no new store version. | 7 states, no error. |
| `FDBTransactionTestsWriteSkewNormalReads.cfg` | Each transaction's normal read key is the other's write key; the second commit must be rejected. | 9 states, no error. |
| `FDBTransactionTestsWriteSkewSnapshotReads.cfg` | The same script, but with snapshot reads; both commits succeed, since a snapshot read adds no conflict. | 9 states, no error. |
| `FDBTransactionTestsBlindWrites.cfg` | Two transactions write disjoint keys with no reads; both commits succeed. | 7 states, no error. |
| `FDBTransactionTestsReadYourWrites.cfg` | A read after a write on the same key records what the write buffered, not the stored snapshot. | 4 states, no error. |
| `FDBTransactionTestsClearKey.cfg` | A point clear removes a key's value; the final store shows the key Absent. A read right after the clear, in the same transaction, sees Absent through the observed map, and a clear followed by a write to another key, in the same transaction, keeps the write. | 11 states, no error. |
| `FDBTransactionTestsAbortedNoTrace.cfg` | An abort after a write leaves the store and the commit history unchanged. A second transaction then begins, reads the aborted key (seeing the pre-abort value), and commits its own write; only that commit shows up in the final store and history. | 8 states, no error. |
| `FDBTransactionTestsRangeReadConflict.cfg` | A range read covers a key it never names in a point read; a write to that key still conflicts with it. | 8 states, no error. |
| `FDBTransactionTestsRangeBoundsConflict.cfg` | A range read's bound excludes a key just outside it and includes the key at its upper edge: a retaken range read on `[k1, k2]` conflicts with a write to `k2` but not with a write to `k3`. | 15 states, no error. |
| `FDBTransactionTestsRangeBoundsLowerConflict.cfg` | The same check at the range's lower edge: a retaken range read on `[k2, k3]` conflicts with a write to `k2` but not with a write to `k1`. | 15 states, no error. |
| `FDBTransactionTestsClearRangeConflict.cfg` | A range clear covers a key it never names in a point clear; an earlier read of that key still conflicts with it. | 8 states, no error. |
| `FDBTransactionTestsSnapshotRangeRead.cfg` | The same script as `RangeReadConflict`, but with a snapshot range read; it adds no conflict, so both commits succeed, unlike the point-conflicting `RangeReadConflict` scenario above. | 8 states, no error. |
| `FDBTransactionTestsAddReadConflict.cfg` | A transaction adds a read conflict on a key with `AddReadConflict`, never reading it; a write to that key still conflicts with it, the same as `RangeReadConflict` above. | 8 states, no error. |
| `FDBTransactionTestsAddWriteConflict.cfg` | A transaction marks a key as a write conflict with `AddWriteConflict`, never changing its value; an earlier reader still conflicts with it, and the key's stored value is unchanged. | 8 states, no error. |
| `FDBTransactionTestsUnknownCommitApplied.cfg` | A read-and-write commit applies but reports an unknown result; the retry reads the key again, sees its own first attempt's value, writes again, and commits, so the same transaction is in `history` twice and `CommitsAtMostOnce` is false. | 9 states, no error. |
| `FDBTransactionTestsUnknownCommitNotApplied.cfg` | The same script, but the unknown-result commit did not apply; the retry sees the key still absent and commits once. | 9 states, no error. |

Each scripted trace ends in a terminal state with no action enabled, so every
config also sets `CHECK_DEADLOCK FALSE`.

### Scenarios reach their final step

A guarded invariant such as `LostUpdateExpected` (`step = 8 => ...`) holds
vacuously if TLC's exploration never reaches `step = 8` — for example if a
scripted action were disabled or dropped, the trace would stop early and the
invariant would report no error, hiding the gap. Each scenario's `Spec`
therefore adds `WF_TestVars(<scenario>Next)`, weak fairness over its own
script: since exactly one scripted action is enabled at each step, fairness
forces TLC to keep taking it until the script's last step, where no action
remains enabled. Each config then adds `PROPERTY <scenario>ReachesEnd`, a
temporal property of the form `<>(step = <final step>)`, which TLC checks
against the full state graph and reports as a violation if the final step is
never reached. Confirmed by temporarily disabling the last scripted action in
`LostUpdateNext` and running `FDBTransactionTestsLostUpdate.cfg`: TLC then
reports "Temporal property LostUpdateReachesEnd was violated"; reverted
afterward. This check adds no states to any scenario's result above.

## Mapping to the FDB and Record Layer API

`Next` explores only the range form of each read and clear; `Read`,
`SnapshotRead`, and `Clear` stay defined for the named scenario scripts
above, which call them directly. The table below still maps each one, since
every operator has a real API counterpart.

An application reaches these actions through `FDBRecordContext`, the Record
Layer's wrapper around the FDB Java binding's `Transaction`.

| Model action | FDB / Record Layer API |
| --- | --- |
| `Begin(t)` | `FDBDatabase.openContext()` opens an `FDBRecordContext`; its read version comes from `FDBRecordContext.getReadVersion()`/`setReadVersion(long)`, wrapping `Transaction.getReadVersion()`/`setReadVersion(long)`. |
| `Read(t, k)` | `Transaction.get`, reached through the non-snapshot view `FDBRecordContext.readTransaction(false)`; adds a read conflict on `k`. |
| `SnapshotRead(t, k)` | `Transaction.get` on the snapshot view from `FDBRecordContext.readTransaction(true)` (`Transaction.snapshot()`); adds no read conflict. |
| `RangeRead(t, lo, hi)` | `Transaction.getRange` on the non-snapshot view; adds a read-conflict range over the half-open range corresponding to `[lo, hi]`. |
| `SnapshotRangeRead(t, lo, hi)` | `Transaction.getRange` on the snapshot view; adds no conflict. |
| `Write(t, k, v)` | `Transaction.set`, reached through `FDBRecordContext.ensureActive().set(key, value)`; buffered locally until commit. |
| `Clear(t, k)` | `FDBRecordContext.clear(byte[])`, wrapping `Transaction.clear(byte[])`. |
| `ClearRange(t, lo, hi)` | `FDBRecordContext.clear(Range)`, wrapping `Transaction.clear(Range)`; adds a write-conflict range over the half-open range corresponding to `[lo, hi]`, matching FDB's `clear_range`. |
| `AddReadConflict(t, lo, hi)` | `Transaction.addReadConflictRange`/`addReadConflictKey`, used directly (e.g. `BunchedMap`, `RangeSet`) and through `FDBRecordStoreBase`/`FDBRecordStore` (e.g. to protect an index range or the store-info key); adds a read conflict over the half-open range corresponding to `[lo, hi]` with no read. |
| `AddWriteConflict(t, lo, hi)` | `Transaction.addWriteConflictRange`/`addWriteConflictKey`, used directly (e.g. `BunchedMap`, `RangeSet`, `TextIndexMaintainer`, `FDBRecordStoreBase`/`FDBRecordStore`); adds a write conflict over the half-open range corresponding to `[lo, hi]` with no value change. |
| `Commit(t)` | `FDBRecordContext.commit()`/`commitAsync()`, wrapping `Transaction.commit()`; a conflict fails with `FDBError.NOT_COMMITTED`, which the Record Layer surfaces as `FDBStoreTransactionConflictException`. `FDBRecordContext` first runs its commit checks (`runCommitChecks`), which can fail the commit before FDB sees it; `Abort` covers that. |
| `CommitUnknown(t)` (`CommitUnknownApplied`, `CommitUnknownNotApplied`) | The same commit failing with `commit_unknown_result` (error 1021), for which `FDBException.isMaybeCommitted()` is true; `FDBExceptions.wrapException` maps it to `FDBStoreMaybeCommittedException`. Only in `SpecWithUnknownCommits`. |
| `Abort(t)` | `FDBRecordContext.close()` with no commit, or `Transaction.cancel()`; discards the write buffer and read set. |
| `Retry(t)` | The retry loop in `FDBDatabaseRunnerImpl`, driven by `FDBDatabase.run`/`runAsync`; opens a fresh `FDBRecordContext` for the next attempt. It retries after a conflict and, since `FDBException.isRetryable()` covers maybe-committed errors, after an unknown result too. |

## Synchronized session spec

`SynchronizedSession.tla` models `SynchronizedSession` (fdb-extensions) and
`SynchronizedSessionRunner` on top of `FDBTransaction`, through
`INSTANCE FDBTransaction`. Sessions contend for one lock. Each transaction
runs one program: initialize (`initializeSessionAsync`), work (`checkLockAsync`,
the work, `updateLockSessionLeaseEndTime`), `releaseLock`, or `endAnySession`.
A conflict abort is retried, as in `FDBDatabaseRunnerImpl`. A
`SynchronizedSessionLockedException` ends the session.

The online indexer no longer uses this class: `setUseSynchronizedSession` is a
no-op, and indexers exclude each other through `IndexingHeartbeat`, which the
online indexer specs below model. `IndexingHeartbeat` still throws
`SynchronizedSessionLockedException` for backward compatibility. Outside its
own classes, `SynchronizedSessionRunner` has no production caller in this
repository, so this spec covers a library API.

The model has three keys: `LockKey` and `LeaseKey` (the lock subspace, cleared
together) and `DataKey` (written by the guarded work). Several work
transactions of one session can run at the same time, as in the Java runner.

### Properties checked

- `WorkUnderLock`: a work transaction commits only while its own session holds
  the lock. This is mutual exclusion.
- `DataWritesUnderLock`: the same fact read from the data. The session that
  changed `DataKey` held the lock in the version it replaced.
- `NoInterleavedSessions`: the work commits of one session are contiguous.
- `LockNeverReturns`: a session that lost the lock never holds it again.
- `InitDecisionCurrent`: a successful initialization replaced the lock it read.
- The `FDBTransaction` invariants (`MonotonicVersions`, `SerializableHistory`,
  `SnapshotConsistency`), under `Base` names.

### Modelling choices

- Lease expiry is arbitrary: a lock with a lease can always be taken or not
  taken. The Java class says correctness does not depend on synchronized
  clocks, so the model checks every possible clock instead of one.
- The lease write is a plain blind write. The real code uses `BYTE_MAX`, so the
  largest end time wins. Safety does not depend on the lease value, so this
  difference does not change any check above.
- Not modelled: `checkActiveSessionExists`, liveness (a session eventually
  gets the lock), and lease length.
- Not modelled: `SynchronizedSessionRunner.openContext`, which returns a
  context with no lock check, so work done through it is not protected; only
  `run` and `runAsync` wrap the work in `checkLockAsync`. `close` does not
  release the lock; the lock expires with its lease.
- The commit result is always known. With `commit_unknown_result`, the runner
  retries an initialization that in fact committed; the retry finds its own
  session id and fails, and the abandoned id holds the lock until its lease
  ends. That is an orphaned lock (a liveness problem), not a safety one. A work
  transaction can also run twice this way.
- The serializable read of the lock in `releaseLock` has no mutation. A
  snapshot read there would let a release clear a lock another session just
  took. That behaves like `endAnySession`, so no invariant would catch it.
- In `InitDecide`, finding its own id counts as a
  `SynchronizedSessionLockedException`; the Java throws a plain
  `LoggableException`. The runner retries neither, and the case is
  unreachable while every commit result is known.

### Run

Run from `docs/tla/`. Add `-metadir <temporary directory>` to keep the
`states/` directory out of the source tree.

```sh
java -XX:+UseParallelGC -Xmx8g -cp ~/.local/lib/tla2tools.jar tlc2.TLC \
    -workers auto -config SynchronizedSession.cfg SynchronizedSession.tla
```

| Config | Result | States generated / distinct |
| --- | --- | --- |
| `SynchronizedSession.cfg` (2 sessions, 4 transactions) | No error | 8,979 / 4,253, depth 35 |
| `SynchronizedSessionLarge.cfg` (5 transactions, `endAnySession` allowed) | No error | 592,917 / 252,776, depth 46 |

### Reachability witnesses and mutations

These configs are expected to fail. The witnesses show that the interleavings
that matter are reachable, so the checks above are not vacuous. Each mutation
weakens the protocol and shows that a check can fail.

| Config | Expected failure |
| --- | --- |
| `SynchronizedSessionWitnessTakeover.cfg` | `NoTakeoverHappened`: one session takes the lock from another. |
| `SynchronizedSessionWitnessLostLock.cfg` | `NoWorkerLostLock`: a work transaction finds another session holding the lock. |
| `SynchronizedSessionWitnessConflictAbort.cfg` | `NoWorkConflictAbort`: a work transaction aborts on a conflict. |
| `SynchronizedSessionBugWorkSnapshotLock.cfg` | `WorkUnderLock`: work reads the lock with a snapshot read, so it adds no conflict and commits after a takeover. |
| `SynchronizedSessionBugInitSnapshotLock.cfg` | `InitDecisionCurrent`: initialization reads the lock with a snapshot read, so two sessions can both take a free lock. |

## Store state spec

`StoreState.tla` models the store lock state, one index's state, and the
store-state cache of `FDBRecordStore`, through `INSTANCE FDBTransaction`.
Three kinds of transaction contend: a record writer (`saveRecord`), an index
state change (`markIndexWriteOnly`, `markIndexDisabled`, `markIndexReadable`,
unique-pending, and a rebuild), and a lock change (`setStoreLockStateAsync`,
`clearStoreLockStateAsync`). Every program first opens the store, either from
the database or from the cache (`checkVersion`).

The model has five keys: the store header (`HeaderKey`, which holds the lock
state), the index state (`IdxStateKey`), the meta-data version stamp
(`StampKey`), a record (`RecKey`), and its index entry (`EntryKey`). An
unlocked header and a readable index are the absent value, as in the store:
a readable index has no state key.

How the model follows the Java:

- A database open reads the header with a read conflict (`loadStoreHeaderAsync`
  at serializable isolation) and the index state at snapshot isolation.
- A cache open reads the stamp at snapshot isolation. If it equals the stamp of
  the cache entry, the open uses the entry and adds a read conflict on the
  header (`FDBRecordStoreStateCacheEntry.handleCachedState`).
- A writer calls `getIndexState`, which adds a read conflict on the index state
  key, then `validateRecordUpdateAllowed`, then writes the record and the index
  entry unless the index is disabled.
- A change to a cacheable store bumps the stamp (`updateIndexState`,
  `updateStoreHeaderAsync`). The stamp is a versionstamp, unique per commit, so
  the model writes the transaction id.

### Properties checked

- `WriteHonorsLock`: a record writer commits only while the store is unlocked.
- `WriteMaintainsIndex`: a record writer writes the index entry exactly when
  the index is not disabled in the version it replaced.
- `DataWritesHonorLock` and `EntriesOnlyWhenEnabled`: the same facts read from
  the data alone.
- `StampBumped`: every header or index state change of a cacheable store
  changes the stamp.
- `ViewCurrent`: what an open loaded, from the cache or the database, equals
  the store at the transaction's read version.
- The `FDBTransaction` invariants, under `Base` names.

### Modelling choices

- One index and one record. The index states are `READABLE`, `WRITE_ONLY`,
  `DISABLED` and `READABLE_UNIQUE_PENDING`; `WRITE_ONLY_WITH_QUEUE` and
  `WRITE_ONLY_WITH_TRACKING` are not modelled.
- Marking an index readable needs it to be built. The model allows it from
  write-only or unique-pending and refuses it from disabled. The index build
  itself (the range set and the entries the indexer writes) is not modelled.
- A fully locked store cannot be opened, except by a lock change, which stands
  for opening with a matching bypass reason. Unknown and unspecified lock
  states, format versions, store creation and cacheability changes are not
  modelled. `Cacheable` is a constant. In the Java, an open with a bypass
  reason never uses the cache, but the model lets a lock change open through
  the cache too. That is safe, because the cache path adds the same header
  conflict.
- `WriteHonorsLock` covers writers that open the store with
  `open`/`createOrOpen` and save through `saveRecord`. These paths are not
  modelled:
  - `uncheckedOpen` loads the header at snapshot isolation
    (`preloadRecordStoreStateAsync`), so a writer opened that way checks the
    lock with no read conflict and can commit after a concurrent
    `FORBID_RECORD_UPDATE`.
  - `overrideLockSaveRecordAsync` skips the lock check.
  - An open with a `FULL_STORE` bypass reason lets its writers save records.
- Unique-pending from readable fails the transaction in the model. The Java
  `updateIndexStateToReadable` returns `false` instead, a no-op.
- The cache is one shared entry, validated by the meta-data version stamp, as
  in `MetaDataVersionStampStoreStateCache`. Any database open may fill it,
  with the stamp it read. The real cache merges entries and keeps the newer
  stamp, and never hits when either stamp is absent, where the model allows an
  absent-equals-absent hit. Both make the model more permissive.
  `ReadVersionRecordStoreStateCache` validates by read version instead and is
  not modelled. Real caches also expire entries by time.
- In-process locking (`RecordStoreState.beginRead`) is not modelled.

### Run

Run from `docs/tla/`. Add `-metadir <temporary directory>` to keep the
`states/` directory out of the source tree.

```sh
java -XX:+UseParallelGC -Xmx8g -cp ~/.local/lib/tla2tools.jar tlc2.TLC \
    -workers auto -config StoreState.cfg StoreState.tla
```

| Config | Result | States generated / distinct |
| --- | --- | --- |
| `StoreState.cfg` (3 transactions, cacheable store) | No error | 3,659,365 / 1,530,951, depth 56 |
| `StoreStateNoCache.cfg` (3 transactions, store not cacheable) | No error | 658,635 / 280,217 |
| `StoreStateLarge.cfg` (4 transactions, simulation) | No error | 75,321,992 states over 1,688,036 traces in 2 minutes (`-simulate -depth 40`) |

The exhaustive 4-transaction run did not finish in 10 minutes. It had found 59
million distinct states and the queue was still growing, so the 4-transaction
check is simulation only.

### Reachability witnesses and mutations

These configs are expected to fail. Each witness shows that an interleaving
that matters is reachable. Each mutation removes one safeguard of the Java
code and shows which check catches it. The two stamp mutations were run with
only the end-effect invariant (`WriteMaintainsIndex`, `WriteHonorsLock`) and
still fail, so a missing stamp bump causes a wrong write, not only a failed
structural check.

| Config | Expected failure |
| --- | --- |
| `StoreStateWitnessCacheHit.cfg` | `NoCacheHit`: a transaction opens the store from the cache. |
| `StoreStateWitnessWriterConflict.cfg` | `NoWriterConflictAbort`: a record writer aborts on a conflict. |
| `StoreStateWitnessWriterLocked.cfg` | `NoWriterLocked`: a record writer is refused because of a lock. |
| `StoreStateWitnessDisabledWrite.cfg` | `NoDisabledWrite`: a record writer commits while the index is disabled. |
| `StoreStateBugNoStampOnIndexChange.cfg` | `StampBumped`, `WriteMaintainsIndex`: an index state change does not bump the stamp, so a cache entry keeps the old index state. |
| `StoreStateBugNoStampOnLockChange.cfg` | `StampBumped`, `WriteHonorsLock`: a lock change does not bump the stamp, so a cache entry keeps the old lock. |
| `StoreStateBugCachedHeaderNoConflict.cfg` | `WriteHonorsLock`: a cache open adds no read conflict on the header, so a writer commits after a lock change. |
| `StoreStateBugWriterNoIndexConflict.cfg` | `WriteMaintainsIndex`: a writer adds no read conflict on the index state, so it commits with a stale index decision. |

## Online indexer spec

`OnlineIndexer.tla` models a single-target online index build on top of
`FDBTransaction`. A single-target build by records is
`IndexingMultiTargetByRecords` with one target; there is no `IndexingByRecords`
class. The model covers:

- `OnlineIndexer.buildIndexAsync` and `IndexingBase`: the first transaction
  (rebuild of a readable index, or continue of a write-only one), build chunks,
  and `markIndexReadable`.
- `IndexingHeartbeat`: each indexer writes its own heartbeat key and reads the
  whole heartbeat range in every transaction.
- `IndexingRangeSet`: one key per record marks it built.
- User writes in a write-only index (`StandardIndexMaintainer.updateWhileWriteOnly`
  for an idempotent index): the entry is maintained directly.
- A caller of `OnlineIndexer.markReadable` outside any build.

Each record has a value and an index entry; a record is indexed when its entry
equals its value. Keys are the index state, one heartbeat per indexer, and per
record a range set key, an entry and the record. A readable index has no state
key, as in the store.

### Properties checked

- `ReadableImpliesIndexed`: when the index is readable, every record is
  indexed. This is the headline property.
- `BuiltImpliesIndexed`: while the build runs, every record the range set marks
  built is indexed, in every committed version.
- `BuiltOnlyWhileBuilding`: the range set is empty unless the index is
  write-only.
- The `FDBTransaction` invariants, under `Base` names.

### Modelling choices

- Heartbeat expiry is arbitrary. An indexer that finds another indexer's
  heartbeat either stops (the heartbeat is live) or goes on (it expired). The
  Java code compares against the client's wall clock; the model covers every
  clock, including skew.
- The index is idempotent: an entry is overwritten, never counted. A counting
  index (the double-counting class of bug, #4405) and
  `WRITE_ONLY_WITH_TRACKING` are in "Online indexer: counting and tracking"
  below.
- A chunk scans the records with a read conflict (`ChunkRecordConflict`). The
  Java code scans at snapshot isolation for an idempotent index and adds a read
  conflict only for each scanned record it indexes. The model's range read also
  conflicts on absent records and gaps, so it has more conflicts than the Java.
  That is harmless for an idempotent index, because a user write maintains the
  entry directly. The model's chunk also clears the entry of an absent record,
  which the Java never does.
- The chunk writes the range set blindly. In the Java, `RangeSet.insertRange`
  also adds a read conflict over the inserted range, so the Java has one more
  conflict between two chunks than the model.
- A chunk covers a run of unbuilt records from the first missing one, as far as
  a nondeterministic limit allows. The model moves to finishing after one more,
  empty chunk, which checks and writes the heartbeat. In the Java, a chunk that
  finds nothing missing returns with no heartbeat work, and the chunk that
  takes the last range ends the loop. `markIndexReadable` checks the range set
  again, so this does not affect safety.
- Not modelled: throttling, merges, and the scrubber. The indexing type stamp
  and the mismatch policies are in "Online indexer: type stamp and mismatch
  policies" below. Multi-target builds are in "Online indexer: multi-target builds"
  below. Mutual builds are in "Online indexer:
  mutual indexing" below. The queue state
  (`WRITE_ONLY_WITH_QUEUE`), and starting states and rebuilds, are in "Online
  indexer: queue state and rebuilds" below. Unique indexes
  (`READABLE_UNIQUE_PENDING`) are in "Online indexer: unique indexes".
- A run starts with a readable index and no records, and the first transaction
  rebuilds it. That is the `ifReadable = REBUILD` policy. The default policy is
  `ifReadable = CONTINUE`, which skips the build of a readable index; the
  default `ifDisabled = REBUILD` rebuilds a disabled one the same way.

### Run

Run from `docs/tla/`. Add `-metadir <temporary directory>` to keep the
`states/` directory out of the source tree.

```sh
java -XX:+UseParallelGC -Xmx8g -cp ~/.local/lib/tla2tools.jar tlc2.TLC \
    -workers auto -config OnlineIndexer.cfg OnlineIndexer.tla
```

| Config | Result | States generated / distinct |
| --- | --- | --- |
| `OnlineIndexer.cfg` (1 indexer, 2 records, 5 transactions) | No error | 8,828,318 / 2,949,421, depth 63 |
| `OnlineIndexerTwoOneRecord.cfg` (2 indexers, 1 record, 5 transactions) | No error | 6,307,589 / 2,075,486, depth 72 |
| `OnlineIndexerTwo.cfg` (2 indexers, 2 records, 6 transactions, simulation) | No error | 25,116,159 states over 456,049 traces in 2 minutes (`-simulate -depth 60`) |

Two indexers with two records is not checked exhaustively; the simulation
result is weaker evidence.

### Reachability witnesses and mutations

These configs are expected to fail. Each witness shows that an interleaving
that matters is reachable. Each mutation removes one safeguard of the Java code
and shows which check catches it.

| Config | Expected failure |
| --- | --- |
| `OnlineIndexerWitnessReadable.cfg` | `NeverReadable`: the build finishes and the index becomes readable. |
| `OnlineIndexerWitnessChunkConflict.cfg` | `NoChunkConflictAbort`: a build chunk aborts on a conflict. |
| `OnlineIndexerWitnessWriterConflict.cfg` | `NoWriterConflictAbort`: a user write aborts on a conflict with the build. |
| `OnlineIndexerWitnessLockedOut.cfg` | `NoIndexerLockedOut`: an indexer sees a live heartbeat of another and stops. |
| `OnlineIndexerWitnessTwoIndexers.cfg` | `OnlyOneIndexerProgressed`: chunks of two indexers both commit. Uses one record; the search with two records does not reach it. |
| `OnlineIndexerBugChunkNoRecordConflict.cfg` | `BuiltImpliesIndexed`: a chunk scans at snapshot isolation with no read conflict, so a user write after the scan leaves a stale entry in a built range. |
| `OnlineIndexerBugFinishNoRangeCheck.cfg` | `ReadableImpliesIndexed`: `markReadable` does not check that the range set is complete, so an unbuilt index becomes readable. |
| `OnlineIndexerBugWriterSkipsWriteOnly.cfg` | `BuiltImpliesIndexed`: a user write does not maintain a write-only index, so a record written after its range was built has a stale entry. |

### What the checks show

- With one or two indexers and arbitrary heartbeat expiry, a readable index is
  always fully indexed. The heartbeat is not what keeps an idempotent index
  correct: two indexers that both go on, because each treats the other's
  heartbeat as expired, still produce a consistent index. The heartbeat avoids
  wasted work. The conflicts on the state key, the range set and the scanned
  records keep the index correct.
- The range set check in `markIndexReadable` matters only for a caller outside
  the build, such as `OnlineIndexer.markReadable`. After the build loop ends,
  the range set is already complete, so with the mutation
  `OnlineIndexerBugFinishNoRangeCheck.cfg` only the external `markReadable`
  caller produces a wrong result.

## Online indexer: counting and tracking

`OnlineIndexerCounting.tla` extends the online indexer model to an index that
is not idempotent, an aggregate such as a sum, in two write-only states:

- `WRITE_ONLY` (`Mode = "counting"`): a user write adds to the aggregate only if
  the range set marks the record built, through
  `StandardIndexMaintainer.updateWriteOnlyByRecords`. An unbuilt record is left
  to the chunk that will scan it.
- `WRITE_ONLY_WITH_TRACKING` (`Mode = "tracking"`): an insert is indexed and
  tracked at once. An update or delete reads the tracking table with a
  conflict; a tracked record is maintained. An untracked one is checked
  against the range set at snapshot isolation, with a read conflict on that
  record's key only; a built record is maintained, and an unbuilt one has its
  new value indexed and is tracked. A chunk skips the tracked records.

The chunks of the two modes read their records differently. A `WRITE_ONLY`
chunk scans its records with a read conflict. With tracking,
`IndexingBase.canUseSnapshotResolution` holds, so the chunk scans the records
and reads their tracking entries at snapshot isolation
(`isTrackedSnapshotAsync`). It then adds a read conflict on the key of each
record it indexes, one that exists and is not tracked, through
`addRecordReadConflictIfSnapshot`. A tracked record, or a record a user
inserts after the chunk's read version, gets no conflict: an insert is always
tracked. The `ChunkRecordConflict` switch drops the scan's conflict in
`WRITE_ONLY` and these per-record conflicts with tracking.

How the model differs from `OnlineIndexer.tla`:

- The aggregate is a set of delta keys, one per transaction, each written only
  by that transaction. The aggregate is the sum of the keys that exist. This
  models an atomic ADD: the deltas never conflict and they commute. A user write
  adds `new - old`, and a chunk adds the sum over the records it indexes.
- A seeded record: with `SeedRecord = TRUE`, record 1 exists with value 1, and
  the aggregate already counts it, as if a user saved it while the index was
  readable. Without a record, every delta is zero and a double count cannot be
  seen. A rebuild clears the seed delta with the rest of the index data.
- Values are numbers stored as strings, as in the Lucene specs.

### Properties checked

- `AggregateMatches`: in every committed version, the aggregate equals the sum
  of the values of the records the index covers: all of them when the index is
  readable; the built ones while it builds; and, with tracking, the tracked
  ones too. A record counted twice or not at all breaks it.
- `BuildDataOnlyWhileBuilding`: a readable index has no range set and no tracking
  table.
- The `FDBTransaction` invariants, under `Base` names.

### Run

```sh
java -XX:+UseParallelGC -Xmx8g -cp ~/.local/lib/tla2tools.jar tlc2.TLC \
    -workers auto -config OnlineIndexerCounting.cfg OnlineIndexerCounting.tla
```

| Config | Result | States generated / distinct |
| --- | --- | --- |
| `OnlineIndexerCounting.cfg` (1 indexer, 1 record, 4 transactions) | No error | 2,342,349 / 859,987, depth 61 |
| `OnlineIndexerTracking.cfg` (the same, with tracking) | No error | 2,613,488 / 957,821, depth 67 |
| `OnlineIndexerCountingTwoIndexers.cfg` (2 indexers) | No error | 5,183,125 / 1,914,064, depth 62 |

Every config has four transactions and one record. Two records, or a fifth
transaction, grow the search too much for an exhaustive run here. The
witnesses and mutations need at most four.

### Witnesses, mutations and safeguard checks

| Config | Expected result |
| --- | --- |
| `OnlineIndexerCountingWitnessReadable.cfg` | Fails `NeverReadable`: the build finishes. |
| `OnlineIndexerCountingWitnessWriteDuringBuild.cfg` | Fails `NoWriteDuringBuild`: a user write adds a delta while the index builds. |
| `OnlineIndexerCountingWitnessChunkConflict.cfg` | Fails `NoChunkConflictAbort`: a chunk aborts on a conflict. |
| `OnlineIndexerTrackingWitnessTracking.cfg` | Fails `NoTracking`: a user write tracks a record. |
| `OnlineIndexerCountingBugUserNoRangeSetConflict.cfg` | Fails `AggregateMatches`: a user write reads the range set at snapshot isolation, skips a record that a chunk then builds, and its change is never counted. |
| `OnlineIndexerCountingBugChunkNoRecordConflict.cfg` | Fails `AggregateMatches`: a chunk scans at snapshot isolation with no read conflict. |
| `OnlineIndexerCountingBugFinishNoRangeCheck.cfg` | Fails `AggregateMatches`: `markReadable` does not check the range set, so an unbuilt aggregate becomes readable. |
| `OnlineIndexerCountingBugNoRangeSetNoHeartbeatConflict.cfg` | Fails `AggregateMatches`: two indexers both go on, and neither the range set nor the heartbeats are read with a conflict. Both chunks index the same record. |
| `OnlineIndexerTrackingBugTrackedNotSkipped.cfg` | Fails `AggregateMatches`: a chunk indexes a record a user write already indexed and tracked, so it is counted twice. |
| `OnlineIndexerTrackingBugChunkNoRecordConflict.cfg` | Fails `AggregateMatches`: a tracking chunk adds no read conflict on the records it indexes, so a user update of an untracked, unbuilt record that commits after the scan is counted by both. |
| `OnlineIndexerCountingRelaxChunkRangeSetConflict.cfg` | Passes: a chunk reads the range set at snapshot isolation, but the heartbeat conflict still separates two chunks. |
| `OnlineIndexerCountingRelaxHeartbeatConflict.cfg` | Passes: the heartbeats are read at snapshot isolation, but the chunk's read conflict on the range set still separates two chunks. |

### What the checks show

- **A counting index adds one more safeguard.** The user write's read of the
  range set, the chunk's read conflict on its records, and the range set check
  in `markIndexReadable` each break the aggregate when removed. The last two were
  also needed in the idempotent model. The first has no counterpart there,
  because a write-only idempotent index is maintained directly with no range
  set read.
- **Two chunks are kept apart twice in the model, three times in the Java.**
  Each chunk reads the whole range set and
  the whole heartbeat range with a conflict. Either read alone stops two
  indexers from indexing one record; only removing both double counts. The
  model writes the range set blindly, but in the Java `RangeSet.insertRange`
  always adds a read conflict over the range it inserts, a third guard. So the
  Relax config and `BugNoRangeSetNoHeartbeatConflict` describe states the Java
  cannot reach, and they understate how many guards the Java has. The
  Java code skips the heartbeat check in a mutual build (`allowMutual`), so
  there the range set reads, including the insert's, are the guards. Mutual
  builds are in "Online indexer: mutual indexing" below.
- **With tracking, the chunk must skip tracked records.** Without the skip, a
  record that a user write indexed and tracked is counted again by the chunk.
- **With tracking, per-record conflicts are enough.** The chunk reads its
  records and the tracking table at snapshot isolation and adds a conflict only
  on the records it indexes, and `OnlineIndexerTracking.cfg` still passes. A
  user update of an untracked, unbuilt record and the chunk that indexes that
  record conflict in both orders. If the user write commits first, the chunk
  conflicts on the record key. If the chunk commits first, the user write
  conflicts on the record's range set key. With `ChunkRecordConflict = FALSE`
  and tracking, TLC breaks `AggregateMatches`: the chunk indexes the old value
  of a record that a user update has already indexed and tracked, so the
  record is counted twice. `OnlineIndexerTrackingBugChunkNoRecordConflict.cfg`
  is that mutation.

### Limits

- One record only: with two records the exhaustive search is too large here.
  The conflict structure per record is the same, but a run with a user write
  to one record while a chunk covers another is not checked.
- Not modelled: the refusal to move between write-only states without
  clearing. The type stamp is in "Online indexer: type stamp and mismatch
  policies" below. `WRITE_ONLY_WITH_QUEUE` is in "Online indexer:
  queue state and rebuilds" below, and unique indexes are in "Online indexer:
  unique indexes".

## Online indexer: queue state and rebuilds

`OnlineIndexerQueue.tla` extends the idempotent online indexer model with the
`WRITE_ONLY_WITH_QUEUE` state and with the starting states and rebuilds of
`IndexingBase.handleStateAndDoBuildIndexAsync`. The queue is allowed only for
an idempotent index (`isPendingWriteQueueAllowed`), so the index is idempotent.

The queue follows `FDBRecordStore.updateSecondaryIndexes`,
`IndexingPendingWriteQueue` and `queue/PendingWritesQueue`:

- A user write in the queue state does not touch the index or the range set. It
  reads the index state key with a conflict and writes a queue entry under a
  unique key, so enqueues never conflict with each other.
- A chunk checks whether the queue needs a drain (`populateDrainRequiredIndexes`).
  The Java reads only the queue's size counter, at snapshot isolation; the
  model reads the queue at snapshot isolation. The chunk never applies the
  queue, and the indexer drains in separate transactions after the
  chunk commits. Each drain transaction reads the queue at snapshot isolation,
  applies the oldest entry directly, with no range set check, and clears the
  entry with a read conflict on its key.
- Marking readable reads the queue without snapshot. If it is not empty, it
  throws and the indexer drains again. If it is empty, the state, the range
  set, the queue and the heartbeats are cleared in the same transaction. The
  class comment of the queue says it does not stop an enqueue that starts after
  that commit; the index state does. The model checks the queue whenever the
  state read in that transaction is the queue state. The Java drains and checks
  only for the indexes in `common.getQueuedIndexes()`, a list filled once, in
  the indexer's first transaction. See "Limits" for what that leaves out.

The starting states and rebuilds follow the policy table in `IndexingBase`:

- A readable index with the default policy is left alone. A disabled index is
  rebuilt. A write-only index is continued, with a heartbeat check. With the
  policy REBUILD, any state is rebuilt.
- A rebuild writes the state key only if the state changes, then clears the
  index entries, the range set, the queue and every indexer's heartbeat, then
  writes its own heartbeat. In the Java, a rebuild of a queue-state index
  writes the state key twice: `clearAndMarkIndexWriteOnly` sets plain
  `WRITE_ONLY`, then `markSingleIndexWriteOnly` sets `WRITE_ONLY_WITH_QUEUE`.
  The final value is the same, but the Java has a write conflict the model
  does not. The Java also clears the heartbeats before it checks them, while
  the model reads them with a conflict before the clear, so the model's
  rebuild may have a conflict that the Java lacks.
- `markIndexDisabled` writes the state and clears all index data. A user write
  to a disabled index does nothing.
- A seeded record: with `SeedRecord = TRUE`, record 1 exists at the start, and
  the index holds its entry if the index starts readable.

### Properties checked

- `ReadableImpliesIndexed`: a readable index is fully indexed and has no queue
  entry left.
- `BuiltImpliesIndexed`: while the index builds, every built record is indexed,
  with the queue replayed on top of the entries, oldest entry first.
- `QueueOnlyInQueueState`, `BuiltOnlyWhileBuilding` and
  `DisabledHasNoIndexData`: the queue, the range set and the index entries
  exist only in the states that allow them.
- The `FDBTransaction` invariants, under `Base` names.

### Run

```sh
java -XX:+UseParallelGC -Xmx8g -cp ~/.local/lib/tla2tools.jar tlc2.TLC \
    -workers auto -config OnlineIndexerQueue.cfg OnlineIndexerQueue.tla
```

| Config | Result | States generated / distinct |
| --- | --- | --- |
| `OnlineIndexerQueue.cfg` (readable start, rebuild into the queue state, 5 transactions) | No error | 6,630,864 / 2,116,430, depth 66 |
| `OnlineIndexerQueueDisabledStart.cfg` (a disabled start, 5 transactions) | No error | 4,910,952 / 1,617,063, depth 66 |
| `OnlineIndexerQueueDisableDuringBuild.cfg` (the index is disabled while it builds, 4 transactions) | No error | 1,225,049 / 470,257, depth 56 |
| `OnlineIndexerQueueRebuildWhileActive.cfg` (two indexers, one rebuilds, 4 transactions) | No error | 1,901,177 / 793,400, depth 63 |

The five-transaction version of `RebuildWhileActive` is too large to check
exhaustively; a 100-second simulation of it ran 616,815 traces with no error.
The witnesses and mutations use `IndexersStarted`, which starts each indexer
after its first transaction, and a serial scenario (`ScriptName`) where a run
needs more steps than the exhaustive search can reach.

### Witnesses and mutations

| Config | Expected result |
| --- | --- |
| `OnlineIndexerQueueWitnessEnqueue.cfg` | Fails `NoEnqueue`: a user write is enqueued. |
| `OnlineIndexerQueueWitnessQueueDrained.cfg` | Fails `NoQueueDrained`: a queued write is drained. |
| `OnlineIndexerQueueWitnessFinishQueueRetry.cfg` | Fails `NoFinishQueueRetry`: marking readable finds the queue not empty, and the indexer drains again. A serial scenario. |
| `OnlineIndexerQueueWitnessRebuildPartlyBuilt.cfg` | Fails `NoRebuildOfPartlyBuilt`: a second indexer rebuilds a partly built index. |
| `OnlineIndexerQueueWitnessDisabledBuild.cfg` | Fails `NoDisabledBuild`: a build starts from a disabled index. |
| `OnlineIndexerQueueWitnessReadable.cfg` | Fails `NeverReadable`: a queue index build finishes. |
| `OnlineIndexerQueueBugUserNoStateConflict.cfg` | Fails `ReadableImpliesIndexed`: a user write reads the index state at snapshot isolation, so its queue entry can land after the index became readable and is never applied. |
| `OnlineIndexerQueueBugFinishNoQueueCheck.cfg` | Fails `ReadableImpliesIndexed`: marking readable does not check the queue, so a queued write is cleared with the queue and lost. |
| `OnlineIndexerQueueBugDrainNewestFirst.cfg` | Fails `BuiltImpliesIndexed`: an older queue entry overwrites a newer one. |
| `OnlineIndexerQueueBugRebuildKeepsRangeSet.cfg` | Fails `BuiltImpliesIndexed`: a rebuild clears the entries but not the range set, so records stay marked built with no entry. |
| `OnlineIndexerQueueBugFinishNoRangeCheck.cfg` | Fails `ReadableImpliesIndexed`: marking readable does not check the range set, so a disabled index becomes readable with no entries. |

### What the checks show

- **The queue is safe because of three conflicts, as in the Lucene queue.** A
  user write reads the index state with a conflict; the state change at marking
  readable conflicts with it. Marking readable reads the queue without snapshot.
  A drain clears an entry with a read conflict on its key. Removing the first
  strands an entry after the index is readable; removing the second loses a
  queued write when the queue is cleared; both are caught.
- **The index state, not the queue, stops late enqueues.** This confirms the
  comment in `PendingWritesQueue`. With a snapshot read of the state, a write
  can enqueue after marking readable, and the entry is never applied.
- **A rebuild while another indexer is running is safe.** All invariants hold
  when a second indexer rebuilds while the first is running chunks. The rebuild
  clears the range set and every heartbeat, and every chunk reads both with a
  conflict, so a running chunk conflicts with the rebuild. The earlier scan found
  that a rebuild erases a live indexer's heartbeat before it checks the
  heartbeats. That does not matter here: the check cannot see the other
  indexer after the clear, and the conflicts are what stop it. I did not test
  a mutation that removes the chunk's conflicts during a rebuild.
- **A rebuild must clear the range set.** Without it, records stay marked built
  after their entries are gone.
- **Marking readable must check the range set.** For a disabled index it is the
  only thing that stops it from becoming readable with no entries
  (`IndexNotBuiltException`).

### Limits

- One record, and an idempotent index only (the queue refuses anything else).
- A drain transaction applies one entry. The Java batches many entries per
  transaction.
- Not modelled: the queue size counter and limit, the default that disables the
  index when the queue is full (`DISABLE_INDEX_ON_PENDING_WRITE_QUEUE_OVERFLOW`),
  `DELETE_WHERE` entries, the refusal reasons for the queue, and the type
  stamp. Unique indexes are in "Online indexer: unique indexes" below.
- Not modelled, and each can lose queued writes in the Java:
  - Marking readable outside a build: `OnlineIndexer.markReadable` on a fresh
    indexer, `markReadableIfBuilt`, or a direct `FDBRecordStore.markIndexReadable`.
    None of them checks the queue, and marking readable clears it with the
    build data. `OnlineIndexerPendingWriteQueueTest.markReadableFromFreshIndexerKeepsQueuedWrites`
    reproduces this (disabled until fixed).
  - An indexer whose first transaction saw plain `WRITE_ONLY`, when another
    indexer then rebuilds into the queue state and completes the range set.
  - `markIndexWriteOnly(index, WRITE_ONLY)` on a queue-state index changes the
    state without clearing the queue, so `QueueOnlyInQueueState` does not hold
    in the Java.
- A chunk's record scan is a serializable range read. The Java scans at
  snapshot isolation for an idempotent index, with a read conflict only on each
  record it indexes.
- Heartbeat expiry is arbitrary in the first transaction, but a chunk always
  fails on another indexer's heartbeat. In the Java, `checkHeartbeats` honours
  the lease in chunks too, so two indexers can run chunks at the same time
  after expiry; that interleaving is not explored.
- A drain transaction in the Java also checks and updates the heartbeat, which
  adds a conflict on the state key. The Java bounds re-drains by
  `getPendingWriteQueueIndexesMaxDrainAttempts`; the model retries without
  bound. The Java always drains before the mark transaction.

## Online indexer: unique indexes

`OnlineIndexerUnique.tla` models the online build of a unique index and the
`READABLE_UNIQUE_PENDING` state, over the idempotent index model. It follows
`StandardIndexMaintainer.checkUniqueness`, `removeUniquenessViolationsAsync`,
`FDBRecordStore.checkAndUpdateBuiltIndexState` and `IndexStateCommitCheck`.

Keys: the index state, the heartbeat, a range set key and a record per record,
`E(v, r)` the index entry of record `r` for value `v`, and `V(v, r)` the
uniqueness violation of record `r` on value `v`. There are two records and two
index values, so a duplicate needs both records on one value.

How the model follows the Java:

- A user write removes the old entry and adds the new one. Adding reads the
  entries of the value with a serializable range read. A duplicate in a
  readable or pending index throws, so the user write fails. In a write-only
  index it records a violation for each of the two records and does not throw.
- Removing an entry in a write-only or pending index also clears the record's
  violation, then scans the value's violations with a serializable read. If one
  is left, it is an orphan, and the whole value is cleared. In a pending index,
  that also queues the commit check that makes the index readable when no
  violation is left.
- A chunk checks uniqueness the same way, and records violations in a
  write-only index.
- Marking readable needs a complete range set, then scans the violations. With
  a violation it goes to `READABLE_UNIQUE_PENDING` if that is allowed, keeping
  the range set and the violations, else it throws. With none, the state, the
  range set and the heartbeat are cleared.
- A rebuild clears the entries, the violations, the range set and the
  heartbeat. A user write to a disabled index does nothing.

### Properties checked

- `UniqueWhenReadable`: a readable unique index has no violation, and no value
  has two entries.
- `ViolationsMatchDuplicates`: while the index builds, a record has a violation
  on a value exactly when it shares the value with another record.
- `BuiltImpliesIndexed`: the entries of a built record, and of every record in a
  readable index, are exactly the entry for its value.
- `PendingHasViolations`: a pending index has a violation, so resolving the last
  one made the index readable.
- `BuiltOnlyWhileBuilding` and `DisabledHasNoIndexData`.
- The `FDBTransaction` invariants, under `Base` names.

### Run

```sh
java -XX:+UseParallelGC -Xmx8g -cp ~/.local/lib/tla2tools.jar tlc2.TLC \
    -workers auto -config OnlineIndexerUnique.cfg OnlineIndexerUnique.tla
```

| Config | Result | States generated / distinct |
| --- | --- | --- |
| `OnlineIndexerUnique.cfg` (a disabled start, two user writes, 4 transactions) | No error | 7,341,756 / 3,036,899, depth 65 |
| `OnlineIndexerUniqueDuplicateRecords.cfg` (records that already hold a duplicate) | No error | 9,560,133 / 3,857,689, depth 74 |
| `OnlineIndexerUniqueNoPendingState.cfg` (pending not allowed) | No error | 9,560,131 / 3,857,687, depth 74 |
| `OnlineIndexerUniqueContinueWriteOnly.cfg` (a write-only start that continues a build, records that hold a duplicate) | No error | 39,718,480 / 14,002,139, depth 87 |

The witnesses of the pending state and of the automatic transition use a serial
scenario (`ScriptName = "dup"`): the build, then the finish, then a delete. Each
needs about 60 steps in order, which I did not search for exhaustively. The
mutation `BugChunkNoUniquenessCheck` also fails `UniqueWhenReadable` alone, so
the index really becomes readable with a duplicate.

### Witnesses and mutations

| Config | Expected result |
| --- | --- |
| `OnlineIndexerUniqueWitnessViolation.cfg` | Fails `NoViolation`: two writes give two records one value, and violations are recorded. |
| `OnlineIndexerUniqueWitnessPending.cfg` | Fails `NeverPending`: a build over a duplicate goes to `READABLE_UNIQUE_PENDING`. A serial scenario. |
| `OnlineIndexerUniqueWitnessAutoReadable.cfg` | Fails `NoAutoReadable`: deleting one duplicate makes the pending index readable. A serial scenario. |
| `OnlineIndexerUniqueWitnessRejectedWrite.cfg` | Fails `NoRejectedWrite`: a duplicate write to a readable index is rejected. |
| `OnlineIndexerUniqueWitnessReadable.cfg` | Fails `NeverReadableAfterBuild`: a build over distinct records finishes. |
| `OnlineIndexerUniqueBugChunkNoUniquenessCheck.cfg` | Fails `ViolationsMatchDuplicates`: a chunk does not check uniqueness, so no violation is recorded. |
| `OnlineIndexerUniqueBugUserScanSnapshot.cfg` | Fails `UniqueWhenReadable`: a user write reads the entries of its value at snapshot isolation, so two concurrent writes of one value both commit in a readable index. |
| `OnlineIndexerUniqueBugFinishNoViolationScan.cfg` | Fails `UniqueWhenReadable`: marking readable does not look for violations, so an index with a duplicate becomes readable. |
| `OnlineIndexerUniqueBugNoAutoReadable.cfg` | Fails `PendingHasViolations`: resolving the last violation does not make the index readable. This is the behavior before PR 4828. A serial scenario. |
| `OnlineIndexerUniqueBugKeepOrphanViolation.cfg` | Fails `ViolationsMatchDuplicates`: removing a violation leaves the last orphan one. A serial scenario. |

### What the checks show

- **Uniqueness depends on one conflict.** A user write reads the entries of its
  value with a serializable range read. Two concurrent writes of one value then
  conflict. At snapshot isolation both commit, and a readable index holds a
  duplicate. This is the only guard for a readable index.
- **Marking readable must look for violations.** It is the only thing that keeps
  an index with a duplicate from becoming readable. A chunk that does not record
  violations defeats it, as the first mutation shows.
- **The automatic transition holds.** In every run the model reaches,
  a pending index has a violation, so resolving the last violation makes the
  index readable. Without the commit check, the pending index would stay
  pending with no violation.
- **The orphan clear matters.** If removing a violation leaves the last orphan,
  a record keeps a violation for a duplicate that is gone.
- I found no bug in the Java.

### Limits

- Two records, so a group of three or more duplicates is not checked. The Java
  records a violation pair for each other record, and clears a value only when
  one violation is left.
- Marking a pending index readable, and an index that stops being unique, are
  not modelled. A pending start is not reached: no initial state is pending.
  The model's `T0Step` has a dead branch that fails on a pending start; the
  Java (`OnlineIndexer` policy `MARK_READABLE`) tries to mark it readable
  instead.
- A save that does not change the indexed value is a no-op for the index in
  the Java (`StandardIndexMaintainer.update` drops unchanged entries). The
  model removes and re-adds the entry. In a pending index with a duplicate,
  that rejects a write the Java accepts; elsewhere it only adds conflicts.
- A chunk's record scan is a serializable range read. The Java scans at
  snapshot isolation for an idempotent index, with a read conflict only on each
  record it indexes. The uniqueness read is serializable on both sides, so this
  is believed safe, but it is not checked.
- Marking pending keeps the heartbeat in the model; the Java clears it before
  marking readable or pending. No invariant mentions the heartbeat.
- The queue state, the tracking state and non-idempotent unique indexes are not
  combined with this model.
- The commit check is a step at the end of the user write. In the Java it runs
  at commit, after all of the transaction's writes.

## Online indexer: mutual indexing

`OnlineIndexerMutual.tla` models a mutual build (`IndexingMutuallyByRecords`):
several indexers build one index at once, each on fragments of the record key
space that it chooses itself. The index is a counting aggregate, as in
`OnlineIndexerCounting.tla`, so a record indexed twice is a double count.

How the model follows the Java:

- Each indexer computes its own fragment boundaries, and they are not
  coordinated, so fragments of two indexers can overlap without being equal.
  The model lets a chunk take any run of records as its fragment.
- A chunk lists the missing ranges of the whole range set, with no conflict.
  The Java reads them through `context.ensureActive()`, which does add a read
  conflict range, but the listing runs in an outer transaction that writes
  nothing, so its commit checks no conflicts. The fragment is built in inner
  transactions nested in that outer one, so in the Java the listing is read at
  an older version than the slice; the model reads both at one version. The
  listing only chooses a fragment and decides "nothing missing", and marking
  readable checks the range set again, so this is believed safe.
  If nothing is missing, the scan is over. Otherwise it takes its fragment, reads
  only the slice of the range set that the fragment covers
  (`firstMissingRangeAsync(begin, end)`), indexes the first missing records of
  the slice, adds one delta for them, and inserts their range into the range set
  with `RangeSet.insertRange(requireEmpty)`. `insertRange` always reads the
  range with a serializable conflict, whatever `requireEmpty` is;
  `requireEmpty` only limits the scan and decides whether to write.
- A chunk never reads the heartbeats. In a mutual build the heartbeat is only
  written (`allowMutual`). A second indexer joins with an equal stamp and no
  heartbeat check.
- Every indexer that finds nothing missing calls `markIndexReadable`. A second
  finisher finds the index readable and does nothing. A chunk that finds the
  index already readable ends the build without an error. In the Java,
  `expectedIndexStatesOrThrow` throws `UnexpectedReadableException` before the
  chunk runs, the transaction is abandoned, and the mutual build handles the
  exception as done; the model has the chunk commit nothing.
- A conflict between two chunks makes the indexer jump to another fragment
  (PR 2088). The model only has the abort and the retry. In the Java the
  conflict is swallowed and the chunk is not retried. If the next listing finds
  the same fragment and range, `anyJumperSaysBuild` rethrows the stored
  exception, and nothing clears it on that path, so a conflict not caused by the
  range set (for example a user write to a scanned record) may end the build
  once the retries run out. This is not checked by a test.
- User writes use the range set, as in the counting model.

### Properties checked

- `AggregateMatches`: in every committed version, the aggregate equals the sum
  over the records the index covers: all of them when readable, the built ones
  while it builds. A record counted twice or not at all breaks it.
- `BuiltOnlyWhileBuilding`: the range set exists only while the index builds.
- The `FDBTransaction` invariants, under `Base` names.

### Run

```sh
java -XX:+UseParallelGC -Xmx8g -cp ~/.local/lib/tla2tools.jar tlc2.TLC \
    -workers auto -config OnlineIndexerMutual.cfg OnlineIndexerMutual.tla
```

| Config | Result | States generated / distinct |
| --- | --- | --- |
| `OnlineIndexerMutual.cfg` (two indexers, a write-only start with a record, 4 transactions) | No error | 163,401,650 / 60,324,633, depth 75; about 21 minutes |
| `OnlineIndexerMutualRelaxSliceConflict.cfg` (3 transactions) | No error | 1,759,783 / 802,760, depth 63 |
| `OnlineIndexerMutualRelaxInsertConflict.cfg` (3 transactions) | No error | 1,759,897 / 802,444, depth 63 |
| `OnlineIndexerMutualReadableStart.cfg` (two indexers start from a readable index: both rebuild, or one rebuilds and the other joins; 4 transactions) | No error | 23,856,129 / 9,449,009, depth 65 |

The witnesses and mutations use three transactions, which is enough for two
concurrent chunks and one more.

### Witnesses, mutations and safeguard checks

| Config | Expected result |
| --- | --- |
| `OnlineIndexerMutualWitnessBothIndexersBuilt.cfg` | Fails `NoBothIndexersBuilt`: chunks of two indexers both build records. |
| `OnlineIndexerMutualWitnessReadable.cfg` | Fails `NeverReadable`: a mutual build finishes. |
| `OnlineIndexerMutualWitnessChunkConflict.cfg` | Fails `NoChunkConflictAbort`: a chunk aborts on a conflict with another indexer. |
| `OnlineIndexerMutualWitnessEndedByReadable.cfg` | Fails `NoIndexerEndedByReadable`: one party marks the index readable, and an indexer finds it readable and ends its build without marking it. |
| `OnlineIndexerMutualBugNoSliceNoInsertConflict.cfg` | Fails `AggregateMatches`: neither the slice read nor the insert read has a conflict, so two indexers index one record and add its value twice. |
| `OnlineIndexerMutualBugUserNoRangeSetConflict.cfg` | Fails `AggregateMatches`: a user write reads the range set at snapshot isolation and skips a record a chunk then builds. |
| `OnlineIndexerMutualBugChunkNoRecordConflict.cfg` | Fails `AggregateMatches`: a chunk scans at snapshot isolation with no read conflict. |
| `OnlineIndexerMutualBugFinishNoRangeCheck.cfg` | Fails `AggregateMatches`: `markReadable` does not check the range set. |
| `OnlineIndexerMutualRelaxSliceConflict.cfg` | Passes: the slice is read at snapshot isolation, and the insert read still separates two chunks. |
| `OnlineIndexerMutualRelaxInsertConflict.cfg` | Passes: the insert has no read conflict, and the slice read still separates two chunks. |

### What the checks show

- **In a mutual build, two chunks are kept apart twice, by the range set alone.**
  The chunk's read of its slice, and the insert's read of its range, each
  conflict with the other indexer's insert whenever the two ranges overlap.
  Either alone is enough, even when the fragments overlap only in part. Only
  removing both double counts. A non-mutual build has a different second guard,
  the read of the heartbeats; a mutual build has no heartbeat check, so both of
  its guards are on the range set.
- **The ignored result of `insertRanges` is not represented.** The Java ignores
  the boolean that says the range to insert was not empty. In the model an
  insert simply writes the range keys, and an overlap with another indexer is a
  conflict, so the model does not test the case of a silent false result.
- **Several indexers finish safely.** Marking readable twice, or a chunk that
  finds the index readable, ends without error and without changing the index.
- I found no bug in the Java.

### Limits

- Two records and two indexers. A fragment can be any run of the two records,
  so fragments can be equal, nested or overlapping, but a larger key space is
  not checked.
- Fragments are not iterated in the Java's order (a prime step from a random
  start, in three passes: full, any, recover). The model lets an indexer take any
  fragment at each chunk, which includes every order. The third pass, which
  throws, is not modelled.
- The mutual build of an index that is not a counting aggregate, a unique index,
  or one with tracking is not combined with this model.
- The conversion of a by-records build to a mutual build
  (`BY_RECORDS_TO_MUTUAL`) and the fallback to a records scan are not modelled.
- One target index. With several targets, the Java reads only target 0's range
  set for the slice; the others are protected only by the insert's conflict.
- `ReadableStart` rebuilds a readable index, which needs `ifReadable = REBUILD`.
  With the default `CONTINUE`, the Java does not build a readable index.
- `BuiltOnlyWhileBuilding` holds on the modelled paths only:
  `uncheckedMarkIndexReadable` and `READABLE_UNIQUE_PENDING` leave the range
  set in place.

## Online indexer: multi-target builds

`OnlineIndexerMultiTarget.tla` models a multi-target build
(`IndexingMultiTargetByRecords`): one scan of the records builds two counting
indexes at once. The first target, the one whose name sorts first, is the
primary. Both indexes are counting aggregates, as in
`OnlineIndexerCounting.tla`, so a record indexed twice is a double count.
Target 2 covers all records, or only some of them (`Cover2`), as indexes on
different record types do.

How the model follows the Java:

- The first transaction (`handleStateAndDoBuildIndexAsync`) reads both states.
  Both readable: both are rebuilt in one transaction, so both states, both
  aggregates and both range sets are reset together. That is the
  `ifReadable = REBUILD` policy; with the default `CONTINUE`, the Java builds
  nothing. The usual start, a disabled index (default `ifDisabled = REBUILD`),
  is not modelled but rebuilds the same way. Both write-only: the build
  continues. Any other mix: `ValidationException`.
- A chunk reads both states (`expectedIndexStatesOrThrow`). All readable or a
  mix ends the build with an exception. It takes the next missing range from the
  range set of the primary only, scans those records, and adds one delta to each
  target that covers each record.
- The chunk then inserts the range into each range set with
  `insertRange(requireEmpty)`. The insert into the follower reads its range and
  writes nothing if any part is already built. The Java ignores that result, and
  the model does too, so the delta is added either way. The model writes the
  primary's range blindly; in the Java the primary also goes through
  `insertRange`, which always adds a read conflict over the range.
- A user write maintains each target on its own: it reads that target's state
  and, if the target is write-only, that target's range key for the record.
- Marking readable is one transaction for each target, and they run in parallel.
  A target that fails (the range set is not complete) does not stop the others.
- The indexer process may stop and start again (`MaxRestarts`). It starts with
  the first transaction. The model has no special case for a readable primary
  with a write-only follower: that mix is an exception. In the Java, with the
  default `ifReadable = CONTINUE`, a readable primary makes the first
  transaction return before the follower's state is checked, and `buildIndex`
  reports success with the follower still write-only.

### Properties checked

- `AggregateMatches`: in every committed version, each aggregate equals the sum
  over the records it covers: all when its index is readable, the built ones
  while it builds.
- `BuildDataOnlyWhileBuilding`: a range set exists only while its index builds.
- The `FDBTransaction` invariants, under `Base` names.

### Run

```sh
java -XX:+UseParallelGC -Xmx8g -cp ~/.local/lib/tla2tools.jar tlc2.TLC \
    -workers auto -config OnlineIndexerMultiTarget.cfg OnlineIndexerMultiTarget.tla
```

| Config | Result | States generated / distinct |
| --- | --- | --- |
| `OnlineIndexerMultiTarget.cfg` (one record, a seeded start, 5 transactions, one user write, one restart) | No error | 5,155,690 / 1,408,844, depth 71 |
| `OnlineIndexerMultiTargetWide.cfg` (two records, both targets cover both, 4 transactions) | No error | 9,861,101 / 3,565,607, depth 70 |
| `OnlineIndexerMultiTargetSubset.cfg` (two records, target 2 covers only record 2, 4 transactions) | No error | 9,861,101 / 3,565,607, depth 70 |
| `OnlineIndexerMultiTargetRelaxChunkNoRangeSetConflict.cfg` | No error | 4,804,228 / 1,691,257, depth 65 |

### Witnesses, mutations and safeguard checks

| Config | Expected result |
| --- | --- |
| `OnlineIndexerMultiTargetWitnessBothReadable.cfg` | Fails `NeverBothReadable`: a build finishes. |
| `OnlineIndexerMultiTargetWitnessPartialReadable.cfg` | Fails `NoPartialReadable`: one target is readable and the other is write-only. |
| `OnlineIndexerMultiTargetWitnessRestartFailure.cfg` | Fails `NoRestartFailure`: after that state, a restarted build ends in its first transaction. |
| `OnlineIndexerMultiTargetWitnessChunkConflict.cfg` | Fails `NoChunkConflictAbort`. |
| `OnlineIndexerMultiTargetWitnessWriterConflict.cfg` | Fails `NoWriterConflictAbort`. |
| `OnlineIndexerMultiTargetWitnessWriteDuringBuild.cfg` | Fails `NoWriteDuringBuild`: a user write maintains a write-only target. |
| `OnlineIndexerMultiTargetWitnessSkippedFollowerInsert.cfg` | Fails `NoSkippedFollowerInsert`: a chunk inserts the primary range and skips the follower (skewed start only). |
| `OnlineIndexerMultiTargetBugSkewedStart.cfg` | Fails `AggregateMatches`: see below. |
| `OnlineIndexerMultiTargetBugFinishNoRangeCheck.cfg` | Fails `AggregateMatches`: marking readable skips the range set check. |
| `OnlineIndexerMultiTargetBugChunkNoRecordConflict.cfg` | Fails `AggregateMatches`: the chunk scans at snapshot isolation. |
| `OnlineIndexerMultiTargetBugUserNoRangeSetConflict.cfg` | Fails `AggregateMatches`: a user write reads a range set with no read conflict. |
| `OnlineIndexerMultiTargetRelaxChunkNoRangeSetConflict.cfg` | Passes: the chunk reads the primary range set at snapshot isolation. |

### What the checks show

- **Targets stay equal only because their range sets move together.** The chunk
  reads the primary's range set alone, and it adds the delta to the follower
  even when the follower's insert is skipped. In the skewed start, the follower
  has a range that the primary lacks, and the chunk counts those records in the
  follower a second time. A build can reach this state only if the range sets of
  the targets differ at the start. Every Java path that I read writes them
  together, so I found no way to reach it. Only the state check and the stamp
  check guard the start. In the modelled skew the follower has more built than
  the primary, so its range set ends complete, marking readable succeeds, and
  the double count is never detected. `IndexNotBuiltException` at marking
  readable would catch only a follower that lacks ranges the primary has. The
  Java comments that say a mismatch "would be caught during indexing"
  (`IndexingBase`) and that "each inserted range is validated as empty"
  (`IndexingMultiTargetByRecords`) overstate this: the `insertRange` result is
  discarded. The skewed start is a hypothetical, not a reported bug.
- **A user write needs its range set read conflict.** As in the mutual model,
  without it a user write that saw a record unbuilt can commit after the chunk counted the old value,
  and its change is lost.
- **A multi-target build does not finish atomically.** Each target is marked
  readable in its own transaction. If the process stops between them, one target
  is readable and the other is write-only. Either target can finish first. If
  the follower is readable and the primary write-only, a restart fails in its
  first transaction with a state mismatch. If the primary is readable, a restart
  with the default policy returns success without building or marking the
  follower; with `ifReadable = MARK_READABLE` it marks readable instead. The
  Java handles a mix of readable and
  write-only targets (`UnexpectedReadableException(false)`) only for mutual
  builds. The build can be completed by calling `markReadable` for the
  remaining target. This is a real gap in recovery, not a loss of data.
- **The chunk read of the primary range set is redundant with one indexer.**
  The model has no second indexer, so it does not show whether it is needed
  with two. The Relax config also leaves out the primary insert's own read
  conflict, which the Java always has, so it shows less than it seems: no code
  variant drops the listing conflict and the insert conflict together.
- I found no bug in the Java that causes a wrong index.

### Limits

- Two targets, one or two records, one indexer. Several indexers on a
  multi-target build are not combined with this model. Heartbeats are not
  modelled.
- Both targets are counting indexes. Idempotent targets, tracking, queue,
  unique, and synthetic targets are not combined with this model. One
  non-idempotent target makes the whole scan serializable. The model shows only
  that case.
- A start with one target readable and one write-only, and the policy options
  for it, are not modelled. The model fails on any mix. In the Java, a readable
  primary returns success with the default `ifReadable = CONTINUE`, and marks
  readable with `ifReadable = MARK_READABLE`.
- The type stamp is not combined with this model; see "Online indexer: type stamp
  and mismatch policies".
- `Subset` and `Wide` have equal state counts. A one-to-one map between their
  states explains this, because a target's delta is determined by the rest of
  the state. I did not check this further.

## Online indexer: type stamp and mismatch policies

`OnlineIndexerStamp.tla` models the indexing type stamp: a record saved with the
range set that names the method of the build (`IndexBuildIndexingStamp`). It
decides when a build may continue the ranges of an earlier build. The model has
no index data. It has the index state, the stamp, and a range set whose built
keys carry a kind: by records or mutual (`BR`), or by index (`BI`). The two
kinds do not mix, because a by-index range is a range of the source index, not
of the primary keys.

How the model follows the Java:

- Methods: `R` (by records), `M` (mutual) and `I` (by index). Two indexers each
  ask for a method (`Meth1`, `Meth2`). A stamp has the method, and `!` when it is
  blocked.
- The policy is the default but for the mismatch, conversion and unblock
  switches: `ifWriteOnly` is `CONTINUE`, record scans are allowed, and a
  readable index is treated as the Java treats a disabled one (`ifDisabled`
  `REBUILD`). With the default `ifReadable` `CONTINUE`, the Java does not build a
  readable index at all, so the model's readable start allows more behaviours.
- The first transaction (`setIndexingTypeOrThrow`). A readable index, or a
  write-only index that the policy rebuilds, is cleared and gets the new stamp.
  A write-only index is continued, and the saved stamp decides in the Java order:
  equal (no change); blocked (throws unless the policy allows unblock); equal
  but for the block (overwrite); an allowed conversion between by records and
  mutual; the fallback overwrite, only if no range is built; otherwise
  `PartlyBuiltException`. A missing stamp counts as by records: another method
  may take it only if no range is built.
- Each chunk reads the stamp with a conflict (`validateTypeStamp`) and compares
  only the method. A missing stamp passes for a by-records chunk only. A blocked
  stamp fails. With `SourceUnusable`, a by-index chunk may instead throw
  `UnusableSourceIndexException` (`validateSourceOrThrowEx`: the source index is
  not scannable, or does not fit the target). The model makes this a free
  choice on each by-index chunk, not a state of the source index.
- Marking readable does not check the stamp. It clears the state, the range set
  and the stamp.
- The catcher (`indexingCatcher`) handles `PartlyBuiltException` by
  `ifMismatchPrevious`. `CONTINUE` falls back to a records scan if the saved
  method is by records, mutual or missing, and continues with the saved by-index
  build for a non-mutual indexer that is not already building by that source
  index (with one source in the model: a by-records indexer). Both are tried
  only if no fallback ran yet (`!state.fallbackToRecordsScan`); after a fallback
  any mismatch throws. `REBUILD` relaunches with the policy `REBUILD` for a
  write-only index. `ERROR` throws.
- The catcher handles `UnusableSourceIndexException` of a by-index build. If the
  catcher had switched to the saved by-index build, it rebuilds by the requested
  method (`ifWriteOnly` `REBUILD`). Otherwise it falls back to a records scan
  if no fallback ran yet. A fallback, from either exception, sets the forced
  stamp overwrite (`enforceStampOverwrite`) on each later attempt.
- The Java ends any relaunch chain after `INDEXING_ATTEMPTS_RECURSION_LIMIT`
  (5) attempts. The model has no such count: the finite `Txns` bound the runs.
- `blockIndexBuilds` and `unblockIndexBuilds` change only a stamp that exists.

### Properties checked

- `NoMixedRanges`: the range set never holds both kinds of ranges.
- `StampMatchesRanges`: a stamp always names the kind of the ranges that exist.
- `ChunkMatchesStamp`: a chunk that commits ran under a stamp of its own method
  that was not blocked, at the version before its commit.
- `BuildDataOnlyWhileBuilding`: the range set and the stamp exist only while the
  index builds.
- The `FDBTransaction` invariants, under `Base` names.

### Run

```sh
java -XX:+UseParallelGC -Xmx8g -cp ~/.local/lib/tla2tools.jar tlc2.TLC \
    -workers auto -config OnlineIndexerStamp.cfg OnlineIndexerStamp.tla
```

| Config | Result | States generated / distinct |
| --- | --- | --- |
| `OnlineIndexerStamp.cfg` (readable start, by records and mutual) | No error | 1,068,806 / 368,043, depth 48 |
| `OnlineIndexerStampPartlyBuiltByIndex.cfg` (by records and by index, `CONTINUE`, source may be unusable) | No error | 834,017 / 277,361, depth 41 |
| `OnlineIndexerStampPartlyBuiltByRecords.cfg` (by index and mutual) | No error | 1,313,341 / 429,152, depth 42 |
| `OnlineIndexerStampLegacy.cfg` (write-only, a range built, no stamp) | No error | 347,987 / 115,225, depth 40 |
| `OnlineIndexerStampNoConversion.cfg` | No error | 811,203 / 266,882, depth 41 |
| `OnlineIndexerStampRebuild.cfg` (`REBUILD`, source may be unusable) | No error | 883,665 / 296,648, depth 41 |
| `OnlineIndexerStampError.cfg` (`ERROR`, source may be unusable) | No error | 777,085 / 253,893, depth 41 |
| `OnlineIndexerStampNoUnblock.cfg` | No error | 1,026,684 / 349,109, depth 48 |

All configs use 5 transactions and two records. `SourceUnusable` is `TRUE` in
the configs with a by-index indexer. In `PartlyBuiltByRecords` and `Legacy` the
by-index indexer always meets a mismatch in its first transaction, so it never
runs a chunk, and the counts do not change.

### Witnesses and mutations

| Config | Expected result |
| --- | --- |
| `OnlineIndexerStampWitnessFinished.cfg` | Fails `NeverFinished`: a build finishes. |
| `OnlineIndexerStampWitnessPartlyBuilt.cfg` | Fails `NoPartlyBuilt`: a transaction raises a mismatch. |
| `OnlineIndexerStampWitnessFallback.cfg` | Fails `NoFallback`: the catcher falls back to a records scan. |
| `OnlineIndexerStampWitnessSourceRelaunch.cfg` | Fails `NoSourceRelaunch`: the catcher continues with the saved by-index build. |
| `OnlineIndexerStampWitnessRebuildRelaunch.cfg` | Fails `NoRebuildRelaunch`: the catcher rebuilds. |
| `OnlineIndexerStampWitnessUnusableFallback.cfg` | Fails `NoUnusableFallback`: a by-index build finds its source index unusable and falls back to a records scan. |
| `OnlineIndexerStampWitnessUnusableRebuild.cfg` | Fails `NoUnusableRebuild`: a by-records indexer continues the saved by-index build, finds the source unusable, and rebuilds by records. |
| `OnlineIndexerStampWitnessConversion.cfg` | Fails `NoConversion`: a stamp changes from mutual to by records. |
| `OnlineIndexerStampWitnessBlocked.cfg` | Fails `NoBlockedStamp`: a stamp is blocked. |
| `OnlineIndexerStampWitnessChunkConflict.cfg` | Fails `NoChunkConflictAbort`: a chunk aborts on a conflict. |
| `OnlineIndexerStampBugStampSnapshotRead.cfg` | Fails `ChunkMatchesStamp`: a chunk reads the stamp at snapshot isolation and commits after a block or a change. |
| `OnlineIndexerStampBugChunkNoValidation.cfg` | Fails `ChunkMatchesStamp`: a chunk does not check the stamp. |
| `OnlineIndexerStampBugSetupNoStampCheck.cfg` | Fails `StampMatchesRanges`: the first transaction overwrites the saved stamp unchecked. |
| `OnlineIndexerStampBugLegacyAnyMethod.cfg` | Fails `StampMatchesRanges`: a write-only index with no stamp is continued by any method. |
| `OnlineIndexerStampRelaxForceNoScanCheck.cfg` | Fails `StampMatchesRanges`: see below. |

### What the checks show

- **The stamp read in a chunk is a required safeguard.** With a snapshot read,
  a chunk that checked the stamp commits after the stamp was blocked or
  changed. The stamp write touches no key that the chunk reads otherwise, so no
  other conflict covers it. This is how a block takes effect on a running build.
- **The check for a missing stamp is required.** A write-only index with no
  stamp and a built range may be continued by a by-records method only. Without
  the check, a by-index build continues over by-records ranges and the range set
  holds both kinds.
- **The check of the saved stamp in the first transaction is required.** Without
  it, a build of another method overwrites the stamp of a partly built index.
- **The "no range is built" check on the fallback overwrite is required.** A
  fallback after a mismatch runs only for a saved method of by records, mutual
  or missing, and those build the same kind of range. But the catcher also falls
  back to a records scan when a by-index build finds its source index unusable
  (`UnusableSourceIndexException`). The stamp is then by index, and ranges of
  the source index may be built. Only `isWriteOnlyButNoRecordScanned` stops the
  records build from taking them over. Without the check, the forced overwrite
  writes a by-records stamp over by-index ranges (`StampMatchesRanges`, depth
  14). With only by-records and mutual indexers the path cannot be reached: the
  earlier version of this config, with those two, passed.
- **Each catcher adjustment ends, but not each by a flag.** Fallback and the
  by-index continuation run only while no fallback ran, and a fallback is set
  once. So after a fallback any mismatch throws. `REBUILD` and the rebuild after
  an unusable source have no such guard: they relaunch again on a later
  mismatch. In the Java `INDEXING_ATTEMPTS_RECURSION_LIMIT` (5) ends such a
  chain. The model checks no bound, only the finite runs.
- I found no bug in the Java.

### Limits

- Only the kind of range (by records or by index) is modelled, not the target
  list of a multi-target or mutual stamp, nor the source index of a by-index
  stamp. The conversion rules that depend on target lists (the same targets, or a
  single target) are reduced to one switch, `AllowConversion`. The model cannot
  show why `MULTI_TARGET_TO_SINGLE` needs the shapes the Java lists.
- No user writes. The Java maintainer reads the stamp on each user write to a
  write-only index and chooses by-records or by-index maintenance. A stamp that
  changes between a user write and a chunk is not checked.
- A block has no expiry. The Java treats an expired block as not blocked.
- A block id is not modelled: any unblock removes the block.
- The scrubber stamp (`SCRUB_REPAIR`) is not modelled.
- The by-index build is only a different kind of range, with one source index.
  A change of source index is not modelled. An unusable source index is a free
  choice on each by-index chunk, so a source can be unusable for one chunk and
  usable for the next. `forbidRecordScan` is not modelled.
- No heartbeats, and no index data, so a double count is not checked here.

## RangeSet spec

`RangeSet.tla` models the `RangeSet` of `fdb-extensions`, which the online
indexer uses as its range set. The online indexer specs treat it as one key for
each record. This spec models the real structure and checks it as a data
structure: an entry `begin -> end` for each stored range, and `insertRange`,
`contains`, `missingRanges` and `clear` in concurrent transactions.

How the model follows the Java:

- The key space is a few points. A range is `[b, e)`. The entry of a range is the
  key of its begin, and its value is the end.
- `insertRange` adds a read conflict range over `[begin, end)`. It then reads, at
  snapshot isolation, the last entry at or before `begin` and the entries that
  begin inside the range. With `requireEmpty` it returns false if anything
  overlaps; otherwise it writes one entry, and if the entry before it ends at
  `begin`, it extends that entry and adds a read conflict on it. Without
  `requireEmpty` it writes one entry for each gap, and returns whether it wrote.
  Each write adds a write conflict range over the points it adds.
- `contains` adds a read conflict on the one key, then reads the entry before it
  at snapshot isolation. A snapshot check can add the conflict later
  (`addReadConflictKey`).
- `missingRanges` adds a read conflict range over `[begin, end)` and returns the
  gaps, cut at the limit. The gap search is the same walk as the one in
  `insertRange`, and the model uses one function for both, written from the
  Java loops.
- `contains` and `missingRanges` add their conflicts only when the transaction
  they are given is not a snapshot view (`addReadConflict*IfNotSnapshot`). The
  model passes a serializable transaction, as `IndexingRangeSet` does
  (`ensureActive()`).
- A reader that depends on an answer writes a key after it (`OK(t)`), so that
  its commit is checked for conflicts. A read-only commit is never checked.
- The chunk is the indexer's pattern: the first missing range of the whole key
  space, then `insertRange(requireEmpty)` of a prefix of it, in one transaction.

### Properties checked

- `Disjoint`: the entries are valid and no two cover the same point.
- `ResultCurrent`: the result of each committed transaction is the abstract
  operation on the set of covered points at the version before its commit. This
  holds for `contains`, for `missingRanges` (against a gap list computed from the
  set alone), and for both kinds of `insertRange`.
- `ReadOnlyInsertCurrent`: the answer of an insert that returns false is true
  at its read version. That such an insert writes nothing follows from how the
  actions are written; it is not checked.
- `InsertEffect`: a commit adds its range to the covered points and changes
  nothing else; reads change nothing.
- `ChunkInsertsEmpty`: the range that a chunk inserts is empty when the chunk
  commits.
- The `FDBTransaction` invariants, under `Base` names.

### Run

```sh
java -XX:+UseParallelGC -Xmx8g -cp ~/.local/lib/tla2tools.jar tlc2.TLC \
    -workers auto -config RangeSet.cfg RangeSet.tla
```

| Config | Result | States generated / distinct |
| --- | --- | --- |
| `RangeSet.cfg` (three points, three transactions) | No error | 7,560,207 / 3,387,573, depth 66; about 1 minute |
| `RangeSetLimit1.cfg` (`missingRanges` limited to one gap) | No error | 7,560,207 / 3,387,573, depth 66 |
| `RangeSetSnapshotThenConflict.cfg` (snapshot `contains`, then `addReadConflictKey`) | No error | 7,560,207 / 3,387,573, depth 66 |
| `RangeSetRelaxConsolidateConflict.cfg` | No error | 7,560,207 / 3,387,573, depth 66 |
| `RangeSetWithClear.cfg` (the set may be cleared) | No error | 8,161,194 / 3,681,026, depth 66 |
| `RangeSetPoints4.cfg` (four points, three transactions) | No error | 29,368,738 / 13,226,106, depth 66; about 6 minutes |

A run with four transactions did not finish in 13 minutes and is not included.

### Witnesses and mutations

| Config | Expected result |
| --- | --- |
| `RangeSetWitnessInsertRefused.cfg` | Fails `NoInsertRefused`: an insert with `requireEmpty` finds the range taken and returns false. |
| `RangeSetWitnessConsolidation.cfg`, `RangeSetWitnessConsolidationByInsert.cfg` | Fail: a chunk, and a plain insert, extend the entry before them. |
| `RangeSetWitnessAdjacentEntries.cfg` | Fails `NoAdjacentEntries`: two entries touch. |
| `RangeSetWitnessTwoGaps.cfg` | Fails `NoTwoGaps`: one insert fills two gaps (four points). |
| `RangeSetWitnessTruncatedMissing.cfg` | Fails `NoTruncatedMissing`: a committed `missingRanges` returns fewer gaps than existed at its commit version, because of its limit. |
| `RangeSetWitnessConflictAbort.cfg` | Fails `NoConflictAbort`: a transaction aborts on a conflict. |
| `RangeSetWitnessClearWithEntries.cfg` | Fails `NoClearWithEntries`: a clear removes entries. |
| `RangeSetBugContainsSnapshot.cfg` | Fails `ResultCurrent`: `contains` at snapshot isolation with no conflict added. |
| `RangeSetBugInsertNoReadConflict.cfg` | Fails `ResultCurrent`: `insertRange` adds no read conflict range. |
| `RangeSetBugInsertNoWriteConflict.cfg` | Fails `ResultCurrent`: `insertRange` adds no write conflict range. |
| `RangeSetBugMissingNoConflict.cfg` | Fails `ResultCurrent`: `missingRanges` and the chunk add no read conflict range. |
| `RangeSetRelaxConsolidateConflict.cfg` | Passes: see below. |

### What the checks show

- **The data structure is correct under concurrency, at this size.** Every
  result equals the abstract operation at the commit version, the entries stay
  disjoint, and an insert adds exactly its range.
- **Each of the conflict ranges is required.** Removing the read conflict range
  of `insertRange`, its write conflict range, the read conflict range of
  `missingRanges`, or the conflict of `contains` gives a wrong answer in at least
  one run. A snapshot `contains` is safe only if the conflict is added after it.
- **The read conflict on the entry that a consolidating insert extends is not
  needed, at this size.** Without it the state graph has the same number of
  states as with it, which is strong evidence, though not a proof, that it never
  causes an abort with three points and three transactions. A hand argument
  supports the conclusion in general: the read conflict range over the new
  range, the write at the entry before, and a clear of the whole subspace
  already cover every reader and writer of the points that change. This is a
  redundant safeguard, and a cheap one.
- **The set is not always in its smallest form.** Two entries can touch, for
  example when two inserts run side by side. No result depends on this.
- **A chunk never inserts into a range that is already built.** In the chunk's
  own transaction the missing range and the insert are consistent, so the result
  that the Java ignores is always true there. A false result needs the two reads
  to come from different range sets, as in the multi-target model.
- I found no bug in the Java.

### Limits

- Three or four points, three transactions. Real keys are byte strings, and an
  insert there can begin or end at keys that do not exist in the model.
- One operation in each transaction, except the chunk. A user write that checks
  `contains` of several records, and an indexer that inserts several ranges, are
  not combined.
- `isEmpty` and `rep` are not modelled. `missingRanges` is checked for every pair of
  bounds, with the limit 1 or no limit in separate configs.
- The key checks (a key outside `[\x00, \xff)`) and the inverted range check are
  not modelled. `insertRange` checks only `begin`, so an `end` above `\xff` is
  accepted and can create an entry past `FINAL_KEY`, which `isEmpty` and
  `contains` do not expect.
- Empty ranges and odd limits are outside the model, which needs `a < z` and a
  limit of at least 1. In the Java, `insertRange` with `begin == end` returns
  false with no transaction work, so with `requireEmpty` an empty span is
  "refused". `missingRanges` accepts `begin == end`, and a limit of 0 or less
  still returns one range, because the count is checked only after the first
  result.
- The chunk inserts a prefix of the gap. The reverse by-index indexer
  (`IndexingByIndex`) inserts `[continuation, rangeEnd)`, a suffix, which never
  consolidates and leaves the set fragmented; that case is not checked.
- The asynchronous reads are modelled as steps of one transaction. A read that
  finishes after a write in the same transaction is not modelled.

## gRPC session spec

`GrpcSession.tla` models the transactional (autoCommit off) session between the
Relational JDBC client and server over one gRPC stream. It does not use
`FDBTransaction`: the embedded commit is abstracted as "succeeds or fails".

It follows these classes:

- Client: `JDBCRelationalConnection` (`setAutoCommit`, `execute`, `commit`,
  `rollback`, `setSchema`, `close`) and `StatefulServerConnection`
  (`sendRequest`, the response queue, the 30 second timeout).
- Server: `TransactionRequestHandler` (`onNext`, `onError`, `onCompleted`),
  `TransactionalToken`, and the transactional methods of `FRL`
  (`createTransactionalToken`, `transactionalCommit`, `enableAutoCommit`,
  `transactionalClose`).
- The embedded connection (`EmbeddedRelationalConnection`): commit and
  rollback need an active transaction, `setAutoCommit(true)` commits it, and
  `close` rolls it back.

SQL errors come back as response payload and keep the stream open. A
`RuntimeException` ends the stream. A client timeout closes the stream with an
error.

### Properties checked

- `AckedCommitDurable`: every write the client was told committed is in the
  database.
- `RolledBackAbsent`: no write the client was told rolled back is in the
  database.
- `NoPhantomCommit`: only writes whose transaction the client asked to commit
  are committed. A closed stream rolls back and never commits.
- `CleanClose`: a closed handler holds no token and no transaction.
- `SchemaConsistency` and `NoMismatch`: see the candidate issues below.

### Corrections to the first scan

The first scan of this code listed two risks. Neither holds in the current
code:

- A commit with a null token does not throw a `NullPointerException`.
  `FRL.assertValidToken` rejects it with a `SQLException` ("Transaction was not
  initialized"), which is returned to the client as payload.
- An expired token does not silently start a new transaction in the middle of a
  session. `TransactionalToken.expired()` is true only after `close()`, and
  `close()` runs only when the stream ends (`onError`, `onCompleted`). The
  `transactionalToken.expired()` branch in `TransactionRequestHandler` is
  faithful in the model and unreachable.

### Candidate issues

These are found in the model and confirmed by reading the code, not against a
running server. Each needs a test.

- **A schema change after the first statement is not applied.**
  `JDBCRelationalConnection.setSchema` only sets a client field.
  `TransactionRequestHandler` reads the request's database and schema only in
  `createTransactionalToken`, when the first statement of the session arrives.
  `FRL.executeInternal` does not reapply it. After `setSchema` in autoCommit=off
  mode, later statements in the same stream still run against the first schema.
  The request's database and connection options are dropped the same way.
  `GrpcSessionSchemaChange.cfg` shows it as a `SchemaConsistency` violation.
  The main configs do not change the schema.
- **Two threads sharing one connection can swap responses.**
  `StatefulServerConnection.sendRequest` is not synchronized, and the response
  queue pairs a response with a request by order only. If two threads each have
  a request outstanding, the thread that polls first takes the first response,
  which may belong to the other thread. Two threads calling `onNext` on the
  request observer at once also break gRPC's rule that a stream observer is
  not thread-safe. Responses of the same kind are swapped silently; different
  kinds fail with "Wrong kind of response". `GrpcSessionTwoThreads.cfg` shows it
  as a `NoMismatch` violation. It matters only if one connection is used by
  several threads at once.

### Paths the model leaves out

- **A failed statement is not free of side effects.** The model's
  `HandleExec` leaves the transaction unchanged on an error. With autoCommit
  off, `AbstractEmbeddedStatement.executeInternal` starts the transaction before
  running and rolls back on error only when `canCommit()` is true, which it is
  not here. A failed multi-row DML can leave some rows in the transaction, and a
  later commit makes them durable, which the model's `NoPhantomCommit` would not
  allow. A commit after a failed first statement also succeeds in the code but
  is an error in the model.
- **Cleanup after a server `RuntimeException` may not run.** `ServerInternalError`
  closes the token at once. In the code, `onNext` rethrows a
  `StatusRuntimeException`, which the interceptor turns into a server-side
  close. gRPC does not then call `onError` or `onCompleted` on the request
  observer, so `closeConnectionIfExists` may never run, and the embedded
  connection and its transaction would leak. This needs a test before
  `CleanClose` can be relied on for that path.
- **Token creation and close can fail.** The model always creates a live token.
  In the code, a failed `createTransactionalToken` leaves the token null, so the
  next statement retries with its own schema; if `setAutoCommit(false)` fails
  inside it, the connection leaks. A failed `EmbeddedRelationalConnection.close`
  leaves `TransactionalToken` holding the connection, and the failure is only
  logged.
- **The client is stuck after a timeout or stream error.** The client stays in
  transactional mode. Every later call, including `setAutoCommit(true)`, throws
  an unchecked `IllegalStateException` from `checkClosed`, and `autoCommit`
  stays false. The model matches this, but it is a usability issue.
- `EnterTxnMode` allows only one server handler at a time.

### Run

Run from `docs/tla/`. Add `-metadir <temporary directory>` to keep the
`states/` directory out of the source tree.

```sh
java -XX:+UseParallelGC -Xmx8g -cp ~/.local/lib/tla2tools.jar tlc2.TLC \
    -workers auto -config GrpcSession.cfg GrpcSession.tla
```

| Config | Result | States generated / distinct |
| --- | --- | --- |
| `GrpcSession.cfg` (1 thread, 2 writes) | No error | 7,601 / 3,619, depth 24 |
| `GrpcSessionLarge.cfg` (1 thread, 3 writes, 8 requests) | No error | 61,432 / 28,342, depth 30 |

### Reachability witnesses, mutations and candidate issues

These configs are expected to fail.

| Config | Expected failure |
| --- | --- |
| `GrpcSessionWitnessAckedCommit.cfg` | `NothingAcked`: the client is told a commit succeeded. |
| `GrpcSessionWitnessAckedRollback.cfg` | `NoRollbackAcked`: the client is told a rollback succeeded. |
| `GrpcSessionWitnessCommitFailure.cfg` | `NoCommitFailure`: a server commit fails and the client gets an error. |
| `GrpcSessionWitnessUnknownCommit.cfg` | `NoUnknownCommit`: the server commits work the client asked to commit, but the client was never told. |
| `GrpcSessionBugCloseCommits.cfg` | `NoPhantomCommit`: closing the token commits the open transaction instead of rolling it back. |
| `GrpcSessionBugEnableAutoCommitSkipsCommit.cfg` | `AckedCommitDurable`: enabling autoCommit does not commit, so acknowledged work is lost. |
| `GrpcSessionSchemaChange.cfg` | `SchemaConsistency`: the candidate issue above. |
| `GrpcSessionTwoThreads.cfg` | `NoMismatch`: the candidate issue above. |

`NoUnknownCommit` is not a bug. When a client times out or the stream breaks
while a commit request is in flight, the client cannot tell whether the commit
happened. This is the usual unknown-result case, and the model shows it is
reachable in this protocol.

## Lucene partitioning spec

`LucenePartitioning.tla` models the partition metadata of a partitioned Lucene
index on top of `FDBTransaction`: user saves and deletes, and rebalance
transactions that split or remove partitions. It follows `LucenePartitioner`
(`addToAndSavePartitionMetadata`, `decrementCountAndSave`,
`assignPartitionInternal`, `processPartitionRebalancing`,
`moveDocsFromPartition`, `removeEmptyPartition`) and
`LuceneRepartitionPlanner.determineRepartitioningAction`.

Keys:

- `M(k)`: the partition metadata keyed by the partition's `from`. The value is
  the partition id, `to` and the count. A partition key is the pair
  (partitioning value, primary key); the model orders the pairs as one integer.
- `L(p, d)`: document `d` in the Lucene directory of partition `p`.
- `K(p)`: the directory lock and file id sequence of partition `p`. Every
  user writer of a partition reads and writes it; the model's rebalance only
  writes it (see below).
- `R(d)`: the record of document `d`.

How the model follows the Java:

- A save deletes the old copy (a read of all the partition metadata, a delete
  from the old key's partition, a count decrement), then adds the new copy: a
  limited reverse scan finds the partition with the largest `from` <= key, with
  a read conflict only on the scanned range; with no such partition the oldest
  is used, or the first is created. The count increments, `from` and `to` only
  widen, and the metadata is re-keyed when `from` changes. In the Java, a save
  deletes the old copy only when the indexed fields changed.
- A rebalance reads all the partition metadata, picks a partition, and either
  removes it (it is empty, has a neighbor, and its directory has no documents)
  or, if its count is over the high watermark, moves its oldest document to the
  older neighbor if that has room, else to a new partition with id max + 1.
- Values are strings built with `ToString`, because TLC cannot order tuples or
  integers against the strings `Absent` and `Unwritten`.

Where the model differs from the Java:

- **A new key older than a full oldest partition.** The model always widens and
  re-keys the oldest partition. The Java (`getOrCreatePartitionInfo`) creates a
  new partition with id max + 1 when the oldest partition is at or above the
  high watermark, after a full serializable read of the metadata. With a high
  watermark of 1 that path is the common one, and the model does not check it,
  including its id allocation racing with a rebalance.
- **The rebalance's destination count update is not awaited.** The model writes
  the destination's metadata in the rebalance transaction. In the Java,
  `moveDocsFromPartition` calls `addToAndSavePartitionMetadata` for each moved
  document and discards the returned future. That call reads the metadata and
  then sets it under an in-transaction lock, so the rebalance can complete, and
  its transaction commit, before the destination count is written.
  `LucenePartitionerTest.rebalancePartitionsWithMetadataLockHeldCompletesWithAllCountsUpdated`
  reproduces this by holding the lock: the rebalance completes with the counts
  summing to 10 of 15 documents (disabled until fixed). A lost update would
  break `CountsMatch`.
- **Rebalance never reads the lock key in the model.** In the Java, rebalance
  opens an IndexWriter on the source and on the destination, which reads and
  writes the file lock. The model drops that conflict.
- **Some lookups have wider conflicts in the model.** With no partition at or
  before the key, the model does a full range read; the Java scans forward with
  limit 1, so its conflict ends at the oldest partition's key. A delete in the
  model reads all metadata; the Java does a limited reverse scan, and reads all
  metadata only when it decrements. The Java delete takes the IndexWriter, and
  with it the lock read and write, before it looks the document up; the model
  writes the lock only when the document is found. When no partition is at or
  before the key, the Java delete falls back to the oldest partition, where the
  model skips the delete. The extra conflicts in the model reduce the
  interleavings it explores.

### Properties checked

- `AtMostOnePartition`: a document is in at most one partition's directory.
- `CountsMatch`: a partition's stored count equals the documents in its
  directory.
- `IdsConsistent`: partition ids are unique, and a directory with documents has
  a partition. This also checks that removing a partition clears its directory.
- `InRange` and `RangesDisjoint`: every document key lies in its partition's
  `[from, to]`, and partition ranges do not overlap.
- `IndexMatchesRecords`: the index holds exactly the records, one copy of each.
- The `FDBTransaction` invariants, under `Base` names.

### Modelling choices

- The low watermark is 0, as by default, so only the over-high-watermark split
  and the empty-partition removal are modelled. The merge-into-neighbor actions
  for a partition below the low watermark are not.
- Rebalance moves one document at a time (a repartition document count of 1).
- A delete decrements the count only when it finds the document. The
  delete-by-query fallback, which does not decrement, is the mutation
  `DeleteDecrements = FALSE`; it is routine without the primary-key segment
  index (see below).
- Not modelled: the pending write queue and the merge indicator, queries, the
  partition selection for queries, and the merge scheduler.
- Rebalance runs as one transaction with a single attempt, as in the Java; the
  caller retries.

### Run

Run from `docs/tla/`. Add `-metadir <temporary directory>` to keep the
`states/` directory out of the source tree.

```sh
java -XX:+UseParallelGC -Xmx8g -cp ~/.local/lib/tla2tools.jar tlc2.TLC \
    -workers auto -config LucenePartitioning.cfg LucenePartitioning.tla
```

| Config | Result | States generated / distinct |
| --- | --- | --- |
| `LucenePartitioning.cfg` (2 documents, high watermark 1, 3 transactions) | No error | 338,101 / 147,753, depth 88 |
| `LucenePartitioningRelaxRebalanceMeta.cfg` (4 transactions) | No error | 23,061,596 / 7,987,045, depth 110 |
| `LucenePartitioningLarge.cfg` (5 transactions, simulation) | No error | 5,309,344 states over 60,891 traces in 100 seconds |
| `LucenePartitioningThreeDocs.cfg` (3 documents, high watermark 2, simulation) | No error | 3,203,051 states over 36,042 traces in 100 seconds |

The simulation configs use `-simulate -depth 150`. The three-document config is
the one where rebalance can move a document into an older neighbor, so it is
simulation only.

### Witnesses, mutations and safeguard checks

| Config | Expected result |
| --- | --- |
| `LucenePartitioningWitnessSplit.cfg` | Fails `NoSecondPartition`: a rebalance splits a partition. |
| `LucenePartitioningWitnessRemove.cfg` | Fails `NoPartitionRemoved`: a rebalance removes an empty partition. Uses `ScriptName = "remove"`, a serial scenario, because the exhaustive search cannot reach a five-transaction run of about 80 steps. |
| `LucenePartitioningWitnessSaveConflict.cfg` | Fails `NoSaveConflictAbort`: a save aborts on a conflict. |
| `LucenePartitioningWitnessRebalanceConflict.cfg` | Fails `NoRebalanceConflictAbort`: a rebalance aborts on a conflict. Needs four transactions. |
| `LucenePartitioningBugDeleteNoDecrement.cfg` | Fails `CountsMatch`: a delete does not decrement the count, so it drifts above the real count. |
| `LucenePartitioningBugNoLockNoScanConflict.cfg` | Fails `CountsMatch`: with neither safeguard below, two inserts into one partition both read the old count. |
| `LucenePartitioningRelaxScanConflict.cfg` | Passes: an insert looks up its partition without a read conflict. |
| `LucenePartitioningRelaxLockConflict.cfg` | Passes: writers do not read the partition lock key. |
| `LucenePartitioningRelaxRebalanceMeta.cfg` | Passes: rebalance reads the partition metadata at snapshot isolation. |

### What the checks show

- **Counts are protected twice.** Two writers of one partition conflict on the
  partition's lock key, and they conflict on the partition metadata through the
  insert's lookup. Either safeguard alone keeps the count right: the base
  config and the two relaxed configs reach exactly the same states. Only
  removing both loses an update. A change that drops one of them is safe for
  now and removes the redundancy.
- **Rebalance has a third safeguard.** It reads the documents of the partition
  it changes with a conflict, and every writer of that partition writes them.
  With the high watermark at 1, rebalance can only move a document to a new
  partition, so rebalance and a writer meet only on the source partition. The
  scenario where rebalance moves into a neighbor that a writer also changes
  needs the three-document config, which is simulation only. The exhaustive
  check does not cover it.
- **Counts can drift when a delete does not find its document.** The mutation
  shows what a missed decrement does. In the Java this is the delete-by-query
  fallback of `deleteDocument`, which returns 0 so the count is not
  decremented. That fallback runs on every delete when the primary-key segment
  index is off, an optional setting that partitioned indexes do not require, so
  for those indexes the mutation's behaviour is the normal one. A delete routed
  to the pending write queue also returns 0. `removeEmptyPartition` checks the
  real document count before it removes a partition, which protects against
  removing a partition that still holds documents.
- Partition ids are `max id + 1` over the current partitions, so removing the
  highest partition and creating a new one reuses an id. `IdsConsistent` holds
  because the removal clears the directory in the same transaction.

## Lucene write queue spec

`LuceneWriteQueue.tla` models the pending write queue of a Lucene index on top
of `FDBTransaction`. While a merge is under way, user writes are queued instead
of written to the directory, and the merge drains the queue and clears its
indicator. It follows `LuceneIndexMaintainer.writeDocument` and
`deleteDocument`, `directory/PendingWriteQueue`, `FDBDirectoryWrapper.drainPendingQueue`
and `clearOngoingMergeIndicatorIfQueueEmptyAsync`. The core
`queue/PendingWritesQueue` used for `WRITE_ONLY_WITH_QUEUE` is a different
queue and is not modelled.

Keys:

- `IND`: the ongoing-merge indicator.
- `Q(t)`: the queue entry written by transaction `t`. The real key is a
  versionstamp, so it is unique per commit and orders entries by commit order.
  With `PENDING_WRITE_QUEUE_INCARNATION_ENABLED` the key is
  `(incarnation, versionstamp)`. Toggling that option while the queue is not
  empty mixes key formats, which fails loudly when the entry is read rather
  than misordering entries.
- `SEG`: the directory's file list and id sequence, read and written by every
  write into the directory.
- `DOC`: the document in the Lucene directory. `REC`: the record.

How the model follows the Java:

- A user write reads the indicator with a read conflict. If it is set, the
  write adds a queue entry and does not touch the directory. If not, it writes
  the directory. Either way it saves the record in the same transaction.
- The merger runs `mset` (write the indicator, commit), then a drain loop,
  then `mclear`. In the Java the indicator write is buffered in the agile
  context and commits together with the file lock acquisition, so that
  transaction also reads and writes the lock key. Each drain transaction reads
  the queue at snapshot isolation, applies the oldest entry to the directory,
  and clears the entry with a read conflict on its key.
- `mclear` reads the queue without snapshot. If any entry exists it throws,
  and the merger goes back to drain. If the queue is empty it clears the
  indicator.

### Properties checked

- `EffectiveMatchesRecord`: the directory with the queue replayed on top, as a
  query sees it, equals the record in every committed version. No queued write
  is lost, duplicated or reordered, and a drain never undoes a newer write.
- `QueueImpliesIndicator`: a queue entry exists only while the indicator is
  set, so someone will drain it.
- `DirectWriteOnlyWhenQueueEmpty`: a user write goes straight to the directory
  only when the queue is empty.
- The `FDBTransaction` invariants, under `Base` names.

### Modelling choices

- One document, one merger, and up to two user writes. A write is a save or a
  delete, and the queue entry carries the operation. Only one merger
  transaction runs at a time, so two drainers never overlap. In the Java two
  drains can overlap: the first merge releases the file lock before it drains,
  so a second `mergeIndex` can take the lock and drain alongside it.
- The merge itself is not modelled: the indicator window and the drain are.
  A merge that fails is not modelled either. In the Java a merge that fails on
  the file lock skips the drain, so the indicator stays set with nobody
  draining (if its buffered write committed). That is a liveness problem;
  `setMergeRequiredIndexes` makes a later merge pick the index up.
- The directory file lock and its lease are not modelled. In the Java the
  merger sets the indicator and takes the lock in one transaction, merges,
  closes the directory wrapper, which releases the lock, and only then drains
  the queue in a new wrapper and clears the indicator at the end of the drain.
  A user write that sees no indicator while the merger still holds the lock
  fails with `FDBDirectoryLockException`, which is retried. That is an
  availability blip, not a safety problem, and it is not covered here.
- Not modelled: `ENABLE_PENDING_WRITE_QUEUE_DURING_MERGE` off (writers then
  skip the indicator read), the indexer path that throws
  `EnqueueFromIndexerException` instead of enqueuing, and rebalancing being
  skipped while an indicator is set.
- A drain transaction applies one entry; the Java drains a batch with a
  continuation, which is safe because a newer entry always has a larger
  versionstamp. The Java drain gives up after 20 retries.
- Partition counts, the queue size limit, the capacity check and the replay
  writer for queries are not modelled. `PendingWritesQueueTooLargeException`
  is not modelled.

### Run

Run from `docs/tla/`. Add `-metadir <temporary directory>` to keep the
`states/` directory out of the source tree.

```sh
java -XX:+UseParallelGC -Xmx8g -cp ~/.local/lib/tla2tools.jar tlc2.TLC \
    -workers auto -config LuceneWriteQueue.cfg LuceneWriteQueue.tla
```

| Config | Result | States generated / distinct |
| --- | --- | --- |
| `LuceneWriteQueue.cfg` (5 transactions) | No error | 4,002,327 / 1,252,820, depth 57 |
| `LuceneWriteQueueSnapshotDrainNoConflict.cfg` (the same, checking that no drain aborts) | No error | 4,002,327 / 1,252,820 |

### Witnesses, mutations and checks

| Config | Expected result |
| --- | --- |
| `LuceneWriteQueueWitnessEnqueue.cfg` | Fails `NoEnqueue`: a write is enqueued because a merge is under way. |
| `LuceneWriteQueueWitnessDrained.cfg` | Fails `NoDrained`: a queued write is drained into the directory. |
| `LuceneWriteQueueWitnessIndicatorCleared.cfg` | Fails `NoIndicatorCleared`: the indicator is cleared after the drain. |
| `LuceneWriteQueueWitnessClearRetry.cfg` | Fails `NoClearRetry`: the clear finds the queue not empty and the merger drains again. |
| `LuceneWriteQueueWitnessWriterConflict.cfg` | Fails `NoWriterConflictAbort`: a user write aborts on a conflict. |
| `LuceneWriteQueueSerializableDrainConflict.cfg` | Fails `NoDrainConflictAbort`: with a serializable drain read, an enqueue aborts the drain. This is the problem #4380 fixed. Safety still holds; the drain only retries. |
| `LuceneWriteQueueBugIndicatorSnapshot.cfg` | Fails: a user write reads the indicator at snapshot isolation, so a direct write overtakes queued entries. |
| `LuceneWriteQueueBugClearNoQueueCheck.cfg` | Fails: the indicator is cleared without checking the queue, so entries are stranded. |
| `LuceneWriteQueueBugClearSnapshotCheck.cfg` | Fails: the empty-queue check reads at snapshot isolation, so a late enqueue does not conflict with the clear and its entry is stranded. |
| `LuceneWriteQueueBugDrainNewestFirst.cfg` | Fails `EffectiveMatchesRecord`: an older entry overwrites a newer one. |

The three structural mutations also fail `EffectiveMatchesRecord` alone, so
each one produces a wrong query result, not only a failed structural check.

### What the checks show

- The queue is safe because of two conflicts. The user write's serializable
  read of the indicator conflicts with the merger's set and clear of it. The
  merger's non-snapshot read of the queue conflicts with a late enqueue.
  Removing either lets a write overtake or be stranded behind the queue; each
  is caught.
- The drain's read conflict on the entry it clears is not tested: with one
  merger there is never a second drainer, and in the model both drains would
  also conflict on `SEG`. The code comment gives its purpose as keeping the
  queue size counter from drifting, and the counter is not modelled.
- Drain reads the queue at snapshot isolation, so enqueues never abort it.
  Enqueues never conflict with each other, because every entry has its own
  versionstamp key.
- Entries must drain oldest first. The queue order is commit order, which the
  model reads from the history of the store.
