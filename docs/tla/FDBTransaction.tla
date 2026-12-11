---------------------------- MODULE FDBTransaction ----------------------------
(* FDB transaction model: a fixed read version, a local write buffer, and
   commit-time conflict detection over single keys and key ranges. Protocol
   specs instantiate this module and build transaction bodies from its
   actions. *)

EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Keys,       \* keys this model tracks
    Values,     \* values a key can hold
    Txns,       \* transaction identifiers
    KeyOrder    \* a sequence listing every key once, least key first; defines ranges

\* Under Spec, a transaction commits at most once: Commit makes "committed"
\* terminal, and no action restarts a committed transaction. So store grows
\* by at most Cardinality(Txns) versions over any run, with no constant
\* needed to bound it; BoundedAborts below is TLC's only exploration bound,
\* over Abort/Retry cycles. SpecWithUnknownCommits adds CommitUnknown, after
\* which the client cannot tell whether the commit applied and may Retry, so
\* there one transaction can commit more than once; BoundedAborts still
\* bounds those cycles, since CommitUnknown counts toward aborts.

ASSUME
    /\ Keys = {KeyOrder[i] : i \in DOMAIN KeyOrder}
    /\ \A i, j \in DOMAIN KeyOrder : KeyOrder[i] = KeyOrder[j] => i = j

\* A valid KeyOrder with no preferred key order; a config binds KeyOrder to
\* this via "KeyOrder <- AnyKeyOrder" when no test script needs a specific one.
AnyKeyOrder == CHOOSE seq \in [1 .. Cardinality(Keys) -> Keys] :
    \A i, j \in 1 .. Cardinality(Keys) : i # j => seq[i] # seq[j]

\* k's position in KeyOrder.
KeyIndex(k) == CHOOSE i \in DOMAIN KeyOrder : KeyOrder[i] = k

\* Every key from lo to hi, inclusive by KeyOrder; empty if lo comes after hi.
RangeKeys(lo, hi) == {k \in Keys : KeyIndex(lo) <= KeyIndex(k) /\ KeyIndex(k) <= KeyIndex(hi)}

Absent == "Absent"        \* a key holds no value in the store
Unwritten == "Unwritten"  \* a write buffer has not touched a key

ASSUME Absent \notin Values /\ Unwritten \notin Values

StoredValue == Values \cup {Absent}
BufferedValue == Values \cup {Absent, Unwritten}
\* "unknown": the commit's result was not reported (FDB's
\* commit_unknown_result); only CommitUnknown reaches it.
TxnStatus == {"idle", "active", "committed", "aborted", "unknown"}

InitialSnapshot == [k \in Keys |-> Absent]
EmptyBuffer == [k \in Keys |-> Unwritten]

VARIABLES
    store,    \* store[v]: committed key -> value map; store[1] is the empty version
    history,  \* commit log, in commit order: txn, readVersion, readSet, writes, writeConflictKeys
    txn,      \* txn[t]: status, readVersion, readSet, writeBuffer, writeConflictKeys
    aborts,   \* count of moves to "aborted" or "unknown"; bounds TLC's Retry exploration
    observed  \* observed[t][k]: the value t's last Read/SnapshotRead/range read saw for k, if any

vars == <<store, history, txn, aborts, observed>>

\* One read record: the value seen, and whether it came from t's own write
\* buffer rather than the stored snapshot (read-your-writes).
ObservedEntry == [seen: BOOLEAN, value: BufferedValue, fromBuffer: BOOLEAN]
NotYetObserved == [seen |-> FALSE, value |-> Absent, fromBuffer |-> FALSE]
EmptyObserved == [k \in Keys |-> NotYetObserved]

TypeOK ==
    /\ store \in Seq([Keys -> StoredValue])
    /\ txn \in [Txns -> [status: TxnStatus, readVersion: Nat,
                          readSet: SUBSET Keys, writeBuffer: [Keys -> BufferedValue],
                          writeConflictKeys: SUBSET Keys]]
    /\ aborts \in Nat
    /\ observed \in [Txns -> [Keys -> ObservedEntry]]
    /\ \A t \in Txns : txn[t].readVersion \in 1 .. Len(store)
    /\ \A i \in 1 .. Len(history) :
        /\ history[i].txn \in Txns
        /\ history[i].readVersion \in Nat
        /\ history[i].readSet \subseteq Keys
        /\ history[i].writeConflictKeys \subseteq Keys
        /\ DOMAIN history[i].writes \subseteq Keys
        /\ \A k \in DOMAIN history[i].writes : history[i].writes[k] \in StoredValue

Init ==
    /\ store = <<InitialSnapshot>>
    /\ history = <<>>
    /\ txn = [t \in Txns |-> [status |-> "idle", readVersion |-> 1,
                               readSet |-> {}, writeBuffer |-> EmptyBuffer,
                               writeConflictKeys |-> {}]]
    /\ aborts = 0
    /\ observed = [t \in Txns |-> EmptyObserved]

\* The value t currently sees for k: its own buffer, else its read snapshot.
ReadValue(t, k) ==
    IF txn[t].writeBuffer[k] # Unwritten THEN txn[t].writeBuffer[k]
    ELSE store[txn[t].readVersion][k]

WrittenKeys(t) == {k \in Keys : txn[t].writeBuffer[k] # Unwritten}

\* t has something to serialize at commit: a buffered write, or an explicit
\* write-conflict key added with no value change (AddWriteConflict).
HasWrites(t) == WrittenKeys(t) # {} \/ txn[t].writeConflictKeys # {}

\* The record of reading k right now: t's current value for k, and whether
\* that value came from t's own write buffer.
ObserveKey(t, k) == [seen |-> TRUE, value |-> ReadValue(t, k),
                      fromBuffer |-> txn[t].writeBuffer[k] # Unwritten]

\* Records ObserveKey for every key in ks, leaving every other key's record untouched.
ObserveKeys(t, ks) == [k \in Keys |-> IF k \in ks THEN ObserveKey(t, k) ELSE observed[t][k]]

\* A write buffer change on k makes any earlier read-your-writes record for k
\* stale; drop it. A record sourced from the stored snapshot stays valid,
\* since store never changes once a version is appended.
DropStaleBufferRecord(t, k) == IF observed[t][k].fromBuffer THEN NotYetObserved ELSE observed[t][k]

DropStaleBufferRecords(t, ks) == [k \in Keys |-> IF k \in ks THEN DropStaleBufferRecord(t, k) ELSE observed[t][k]]

\* True if a key t read, or added an explicit read conflict on, was written
\* (or marked as an explicit write conflict) by a commit after t's read
\* version. history[i]'s commit version is i + 1 (MonotonicVersions).
HasConflict(t) ==
    \E i \in 1 .. Len(history) :
        /\ i + 1 > txn[t].readVersion
        /\ (DOMAIN history[i].writes \cup history[i].writeConflictKeys) \cap txn[t].readSet # {}

StartTxn(t) ==
    /\ txn' = [txn EXCEPT ![t] = [status |-> "active", readVersion |-> Len(store),
                                   readSet |-> {}, writeBuffer |-> EmptyBuffer,
                                   writeConflictKeys |-> {}]]
    /\ observed' = [observed EXCEPT ![t] = EmptyObserved]

Begin(t) ==
    /\ txn[t].status = "idle"
    /\ StartTxn(t)
    /\ UNCHANGED <<store, history, aborts>>

\* A normal read: records a read conflict on k, and what t saw for k.
Read(t, k) ==
    /\ txn[t].status = "active"
    /\ txn' = [txn EXCEPT ![t].readSet = @ \cup {k}]
    /\ observed' = [observed EXCEPT ![t] = ObserveKeys(t, {k})]
    /\ UNCHANGED <<store, history, aborts>>

\* A snapshot read: sees the same value as Read, but adds no conflict.
SnapshotRead(t, k) ==
    /\ txn[t].status = "active"
    /\ observed' = [observed EXCEPT ![t] = ObserveKeys(t, {k})]
    /\ UNCHANGED <<store, history, txn, aborts>>

\* A range read: a read-conflict range covering every key from lo to hi.
RangeRead(t, lo, hi) ==
    /\ txn[t].status = "active"
    /\ lo \in Keys /\ hi \in Keys
    /\ txn' = [txn EXCEPT ![t].readSet = @ \cup RangeKeys(lo, hi)]
    /\ observed' = [observed EXCEPT ![t] = ObserveKeys(t, RangeKeys(lo, hi))]
    /\ UNCHANGED <<store, history, aborts>>

\* A snapshot range read: sees the same keys as RangeRead, but adds no conflict.
SnapshotRangeRead(t, lo, hi) ==
    /\ txn[t].status = "active"
    /\ lo \in Keys /\ hi \in Keys
    /\ observed' = [observed EXCEPT ![t] = ObserveKeys(t, RangeKeys(lo, hi))]
    /\ UNCHANGED <<store, history, txn, aborts>>

Write(t, k, v) ==
    /\ txn[t].status = "active"
    /\ v \in Values
    /\ txn' = [txn EXCEPT ![t].writeBuffer[k] = v]
    /\ observed' = [observed EXCEPT ![t] = DropStaleBufferRecords(t, {k})]
    /\ UNCHANGED <<store, history, aborts>>

Clear(t, k) ==
    /\ txn[t].status = "active"
    /\ txn' = [txn EXCEPT ![t].writeBuffer[k] = Absent]
    /\ observed' = [observed EXCEPT ![t] = DropStaleBufferRecords(t, {k})]
    /\ UNCHANGED <<store, history, aborts>>

\* A range clear: a write-conflict range covering every key from lo to hi,
\* matching FDB's clear_range.
ClearRange(t, lo, hi) ==
    /\ txn[t].status = "active"
    /\ lo \in Keys /\ hi \in Keys
    /\ txn' = [txn EXCEPT ![t].writeBuffer =
                   [k \in Keys |-> IF k \in RangeKeys(lo, hi) THEN Absent ELSE @[k]]]
    /\ observed' = [observed EXCEPT ![t] = DropStaleBufferRecords(t, RangeKeys(lo, hi))]
    /\ UNCHANGED <<store, history, aborts>>

\* Adds a read conflict over [lo, hi] with no read: FDB's
\* addReadConflictRange/addReadConflictKey.
AddReadConflict(t, lo, hi) ==
    /\ txn[t].status = "active"
    /\ lo \in Keys /\ hi \in Keys
    /\ txn' = [txn EXCEPT ![t].readSet = @ \cup RangeKeys(lo, hi)]
    /\ UNCHANGED <<store, history, aborts, observed>>

\* Marks [lo, hi] as a write conflict for other transactions, with no value
\* change: FDB's addWriteConflictRange.
AddWriteConflict(t, lo, hi) ==
    /\ txn[t].status = "active"
    /\ lo \in Keys /\ hi \in Keys
    /\ txn' = [txn EXCEPT ![t].writeConflictKeys = @ \cup RangeKeys(lo, hi)]
    /\ UNCHANGED <<store, history, aborts, observed>>

\* Appends t's writes as a new version and logs the commit.
ApplyCommit(t) ==
    LET written == WrittenKeys(t)
        newSnapshot == [k \in Keys |->
            IF k \in written THEN txn[t].writeBuffer[k] ELSE store[Len(store)][k]]
    IN  /\ store' = Append(store, newSnapshot)
        /\ history' = Append(history, [txn |-> t, readVersion |-> txn[t].readVersion,
                                        readSet |-> txn[t].readSet,
                                        writes |-> [k \in written |-> txn[t].writeBuffer[k]],
                                        writeConflictKeys |-> txn[t].writeConflictKeys])

\* Atomic check-and-apply: a read-only commit always succeeds; a writing
\* commit aborts on conflict, else appends a new version.
Commit(t) ==
    /\ txn[t].status = "active"
    /\ IF ~HasWrites(t)
       \* Real FDB gives no commit version to a read-only transaction, and
       \* a read-only commit never conflicts.
       THEN /\ txn' = [txn EXCEPT ![t].status = "committed"]
            /\ UNCHANGED <<store, history, aborts, observed>>
       ELSE IF HasConflict(t)
               THEN /\ txn' = [txn EXCEPT ![t].status = "aborted"]
                    /\ aborts' = aborts + 1
                    /\ UNCHANGED <<store, history, observed>>
               ELSE /\ ApplyCommit(t)
                    /\ txn' = [txn EXCEPT ![t].status = "committed"]
                    /\ UNCHANGED <<aborts, observed>>

\* A writing commit whose result the client never learns: FDB's
\* commit_unknown_result (error 1021), FDBException.isMaybeCommitted(). The
\* commit either applied or did not; either way t moves to "unknown", from
\* which Retry restarts it. A read-only commit never reaches the cluster,
\* so it never gets this result. The commit applies atomically here, before
\* the client sees "unknown"; the model has no commit still in flight
\* after the client retries.
CommitUnknownApplied(t) ==
    /\ txn[t].status = "active"
    /\ HasWrites(t)
    /\ ~HasConflict(t)
    /\ ApplyCommit(t)
    /\ txn' = [txn EXCEPT ![t].status = "unknown"]
    /\ aborts' = aborts + 1
    /\ UNCHANGED observed

\* The other outcome: nothing applied, whether or not t had a conflict.
CommitUnknownNotApplied(t) ==
    /\ txn[t].status = "active"
    /\ HasWrites(t)
    /\ txn' = [txn EXCEPT ![t].status = "unknown"]
    /\ aborts' = aborts + 1
    /\ UNCHANGED <<store, history, observed>>

CommitUnknown(t) == CommitUnknownApplied(t) \/ CommitUnknownNotApplied(t)

Abort(t) ==
    /\ txn[t].status = "active"
    /\ txn' = [txn EXCEPT ![t].status = "aborted"]
    /\ aborts' = aborts + 1
    /\ UNCHANGED <<store, history, observed>>

\* Restarts t with a fresh read version after a conflict abort, or after an
\* unknown commit result, as FDBDatabaseRunnerImpl does for any retryable
\* FDBException, maybe-committed ones included.
Retry(t) ==
    /\ txn[t].status \in {"aborted", "unknown"}
    /\ StartTxn(t)
    /\ UNCHANGED <<store, history, aborts>>

\* Read, SnapshotRead, and Clear stay defined for the scenario scripts that
\* call them on a specific key, but Next omits them: RangeKeys(k, k) = {k},
\* so RangeRead(t, k, k), SnapshotRangeRead(t, k, k), and ClearRange(t, k, k)
\* already give Next every successor state these three would add.
Next ==
    \E t \in Txns :
        \/ Begin(t)
        \/ \E lo, hi \in Keys : RangeRead(t, lo, hi)
        \/ \E lo, hi \in Keys : SnapshotRangeRead(t, lo, hi)
        \/ \E k \in Keys, v \in Values : Write(t, k, v)
        \/ \E lo, hi \in Keys : ClearRange(t, lo, hi)
        \/ Commit(t)
        \/ Abort(t)
        \/ Retry(t)

Spec == Init /\ [][Next]_vars

\* Next, plus the explicit-conflict actions. A separate spec, not folded into
\* Next: the exhaustive configs that check Spec keep exploring exactly the
\* same state space they always have; see the README for why these actions
\* get their own config instead.
NextWithExplicitConflicts ==
    Next \/ \E t \in Txns : \E lo, hi \in Keys : AddReadConflict(t, lo, hi) \/ AddWriteConflict(t, lo, hi)

SpecWithExplicitConflicts == Init /\ [][NextWithExplicitConflicts]_vars

\* Next, plus CommitUnknown. Separate from Next for the same reason as
\* NextWithExplicitConflicts: Spec, and every spec that instantiates this
\* module, never reaches "unknown", so their state spaces are unchanged.
NextWithUnknownCommits ==
    Next \/ \E t \in Txns : CommitUnknown(t)

SpecWithUnknownCommits == Init /\ [][NextWithUnknownCommits]_vars

-----------------------------------------------------------------------------
\* TLC configuration helpers

\* Txns are interchangeable; use as the SYMMETRY set. Keys are excluded:
\* KeyOrder fixes their order, so permuting Keys is not a symmetry of Next
\* once a range action's result depends on which key comes first. Values is
\* excluded from Perms too, for configs that declare only one value, a
\* trivial permutation; a config with more than one value uses PermsAndValues
\* instead.
Perms == Permutations(Txns)

\* Values carry no order, unlike Keys, so permuting them is sound.
ValuePerms == Permutations(Values)

PermsAndValues == Perms \cup ValuePerms

\* State constraint: caps TLC's exploration of Abort/Retry cycles.
BoundedAborts == aborts <= 2

\* A tighter cap for SpecWithUnknownCommits: each applied CommitUnknown
\* appends a store version that Retry can then build on, so under
\* BoundedAborts that spec had not converged after 15 minutes; see the README.
BoundedOneAbort == aborts <= 1

-----------------------------------------------------------------------------
\* Properties

\* Commit versions grow by exactly one, with no gaps: store always holds
\* exactly one more version than history has commits.
MonotonicVersions == Len(store) = Len(history) + 1

\* Two commits from the same read version cannot both read and write the same key.
NoLostUpdate ==
    \A i, j \in 1 .. Len(history) :
        (i # j /\ history[i].readVersion = history[j].readVersion) =>
            ~ \E k \in Keys :
                /\ k \in DOMAIN history[i].writes /\ k \in DOMAIN history[j].writes
                /\ k \in history[i].readSet /\ k \in history[j].readSet

\* The store equals the history replayed, one commit at a time, in commit-version order.
\* history[i] commits to store[i + 1] (MonotonicVersions).
HistoryReplaysWrites ==
    \A i \in 1 .. Len(history) :
        \A k \in Keys :
            store[i + 1][k] =
                IF k \in DOMAIN history[i].writes
                THEN history[i].writes[k]
                ELSE store[i][k]

\* The commit log is serializable in commit-version order: every commit's
\* read set (including range reads and explicit read conflicts) saw the
\* value its read version held, undisturbed by any commit that landed
\* between that read version and the commit's own position. A HasConflict
\* that missed a real conflict lets such a commit through; this invariant
\* then fails, independent of HistoryReplaysWrites above.
SerializableHistory ==
    \A i \in 1 .. Len(history) :
        LET r == history[i].readVersion IN
        \A k \in history[i].readSet :
            /\ store[r][k] = store[i][k]
            /\ ~ \E j \in r .. i - 1 : k \in (DOMAIN history[j].writes \cup history[j].writeConflictKeys)

\* A committed version, once appended, never changes: a transaction's
\* reads stay pinned to the snapshot it read at Begin.
StoreIsAppendOnly == [][\A v \in 1 .. Len(store) : store'[v] = store[v]]_vars

\* Every value a Read, SnapshotRead, or range read observed matches the
\* stored snapshot at the transaction's read version, or its own buffered
\* write when one was in place at the time of that read.
SnapshotConsistency ==
    \A t \in Txns, k \in Keys :
        observed[t][k].seen =>
            IF observed[t][k].fromBuffer
            THEN observed[t][k].value = txn[t].writeBuffer[k]
            ELSE observed[t][k].value = store[txn[t].readVersion][k]

\* Confirms the module header's claim that, under Spec, a transaction commits
\* at most once: each transaction id appears in history at most once.
\* SpecWithUnknownCommits violates it: an unknown result that did apply,
\* then a Retry that commits again.
CommitsAtMostOnce ==
    \A t \in Txns : Cardinality({i \in 1 .. Len(history) : history[i].txn = t}) <= 1

=============================================================================
