------------------------------ MODULE StoreState ------------------------------
(* Index state, store lock state and the store-state cache of FDBRecordStore, over the FDBTransaction model: record writers, index state changes and lock changes contend through the header and index-state keys. *)

EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Txns,                  \* transaction slots; each runs one program, retrying on conflict
    HeaderKey,             \* the store header (STORE_INFO); holds the store lock state
    IdxStateKey,           \* the state of the one index; absent means READABLE
    StampKey,              \* the database meta-data version stamp
    RecKey,                \* a record, written by record writers
    EntryKey,              \* the index entry for the record
    NoArg,                 \* the argument of a program that takes none
    Cacheable,             \* whether the store header is marked cacheable
    BumpOnIndexChange,     \* whether an index state change bumps the stamp
    BumpOnLockChange,      \* whether a lock change bumps the stamp
    CachedHeaderConflict,  \* whether a cached open adds a read conflict on the header
    WriterIndexConflict,   \* whether a writer adds a read conflict on the index state
    MaxAborts              \* TLC bound on aborts

ASSUME
    /\ Cardinality({HeaderKey, IdxStateKey, StampKey, RecKey, EntryKey}) = 5
    /\ {Cacheable, BumpOnIndexChange, BumpOnLockChange,
        CachedHeaderConflict, WriterIndexConflict} \subseteq BOOLEAN

VARIABLES store, history, txn, aborts, observed,  \* FDBTransaction state
          role,    \* role[t]: the program t runs
          pc,      \* pc[t]: the next step of t's program
          failed,  \* transactions that ended with an exception
          view,    \* view[t]: the header and index state t's open loaded
          cache    \* the store-state cache entry, shared by every transaction

vars == <<store, history, txn, aborts, observed, role, pc, failed, view, cache>>
fdbVars == <<store, history, txn, aborts, observed>>

LockStates == {"ForbidUpdate", "FullStore"}
IdxStates == {"WriteOnly", "Disabled", "ReadableUniquePending"}

FDB == INSTANCE FDBTransaction
    WITH Keys <- {HeaderKey, IdxStateKey, StampKey, RecKey, EntryKey},
         Values <- LockStates \cup IdxStates \cup Txns,
         KeyOrder <- <<HeaderKey, IdxStateKey, StampKey, RecKey, EntryKey>>

\* In the store an unlocked header has no lock state and a readable index has
\* no state key, so both are the absent value.
Unlocked == FDB!Absent
Readable == FDB!Absent

IdxTargets == {"WriteOnly", "Disabled", "Readable", "UniquePending", "Rebuild"}
LockTargets == {"ForbidUpdate", "FullStore", "Unlocked"}
Programs ==
    {[kind |-> "writer", arg |-> NoArg]}
    \cup [kind: {"idxAdmin"}, arg: IdxTargets]
    \cup [kind: {"lockAdmin"}, arg: LockTargets]

NoRole == [kind |-> "none", arg |-> NoArg]
NoView == [header |-> "none", idx |-> "none", fromCache |-> FALSE]
NoCache == [valid |-> FALSE, header |-> "none", idx |-> "none", stamp |-> "none"]

PcValues == {"idle", "open", "cacheCheck", "dbIdx", "dbStamp", "dbDone", "opened",
             "consult", "lockCheck", "writeRec", "writeEntry",
             "consultIdx", "readIdx", "decideIdx", "stamp",
             "writeHeader", "stampLock", "commit", "done", "failed"}

TypeOK ==
    /\ FDB!TypeOK
    /\ role \in [Txns -> Programs \cup {NoRole}]
    /\ pc \in [Txns -> PcValues]
    /\ failed \subseteq Txns
    /\ view \in [Txns -> [header: {"none", FDB!Absent} \cup LockStates,
                          idx: {"none", FDB!Absent} \cup IdxStates,
                          fromCache: BOOLEAN]]
    /\ cache.valid \in BOOLEAN

Init ==
    /\ FDB!Init
    /\ role = [t \in Txns |-> NoRole]
    /\ pc = [t \in Txns |-> "idle"]
    /\ failed = {}
    /\ view = [t \in Txns |-> NoView]
    /\ cache = NoCache

-----------------------------------------------------------------------------
\* Step helpers

Moves(t, n) == pc' = [pc EXCEPT ![t] = n]

\* A step that only moves the program counter.
Idle(t, n) ==
    /\ Moves(t, n)
    /\ UNCHANGED <<fdbVars, role, failed, view, cache>>

\* The exception that ends a transaction for good; a conflict abort retries.
FailTxn(t) ==
    /\ FDB!Abort(t)
    /\ failed' = failed \cup {t}
    /\ Moves(t, "failed")
    /\ UNCHANGED <<role, view, cache>>

BeginTxn(t, p) ==
    /\ role[t] = NoRole
    /\ FDB!Begin(t)
    /\ role' = [role EXCEPT ![t] = p]
    /\ Moves(t, "open")
    /\ UNCHANGED <<failed, view, cache>>

RetryTxn(t) ==
    /\ role[t] # NoRole
    /\ t \notin failed
    /\ FDB!Retry(t)
    /\ Moves(t, "open")
    /\ view' = [view EXCEPT ![t] = NoView]
    /\ UNCHANGED <<role, failed, cache>>

CommitStep(t) ==
    /\ FDB!Commit(t)
    /\ pc' = [pc EXCEPT ![t] = IF txn'[t].status = "committed" THEN "done" ELSE pc[t]]
    /\ UNCHANGED <<role, failed, view, cache>>

-----------------------------------------------------------------------------
\* Opening the store: FDBRecordStore.checkVersion, through the state cache or
\* straight from the database.

\* The cache path: a cache hit adds a read conflict on the header
\* (handleCachedState); the stamp is read at snapshot isolation.
UseCache(t) ==
    /\ IF CachedHeaderConflict
       THEN FDB!AddReadConflict(t, HeaderKey, HeaderKey)
       ELSE UNCHANGED fdbVars
    /\ view' = [view EXCEPT ![t] = [header |-> cache.header, idx |-> cache.idx, fromCache |-> TRUE]]
    /\ Moves(t, "opened")
    /\ UNCHANGED <<role, failed, cache>>

\* The database path loads the header with a read conflict and the index state
\* at snapshot isolation, and may fill the cache with what it loaded.
LoadFromDb(t) ==
    /\ view' = [view EXCEPT ![t] = [header |-> observed[t][HeaderKey].value,
                                      idx |-> observed[t][IdxStateKey].value,
                                      fromCache |-> FALSE]]
    /\ \/ cache' = cache
       \/ /\ Cacheable
          /\ cache' = [valid |-> TRUE, header |-> observed[t][HeaderKey].value,
                       idx |-> observed[t][IdxStateKey].value,
                       stamp |-> observed[t][StampKey].value]
    /\ Moves(t, "opened")
    /\ UNCHANGED <<fdbVars, role, failed>>

StartPc(kind) ==
    CASE kind = "writer" -> "consult"
      [] kind = "idxAdmin" -> "consultIdx"
      [] kind = "lockAdmin" -> "writeHeader"

\* A fully locked store cannot be opened, except by the program that is
\* changing the lock (the bypass reason matches).
Opened(t) ==
    LET blocked == view[t].header = "FullStore" /\ role[t].kind # "lockAdmin"
    IN  \/ blocked /\ FailTxn(t)
        \/ ~ blocked /\ Idle(t, StartPc(role[t].kind))

OpenStep(t) ==
    \/ /\ pc[t] = "open"
       /\ FDB!Read(t, HeaderKey)
       /\ Moves(t, "dbIdx")
       /\ UNCHANGED <<role, failed, view, cache>>
    \/ /\ pc[t] = "open"
       /\ cache.valid
       /\ FDB!SnapshotRead(t, StampKey)
       /\ Moves(t, "cacheCheck")
       /\ UNCHANGED <<role, failed, view, cache>>
    \/ /\ pc[t] = "cacheCheck"
       /\ observed[t][StampKey].value = cache.stamp
       /\ UseCache(t)
    \/ /\ pc[t] = "cacheCheck"
       /\ observed[t][StampKey].value # cache.stamp
       /\ FDB!Read(t, HeaderKey)
       /\ Moves(t, "dbIdx")
       /\ UNCHANGED <<role, failed, view, cache>>
    \/ /\ pc[t] = "dbIdx"
       /\ FDB!SnapshotRead(t, IdxStateKey)
       /\ Moves(t, "dbStamp")
       /\ UNCHANGED <<role, failed, view, cache>>
    \/ /\ pc[t] = "dbStamp"
       /\ FDB!SnapshotRead(t, StampKey)
       /\ Moves(t, "dbDone")
       /\ UNCHANGED <<role, failed, view, cache>>
    \/ pc[t] = "dbDone" /\ LoadFromDb(t)
    \/ pc[t] = "opened" /\ Opened(t)

-----------------------------------------------------------------------------
\* Programs

\* A record writer: getIndexState adds a read conflict on the index state,
\* validateRecordUpdateAllowed checks the loaded lock, then the record is
\* saved and the index entry is written unless the index is disabled.
WriterStep(t) ==
    \/ /\ pc[t] = "consult"
       /\ IF WriterIndexConflict
          THEN FDB!AddReadConflict(t, IdxStateKey, IdxStateKey)
          ELSE UNCHANGED fdbVars
       /\ Moves(t, "lockCheck")
       /\ UNCHANGED <<role, failed, view, cache>>
    \/ pc[t] = "lockCheck" /\ view[t].header = "ForbidUpdate" /\ FailTxn(t)
    \/ pc[t] = "lockCheck" /\ view[t].header # "ForbidUpdate" /\ Idle(t, "writeRec")
    \/ /\ pc[t] = "writeRec"
       /\ FDB!Write(t, RecKey, t)
       /\ Moves(t, IF view[t].idx # "Disabled" THEN "writeEntry" ELSE "commit")
       /\ UNCHANGED <<role, failed, view, cache>>
    \/ /\ pc[t] = "writeEntry"
       /\ FDB!Write(t, EntryKey, t)
       /\ Moves(t, "commit")
       /\ UNCHANGED <<role, failed, view, cache>>

ChangeIdx(t, v) ==
    /\ FDB!Write(t, IdxStateKey, v)
    /\ Moves(t, "stamp")
    /\ UNCHANGED <<role, failed, view, cache>>

\* A readable index has no state key, so becoming readable clears it.
ClearIdx(t) ==
    /\ FDB!Clear(t, IdxStateKey)
    /\ Moves(t, "stamp")
    /\ UNCHANGED <<role, failed, view, cache>>

\* markIndexWriteOnly, markIndexDisabled, markIndexReadable and rebuild:
\* addIndexStateReadConflict, then a read of the state key, then a change.
IdxDecide(t) ==
    LET prev == observed[t][IdxStateKey].value
        target == role[t].arg
    IN  \/ /\ target \in {"WriteOnly", "Disabled"}
           /\ \/ prev = target /\ Idle(t, "commit")
              \/ prev # target /\ ChangeIdx(t, target)
        \/ /\ target = "Readable"
           /\ \/ prev = Readable /\ Idle(t, "commit")
              \/ prev \in {"WriteOnly", "ReadableUniquePending"} /\ ClearIdx(t)
              \/ prev = "Disabled" /\ FailTxn(t)
        \/ /\ target = "UniquePending"
           /\ \/ prev = "WriteOnly" /\ ChangeIdx(t, "ReadableUniquePending")
              \/ prev = "ReadableUniquePending" /\ Idle(t, "commit")
              \/ prev \notin {"WriteOnly", "ReadableUniquePending"} /\ FailTxn(t)
        \/ /\ target = "Rebuild" /\ ClearIdx(t)

\* A change to a cacheable store bumps the meta-data version stamp so every
\* cache entry is stale. The stamp is a versionstamp, unique per commit; the
\* transaction id stands in for it.
BumpStamp(t, enabled) ==
    \/ /\ Cacheable /\ enabled
       /\ FDB!Write(t, StampKey, t)
       /\ Moves(t, "commit")
       /\ UNCHANGED <<role, failed, view, cache>>
    \/ ~ (Cacheable /\ enabled) /\ Idle(t, "commit")

IdxAdminStep(t) ==
    \/ /\ pc[t] = "consultIdx"
       /\ FDB!AddReadConflict(t, IdxStateKey, IdxStateKey)
       /\ Moves(t, "readIdx")
       /\ UNCHANGED <<role, failed, view, cache>>
    \/ /\ pc[t] = "readIdx"
       /\ FDB!Read(t, IdxStateKey)
       /\ Moves(t, "decideIdx")
       /\ UNCHANGED <<role, failed, view, cache>>
    \/ pc[t] = "decideIdx" /\ IdxDecide(t)
    \/ pc[t] = "stamp" /\ BumpStamp(t, BumpOnIndexChange)

\* setStoreLockStateAsync and clearStoreLockStateAsync: updateStoreHeaderAsync
\* rewrites the header the open loaded.
LockAdminStep(t) ==
    \/ /\ pc[t] = "writeHeader"
       /\ IF role[t].arg = "Unlocked"
          THEN FDB!Clear(t, HeaderKey)
          ELSE FDB!Write(t, HeaderKey, role[t].arg)
       /\ Moves(t, "stampLock")
       /\ UNCHANGED <<role, failed, view, cache>>
    \/ pc[t] = "stampLock" /\ BumpStamp(t, BumpOnLockChange)

Next ==
    \E t \in Txns :
        \/ \E p \in Programs : BeginTxn(t, p)
        \/ /\ txn[t].status = "active"
           /\ role[t] # NoRole
           /\ \/ OpenStep(t)
              \/ WriterStep(t)
              \/ IdxAdminStep(t)
              \/ LockAdminStep(t)
              \/ pc[t] = "commit" /\ CommitStep(t)
        \/ RetryTxn(t)

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* TLC configuration helpers

Perms == Permutations(Txns)

BoundedAborts == aborts <= MaxAborts

-----------------------------------------------------------------------------
\* Properties

BaseMonotonicVersions == FDB!MonotonicVersions
BaseSerializableHistory == FDB!SerializableHistory
BaseSnapshotConsistency == FDB!SnapshotConsistency

WriterCommits == {i \in 1 .. Len(history) : role[history[i].txn].kind = "writer"}

\* history[i] commits to store[i + 1], so store[i] is the version it replaced.
\* A record writer commits only while the store is unlocked.
WriteHonorsLock ==
    \A i \in WriterCommits : store[i][HeaderKey] = Unlocked

\* A record writer maintains the index entry exactly when the index is not
\* disabled in the version it replaced.
WriteMaintainsIndex ==
    \A i \in WriterCommits :
        (EntryKey \in DOMAIN history[i].writes) <=> (store[i][IdxStateKey] # "Disabled")

\* The same two facts read from the data alone.
DataWritesHonorLock ==
    \A v \in 2 .. Len(store) :
        store[v][RecKey] # store[v - 1][RecKey] => store[v - 1][HeaderKey] = Unlocked

EntriesOnlyWhenEnabled ==
    \A v \in 2 .. Len(store) :
        store[v][EntryKey] # store[v - 1][EntryKey] => store[v - 1][IdxStateKey] # "Disabled"

\* The cache is safe because every header or index state change of a
\* cacheable store changes the stamp.
StampBumped ==
    Cacheable =>
        \A v \in 2 .. Len(store) :
            (store[v][HeaderKey] # store[v - 1][HeaderKey]
                \/ store[v][IdxStateKey] # store[v - 1][IdxStateKey])
            => store[v][StampKey] # store[v - 1][StampKey]

\* What an open loaded, from the cache or the database, equals the store at
\* the transaction's read version.
ViewCurrent ==
    \A t \in Txns :
        (txn[t].status = "active" /\ view[t] # NoView) =>
            /\ view[t].header = store[txn[t].readVersion][HeaderKey]
            /\ view[t].idx = store[txn[t].readVersion][IdxStateKey]

-----------------------------------------------------------------------------
\* Reachability witnesses: each is expected to FAIL.

NoCacheHit == \A t \in Txns : ~ view[t].fromCache

NoWriterConflictAbort ==
    \A t \in Txns : ~ (role[t].kind = "writer" /\ txn[t].status = "aborted" /\ t \notin failed)

NoWriterLocked == \A t \in failed : role[t].kind # "writer"

NoDisabledWrite == \A i \in WriterCommits : store[i][IdxStateKey] # "Disabled"

=============================================================================
