------------------------- MODULE OnlineIndexerCounting -------------------------
(* Online index build of a non-idempotent index (a counting aggregate), with the WRITE_ONLY and WRITE_ONLY_WITH_TRACKING states, over the FDBTransaction model: the aggregate must equal the sum over the indexed records. *)

EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANTS
    Txns,                  \* transaction slots; each runs one program, retrying on conflict
    NumRecs,               \* records, ordered by primary key
    NumIndexers,           \* indexers that may run the build
    MaxVal,                \* record values are 1 .. MaxVal
    Mode,                  \* "counting" (WRITE_ONLY) or "tracking" (WRITE_ONLY_WITH_TRACKING)
    SeedRecord,            \* whether record 1 exists, already counted, before any transaction
    ChunkRecordConflict,   \* whether a chunk's records get a read conflict: the scan's, or with tracking one per indexed record
    ChunkRangeSetConflict, \* whether a chunk reads the whole range set with a read conflict
    HeartbeatReadConflict, \* whether a chunk reads the heartbeats with a read conflict (not so in mutual indexing)
    UserReadsRangeSet,     \* whether a user write reads the range set with a read conflict
    TrackedSkipped,        \* whether a chunk skips the records the tracking table holds
    FinishChecksRangeSet,  \* whether marking readable checks the range set is complete
    MaxAborts              \* TLC bound on aborts

ASSUME
    /\ NumRecs \in 1 .. 2 /\ NumIndexers \in 1 .. 2 /\ MaxVal \in 1 .. 2
    /\ Mode \in {"counting", "tracking"}
    /\ SeedRecord \in BOOLEAN
    /\ {ChunkRecordConflict, ChunkRangeSetConflict, HeartbeatReadConflict, UserReadsRangeSet,
        TrackedSkipped, FinishChecksRangeSet} \subseteq BOOLEAN

VARIABLES store, history, txn, aborts, observed,  \* FDBTransaction state
          role,    \* role[t]: the program t runs: its kind, its indexer or record, and a value
          pc,      \* pc[t]: the next step of t's program
          failed,  \* transactions that ended with an exception
          ph,      \* ph[i]: indexer i's phase
          aux      \* aux[t]: values a program computed: delta, tracking flag, chunk range, cursor

vars == <<store, history, txn, aborts, observed, role, pc, failed, ph, aux>>
fdbVars == <<store, history, txn, aborts, observed>>

Recs == 1 .. NumRecs
Indexers == 1 .. NumIndexers
MaxSum == NumRecs * MaxVal
BuildState == IF Mode = "counting" THEN "WriteOnly" ELSE "WriteOnlyTracking"

\* The index state key: absent is READABLE. Every key is a tuple of two
\* strings or a string and a transaction, never an integer, because TLC cannot
\* order integers against the strings Absent and Unwritten.
StateKey == <<"S", "0">>
HKey(i) == <<"H", ToString(i)>>   \* indexer i's heartbeat
BKey(r) == <<"B", ToString(r)>>   \* the range set: record r is built
TKey(r) == <<"T", ToString(r)>>   \* the tracking table: record r is tracked
RKey(r) == <<"R", ToString(r)>>   \* record r; holds its value
DKey(t) == <<"D", t>>             \* the delta transaction t added to the aggregate
\* The seed delta: the aggregate's value for the record that exists at the start.
SeedKey == <<"DS", "0">>

TxnSeq == CHOOSE s \in [1 .. Cardinality(Txns) -> Txns] :
    \A i, j \in DOMAIN s : i # j => s[i] # s[j]
DFirst == SeedKey
DLast == DKey(TxnSeq[Cardinality(Txns)])

\* The aggregate is a sum of per-transaction deltas, like an atomic ADD: the
\* deltas are written to keys no other transaction writes, so they never
\* conflict, and the aggregate is the sum of the keys that exist.
KeyOrder ==
    <<StateKey>>
    \o [i \in Indexers |-> HKey(i)]
    \o [r \in Recs |-> BKey(r)]
    \o [r \in Recs |-> TKey(r)]
    \o [r \in Recs |-> RKey(r)]
    \o <<SeedKey>>
    \o [j \in 1 .. Cardinality(Txns) |-> DKey(TxnSeq[j])]

\* Numbers are stored as strings.
Num(s) == CHOOSE d \in -MaxSum .. MaxSum : ToString(d) = s

AllKeys == {KeyOrder[j] : j \in DOMAIN KeyOrder}

\* Heartbeat expiry is arbitrary, as in OnlineIndexer.tla.
FDB == INSTANCE FDBTransaction
    WITH Keys <- AllKeys,
         Values <- {"WriteOnly", "WriteOnlyTracking", "Built", "Tracked", "Beat"}
                   \cup {ToString(d) : d \in -MaxSum .. MaxSum},
         KeyOrder <- KeyOrder

Absent == FDB!Absent
Readable == Absent
Unbuilt == Absent

Progs ==
    {[kind |-> "save", who |-> r, val |-> v] : r \in Recs, v \in 1 .. MaxVal}
    \cup {[kind |-> "delete", who |-> r, val |-> 0] : r \in Recs}
    \cup {[kind |-> k, who |-> i, val |-> 0] : k \in {"t0", "chunk", "finish"}, i \in Indexers}
    \* OnlineIndexer.markReadable, called outside any build.
    \cup {[kind |-> "mark", who |-> 0, val |-> 0]}

IndexerKinds == {"t0", "chunk", "finish"}
NoRole == [kind |-> "none", who |-> 0, val |-> 0]
NoAux == [dl |-> 0, tk |-> FALSE, lo |-> 0, hi |-> 0, cur |-> 0]

Phases == {"start", "chunking", "finishing", "done", "failed"}
PcValues == {"idle", "done", "failed",
             "w_state", "w_rec", "w_decide", "w_b", "w_bdec", "w_t", "w_tdec", "w_tb", "w_tb2",
             "w_tbdec", "w_wr", "w_wd", "w_wt",
             "t_state", "t_hb", "t_decide", "t_setState", "t_clearD", "t_clearB", "t_clearT",
             "t_clearH", "t_hbwrite",
             "c_state", "c_missing", "c_hb", "c_decide", "c_scan", "c_trk", "c_conf", "c_delta", "c_built",
             "c_hbwrite",
             "f_state", "f_missing", "f_decide", "f_clearS", "f_clearB", "f_clearT", "f_clearH",
             "commit"}

TypeOK ==
    /\ FDB!TypeOK
    /\ role \in [Txns -> Progs \cup {NoRole}]
    /\ pc \in [Txns -> PcValues]
    /\ failed \subseteq Txns
    /\ ph \in [Indexers -> Phases]

\* With a seed, record 1 starts with value 1 and the aggregate already counts it
\* (the seed delta), as if a user had saved it while the index was readable.
Init ==
    /\ store = <<[k \in AllKeys |->
                    IF SeedRecord /\ k = RKey(1) THEN "1"
                    ELSE IF SeedRecord /\ k = SeedKey THEN "1"
                    ELSE Absent]>>
    /\ history = <<>>
    /\ txn = [t \in Txns |-> [status |-> "idle", readVersion |-> 1,
                               readSet |-> {}, writeBuffer |-> FDB!EmptyBuffer,
                               writeConflictKeys |-> {}]]
    /\ aborts = 0
    /\ observed = [t \in Txns |-> FDB!EmptyObserved]
    /\ role = [t \in Txns |-> NoRole]
    /\ pc = [t \in Txns |-> "idle"]
    /\ failed = {}
    /\ ph = [i \in Indexers |-> "start"]
    /\ aux = [t \in Txns |-> NoAux]

-----------------------------------------------------------------------------
\* Step helpers

Seen(t, k) == observed[t][k].value
Go(t, n) == pc' = [pc EXCEPT ![t] = n]
A(t) == aux[t]
SetA(t, dl, tk) == [aux[t] EXCEPT !.dl = dl, !.tk = tk]

\* An FDB step that leaves everything else alone.
Fdb(t, n) ==
    /\ Go(t, n)
    /\ UNCHANGED <<role, failed, ph, aux>>

\* A step with no FDB operation.
Pure(t, n, a) ==
    /\ Go(t, n)
    /\ aux' = [aux EXCEPT ![t] = a]
    /\ UNCHANGED <<fdbVars, role, failed, ph>>

StartPc(kind) ==
    CASE kind \in {"save", "delete"} -> "w_state"
      [] kind = "t0" -> "t_state"
      [] kind = "chunk" -> "c_state"
      [] kind \in {"finish", "mark"} -> "f_state"

\* An indexer runs one transaction at a time, retrying it on conflict.
InFlight(i) ==
    \E u \in Txns :
        /\ role[u].kind \in IndexerKinds
        /\ role[u].who = i
        /\ pc[u] \notin {"done", "failed"}

CanBegin(p) ==
    CASE p.kind \in {"save", "delete", "mark"} -> TRUE
      [] p.kind = "t0" -> ph[p.who] = "start" /\ ~ InFlight(p.who)
      [] p.kind = "chunk" -> ph[p.who] = "chunking" /\ ~ InFlight(p.who)
      [] p.kind = "finish" -> ph[p.who] = "finishing" /\ ~ InFlight(p.who)

BeginTxn(t, p) ==
    /\ role[t] = NoRole
    /\ CanBegin(p)
    /\ FDB!Begin(t)
    /\ role' = [role EXCEPT ![t] = p]
    /\ Go(t, StartPc(p.kind))
    /\ UNCHANGED <<failed, ph, aux>>

RetryTxn(t) ==
    /\ role[t] # NoRole
    /\ t \notin failed
    /\ FDB!Retry(t)
    /\ Go(t, StartPc(role[t].kind))
    /\ aux' = [aux EXCEPT ![t] = NoAux]
    /\ UNCHANGED <<role, failed, ph>>

\* An exception ends the transaction and, for an indexer, the build.
FailTxn(t) ==
    /\ FDB!Abort(t)
    /\ failed' = failed \cup {t}
    /\ Go(t, "failed")
    /\ ph' = IF role[t].kind \notin IndexerKinds THEN ph ELSE [ph EXCEPT ![role[t].who] = "failed"]
    /\ UNCHANGED <<role, aux>>

NextPhase(t) ==
    CASE role[t].kind = "t0" -> "chunking"
      [] role[t].kind = "chunk" -> IF aux[t].lo = 0 THEN "finishing" ELSE "chunking"
      [] role[t].kind = "finish" -> "done"

CommitStep(t) ==
    /\ FDB!Commit(t)
    /\ pc' = [pc EXCEPT ![t] = IF txn'[t].status = "committed" THEN "done" ELSE pc[t]]
    /\ ph' = IF txn'[t].status = "committed" /\ role[t].kind \in IndexerKinds
             THEN [ph EXCEPT ![role[t].who] = NextPhase(t)]
             ELSE ph
    /\ UNCHANGED <<role, failed, aux>>

OthersBeat(t) == \E j \in Indexers \ {role[t].who} : Seen(t, HKey(j)) # Absent

UnbuiltRecs(t) == {r \in Recs : Seen(t, BKey(r)) = Unbuilt}

\* The value of record r a transaction has read; 0 if the record is absent.
ValAt(t, r) == IF Seen(t, RKey(r)) = Absent THEN 0 ELSE Num(Seen(t, RKey(r)))

-----------------------------------------------------------------------------
\* User writes (StandardIndexMaintainer.updateWhileWriteOnly): the index adds
\* a delta, -old + new. A readable index is always maintained. A write-only
\* index is maintained only for a record the range set marks built: an unbuilt
\* record is left to the chunk that will scan it. With tracking, an insert is
\* always indexed and tracked; an update or delete of a tracked record, or of
\* a built one, is maintained; an update of an untracked, unbuilt record
\* indexes its new value and tracks it.

WriterStep(t) ==
    LET r == role[t].who
        old == ValAt(t, r)
        new == role[t].val
        s == Seen(t, StateKey)
        built == Seen(t, BKey(r)) = "Built"
        tracked == Seen(t, TKey(r)) = "Tracked"
    IN  \/ /\ pc[t] = "w_state"
           /\ FDB!Read(t, StateKey)
           /\ Fdb(t, "w_rec")
        \/ /\ pc[t] = "w_rec"
           /\ FDB!Read(t, RKey(r))
           /\ Fdb(t, "w_decide")
        \/ pc[t] = "w_decide" /\ s = Readable /\ Pure(t, "w_wr", SetA(t, new - old, FALSE))
        \/ pc[t] = "w_decide" /\ s = "WriteOnly" /\ Pure(t, "w_b", A(t))
        \/ pc[t] = "w_decide" /\ s = "WriteOnlyTracking" /\ old = 0
           /\ Pure(t, "w_wr", SetA(t, new, new > 0))
        \/ pc[t] = "w_decide" /\ s = "WriteOnlyTracking" /\ old > 0 /\ Pure(t, "w_t", A(t))
        \* WRITE_ONLY: is the record already indexed? A read of its range set key.
        \/ /\ pc[t] = "w_b"
           /\ IF UserReadsRangeSet THEN FDB!Read(t, BKey(r)) ELSE FDB!SnapshotRead(t, BKey(r))
           /\ Fdb(t, "w_bdec")
        \/ pc[t] = "w_bdec" /\ built /\ Pure(t, "w_wr", SetA(t, new - old, FALSE))
        \/ pc[t] = "w_bdec" /\ ~ built /\ Pure(t, "w_wr", SetA(t, 0, FALSE))
        \* WRITE_ONLY_WITH_TRACKING: the tracking table first, with a conflict.
        \/ /\ pc[t] = "w_t"
           /\ FDB!Read(t, TKey(r))
           /\ Fdb(t, "w_tdec")
        \/ pc[t] = "w_tdec" /\ tracked /\ Pure(t, "w_wr", SetA(t, new - old, FALSE))
        \/ pc[t] = "w_tdec" /\ ~ tracked /\ Pure(t, "w_tb", A(t))
        \* An untracked record: the range set at snapshot isolation, then a
        \* read conflict only on this record's key.
        \/ /\ pc[t] = "w_tb"
           /\ FDB!SnapshotRead(t, BKey(r))
           /\ Fdb(t, "w_tb2")
        \/ /\ pc[t] = "w_tb2"
           /\ FDB!AddReadConflict(t, BKey(r), BKey(r))
           /\ Fdb(t, "w_tbdec")
        \/ pc[t] = "w_tbdec" /\ built /\ Pure(t, "w_wr", SetA(t, new - old, FALSE))
        \/ pc[t] = "w_tbdec" /\ ~ built /\ Pure(t, "w_wr", SetA(t, new, new > 0))
        \/ /\ pc[t] = "w_wr"
           /\ IF new > 0 THEN FDB!Write(t, RKey(r), ToString(new)) ELSE FDB!Clear(t, RKey(r))
           /\ Fdb(t, "w_wd")
        \/ /\ pc[t] = "w_wd"
           /\ IF A(t).dl # 0 THEN FDB!Write(t, DKey(t), ToString(A(t).dl)) ELSE UNCHANGED fdbVars
           /\ Fdb(t, "w_wt")
        \/ /\ pc[t] = "w_wt"
           /\ IF A(t).tk THEN FDB!Write(t, TKey(r), "Tracked") ELSE UNCHANGED fdbVars
           /\ Fdb(t, "commit")

-----------------------------------------------------------------------------
\* The first transaction of a build. A readable index is rebuilt: the state
\* goes to the build state and all index data (the deltas), the range set, the
\* tracking table and every heartbeat are cleared. A write-only index is
\* continued: the heartbeats are checked.

T0Step(t) ==
    LET i == role[t].who
        prev == Seen(t, StateKey)
    IN  \/ /\ pc[t] = "t_state"
           /\ FDB!Read(t, StateKey)
           /\ Fdb(t, "t_hb")
        \/ /\ pc[t] = "t_hb"
           /\ FDB!RangeRead(t, HKey(1), HKey(NumIndexers))
           /\ Fdb(t, "t_decide")
        \/ pc[t] = "t_decide" /\ prev = Readable /\ Pure(t, "t_setState", A(t))
        \/ pc[t] = "t_decide" /\ prev = BuildState /\ ~ OthersBeat(t) /\ Pure(t, "t_hbwrite", A(t))
        \/ pc[t] = "t_decide" /\ prev = BuildState /\ OthersBeat(t)
           /\ (Pure(t, "t_hbwrite", A(t)) \/ FailTxn(t))
        \* Another write-only state. Unreachable with a single Mode; the Java
        \* would continue the build in whatever write-only state it finds.
        \/ pc[t] = "t_decide" /\ prev \notin {Readable, BuildState} /\ FailTxn(t)
        \/ /\ pc[t] = "t_setState"
           /\ FDB!Write(t, StateKey, BuildState)
           /\ Fdb(t, "t_clearD")
        \/ /\ pc[t] = "t_clearD"
           /\ FDB!ClearRange(t, DFirst, DLast)
           /\ Fdb(t, "t_clearB")
        \/ /\ pc[t] = "t_clearB"
           /\ FDB!ClearRange(t, BKey(1), BKey(NumRecs))
           /\ Fdb(t, "t_clearT")
        \/ /\ pc[t] = "t_clearT"
           /\ FDB!ClearRange(t, TKey(1), TKey(NumRecs))
           /\ Fdb(t, "t_clearH")
        \/ /\ pc[t] = "t_clearH"
           /\ FDB!ClearRange(t, HKey(1), HKey(NumIndexers))
           /\ Fdb(t, "t_hbwrite")
        \/ /\ pc[t] = "t_hbwrite"
           /\ FDB!Write(t, HKey(i), "Beat")
           /\ Fdb(t, "commit")

-----------------------------------------------------------------------------
\* A build chunk: read the state, the range set and the heartbeats, scan the
\* first missing records, add one delta for the records it indexes, write
\* their range set keys, and write the heartbeat. With tracking, a chunk skips
\* the records a user write already indexed and tracked
\* (IndexingBase.updateMaintainerBuilder).

\* Whether a chunk indexes record r: the record exists and, with tracking, is
\* not tracked.
ChunkIndexes(t, r) ==
    /\ Seen(t, RKey(r)) # Absent
    /\ ~ (Mode = "tracking" /\ TrackedSkipped /\ Seen(t, TKey(r)) = "Tracked")

RECURSIVE ChunkSum(_, _, _)
ChunkSum(t, lo, hi) ==
    IF lo > hi THEN 0
    ELSE (IF ChunkIndexes(t, lo) THEN ValAt(t, lo) ELSE 0) + ChunkSum(t, lo + 1, hi)

ChunkStep(t) ==
    LET i == role[t].who
        un == UnbuiltRecs(t)
        lo == CHOOSE r \in un : \A s \in un : r <= s
        a == A(t)
    IN  \/ /\ pc[t] = "c_state"
           /\ FDB!Read(t, StateKey)
           /\ Fdb(t, "c_missing")
        \/ /\ pc[t] = "c_missing"
           /\ IF ChunkRangeSetConflict
              THEN FDB!RangeRead(t, BKey(1), BKey(NumRecs))
              ELSE FDB!SnapshotRangeRead(t, BKey(1), BKey(NumRecs))
           /\ Fdb(t, "c_hb")
        \/ /\ pc[t] = "c_hb"
           /\ IF HeartbeatReadConflict
              THEN FDB!RangeRead(t, HKey(1), HKey(NumIndexers))
              ELSE FDB!SnapshotRangeRead(t, HKey(1), HKey(NumIndexers))
           /\ Fdb(t, "c_decide")
        \/ pc[t] = "c_decide" /\ Seen(t, StateKey) # BuildState /\ FailTxn(t)
        \/ pc[t] = "c_decide" /\ Seen(t, StateKey) = BuildState /\ OthersBeat(t) /\ FailTxn(t)
        \/ pc[t] = "c_decide" /\ Seen(t, StateKey) = BuildState /\ un = {}
           /\ Pure(t, "c_hbwrite", A(t))
        \/ /\ pc[t] = "c_decide" /\ Seen(t, StateKey) = BuildState /\ un # {}
           /\ \E hi \in lo .. NumRecs :
                /\ \A r \in lo .. hi : r \in un
                /\ Pure(t, "c_scan", [A(t) EXCEPT !.lo = lo, !.hi = hi, !.cur = lo])
        \* WRITE_ONLY scans its records with a conflict. With tracking
        \* (canUseSnapshotResolution), the records and the tracking table are
        \* read at snapshot isolation, and c_conf adds a read conflict on each
        \* record the chunk indexes. A tracked record, or one a user inserts
        \* after the chunk's read version (an insert is always tracked), gets
        \* no conflict.
        \/ /\ pc[t] = "c_scan"
           /\ IF Mode = "counting" /\ ChunkRecordConflict
              THEN FDB!RangeRead(t, RKey(a.lo), RKey(a.hi))
              ELSE FDB!SnapshotRangeRead(t, RKey(a.lo), RKey(a.hi))
           /\ Fdb(t, "c_trk")
        \/ /\ pc[t] = "c_trk"
           /\ IF Mode = "tracking"
              THEN FDB!SnapshotRangeRead(t, TKey(a.lo), TKey(a.hi)) ELSE UNCHANGED fdbVars
           /\ Fdb(t, IF Mode = "tracking" /\ ChunkRecordConflict THEN "c_conf" ELSE "c_delta")
        \* One record at a time, from a.lo; a.cur is back at a.lo for c_built.
        \/ /\ pc[t] = "c_conf"
           /\ IF ChunkIndexes(t, a.cur)
              THEN FDB!AddReadConflict(t, RKey(a.cur), RKey(a.cur)) ELSE UNCHANGED fdbVars
           /\ Go(t, IF a.cur < a.hi THEN "c_conf" ELSE "c_delta")
           /\ aux' = [aux EXCEPT ![t] = [A(t) EXCEPT !.cur = IF a.cur < a.hi THEN a.cur + 1 ELSE a.lo]]
           /\ UNCHANGED <<role, failed, ph>>
        \/ /\ pc[t] = "c_delta"
           /\ IF ChunkSum(t, a.lo, a.hi) # 0
              THEN FDB!Write(t, DKey(t), ToString(ChunkSum(t, a.lo, a.hi)))
              ELSE UNCHANGED fdbVars
           /\ Fdb(t, "c_built")
        \/ /\ pc[t] = "c_built"
           /\ FDB!Write(t, BKey(a.cur), "Built")
           /\ IF a.cur < a.hi
              THEN /\ Go(t, "c_built")
                   /\ aux' = [aux EXCEPT ![t] = [A(t) EXCEPT !.cur = a.cur + 1]]
              ELSE /\ Go(t, "c_hbwrite")
                   /\ UNCHANGED aux
           /\ UNCHANGED <<role, failed, ph>>
        \/ /\ pc[t] = "c_hbwrite"
           /\ FDB!Write(t, HKey(i), "Beat")
           /\ Fdb(t, "commit")

-----------------------------------------------------------------------------
\* Marking the index readable: the range set must be complete, then the state,
\* the range set, the tracking table and the heartbeats are cleared. The deltas
\* stay: they are the aggregate.

FinishStep(t) ==
    LET s == Seen(t, StateKey)
    IN  \/ /\ pc[t] = "f_state"
           /\ FDB!Read(t, StateKey)
           /\ Fdb(t, IF FinishChecksRangeSet THEN "f_missing" ELSE "f_decide")
        \/ /\ pc[t] = "f_missing"
           /\ FDB!RangeRead(t, BKey(1), BKey(NumRecs))
           /\ Fdb(t, "f_decide")
        \/ pc[t] = "f_decide" /\ s = Readable /\ Pure(t, "commit", A(t))
        \/ pc[t] = "f_decide" /\ s = BuildState /\ FinishChecksRangeSet /\ UnbuiltRecs(t) # {}
           /\ FailTxn(t)
        \/ pc[t] = "f_decide" /\ s = BuildState /\ (~ FinishChecksRangeSet \/ UnbuiltRecs(t) = {})
           /\ Pure(t, "f_clearS", A(t))
        \/ /\ pc[t] = "f_clearS"
           /\ FDB!Clear(t, StateKey)
           /\ Fdb(t, "f_clearB")
        \/ /\ pc[t] = "f_clearB"
           /\ FDB!ClearRange(t, BKey(1), BKey(NumRecs))
           /\ Fdb(t, "f_clearT")
        \/ /\ pc[t] = "f_clearT"
           /\ FDB!ClearRange(t, TKey(1), TKey(NumRecs))
           /\ Fdb(t, "f_clearH")
        \/ /\ pc[t] = "f_clearH"
           /\ FDB!ClearRange(t, HKey(1), HKey(NumIndexers))
           /\ Fdb(t, "commit")

Next ==
    \E t \in Txns :
        \/ \E p \in Progs : BeginTxn(t, p)
        \/ /\ txn[t].status = "active"
           /\ role[t] # NoRole
           /\ \/ role[t].kind \in {"save", "delete"} /\ WriterStep(t)
              \/ role[t].kind = "t0" /\ T0Step(t)
              \/ role[t].kind = "chunk" /\ ChunkStep(t)
              \/ role[t].kind \in {"finish", "mark"} /\ FinishStep(t)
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

RECURSIVE SumTxns(_, _)
SumTxns(v, S) ==
    IF S = {} THEN 0
    ELSE LET x == CHOOSE y \in S : TRUE
         IN  (IF store[v][DKey(x)] = Absent THEN 0 ELSE Num(store[v][DKey(x)]))
             + SumTxns(v, S \ {x})

RECURSIVE SumRecs(_, _)
SumRecs(v, S) ==
    IF S = {} THEN 0
    ELSE LET r == CHOOSE y \in S : TRUE
             s == store[v][StateKey]
             counted ==
                 \/ s = Readable
                 \/ store[v][BKey(r)] = "Built"
                 \/ s = "WriteOnlyTracking" /\ store[v][TKey(r)] = "Tracked"
         IN  (IF counted /\ store[v][RKey(r)] # Absent THEN Num(store[v][RKey(r)]) ELSE 0)
             + SumRecs(v, S \ {r})

\* The aggregate is the sum over the records the index covers: all of them when
\* the index is readable, the built ones (and the tracked ones) while it builds.
\* A record counted twice or not at all breaks this.
AggregateMatches ==
    \A v \in 1 .. Len(store) :
        (IF store[v][SeedKey] = Absent THEN 0 ELSE Num(store[v][SeedKey])) + SumTxns(v, Txns)
            = SumRecs(v, Recs)

\* The range set and the tracking table exist only while the index is being built.
BuildDataOnlyWhileBuilding ==
    \A v \in 1 .. Len(store) :
        store[v][StateKey] = Readable =>
            \A r \in Recs : store[v][BKey(r)] = Unbuilt /\ store[v][TKey(r)] = Absent

-----------------------------------------------------------------------------
\* Reachability witnesses: each is expected to FAIL.

NeverReadable ==
    ~ \E v, w \in 1 .. Len(store) :
        /\ v < w
        /\ store[v][StateKey] = BuildState
        /\ store[w][StateKey] = Readable

CommittedKind(kind) == {i \in 1 .. Len(history) : role[history[i].txn].kind = kind}

OnlyOneIndexerProgressed ==
    \A i, j \in CommittedKind("chunk") : role[history[i].txn].who = role[history[j].txn].who

NoChunkConflictAbort ==
    \A t \in Txns : ~ (role[t].kind = "chunk" /\ txn[t].status = "aborted" /\ t \notin failed)

NoWriterConflictAbort ==
    \A t \in Txns :
        ~ (role[t].kind \in {"save", "delete"} /\ txn[t].status = "aborted" /\ t \notin failed)

\* A user write maintained the index while it was being built.
NoWriteDuringBuild ==
    \A i \in 1 .. Len(history) :
        ~ (role[history[i].txn].kind \in {"save", "delete"}
           /\ store[i][StateKey] = BuildState /\ DKey(history[i].txn) \in DOMAIN history[i].writes)

\* A user write tracked a record.
NoTracking ==
    \A i \in 1 .. Len(history) :
        ~ (role[history[i].txn].kind \in {"save", "delete"}
           /\ \E r \in Recs : TKey(r) \in DOMAIN history[i].writes)

=============================================================================
