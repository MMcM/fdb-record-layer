---------------------- MODULE OnlineIndexerMultiTarget ----------------------
(* Multi-target online index build (IndexingMultiTargetByRecords) of two counting indexes over the FDBTransaction model: one scan builds both, and each index must equal the sum over the records it covers. *)

EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANTS
    Txns,                  \* transaction slots; each runs one program, retrying on conflict
    NumRecs,               \* records, ordered by primary key
    Cover2,                \* the records target 2 covers; target 1 (the primary) covers all
    MaxVal,                \* record values are 1 .. MaxVal
    InitialState,          \* "fresh" (both targets readable) or "skewed" (target 2 has a range built that the primary lacks)
    SeedRecord,            \* whether record 1 exists, already counted, before any transaction (fresh start)
    MaxRestarts,           \* how often the indexer process may stop and start again
    MaxUsers,              \* how many user write transactions may run (a TLC bound)
    ChunkRecordConflict,   \* whether a chunk's record scan adds a read conflict
    ChunkRangeSetConflict, \* whether a chunk reads the primary's range set with a read conflict
    UserReadsRangeSet,     \* whether a user write reads a target's range set with a read conflict
    FinishChecksRangeSet,  \* whether marking a target readable checks that its range set is complete
    MaxAborts              \* TLC bound on aborts

ASSUME
    /\ NumRecs \in 1 .. 2 /\ MaxVal \in 1 .. 2 /\ MaxRestarts \in 0 .. 2 /\ MaxUsers \in 0 .. 5
    /\ Cover2 \subseteq 1 .. NumRecs
    /\ InitialState \in {"fresh", "skewed"}
    /\ InitialState = "skewed" => 1 \in Cover2
    /\ {SeedRecord, ChunkRecordConflict, ChunkRangeSetConflict, UserReadsRangeSet,
        FinishChecksRangeSet} \subseteq BOOLEAN

VARIABLES store, history, txn, aborts, observed,  \* FDBTransaction state
          role,      \* role[t]: the program t runs: its kind, a record or a target, and a value
          pc,        \* pc[t]: the next step of t's program
          failed,    \* transactions that ended with an exception
          ph,        \* the indexer's phase
          restarts,  \* how often the indexer started again
          aux        \* aux[t]: values a program computed: chunk range and write cursor

vars == <<store, history, txn, aborts, observed, role, pc, failed, ph, restarts, aux>>
fdbVars == <<store, history, txn, aborts, observed>>

Recs == 1 .. NumRecs
Targets == 1 .. 2
MaxSum == NumRecs * MaxVal

\* Target 1 is the primary: the target whose name sorts first.
Covers(g, r) == g = 1 \/ r \in Cover2

\* The index state key: absent is READABLE. Every key is a tuple of three
\* strings or two strings and a transaction, never an integer, because TLC cannot
\* order integers against the strings Absent and Unwritten.
SKey(g) == <<"S", ToString(g), "0">>        \* target g's index state
BKey(g, r) == <<"B", ToString(g), ToString(r)>>   \* target g's range set: record r is built
RKey(r) == <<"R", "0", ToString(r)>>        \* record r; holds its value
DKey(t, g) == <<"D", ToString(g), t>>       \* the delta transaction t added to target g's aggregate
SeedKey(g) == <<"DS", ToString(g), "0">>    \* target g's aggregate value for the record that exists at the start

TxnSeq == CHOOSE s \in [1 .. Cardinality(Txns) -> Txns] :
    \A i, j \in DOMAIN s : i # j => s[i] # s[j]
DLast(g) == DKey(TxnSeq[Cardinality(Txns)], g)

\* An aggregate is a sum of per-transaction deltas, like an atomic ADD: the
\* deltas are written to keys no other transaction writes, so they never
\* conflict, and the aggregate is the sum of the keys that exist.
KeyOrder ==
    <<SKey(1), SKey(2)>>
    \o [i \in 1 .. 2 * NumRecs |-> BKey(1 + ((i - 1) \div NumRecs), 1 + ((i - 1) % NumRecs))]
    \o [r \in Recs |-> RKey(r)]
    \o <<SeedKey(1)>> \o [j \in 1 .. Cardinality(Txns) |-> DKey(TxnSeq[j], 1)]
    \o <<SeedKey(2)>> \o [j \in 1 .. Cardinality(Txns) |-> DKey(TxnSeq[j], 2)]

\* Numbers are stored as strings.
Num(s) == CHOOSE d \in -MaxSum .. MaxSum : ToString(d) = s

AllKeys == {KeyOrder[j] : j \in DOMAIN KeyOrder}

FDB == INSTANCE FDBTransaction
    WITH Keys <- AllKeys,
         Values <- {"WriteOnly", "Built"} \cup {ToString(d) : d \in -MaxSum .. MaxSum},
         KeyOrder <- KeyOrder

Absent == FDB!Absent
Readable == Absent
Unbuilt == Absent

Progs ==
    {[kind |-> "save", who |-> r, val |-> v] : r \in Recs, v \in 1 .. MaxVal}
    \cup {[kind |-> "delete", who |-> r, val |-> 0] : r \in Recs}
    \cup {[kind |-> k, who |-> 0, val |-> 0] : k \in {"t0", "chunk"}}
    \* The finish of target g, run as its own transaction.
    \cup {[kind |-> "finish", who |-> 0, val |-> g] : g \in Targets}
    \* OnlineIndexer.markReadable for target g, called outside any build.
    \cup {[kind |-> "mark", who |-> 0, val |-> g] : g \in Targets}

IndexerKinds == {"t0", "chunk", "finish"}
NoRole == [kind |-> "none", who |-> 0, val |-> 0]
NoAux == [lo |-> 0, hi |-> 0, cur |-> 0]

Phases == {"start", "chunking", "finishing", "failed"}
PcValues == {"idle", "done", "failed",
             "w_s1", "w_s2", "w_rec", "w_b1", "w_b2", "w_wr", "w_wd1", "w_wd2",
             "t_s1", "t_s2", "t_decide", "t_setS1", "t_setS2", "t_clearD1", "t_clearD2",
             "t_clearB1", "t_clearB2",
             "c_s1", "c_s2", "c_missing", "c_decide", "c_scan", "c_f", "c_d1", "c_d2",
             "c_built1", "c_built2",
             "f_state", "f_missing", "f_decide", "f_clearS", "f_clearB",
             "commit"}

TypeOK ==
    /\ FDB!TypeOK
    /\ role \in [Txns -> Progs \cup {NoRole}]
    /\ pc \in [Txns -> PcValues]
    /\ failed \subseteq Txns
    /\ ph \in Phases
    /\ restarts \in 0 .. MaxRestarts

\* With a seed, record 1 starts with value 1 and the aggregates that cover it
\* already count it (the seed delta), as if a user had saved it while the index
\* was readable. A skewed start is a hypothetical earlier build: both targets are
\* write-only, target 2 has record 1 built and counted, the primary has nothing.
Init ==
    /\ store = <<[k \in AllKeys |->
                    IF InitialState = "fresh" THEN
                        IF SeedRecord /\ k = RKey(1) THEN "1"
                        ELSE IF SeedRecord /\ \E g \in Targets : k = SeedKey(g) /\ Covers(g, 1) THEN "1"
                        ELSE Absent
                    ELSE
                        IF k \in {SKey(1), SKey(2)} THEN "WriteOnly"
                        ELSE IF k \in {RKey(1), SeedKey(2), BKey(2, 1)} THEN
                            (IF k = BKey(2, 1) THEN "Built" ELSE "1")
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
    /\ ph = "start"
    /\ restarts = 0
    /\ aux = [t \in Txns |-> NoAux]

-----------------------------------------------------------------------------
\* Step helpers

Seen(t, k) == observed[t][k].value
Go(t, n) == pc' = [pc EXCEPT ![t] = n]
A(t) == aux[t]

\* An FDB step that leaves everything else alone.
Fdb(t, n) ==
    /\ Go(t, n)
    /\ UNCHANGED <<role, failed, ph, restarts, aux>>

\* A step with no FDB operation.
Pure(t, n, a) ==
    /\ Go(t, n)
    /\ aux' = [aux EXCEPT ![t] = a]
    /\ UNCHANGED <<fdbVars, role, failed, ph, restarts>>

StartPc(kind) ==
    CASE kind \in {"save", "delete"} -> "w_s1"
      [] kind = "t0" -> "t_s1"
      [] kind = "chunk" -> "c_s1"
      [] kind \in {"finish", "mark"} -> "f_state"

\* The indexer runs one build transaction (t0 or chunk) at a time, and one finish
\* transaction for each target; the finishes run in parallel.
InFlightMain ==
    \E u \in Txns :
        /\ role[u].kind \in {"t0", "chunk"}
        /\ pc[u] \notin {"done", "failed"}

InFlightFinish(g) ==
    \E u \in Txns :
        /\ role[u].kind = "finish" /\ role[u].val = g
        /\ pc[u] \notin {"done", "failed"}

CanBegin(p) ==
    CASE p.kind \in {"save", "delete", "mark"} -> TRUE
      [] p.kind = "t0" -> ph = "start" /\ ~ InFlightMain
      [] p.kind = "chunk" -> ph = "chunking" /\ ~ InFlightMain
      [] p.kind = "finish" -> ph = "finishing" /\ ~ InFlightFinish(p.val)

BeginTxn(t, p) ==
    /\ role[t] = NoRole
    /\ CanBegin(p)
    /\ p.kind \in {"save", "delete"} =>
         Cardinality({u \in Txns : role[u].kind \in {"save", "delete"}}) < MaxUsers
    /\ FDB!Begin(t)
    /\ role' = [role EXCEPT ![t] = p]
    /\ Go(t, StartPc(p.kind))
    /\ UNCHANGED <<failed, ph, restarts, aux>>

RetryTxn(t) ==
    /\ role[t] # NoRole
    /\ t \notin failed
    /\ FDB!Retry(t)
    /\ Go(t, StartPc(role[t].kind))
    /\ aux' = [aux EXCEPT ![t] = NoAux]
    /\ UNCHANGED <<role, failed, ph, restarts>>

\* An exception ends the transaction and, for an indexer, the build.
FailTxn(t) ==
    /\ FDB!Abort(t)
    /\ failed' = failed \cup {t}
    /\ Go(t, "failed")
    /\ ph' = IF role[t].kind \notin IndexerKinds THEN ph ELSE "failed"
    /\ UNCHANGED <<role, restarts, aux>>

NextPhase(t) ==
    CASE role[t].kind = "t0" -> "chunking"
      [] role[t].kind = "chunk" -> IF aux[t].lo = 0 THEN "finishing" ELSE "chunking"
      [] role[t].kind = "finish" -> ph

CommitStep(t) ==
    /\ FDB!Commit(t)
    /\ pc' = [pc EXCEPT ![t] = IF txn'[t].status = "committed" THEN "done" ELSE pc[t]]
    /\ ph' = IF txn'[t].status = "committed" /\ role[t].kind \in IndexerKinds
                /\ ph # "failed"
             THEN NextPhase(t)
             ELSE ph
    /\ UNCHANGED <<role, failed, restarts, aux>>

\* The indexer process stops and a new one starts: it begins again with the
\* first transaction. This is possible only while a target is still being built
\* and no indexer transaction is in flight.
Restart ==
    /\ restarts < MaxRestarts
    /\ ph \in {"chunking", "finishing", "failed"}
    /\ ~ InFlightMain /\ ~ InFlightFinish(1) /\ ~ InFlightFinish(2)
    /\ \E g \in Targets : store[Len(store)][SKey(g)] = "WriteOnly"
    /\ ph' = "start"
    /\ restarts' = restarts + 1
    /\ UNCHANGED <<fdbVars, role, pc, failed, aux>>

UnbuiltRecs(t, g) == {r \in Recs : Seen(t, BKey(g, r)) = Unbuilt}

\* The value of record r a transaction has read; 0 if the record is absent.
ValAt(t, r) == IF Seen(t, RKey(r)) = Absent THEN 0 ELSE Num(Seen(t, RKey(r)))

-----------------------------------------------------------------------------
\* User writes (StandardIndexMaintainer.updateWhileWriteOnly), for each target
\* on its own: the index adds a delta, -old + new. A readable index is always
\* maintained. A write-only index is maintained only for a record its own range
\* set marks built: an unbuilt record is left to the chunk that will scan it.
\* A target that does not cover the record is not touched.

UserDelta(t, g) ==
    LET r == role[t].who
        old == ValAt(t, r)
        new == role[t].val
    IN  IF ~ Covers(g, r) THEN 0
        ELSE IF Seen(t, SKey(g)) = Readable THEN new - old
        ELSE IF Seen(t, BKey(g, r)) = "Built" THEN new - old
        ELSE 0

WriterStep(t) ==
    LET r == role[t].who
        new == role[t].val
        readB(g) ==
            IF Covers(g, r) /\ Seen(t, SKey(g)) = "WriteOnly"
            THEN (IF UserReadsRangeSet THEN FDB!Read(t, BKey(g, r)) ELSE FDB!SnapshotRead(t, BKey(g, r)))
            ELSE UNCHANGED fdbVars
        writeD(g) ==
            IF UserDelta(t, g) # 0 THEN FDB!Write(t, DKey(t, g), ToString(UserDelta(t, g)))
            ELSE UNCHANGED fdbVars
    IN  \/ /\ pc[t] = "w_s1" /\ FDB!Read(t, SKey(1)) /\ Fdb(t, "w_s2")
        \/ /\ pc[t] = "w_s2" /\ FDB!Read(t, SKey(2)) /\ Fdb(t, "w_rec")
        \/ /\ pc[t] = "w_rec" /\ FDB!Read(t, RKey(r)) /\ Fdb(t, "w_b1")
        \/ /\ pc[t] = "w_b1" /\ readB(1) /\ Fdb(t, "w_b2")
        \/ /\ pc[t] = "w_b2" /\ readB(2) /\ Fdb(t, "w_wr")
        \/ /\ pc[t] = "w_wr"
           /\ IF new > 0 THEN FDB!Write(t, RKey(r), ToString(new)) ELSE FDB!Clear(t, RKey(r))
           /\ Fdb(t, "w_wd1")
        \/ /\ pc[t] = "w_wd1" /\ writeD(1) /\ Fdb(t, "w_wd2")
        \/ /\ pc[t] = "w_wd2" /\ writeD(2) /\ Fdb(t, "commit")

-----------------------------------------------------------------------------
\* The first transaction of a build (handleStateAndDoBuildIndexAsync). Both
\* targets readable: both are rebuilt, in one transaction: the state goes to
\* write-only, and all index data (the deltas) and the range set are cleared.
\* Both write-only: the build continues and the transaction changes no index data.
\* Any other mix: a ValidationException, "A target index state doesn't match the
\* primary index state". The model does not treat a readable primary with a
\* write-only follower in any special way.

T0Step(t) ==
    LET s1 == Seen(t, SKey(1))
        s2 == Seen(t, SKey(2))
    IN  \/ /\ pc[t] = "t_s1" /\ FDB!Read(t, SKey(1)) /\ Fdb(t, "t_s2")
        \/ /\ pc[t] = "t_s2" /\ FDB!Read(t, SKey(2)) /\ Fdb(t, "t_decide")
        \/ pc[t] = "t_decide" /\ s1 = Readable /\ s2 = Readable /\ Pure(t, "t_setS1", A(t))
        \/ pc[t] = "t_decide" /\ s1 = "WriteOnly" /\ s2 = "WriteOnly" /\ Pure(t, "commit", A(t))
        \/ pc[t] = "t_decide" /\ s1 # s2 /\ FailTxn(t)
        \/ /\ pc[t] = "t_setS1" /\ FDB!Write(t, SKey(1), "WriteOnly") /\ Fdb(t, "t_setS2")
        \/ /\ pc[t] = "t_setS2" /\ FDB!Write(t, SKey(2), "WriteOnly") /\ Fdb(t, "t_clearD1")
        \/ /\ pc[t] = "t_clearD1"
           /\ FDB!ClearRange(t, SeedKey(1), DLast(1)) /\ Fdb(t, "t_clearD2")
        \/ /\ pc[t] = "t_clearD2"
           /\ FDB!ClearRange(t, SeedKey(2), DLast(2)) /\ Fdb(t, "t_clearB1")
        \/ /\ pc[t] = "t_clearB1"
           /\ FDB!ClearRange(t, BKey(1, 1), BKey(1, NumRecs)) /\ Fdb(t, "t_clearB2")
        \/ /\ pc[t] = "t_clearB2"
           /\ FDB!ClearRange(t, BKey(2, 1), BKey(2, NumRecs)) /\ Fdb(t, "commit")

-----------------------------------------------------------------------------
\* A build chunk. It reads both index states (expectedIndexStatesOrThrow), then
\* the first missing range from the primary's range set only, scans those
\* records, adds one delta to each target for the records it covers, and
\* inserts the range into each target's range set. The insert into a follower
\* reads that range, writes nothing if any part of it is already built, and
\* reports that in a result that the chunk ignores.

RECURSIVE ChunkSum(_, _, _, _)
ChunkSum(t, g, lo, hi) ==
    IF lo > hi THEN 0
    ELSE (IF Covers(g, lo) THEN ValAt(t, lo) ELSE 0) + ChunkSum(t, g, lo + 1, hi)

ChunkStep(t) ==
    LET un == UnbuiltRecs(t, 1)
        lo == CHOOSE r \in un : \A s \in un : r <= s
        a == A(t)
        followerClear == \A r \in a.lo .. a.hi : Seen(t, BKey(2, r)) = Unbuilt
        writeD(g) ==
            IF ChunkSum(t, g, a.lo, a.hi) # 0
            THEN FDB!Write(t, DKey(t, g), ToString(ChunkSum(t, g, a.lo, a.hi)))
            ELSE UNCHANGED fdbVars
    IN  \/ /\ pc[t] = "c_s1" /\ FDB!Read(t, SKey(1)) /\ Fdb(t, "c_s2")
        \/ /\ pc[t] = "c_s2" /\ FDB!Read(t, SKey(2)) /\ Fdb(t, "c_missing")
        \/ /\ pc[t] = "c_missing"
           /\ IF ChunkRangeSetConflict
              THEN FDB!RangeRead(t, BKey(1, 1), BKey(1, NumRecs))
              ELSE FDB!SnapshotRangeRead(t, BKey(1, 1), BKey(1, NumRecs))
           /\ Fdb(t, "c_decide")
        \* Not both write-only: all readable ("All indexes are built") or a mix
        \* ("Some indexes are built") ends the build with an exception.
        \/ pc[t] = "c_decide"
           /\ ~ (Seen(t, SKey(1)) = "WriteOnly" /\ Seen(t, SKey(2)) = "WriteOnly") /\ FailTxn(t)
        \/ pc[t] = "c_decide" /\ Seen(t, SKey(1)) = "WriteOnly" /\ Seen(t, SKey(2)) = "WriteOnly"
           /\ un = {} /\ Pure(t, "commit", A(t))
        \/ /\ pc[t] = "c_decide" /\ Seen(t, SKey(1)) = "WriteOnly" /\ Seen(t, SKey(2)) = "WriteOnly"
           /\ un # {}
           /\ \E hi \in lo .. NumRecs :
                /\ \A r \in lo .. hi : r \in un
                /\ Pure(t, "c_scan", [A(t) EXCEPT !.lo = lo, !.hi = hi, !.cur = lo])
        \/ /\ pc[t] = "c_scan"
           /\ IF ChunkRecordConflict
              THEN FDB!RangeRead(t, RKey(a.lo), RKey(a.hi))
              ELSE FDB!SnapshotRangeRead(t, RKey(a.lo), RKey(a.hi))
           /\ Fdb(t, "c_f")
        \* The follower's insertRange(requireEmpty) reads the range.
        \/ /\ pc[t] = "c_f"
           /\ FDB!RangeRead(t, BKey(2, a.lo), BKey(2, a.hi))
           /\ Fdb(t, "c_d1")
        \/ /\ pc[t] = "c_d1" /\ writeD(1) /\ Fdb(t, "c_d2")
        \/ /\ pc[t] = "c_d2" /\ writeD(2) /\ Fdb(t, "c_built1")
        \/ /\ pc[t] = "c_built1"
           /\ FDB!Write(t, BKey(1, a.cur), "Built")
           /\ IF a.cur < a.hi
              THEN /\ Go(t, "c_built1")
                   /\ aux' = [aux EXCEPT ![t] = [a EXCEPT !.cur = a.cur + 1]]
              ELSE /\ Go(t, "c_built2")
                   /\ aux' = [aux EXCEPT ![t] = [a EXCEPT !.cur = a.lo]]
           /\ UNCHANGED <<role, failed, ph, restarts>>
        \* The follower's range is inserted only if it was empty.
        \/ pc[t] = "c_built2" /\ ~ followerClear /\ Pure(t, "commit", a)
        \/ /\ pc[t] = "c_built2" /\ followerClear
           /\ FDB!Write(t, BKey(2, a.cur), "Built")
           /\ IF a.cur < a.hi
              THEN /\ Go(t, "c_built2")
                   /\ aux' = [aux EXCEPT ![t] = [a EXCEPT !.cur = a.cur + 1]]
              ELSE /\ Go(t, "commit")
                   /\ UNCHANGED aux
           /\ UNCHANGED <<role, failed, ph, restarts>>

-----------------------------------------------------------------------------
\* Marking target g readable, in a transaction of its own: its range set must be
\* complete, then its state and range set are cleared. Its deltas stay: they are
\* the aggregate. A target that is already readable is left alone.

FinishStep(t) ==
    LET g == role[t].val
        s == Seen(t, SKey(g))
    IN  \/ /\ pc[t] = "f_state"
           /\ FDB!Read(t, SKey(g))
           /\ Fdb(t, IF FinishChecksRangeSet THEN "f_missing" ELSE "f_decide")
        \/ /\ pc[t] = "f_missing"
           /\ FDB!RangeRead(t, BKey(g, 1), BKey(g, NumRecs))
           /\ Fdb(t, "f_decide")
        \/ pc[t] = "f_decide" /\ s = Readable /\ Pure(t, "commit", A(t))
        \/ pc[t] = "f_decide" /\ s = "WriteOnly" /\ FinishChecksRangeSet /\ UnbuiltRecs(t, g) # {}
           /\ FailTxn(t)
        \/ pc[t] = "f_decide" /\ s = "WriteOnly" /\ (~ FinishChecksRangeSet \/ UnbuiltRecs(t, g) = {})
           /\ Pure(t, "f_clearS", A(t))
        \/ /\ pc[t] = "f_clearS" /\ FDB!Clear(t, SKey(g)) /\ Fdb(t, "f_clearB")
        \/ /\ pc[t] = "f_clearB"
           /\ FDB!ClearRange(t, BKey(g, 1), BKey(g, NumRecs)) /\ Fdb(t, "commit")

Next ==
    \/ Restart
    \/ \E t \in Txns :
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

RECURSIVE SumTxns(_, _, _)
SumTxns(v, g, S) ==
    IF S = {} THEN 0
    ELSE LET x == CHOOSE y \in S : TRUE
         IN  (IF store[v][DKey(x, g)] = Absent THEN 0 ELSE Num(store[v][DKey(x, g)]))
             + SumTxns(v, g, S \ {x})

RECURSIVE SumRecs(_, _, _)
SumRecs(v, g, S) ==
    IF S = {} THEN 0
    ELSE LET r == CHOOSE y \in S : TRUE
             counted == store[v][SKey(g)] = Readable \/ store[v][BKey(g, r)] = "Built"
         IN  (IF counted /\ Covers(g, r) /\ store[v][RKey(r)] # Absent
              THEN Num(store[v][RKey(r)]) ELSE 0)
             + SumRecs(v, g, S \ {r})

\* Each aggregate is the sum over the records it covers: all of them when the
\* index is readable, the built ones while it builds. A record counted twice or
\* not at all breaks this.
AggregateMatches ==
    \A v \in 1 .. Len(store) :
        \A g \in Targets :
            (IF store[v][SeedKey(g)] = Absent THEN 0 ELSE Num(store[v][SeedKey(g)]))
                + SumTxns(v, g, Txns)
            = SumRecs(v, g, Recs)

\* The range sets exist only while their index is being built.
BuildDataOnlyWhileBuilding ==
    \A v \in 1 .. Len(store) :
        \A g \in Targets :
            store[v][SKey(g)] = Readable => \A r \in Recs : store[v][BKey(g, r)] = Unbuilt

-----------------------------------------------------------------------------
\* Reachability witnesses: each is expected to FAIL.

BothReadable(v) == store[v][SKey(1)] = Readable /\ store[v][SKey(2)] = Readable

NeverBothReadable ==
    ~ \E v, w \in 1 .. Len(store) :
        /\ v < w
        /\ ~ BothReadable(v) /\ BothReadable(w)

\* Exactly one target is readable.
NoPartialReadable ==
    \A v \in 1 .. Len(store) : (store[v][SKey(1)] = Readable) = (store[v][SKey(2)] = Readable)

\* A restarted build ends with an exception in its first transaction.
NoRestartFailure ==
    \A t \in Txns : ~ (role[t].kind = "t0" /\ t \in failed)

NoChunkConflictAbort ==
    \A t \in Txns : ~ (role[t].kind = "chunk" /\ txn[t].status = "aborted" /\ t \notin failed)

NoWriterConflictAbort ==
    \A t \in Txns :
        ~ (role[t].kind \in {"save", "delete"} /\ txn[t].status = "aborted" /\ t \notin failed)

\* A user write maintained a write-only target.
NoWriteDuringBuild ==
    \A i \in 1 .. Len(history) :
        ~ (role[history[i].txn].kind \in {"save", "delete"}
           /\ \E g \in Targets :
                store[i][SKey(g)] = "WriteOnly" /\ DKey(history[i].txn, g) \in DOMAIN history[i].writes)

\* A chunk skipped the follower's range set insert.
NoSkippedFollowerInsert ==
    \A i \in 1 .. Len(history) :
        ~ (/\ role[history[i].txn].kind = "chunk"
           /\ \E r \in Recs : BKey(1, r) \in DOMAIN history[i].writes
           /\ \A r \in Recs : BKey(2, r) \notin DOMAIN history[i].writes)

=============================================================================
