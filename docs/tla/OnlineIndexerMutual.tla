---------------------------- MODULE OnlineIndexerMutual ----------------------------
(* Mutual online indexing (IndexingMutuallyByRecords) of a counting index over the FDBTransaction model: indexers build the index at once, each on fragments of its own choice, with no heartbeat check; the range set is the only guard. *)

EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANTS
    Txns,                \* transaction slots; each runs one program, retrying on conflict
    NumIndexers,         \* indexers that build the index at once
    MaxVal,              \* record values are 1 .. MaxVal
    InitialState,        \* "readable" (the first transaction rebuilds) or "writeonly" (a build is under way)
    IndexersStarted,     \* whether each indexer has already done its first transaction
    SeedRecord,          \* whether record 1 exists before any transaction
    ChunkSliceConflict,  \* whether a chunk reads its fragment of the range set with a read conflict
    ChunkInsertConflict, \* whether the range set insert reads its range with a read conflict (requireEmpty)
    ChunkRecordConflict, \* whether a chunk's record scan adds a read conflict
    UserReadsRangeSet,   \* whether a user write reads the range set with a read conflict
    FinishChecksRangeSet,\* whether marking readable checks the range set is complete
    MaxAborts            \* TLC bound on aborts

ASSUME
    /\ NumIndexers \in 1 .. 2 /\ MaxVal \in 1 .. 2
    /\ InitialState \in {"readable", "writeonly"}
    /\ {IndexersStarted, SeedRecord, ChunkSliceConflict, ChunkInsertConflict, ChunkRecordConflict,
        UserReadsRangeSet, FinishChecksRangeSet} \subseteq BOOLEAN

VARIABLES store, history, txn, aborts, observed,  \* FDBTransaction state
          role,    \* role[t]: the program t runs: its kind, its indexer or record, and a value
          pc,      \* pc[t]: the next step of t's program
          failed,  \* transactions that ended with an exception
          ph,      \* ph[i]: indexer i's phase
          aux      \* aux[t]: values a program computed

vars == <<store, history, txn, aborts, observed, role, pc, failed, ph, aux>>
fdbVars == <<store, history, txn, aborts, observed>>

\* Two records, so fragments can overlap without being equal.
Recs == {1, 2}
Indexers == 1 .. NumIndexers
MaxSum == 2 * MaxVal

\* Every key is a tuple of two strings, or a string and a transaction, because
\* TLC cannot order integers against the strings Absent and Unwritten.
StateKey == <<"S", "0">>
HKey(i) == <<"H", ToString(i)>>   \* indexer i's heartbeat; only written
BKey(r) == <<"B", ToString(r)>>   \* the range set: record r is built
RKey(r) == <<"R", ToString(r)>>   \* record r; holds its value
DKey(t) == <<"D", t>>             \* the delta transaction t added to the aggregate
SeedKey == <<"DS", "0">>          \* the aggregate's value for the record that exists at the start

TxnSeq == CHOOSE s \in [1 .. Cardinality(Txns) -> Txns] :
    \A i, j \in DOMAIN s : i # j => s[i] # s[j]
DFirst == SeedKey
DLast == DKey(TxnSeq[Cardinality(Txns)])

KeyOrder ==
    <<StateKey>>
    \o [i \in Indexers |-> HKey(i)]
    \o <<BKey(1), BKey(2), RKey(1), RKey(2), SeedKey>>
    \o [j \in 1 .. Cardinality(Txns) |-> DKey(TxnSeq[j])]

AllKeys == {KeyOrder[j] : j \in DOMAIN KeyOrder}

Num(s) == CHOOSE d \in -MaxSum .. MaxSum : ToString(d) = s

FDB == INSTANCE FDBTransaction
    WITH Keys <- AllKeys,
         Values <- {"WriteOnly", "Built", "Beat"} \cup {ToString(d) : d \in -MaxSum .. MaxSum},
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
\* fl, fh: the fragment; lo, hi: the records the chunk indexes; fin: the scan
\* is over; gone: the index turned readable under the indexer.
NoAux == [dl |-> 0, fl |-> 0, fh |-> 0, lo |-> 0, hi |-> 0, cur |-> 0, fin |-> FALSE, gone |-> FALSE]

Phases == {"start", "chunking", "finishing", "done", "failed"}
PcValues == {"idle", "done", "failed",
             "w_state", "w_rec", "w_decide", "w_b", "w_bdec", "w_wr", "w_wd", "w_wt",
             "t_state", "t_decide", "t_setState", "t_clearD", "t_clearB", "t_clearH", "t_hbwrite",
             "c_state", "c_chk", "c_list", "c_pick", "c_slice", "c_decide", "c_scan", "c_delta",
             "c_ins", "c_built", "c_hbwrite",
             "f_state", "f_missing", "f_decide", "f_clearS", "f_clearB", "f_clearH",
             "commit"}

TypeOK ==
    /\ FDB!TypeOK
    /\ role \in [Txns -> Progs \cup {NoRole}]
    /\ pc \in [Txns -> PcValues]
    /\ failed \subseteq Txns
    /\ ph \in [Indexers -> Phases]

\* A readable start with a seed already counts record 1. A write-only start has
\* nothing built, so the aggregate counts nothing.
Init ==
    /\ store = <<[k \in AllKeys |->
                    IF k = StateKey THEN (IF InitialState = "readable" THEN Absent ELSE "WriteOnly")
                    ELSE IF SeedRecord /\ k = RKey(1) THEN "1"
                    ELSE IF SeedRecord /\ InitialState = "readable" /\ k = SeedKey THEN "1"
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
    /\ ph = [i \in Indexers |-> IF IndexersStarted THEN "chunking" ELSE "start"]
    /\ aux = [t \in Txns |-> NoAux]

-----------------------------------------------------------------------------
\* Step helpers

Seen(t, k) == observed[t][k].value
Go(t, n) == pc' = [pc EXCEPT ![t] = n]
A(t) == aux[t]
SetA(t, dl) == [aux[t] EXCEPT !.dl = dl]

Fdb(t, n) ==
    /\ Go(t, n)
    /\ UNCHANGED <<role, failed, ph, aux>>

Pure(t, n, a) ==
    /\ Go(t, n)
    /\ aux' = [aux EXCEPT ![t] = a]
    /\ UNCHANGED <<fdbVars, role, failed, ph>>

StartPc(kind) ==
    CASE kind \in {"save", "delete"} -> "w_state"
      [] kind = "t0" -> "t_state"
      [] kind = "chunk" -> "c_state"
      [] kind \in {"finish", "mark"} -> "f_state"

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
      [] role[t].kind = "chunk" ->
            IF aux[t].gone THEN "done" ELSE IF aux[t].fin THEN "finishing" ELSE "chunking"
      [] role[t].kind = "finish" -> "done"

CommitStep(t) ==
    /\ FDB!Commit(t)
    /\ pc' = [pc EXCEPT ![t] = IF txn'[t].status = "committed" THEN "done" ELSE pc[t]]
    /\ ph' = IF txn'[t].status = "committed" /\ role[t].kind \in IndexerKinds
             THEN [ph EXCEPT ![role[t].who] = NextPhase(t)]
             ELSE ph
    /\ UNCHANGED <<role, failed, aux>>

UnbuiltRecs(t) == {r \in Recs : Seen(t, BKey(r)) = Unbuilt}
ValAt(t, r) == IF Seen(t, RKey(r)) = Absent THEN 0 ELSE Num(Seen(t, RKey(r)))

-----------------------------------------------------------------------------
\* User writes: a write-only counting index adds a delta, -old + new, only for a
\* record the range set marks built (updateWriteOnlyByRecords, with the
\* MUTUAL_BY_RECORDS stamp). A readable index is always maintained.

WriterStep(t) ==
    LET r == role[t].who
        old == ValAt(t, r)
        new == role[t].val
        s == Seen(t, StateKey)
        built == Seen(t, BKey(r)) = "Built"
    IN  \/ /\ pc[t] = "w_state"
           /\ FDB!Read(t, StateKey)
           /\ Fdb(t, "w_rec")
        \/ /\ pc[t] = "w_rec"
           /\ FDB!Read(t, RKey(r))
           /\ Fdb(t, "w_decide")
        \/ pc[t] = "w_decide" /\ s = Readable /\ Pure(t, "w_wr", SetA(t, new - old))
        \/ pc[t] = "w_decide" /\ s = "WriteOnly" /\ Pure(t, "w_b", A(t))
        \/ /\ pc[t] = "w_b"
           /\ IF UserReadsRangeSet THEN FDB!Read(t, BKey(r)) ELSE FDB!SnapshotRead(t, BKey(r))
           /\ Fdb(t, "w_bdec")
        \/ pc[t] = "w_bdec" /\ built /\ Pure(t, "w_wr", SetA(t, new - old))
        \/ pc[t] = "w_bdec" /\ ~ built /\ Pure(t, "w_wr", SetA(t, 0))
        \/ /\ pc[t] = "w_wr"
           /\ IF new > 0 THEN FDB!Write(t, RKey(r), ToString(new)) ELSE FDB!Clear(t, RKey(r))
           /\ Fdb(t, "w_wd")
        \/ /\ pc[t] = "w_wd"
           /\ IF A(t).dl # 0 THEN FDB!Write(t, DKey(t), ToString(A(t).dl)) ELSE UNCHANGED fdbVars
           /\ Fdb(t, "commit")

-----------------------------------------------------------------------------
\* The first transaction. A readable index is rebuilt: the state goes
\* write-only and the aggregate, the range set and the heartbeats are cleared. A
\* write-only index is joined: with the equal stamp, a second indexer only
\* writes its heartbeat; a mutual build never checks the heartbeats.

T0Step(t) ==
    LET i == role[t].who
        prev == Seen(t, StateKey)
    IN  \/ /\ pc[t] = "t_state"
           /\ FDB!Read(t, StateKey)
           /\ Fdb(t, "t_decide")
        \/ pc[t] = "t_decide" /\ prev = Readable /\ Pure(t, "t_setState", A(t))
        \/ pc[t] = "t_decide" /\ prev = "WriteOnly" /\ Pure(t, "t_hbwrite", A(t))
        \/ /\ pc[t] = "t_setState"
           /\ FDB!Write(t, StateKey, "WriteOnly")
           /\ Fdb(t, "t_clearD")
        \/ /\ pc[t] = "t_clearD"
           /\ FDB!ClearRange(t, DFirst, DLast)
           /\ Fdb(t, "t_clearB")
        \/ /\ pc[t] = "t_clearB"
           /\ FDB!ClearRange(t, BKey(1), BKey(2))
           /\ Fdb(t, "t_clearH")
        \/ /\ pc[t] = "t_clearH"
           /\ FDB!ClearRange(t, HKey(1), HKey(NumIndexers))
           /\ Fdb(t, "t_hbwrite")
        \/ /\ pc[t] = "t_hbwrite"
           /\ FDB!Write(t, HKey(i), "Beat")
           /\ Fdb(t, "commit")

-----------------------------------------------------------------------------
\* A mutual chunk (IndexingMutuallyByRecords.buildRangeOnly): list the missing
\* ranges at snapshot isolation; if nothing is missing the scan is over. Else
\* take a fragment of the indexer's own choice, read only that slice of the range
\* set, index the first missing records of the slice, add one delta, insert their
\* range with a read conflict on it (requireEmpty), and write the heartbeat.
\* The heartbeats are never read.

RECURSIVE ChunkSum(_, _, _)
ChunkSum(t, lo, hi) ==
    IF lo > hi THEN 0 ELSE ValAt(t, lo) + ChunkSum(t, lo + 1, hi)

ChunkStep(t) ==
    LET i == role[t].who
        a == A(t)
        s == Seen(t, StateKey)
        unAll == UnbuiltRecs(t)
        unSlice == {r \in unAll : r >= a.fl /\ r <= a.fh}
        lo == CHOOSE r \in unSlice : \A x \in unSlice : r <= x
    IN  \/ /\ pc[t] = "c_state"
           /\ FDB!Read(t, StateKey)
           /\ Fdb(t, "c_chk")
        \* The index turned readable under the indexer: the build is done
        \* (UnexpectedReadableException, handled for mutual builds).
        \/ pc[t] = "c_chk" /\ s = Readable /\ Pure(t, "commit", [A(t) EXCEPT !.gone = TRUE])
        \/ pc[t] = "c_chk" /\ s \notin {Readable, "WriteOnly"} /\ FailTxn(t)
        \/ pc[t] = "c_chk" /\ s = "WriteOnly" /\ Pure(t, "c_list", A(t))
        \/ /\ pc[t] = "c_list"
           /\ FDB!SnapshotRangeRead(t, BKey(1), BKey(2))
           /\ Fdb(t, "c_pick")
        \* Nothing is missing: the scan is over.
        \/ pc[t] = "c_pick" /\ unAll = {} /\ Pure(t, "c_hbwrite", [A(t) EXCEPT !.fin = TRUE])
        \* A fragment of the indexer's own choice; boundaries are not shared.
        \/ /\ pc[t] = "c_pick" /\ unAll # {}
           /\ \E fl \in Recs, fh \in Recs :
                /\ fl <= fh
                /\ Pure(t, "c_slice", [A(t) EXCEPT !.fl = fl, !.fh = fh])
        \/ /\ pc[t] = "c_slice"
           /\ IF ChunkSliceConflict
              THEN FDB!RangeRead(t, BKey(a.fl), BKey(a.fh))
              ELSE FDB!SnapshotRangeRead(t, BKey(a.fl), BKey(a.fh))
           /\ Fdb(t, "c_decide")
        \* The slice has nothing missing: the indexer jumps to another fragment.
        \/ pc[t] = "c_decide" /\ unSlice = {} /\ Pure(t, "c_hbwrite", A(t))
        \/ /\ pc[t] = "c_decide" /\ unSlice # {}
           /\ \E hi \in lo .. a.fh :
                /\ \A r \in lo .. hi : r \in unSlice
                /\ Pure(t, "c_scan", [A(t) EXCEPT !.lo = lo, !.hi = hi, !.cur = lo])
        \/ /\ pc[t] = "c_scan"
           /\ IF ChunkRecordConflict
              THEN FDB!RangeRead(t, RKey(a.lo), RKey(a.hi))
              ELSE FDB!SnapshotRangeRead(t, RKey(a.lo), RKey(a.hi))
           /\ Fdb(t, "c_delta")
        \/ /\ pc[t] = "c_delta"
           /\ IF ChunkSum(t, a.lo, a.hi) # 0
              THEN FDB!Write(t, DKey(t), ToString(ChunkSum(t, a.lo, a.hi)))
              ELSE UNCHANGED fdbVars
           /\ Fdb(t, "c_ins")
        \* RangeSet.insertRange with requireEmpty reads the range it inserts.
        \/ /\ pc[t] = "c_ins"
           /\ IF ChunkInsertConflict
              THEN FDB!AddReadConflict(t, BKey(a.lo), BKey(a.hi)) ELSE UNCHANGED fdbVars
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
\* Marking readable: every indexer that finds nothing missing calls it. The
\* range set must be complete; then the state, the range set and the heartbeats
\* are cleared. A second finisher finds the index readable and does nothing.

FinishStep(t) ==
    LET s == Seen(t, StateKey)
    IN  \/ /\ pc[t] = "f_state"
           /\ FDB!Read(t, StateKey)
           /\ Fdb(t, IF FinishChecksRangeSet THEN "f_missing" ELSE "f_decide")
        \/ /\ pc[t] = "f_missing"
           /\ FDB!RangeRead(t, BKey(1), BKey(2))
           /\ Fdb(t, "f_decide")
        \/ pc[t] = "f_decide" /\ s = Readable /\ Pure(t, "commit", A(t))
        \/ pc[t] = "f_decide" /\ s = "WriteOnly" /\ FinishChecksRangeSet /\ UnbuiltRecs(t) # {}
           /\ FailTxn(t)
        \/ pc[t] = "f_decide" /\ s = "WriteOnly" /\ (~ FinishChecksRangeSet \/ UnbuiltRecs(t) = {})
           /\ Pure(t, "f_clearS", A(t))
        \/ /\ pc[t] = "f_clearS"
           /\ FDB!Clear(t, StateKey)
           /\ Fdb(t, "f_clearB")
        \/ /\ pc[t] = "f_clearB"
           /\ FDB!ClearRange(t, BKey(1), BKey(2))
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
             counted == store[v][StateKey] = Readable \/ store[v][BKey(r)] = "Built"
         IN  (IF counted /\ store[v][RKey(r)] # Absent THEN Num(store[v][RKey(r)]) ELSE 0)
             + SumRecs(v, S \ {r})

\* The aggregate is the sum over the records the index covers: all of them when
\* the index is readable, the built ones while it builds. A record counted
\* twice or not at all breaks it.
AggregateMatches ==
    \A v \in 1 .. Len(store) :
        (IF store[v][SeedKey] = Absent THEN 0 ELSE Num(store[v][SeedKey])) + SumTxns(v, Txns)
            = SumRecs(v, Recs)

\* The range set exists only while the index is being built.
BuiltOnlyWhileBuilding ==
    \A v \in 1 .. Len(store) :
        store[v][StateKey] = Readable => \A r \in Recs : store[v][BKey(r)] = Unbuilt

-----------------------------------------------------------------------------
\* Reachability witnesses: each is expected to FAIL.

CommittedKind(kind) == {i \in 1 .. Len(history) : role[history[i].txn].kind = kind}

NeverReadable ==
    ~ \E v, w \in 1 .. Len(store) :
        v < w /\ store[v][StateKey] = "WriteOnly" /\ store[w][StateKey] = Readable

OnlyOneIndexerProgressed ==
    \A i, j \in CommittedKind("chunk") : role[history[i].txn].who = role[history[j].txn].who

\* Two indexers each indexed a record: both took part in the build.
NoBothIndexersBuilt ==
    ~ \E i, j \in CommittedKind("chunk") :
        /\ role[history[i].txn].who # role[history[j].txn].who
        /\ \E r \in Recs : BKey(r) \in DOMAIN history[i].writes
        /\ \E r \in Recs : BKey(r) \in DOMAIN history[j].writes

NoChunkConflictAbort ==
    \A t \in Txns : ~ (role[t].kind = "chunk" /\ txn[t].status = "aborted" /\ t \notin failed)

\* An indexer found the index readable and ended without marking it readable.
NoIndexerEndedByReadable ==
    \A i \in Indexers :
        ph[i] = "done" => \E k \in CommittedKind("finish") : role[history[k].txn].who = i

=============================================================================
