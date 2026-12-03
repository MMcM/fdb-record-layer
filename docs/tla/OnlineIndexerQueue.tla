--------------------------- MODULE OnlineIndexerQueue ---------------------------
(* Online index build with the WRITE_ONLY_WITH_QUEUE state and the starting states and rebuilds of IndexingBase (a readable, disabled or write-only start; REBUILD or CONTINUE), over the FDBTransaction model, for an idempotent index. *)

EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Txns,                  \* transaction slots; each runs one program, retrying on conflict
    NumRecs,               \* records, ordered by primary key
    NumIndexers,           \* indexers that may run the build
    BuildMode,             \* "plain" (WRITE_ONLY) or "queue" (WRITE_ONLY_WITH_QUEUE) for a rebuild
    InitialState,          \* "readable", "disabled", "writeonly" or "writeonlyqueue"
    SeedRecord,            \* whether record 1 exists before any transaction
    IndexersStarted,       \* whether each indexer has already done its first transaction
    ScriptName,            \* "none", or the name of a fixed serial scenario for witnesses
    T0Force,               \* the policy of the first transaction: "default", "rebuild" or "either"
    AllowDisable,          \* whether a transaction may disable the index
    AllowMark,             \* whether a caller of markReadable outside any build may run
    UserReadsState,        \* whether a user write reads the index state with a read conflict
    FinishChecksQueue,     \* whether marking readable checks the queue is empty
    FinishChecksRangeSet,  \* whether marking readable checks the range set is complete
    RebuildClearsRangeSet, \* whether a rebuild clears the range set
    DrainOldestFirst,      \* whether drain applies the oldest queue entry first
    MaxAborts              \* TLC bound on aborts

ASSUME
    /\ NumRecs = 1 /\ NumIndexers \in 1 .. 2
    /\ BuildMode \in {"plain", "queue"}
    /\ InitialState \in {"readable", "disabled", "writeonly", "writeonlyqueue"}
    /\ T0Force \in {"default", "rebuild", "either"}
    /\ {SeedRecord, IndexersStarted, AllowDisable, AllowMark, UserReadsState, FinishChecksQueue,
        FinishChecksRangeSet, RebuildClearsRangeSet, DrainOldestFirst} \subseteq BOOLEAN
    /\ ScriptName \in {"none", "retry"}

VARIABLES store, history, txn, aborts, observed,  \* FDBTransaction state
          role,    \* role[t]: the program t runs: its kind, its indexer or record, and a value
          pc,      \* pc[t]: the next step of t's program
          failed,  \* transactions that ended with an exception
          ph,      \* ph[i]: indexer i's phase
          resume,  \* resume[i]: the phase indexer i returns to after a drain
          aux      \* aux[t]: values a program computed

vars == <<store, history, txn, aborts, observed, role, pc, failed, ph, resume, aux>>
fdbVars == <<store, history, txn, aborts, observed>>

Recs == 1 .. NumRecs
Indexers == 1 .. NumIndexers
BuildState == IF BuildMode = "queue" THEN "WriteOnlyQueue" ELSE "WriteOnly"
WriteOnlyStates == {"WriteOnly", "WriteOnlyQueue"}

\* The index state key: absent is READABLE. Every key is a tuple of two strings,
\* or a string and a transaction, because TLC cannot order integers against the
\* strings Absent and Unwritten.
StateKey == <<"S", "0">>
HKey(i) == <<"H", ToString(i)>>   \* indexer i's heartbeat
BKey(r) == <<"B", ToString(r)>>   \* the range set: record r is built
EKey(r) == <<"E", ToString(r)>>   \* the index entry for record r
RKey(r) == <<"R", ToString(r)>>   \* record r
QKey(t) == <<"Q", t>>             \* the queue entry written by transaction t

TxnSeq == CHOOSE s \in [1 .. Cardinality(Txns) -> Txns] :
    \A i, j \in DOMAIN s : i # j => s[i] # s[j]
QFirst == QKey(TxnSeq[1])
QLast == QKey(TxnSeq[Cardinality(Txns)])

KeyOrder ==
    <<StateKey>>
    \o [i \in Indexers |-> HKey(i)]
    \o [r \in Recs |-> BKey(r)]
    \o [r \in Recs |-> EKey(r)]
    \o [r \in Recs |-> RKey(r)]
    \o [j \in 1 .. Cardinality(Txns) |-> QKey(TxnSeq[j])]

AllKeys == {KeyOrder[j] : j \in DOMAIN KeyOrder}

\* A queue entry holds the record and its new value ("del" for a delete). It is
\* stored as a string, because TLC cannot order a tuple against Absent.
Tags == Txns \cup {"seed"}
EntryTuples == {<<r, v>> : r \in Recs, v \in Tags \cup {"del"}}
Enc(x) == ToString(x)
Dec(s) == CHOOSE x \in EntryTuples : ToString(x) = s

\* Heartbeat expiry is arbitrary, as in OnlineIndexer.tla.
FDB == INSTANCE FDBTransaction
    WITH Keys <- AllKeys,
         Values <- Tags \cup {"del", "WriteOnly", "WriteOnlyQueue", "Disabled", "Built", "Beat"}
                   \cup {Enc(x) : x \in EntryTuples},
         KeyOrder <- KeyOrder

Absent == FDB!Absent
Readable == Absent
Unbuilt == Absent

Progs ==
    {[kind |-> "save", who |-> r, val |-> "none"] : r \in Recs}
    \cup {[kind |-> "delete", who |-> r, val |-> "none"] : r \in Recs}
    \cup {[kind |-> "t0", who |-> i, val |-> f] :
            i \in Indexers, f \in IF T0Force = "either" THEN {"default", "rebuild"} ELSE {T0Force}}
    \cup {[kind |-> k, who |-> i, val |-> "none"] : k \in {"chunk", "drain", "finish"}, i \in Indexers}
    \cup (IF AllowMark THEN {[kind |-> "mark", who |-> 0, val |-> "none"]} ELSE {})
    \cup (IF AllowDisable THEN {[kind |-> "disable", who |-> 0, val |-> "none"]} ELSE {})

IndexerKinds == {"t0", "chunk", "drain", "finish"}
NoRole == [kind |-> "none", who |-> 0, val |-> "none"]
NoAux == [lo |-> 0, hi |-> 0, cur |-> 0, nd |-> FALSE, noop |-> FALSE, e |-> "none", last |-> FALSE]

\* A serial scenario for witnesses: each program starts only when the previous
\* one is done. "retry": a rebuild to the queue state, a scan, the drain, then a
\* user write enqueues just before marking readable, so the finish finds the
\* queue not empty and the indexer drains again.
RetryScript ==
    <<[kind |-> "t0", who |-> 1, val |-> "rebuild"],
      [kind |-> "chunk", who |-> 1, val |-> "none"],
      [kind |-> "chunk", who |-> 1, val |-> "none"],
      [kind |-> "drain", who |-> 1, val |-> "none"],
      [kind |-> "save", who |-> 1, val |-> "none"],
      [kind |-> "finish", who |-> 1, val |-> "none"]>>
Script == IF ScriptName = "retry" THEN RetryScript ELSE <<>>

Phases == {"start", "chunking", "draining", "finishing", "done", "failed"}
PcValues == {"idle", "done", "failed",
             "w_state", "w_load", "w_decide", "w_writeR", "w_writeE", "w_enq",
             "t_state", "t_hb", "t_decide", "t_setState", "t_clearE", "t_clearB", "t_clearQ",
             "t_clearH", "t_hbwrite",
             "c_state", "c_missing", "c_hb", "c_q", "c_decide", "c_scan", "c_entry", "c_built",
             "c_hbwrite",
             "d_scan", "d_decide", "d_apply", "d_clr1", "d_clr2",
             "f_state", "f_q", "f_missing", "f_decide", "f_clearS", "f_clearB", "f_clearQ",
             "f_clearH",
             "x_state", "x_decide", "x_clearE", "x_clearB", "x_clearQ", "x_clearH",
             "commit"}

TypeOK ==
    /\ FDB!TypeOK
    /\ role \in [Txns -> Progs \cup {NoRole}]
    /\ pc \in [Txns -> PcValues]
    /\ failed \subseteq Txns
    /\ ph \in [Indexers -> Phases]
    /\ resume \in [Indexers -> {"chunking", "finishing"}]

\* With a seed, record 1 starts with the value "seed", and the index entry
\* already holds it if the index is readable.
Init ==
    /\ store = <<[k \in AllKeys |->
                    IF k = StateKey THEN
                        (CASE InitialState = "readable" -> Absent
                           [] InitialState = "disabled" -> "Disabled"
                           [] InitialState = "writeonly" -> "WriteOnly"
                           [] InitialState = "writeonlyqueue" -> "WriteOnlyQueue")
                    ELSE IF SeedRecord /\ k = RKey(1) THEN "seed"
                    ELSE IF SeedRecord /\ InitialState = "readable" /\ k = EKey(1) THEN "seed"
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
    /\ resume = [i \in Indexers |-> "chunking"]
    /\ aux = [t \in Txns |-> NoAux]

-----------------------------------------------------------------------------
\* Step helpers

Seen(t, k) == observed[t][k].value
Go(t, n) == pc' = [pc EXCEPT ![t] = n]
A(t) == aux[t]

\* An FDB step that leaves everything else alone.
Fdb(t, n) ==
    /\ Go(t, n)
    /\ UNCHANGED <<role, failed, ph, resume, aux>>

\* A step with no FDB operation.
Pure(t, n, a) ==
    /\ Go(t, n)
    /\ aux' = [aux EXCEPT ![t] = a]
    /\ UNCHANGED <<fdbVars, role, failed, ph, resume>>

StartPc(kind) ==
    CASE kind \in {"save", "delete"} -> "w_state"
      [] kind = "t0" -> "t_state"
      [] kind = "chunk" -> "c_state"
      [] kind = "drain" -> "d_scan"
      [] kind \in {"finish", "mark"} -> "f_state"
      [] kind = "disable" -> "x_state"

\* An indexer runs one transaction at a time, retrying it on conflict.
InFlight(i) ==
    \E u \in Txns :
        /\ role[u].kind \in IndexerKinds
        /\ role[u].who = i
        /\ pc[u] \notin {"done", "failed"}

CanBegin(p) ==
    CASE p.kind \in {"save", "delete", "mark", "disable"} -> TRUE
      [] p.kind = "t0" -> ph[p.who] = "start" /\ ~ InFlight(p.who)
      [] p.kind = "chunk" -> ph[p.who] = "chunking" /\ ~ InFlight(p.who)
      [] p.kind = "drain" -> ph[p.who] = "draining" /\ ~ InFlight(p.who)
      [] p.kind = "finish" -> ph[p.who] = "finishing" /\ ~ InFlight(p.who)

Begun == Cardinality({u \in Txns : role[u] # NoRole})
AllDone == \A u \in Txns : role[u] = NoRole \/ pc[u] = "done"

BeginTxn(t, p) ==
    /\ role[t] = NoRole
    /\ CanBegin(p)
    /\ Script = <<>> \/ (Begun < Len(Script) /\ p = Script[Begun + 1] /\ AllDone)
    /\ FDB!Begin(t)
    /\ role' = [role EXCEPT ![t] = p]
    /\ Go(t, StartPc(p.kind))
    /\ UNCHANGED <<failed, ph, resume, aux>>

RetryTxn(t) ==
    /\ role[t] # NoRole
    /\ t \notin failed
    /\ FDB!Retry(t)
    /\ Go(t, StartPc(role[t].kind))
    /\ aux' = [aux EXCEPT ![t] = NoAux]
    /\ UNCHANGED <<role, failed, ph, resume>>

\* An exception ends the transaction and, for an indexer, the build.
FailTxn(t) ==
    /\ FDB!Abort(t)
    /\ failed' = failed \cup {t}
    /\ Go(t, "failed")
    /\ ph' = IF role[t].kind \notin IndexerKinds THEN ph ELSE [ph EXCEPT ![role[t].who] = "failed"]
    /\ UNCHANGED <<role, resume, aux>>

\* markIndexReadable found the queue not empty: it throws, and the indexer drains
\* the queue and tries again.
FailQueueNotEmpty(t) ==
    /\ FDB!Abort(t)
    /\ failed' = failed \cup {t}
    /\ Go(t, "failed")
    /\ IF role[t].kind = "finish"
       THEN /\ ph' = [ph EXCEPT ![role[t].who] = "draining"]
            /\ resume' = [resume EXCEPT ![role[t].who] = "finishing"]
       ELSE UNCHANGED <<ph, resume>>
    /\ UNCHANGED <<role, aux>>

\* What an indexer does after one of its transactions commits.
NextPhase(t) ==
    LET i == role[t].who
    IN  CASE role[t].kind = "t0" -> IF aux[t].noop THEN "done" ELSE "chunking"
          [] role[t].kind = "chunk" ->
                IF aux[t].lo = 0 THEN (IF aux[t].nd \/ BuildMode = "queue" THEN "draining" ELSE "finishing")
                ELSE (IF aux[t].nd THEN "draining" ELSE "chunking")
          [] role[t].kind = "drain" -> IF aux[t].last THEN resume[i] ELSE "draining"
          [] role[t].kind = "finish" -> "done"

\* After a chunk, a drain returns to chunking, or to finishing if the scan is over.
NextResume(t) ==
    IF role[t].kind = "chunk" THEN [resume EXCEPT ![role[t].who] = IF aux[t].lo = 0 THEN "finishing" ELSE "chunking"]
    ELSE resume

CommitStep(t) ==
    /\ FDB!Commit(t)
    /\ pc' = [pc EXCEPT ![t] = IF txn'[t].status = "committed" THEN "done" ELSE pc[t]]
    /\ ph' = IF txn'[t].status = "committed" /\ role[t].kind \in IndexerKinds
             THEN [ph EXCEPT ![role[t].who] = NextPhase(t)]
             ELSE ph
    /\ resume' = IF txn'[t].status = "committed" THEN NextResume(t) ELSE resume
    /\ UNCHANGED <<role, failed, aux>>

OthersBeat(t) == \E j \in Indexers \ {role[t].who} : Seen(t, HKey(j)) # Absent

UnbuiltRecs(t) == {r \in Recs : Seen(t, BKey(r)) = Unbuilt}

Entries(t) == {e \in Txns : Seen(t, QKey(e)) # Absent}

\* Queue order is key order, which is commit order (versionstamps): the first
\* version of the store in which the entry exists.
FirstVersion(e) == CHOOSE w \in 1 .. Len(store) :
    /\ store[w][QKey(e)] # Absent
    /\ \A u \in 1 .. (w - 1) : store[u][QKey(e)] = Absent
Older(e, f) == FirstVersion(e) < FirstVersion(f)

-----------------------------------------------------------------------------
\* User writes: save the record, and maintain the index entry according to the
\* state. A readable or write-only index is maintained directly, since the index
\* is idempotent. A WRITE_ONLY_WITH_QUEUE index gets a queue entry instead. A
\* disabled index is not maintained.

WriterStep(t) ==
    LET r == role[t].who
        isDel == role[t].kind = "delete"
        s == Seen(t, StateKey)
    IN  \/ /\ pc[t] = "w_state"
           /\ IF UserReadsState THEN FDB!Read(t, StateKey) ELSE FDB!SnapshotRead(t, StateKey)
           /\ Fdb(t, "w_load")
        \/ /\ pc[t] = "w_load"
           /\ FDB!Read(t, RKey(r))
           /\ Fdb(t, "w_decide")
        \/ pc[t] = "w_decide" /\ Pure(t, "w_writeR", A(t))
        \/ /\ pc[t] = "w_writeR"
           /\ IF isDel THEN FDB!Clear(t, RKey(r)) ELSE FDB!Write(t, RKey(r), t)
           /\ Fdb(t, CASE s \in {Readable, "WriteOnly"} -> "w_writeE"
                       [] s = "WriteOnlyQueue" -> "w_enq"
                       [] s = "Disabled" -> "commit")
        \/ /\ pc[t] = "w_writeE"
           /\ IF isDel THEN FDB!Clear(t, EKey(r)) ELSE FDB!Write(t, EKey(r), t)
           /\ Fdb(t, "commit")
        \* The queue key is unique per transaction, so enqueues never conflict.
        \/ /\ pc[t] = "w_enq"
           /\ FDB!Write(t, QKey(t), Enc(<<r, IF isDel THEN "del" ELSE t>>))
           /\ Fdb(t, "commit")

-----------------------------------------------------------------------------
\* The first transaction of a build (IndexingBase.handleStateAndDoBuildIndexAsync).
\* The policy decides: a readable index is left alone (CONTINUE) unless the
\* policy is REBUILD; a disabled index is rebuilt; a write-only index is
\* continued unless the policy is REBUILD. A rebuild sets the build state (a
\* write only if the state changes) and clears the index entries, the range set,
\* the queue and every heartbeat, then writes this indexer's heartbeat. A
\* continue checks the heartbeats.

T0Step(t) ==
    LET i == role[t].who
        force == role[t].val
        prev == Seen(t, StateKey)
        rebuild == \/ prev = "Disabled"
                   \/ force = "rebuild"
    IN  \/ /\ pc[t] = "t_state"
           /\ FDB!Read(t, StateKey)
           /\ Fdb(t, "t_hb")
        \/ /\ pc[t] = "t_hb"
           /\ FDB!RangeRead(t, HKey(1), HKey(NumIndexers))
           /\ Fdb(t, "t_decide")
        \* A readable index with the default policy: nothing to build.
        \/ pc[t] = "t_decide" /\ prev = Readable /\ force = "default"
           /\ Pure(t, "commit", [A(t) EXCEPT !.noop = TRUE])
        \/ pc[t] = "t_decide" /\ rebuild /\ prev # BuildState /\ Pure(t, "t_setState", A(t))
        \/ pc[t] = "t_decide" /\ rebuild /\ prev = BuildState /\ Pure(t, "t_clearE", A(t))
        \/ pc[t] = "t_decide" /\ ~ rebuild /\ prev \in WriteOnlyStates /\ ~ OthersBeat(t)
           /\ Pure(t, "t_hbwrite", A(t))
        \/ pc[t] = "t_decide" /\ ~ rebuild /\ prev \in WriteOnlyStates /\ OthersBeat(t)
           /\ (Pure(t, "t_hbwrite", A(t)) \/ FailTxn(t))
        \/ /\ pc[t] = "t_setState"
           /\ FDB!Write(t, StateKey, BuildState)
           /\ Fdb(t, "t_clearE")
        \/ /\ pc[t] = "t_clearE"
           /\ FDB!ClearRange(t, EKey(1), EKey(NumRecs))
           /\ Fdb(t, "t_clearB")
        \/ /\ pc[t] = "t_clearB"
           /\ IF RebuildClearsRangeSet THEN FDB!ClearRange(t, BKey(1), BKey(NumRecs))
              ELSE UNCHANGED fdbVars
           /\ Fdb(t, "t_clearQ")
        \/ /\ pc[t] = "t_clearQ"
           /\ FDB!ClearRange(t, QFirst, QLast)
           /\ Fdb(t, "t_clearH")
        \/ /\ pc[t] = "t_clearH"
           /\ FDB!ClearRange(t, HKey(1), HKey(NumIndexers))
           /\ Fdb(t, "t_hbwrite")
        \/ /\ pc[t] = "t_hbwrite"
           /\ FDB!Write(t, HKey(i), "Beat")
           /\ Fdb(t, "commit")

-----------------------------------------------------------------------------
\* A build chunk: read the state, the range set, the heartbeats and, at snapshot
\* isolation, the queue (populateDrainRequiredIndexes); scan the first missing
\* records, write their index entries and range set keys, and write the
\* heartbeat. A chunk does not apply queue entries: a drain does, afterwards.

ChunkStep(t) ==
    LET i == role[t].who
        un == UnbuiltRecs(t)
        lo == CHOOSE r \in un : \A s \in un : r <= s
        a == A(t)
        s == Seen(t, StateKey)
    IN  \/ /\ pc[t] = "c_state"
           /\ FDB!Read(t, StateKey)
           /\ Fdb(t, "c_missing")
        \/ /\ pc[t] = "c_missing"
           /\ FDB!RangeRead(t, BKey(1), BKey(NumRecs))
           /\ Fdb(t, "c_hb")
        \/ /\ pc[t] = "c_hb"
           /\ FDB!RangeRead(t, HKey(1), HKey(NumIndexers))
           /\ Fdb(t, "c_q")
        \/ /\ pc[t] = "c_q"
           /\ FDB!SnapshotRangeRead(t, QFirst, QLast)
           /\ Fdb(t, "c_decide")
        \* The index is not write-only any more: the build cannot go on.
        \/ pc[t] = "c_decide" /\ s \notin WriteOnlyStates /\ FailTxn(t)
        \/ pc[t] = "c_decide" /\ s \in WriteOnlyStates /\ OthersBeat(t) /\ FailTxn(t)
        \/ pc[t] = "c_decide" /\ s \in WriteOnlyStates /\ un = {}
           /\ Pure(t, "c_hbwrite", [A(t) EXCEPT !.nd = (Entries(t) # {})])
        \/ /\ pc[t] = "c_decide" /\ s \in WriteOnlyStates /\ un # {}
           /\ \E hi \in lo .. NumRecs :
                /\ \A r \in lo .. hi : r \in un
                /\ Pure(t, "c_scan", [A(t) EXCEPT !.lo = lo, !.hi = hi, !.cur = lo,
                                                    !.nd = (Entries(t) # {})])
        \/ /\ pc[t] = "c_scan"
           /\ FDB!RangeRead(t, RKey(a.lo), RKey(a.hi))
           /\ Fdb(t, "c_entry")
        \/ /\ pc[t] = "c_entry"
           /\ IF Seen(t, RKey(a.cur)) = Absent
              THEN FDB!Clear(t, EKey(a.cur))
              ELSE FDB!Write(t, EKey(a.cur), Seen(t, RKey(a.cur)))
           /\ Fdb(t, "c_built")
        \/ /\ pc[t] = "c_built"
           /\ FDB!Write(t, BKey(a.cur), "Built")
           /\ IF a.cur < a.hi
              THEN /\ Go(t, "c_entry")
                   /\ aux' = [aux EXCEPT ![t] = [A(t) EXCEPT !.cur = a.cur + 1]]
              ELSE /\ Go(t, "c_hbwrite")
                   /\ UNCHANGED aux
           /\ UNCHANGED <<role, failed, ph, resume>>
        \/ /\ pc[t] = "c_hbwrite"
           /\ FDB!Write(t, HKey(i), "Beat")
           /\ Fdb(t, "commit")

-----------------------------------------------------------------------------
\* Drain (IndexingPendingWriteQueue.drainPendingQueue): each transaction reads
\* the queue at snapshot isolation, applies the oldest entry to the index
\* directly, with no range set check, and clears the entry with a read conflict
\* on its key. The pass ends in the transaction that applies the last entry.

DrainStep(t) ==
    LET es == Entries(t)
        oldest == CHOOSE e \in es : \A f \in es : e = f \/ Older(e, f)
        newest == CHOOSE e \in es : \A f \in es : e = f \/ Older(f, e)
        pick == IF DrainOldestFirst THEN oldest ELSE newest
        e == A(t).e
        entry == Dec(Seen(t, QKey(e)))
    IN  \/ /\ pc[t] = "d_scan"
           /\ FDB!SnapshotRangeRead(t, QFirst, QLast)
           /\ Fdb(t, "d_decide")
        \/ pc[t] = "d_decide" /\ es = {} /\ Pure(t, "commit", [A(t) EXCEPT !.last = TRUE])
        \/ pc[t] = "d_decide" /\ es # {}
           /\ Pure(t, "d_apply", [A(t) EXCEPT !.e = pick, !.last = (Cardinality(es) = 1)])
        \/ /\ pc[t] = "d_apply"
           /\ IF entry[2] = "del" THEN FDB!Clear(t, EKey(entry[1]))
              ELSE FDB!Write(t, EKey(entry[1]), entry[2])
           /\ Fdb(t, "d_clr1")
        \/ /\ pc[t] = "d_clr1"
           /\ FDB!AddReadConflict(t, QKey(e), QKey(e))
           /\ Fdb(t, "d_clr2")
        \/ /\ pc[t] = "d_clr2"
           /\ FDB!Clear(t, QKey(e))
           /\ Fdb(t, "commit")

-----------------------------------------------------------------------------
\* Marking the index readable (markIndexReadableForIndex): for a queue index the
\* queue is read without snapshot; if it is not empty the transaction throws and
\* the indexer drains again. Then the range set must be complete; then the state,
\* the range set, the queue and the heartbeats are cleared.

FinishStep(t) ==
    LET s == Seen(t, StateKey)
        unbuilt == UnbuiltRecs(t) # {}
    IN  \/ /\ pc[t] = "f_state"
           /\ FDB!Read(t, StateKey)
           /\ Fdb(t, "f_q")
        \/ /\ pc[t] = "f_q"
           /\ IF s = "WriteOnlyQueue" /\ FinishChecksQueue
              THEN FDB!RangeRead(t, QFirst, QLast) ELSE UNCHANGED fdbVars
           /\ Fdb(t, IF FinishChecksRangeSet THEN "f_missing" ELSE "f_decide")
        \/ /\ pc[t] = "f_missing"
           /\ FDB!RangeRead(t, BKey(1), BKey(NumRecs))
           /\ Fdb(t, "f_decide")
        \* Already readable: nothing to change.
        \/ pc[t] = "f_decide" /\ s = Readable /\ Pure(t, "commit", A(t))
        \/ pc[t] = "f_decide" /\ s = "WriteOnlyQueue" /\ FinishChecksQueue /\ Entries(t) # {}
           /\ FailQueueNotEmpty(t)
        \* IndexNotBuiltException.
        \/ pc[t] = "f_decide" /\ s # Readable /\ FinishChecksRangeSet /\ unbuilt
           /\ ~ (s = "WriteOnlyQueue" /\ FinishChecksQueue /\ Entries(t) # {})
           /\ FailTxn(t)
        \/ pc[t] = "f_decide" /\ s # Readable /\ (~ FinishChecksRangeSet \/ ~ unbuilt)
           /\ ~ (s = "WriteOnlyQueue" /\ FinishChecksQueue /\ Entries(t) # {})
           /\ Pure(t, "f_clearS", A(t))
        \/ /\ pc[t] = "f_clearS"
           /\ FDB!Clear(t, StateKey)
           /\ Fdb(t, "f_clearB")
        \/ /\ pc[t] = "f_clearB"
           /\ FDB!ClearRange(t, BKey(1), BKey(NumRecs))
           /\ Fdb(t, "f_clearQ")
        \/ /\ pc[t] = "f_clearQ"
           /\ FDB!ClearRange(t, QFirst, QLast)
           /\ Fdb(t, "f_clearH")
        \/ /\ pc[t] = "f_clearH"
           /\ FDB!ClearRange(t, HKey(1), HKey(NumIndexers))
           /\ Fdb(t, "commit")

-----------------------------------------------------------------------------
\* markIndexDisabled: the state changes to DISABLED and all index data is
\* cleared (clearIndexData). A disabled index is not maintained by user writes.

DisableStep(t) ==
    LET s == Seen(t, StateKey)
    IN  \/ /\ pc[t] = "x_state"
           /\ FDB!Read(t, StateKey)
           /\ Fdb(t, "x_decide")
        \/ pc[t] = "x_decide" /\ s = "Disabled" /\ Pure(t, "commit", A(t))
        \/ /\ pc[t] = "x_decide" /\ s # "Disabled"
           /\ FDB!Write(t, StateKey, "Disabled")
           /\ Fdb(t, "x_clearE")
        \/ /\ pc[t] = "x_clearE"
           /\ FDB!ClearRange(t, EKey(1), EKey(NumRecs))
           /\ Fdb(t, "x_clearB")
        \/ /\ pc[t] = "x_clearB"
           /\ FDB!ClearRange(t, BKey(1), BKey(NumRecs))
           /\ Fdb(t, "x_clearQ")
        \/ /\ pc[t] = "x_clearQ"
           /\ FDB!ClearRange(t, QFirst, QLast)
           /\ Fdb(t, "x_clearH")
        \/ /\ pc[t] = "x_clearH"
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
              \/ role[t].kind = "drain" /\ DrainStep(t)
              \/ role[t].kind \in {"finish", "mark"} /\ FinishStep(t)
              \/ role[t].kind = "disable" /\ DisableStep(t)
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

QueueIn(v) == {e \in Txns : store[v][QKey(e)] # Absent}
QueueFor(v, r) == {e \in QueueIn(v) : Dec(store[v][QKey(e)])[1] = r}

\* What a query would see for record r: the index entry with the queue replayed
\* on top, oldest entry first, so the newest queued entry for the record wins.
EffectiveEntry(v, r) ==
    IF QueueFor(v, r) = {} THEN store[v][EKey(r)]
    ELSE LET newest == CHOOSE e \in QueueFor(v, r) :
                           \A f \in QueueFor(v, r) : e = f \/ FirstVersion(f) < FirstVersion(e)
             val == Dec(store[v][QKey(newest)])[2]
         IN  IF val = "del" THEN Absent ELSE val

\* While the index builds, every record the range set marks built is indexed,
\* with the queue replayed.
BuiltImpliesIndexed ==
    \A v \in 1 .. Len(store) :
        store[v][StateKey] \in WriteOnlyStates =>
            \A r \in Recs :
                store[v][BKey(r)] = "Built" => EffectiveEntry(v, r) = store[v][RKey(r)]

\* The headline property: a readable index is fully indexed, and no queue entry is
\* left behind.
ReadableImpliesIndexed ==
    \A v \in 1 .. Len(store) :
        store[v][StateKey] = Readable =>
            /\ QueueIn(v) = {}
            /\ \A r \in Recs : store[v][EKey(r)] = store[v][RKey(r)]

\* Queue entries exist only in the queue state.
QueueOnlyInQueueState ==
    \A v \in 1 .. Len(store) : QueueIn(v) # {} => store[v][StateKey] = "WriteOnlyQueue"

\* The range set exists only while the index is being built.
BuiltOnlyWhileBuilding ==
    \A v \in 1 .. Len(store) :
        store[v][StateKey] \notin WriteOnlyStates => \A r \in Recs : store[v][BKey(r)] = Unbuilt

\* A disabled index holds no index data.
DisabledHasNoIndexData ==
    \A v \in 1 .. Len(store) :
        store[v][StateKey] = "Disabled" =>
            \A r \in Recs : store[v][EKey(r)] = Absent /\ store[v][BKey(r)] = Unbuilt /\ QueueIn(v) = {}

-----------------------------------------------------------------------------
\* Reachability witnesses: each is expected to FAIL.

CommittedKind(kind) == {i \in 1 .. Len(history) : role[history[i].txn].kind = kind}

NeverReadable ==
    ~ \E v, w \in 1 .. Len(store) :
        /\ v < w
        /\ store[v][StateKey] \in WriteOnlyStates
        /\ store[w][StateKey] = Readable

NoEnqueue == \A v \in 1 .. Len(store) : QueueIn(v) = {}

NoQueueDrained ==
    ~ \E v, w \in 1 .. Len(store) :
        /\ v < w /\ QueueIn(v) # {} /\ QueueIn(w) = {}
        /\ store[w][StateKey] = "WriteOnlyQueue"

NoFinishQueueRetry == \A t \in failed : role[t].kind # "finish"

NoRebuildOfPartlyBuilt ==
    \A i \in CommittedKind("t0") :
        ~ (role[history[i].txn].val = "rebuild"
           /\ store[i][StateKey] \in WriteOnlyStates
           /\ \E r \in Recs : store[i][BKey(r)] # Unbuilt)

NoChunkConflictAbort ==
    \A t \in Txns : ~ (role[t].kind = "chunk" /\ txn[t].status = "aborted" /\ t \notin failed)

NoDisabledBuild ==
    ~ \E v, w \in 1 .. Len(store) :
        /\ v < w /\ store[v][StateKey] = "Disabled" /\ store[w][StateKey] \in WriteOnlyStates

=============================================================================
