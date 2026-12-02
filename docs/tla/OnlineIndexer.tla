----------------------------- MODULE OnlineIndexer -----------------------------
(* Single-target online index build (OnlineIndexer, IndexingMultiTargetByRecords, IndexingHeartbeat) over the FDBTransaction model: indexers, build chunks and user writes contend; the index must be fully indexed when it turns readable. *)

EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Txns,                      \* transaction slots; each runs one program, retrying on conflict
    NumRecs,                   \* records, ordered by primary key
    NumIndexers,               \* indexers that may run the build
    ChunkRecordConflict,       \* whether a chunk's record scan adds a read conflict
    FinishChecksRangeSet,      \* whether marking readable checks the range set is complete
    WriterMaintainsWriteOnly,  \* whether a user write maintains a write-only index
    MaxAborts                  \* TLC bound on aborts

ASSUME
    /\ NumRecs \in 1 .. 3
    /\ NumIndexers \in 1 .. 2
    /\ {ChunkRecordConflict, FinishChecksRangeSet, WriterMaintainsWriteOnly} \subseteq BOOLEAN

VARIABLES store, history, txn, aborts, observed,  \* FDBTransaction state
          role,    \* role[t]: the program t runs: its kind and its indexer or record
          pc,      \* pc[t]: the next step of t's program
          failed,  \* transactions that ended with an exception
          ph,      \* ph[i]: indexer i's phase
          rng,     \* rng[t]: the records a chunk covers; lo = 0 when none are missing
          cur      \* cur[t]: the record a chunk is processing

vars == <<store, history, txn, aborts, observed, role, pc, failed, ph, rng, cur>>
fdbVars == <<store, history, txn, aborts, observed>>

Recs == 1 .. NumRecs
Indexers == 1 .. NumIndexers

\* The index state key: absent is READABLE, as in the store. Every key is a
\* tuple, because TLC cannot order a string against a tuple.
StateKey == <<"S", 0>>
HKey(i) == <<"H", i>>   \* indexer i's heartbeat
BKey(r) == <<"B", r>>   \* the range set: record r is built
EKey(r) == <<"E", r>>   \* the index entry for record r
RKey(r) == <<"R", r>>   \* record r

\* Ranges over each group are contiguous in this order.
KeyOrder ==
    <<StateKey>>
    \o [i \in Indexers |-> HKey(i)]
    \o [r \in Recs |-> BKey(r)]
    \o [r \in Recs |-> EKey(r)]
    \o [r \in Recs |-> RKey(r)]

AllKeys == {KeyOrder[j] : j \in DOMAIN KeyOrder}

\* Heartbeat expiry is arbitrary here, not clock based: the model checks every
\* possible clock. A heartbeat is the only mutual exclusion between indexers.
FDB == INSTANCE FDBTransaction
    WITH Keys <- AllKeys,
         Values <- Txns \cup {"WriteOnly", "Built", "Beat"},
         KeyOrder <- KeyOrder

Readable == FDB!Absent
Unbuilt == FDB!Absent

Progs ==
    {[kind |-> "writer", who |-> r] : r \in Recs}
    \cup {[kind |-> k, who |-> i] : k \in {"t0", "chunk", "finish"}, i \in Indexers}
    \* OnlineIndexer.markReadable, called outside any build.
    \cup {[kind |-> "mark", who |-> 0]}

IndexerKinds == {"t0", "chunk", "finish"}

NoRole == [kind |-> "none", who |-> 0]
NoRng == [lo |-> 0, hi |-> 0]

Phases == {"start", "chunking", "finishing", "done", "failed"}
PcValues == {"idle", "done", "failed",
             "w_state", "w_load", "w_writeR", "w_writeE",
             "t_state", "t_hb", "t_decide", "t_setState", "t_clearE", "t_clearB", "t_clearH", "t_hbwrite",
             "c_state", "c_missing", "c_hb", "c_decide", "c_scan", "c_entry", "c_built", "c_hbwrite",
             "f_state", "f_missing", "f_decide", "f_clearS", "f_clearB", "f_clearH",
             "commit"}

TypeOK ==
    /\ FDB!TypeOK
    /\ role \in [Txns -> Progs \cup {NoRole}]
    /\ pc \in [Txns -> PcValues]
    /\ failed \subseteq Txns
    /\ ph \in [Indexers -> Phases]
    /\ rng \in [Txns -> [lo: 0 .. NumRecs, hi: 0 .. NumRecs]]
    /\ cur \in [Txns -> 0 .. NumRecs]

Init ==
    /\ FDB!Init
    /\ role = [t \in Txns |-> NoRole]
    /\ pc = [t \in Txns |-> "idle"]
    /\ failed = {}
    /\ ph = [i \in Indexers |-> "start"]
    /\ rng = [t \in Txns |-> NoRng]
    /\ cur = [t \in Txns |-> 0]

-----------------------------------------------------------------------------
\* Step helpers

Seen(t, k) == observed[t][k].value

Go(t, n) == pc' = [pc EXCEPT ![t] = n]

\* A step that only moves the program counter.
Idle(t, n) ==
    /\ Go(t, n)
    /\ UNCHANGED <<fdbVars, role, failed, ph, rng, cur>>

StartPc(kind) ==
    CASE kind = "writer" -> "w_state"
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
    CASE p.kind \in {"writer", "mark"} -> TRUE
      [] p.kind = "t0" -> ph[p.who] = "start" /\ ~ InFlight(p.who)
      [] p.kind = "chunk" -> ph[p.who] = "chunking" /\ ~ InFlight(p.who)
      [] p.kind = "finish" -> ph[p.who] = "finishing" /\ ~ InFlight(p.who)

BeginTxn(t, p) ==
    /\ role[t] = NoRole
    /\ CanBegin(p)
    /\ FDB!Begin(t)
    /\ role' = [role EXCEPT ![t] = p]
    /\ Go(t, StartPc(p.kind))
    /\ UNCHANGED <<failed, ph, rng, cur>>

RetryTxn(t) ==
    /\ role[t] # NoRole
    /\ t \notin failed
    /\ FDB!Retry(t)
    /\ Go(t, StartPc(role[t].kind))
    /\ rng' = [rng EXCEPT ![t] = NoRng]
    /\ cur' = [cur EXCEPT ![t] = 0]
    /\ UNCHANGED <<role, failed, ph>>

\* An exception ends the transaction and, for an indexer, the build.
FailTxn(t) ==
    /\ FDB!Abort(t)
    /\ failed' = failed \cup {t}
    /\ Go(t, "failed")
    /\ ph' = IF role[t].kind \notin IndexerKinds THEN ph ELSE [ph EXCEPT ![role[t].who] = "failed"]
    /\ UNCHANGED <<role, rng, cur>>

\* What an indexer does after one of its transactions commits.
NextPhase(t) ==
    CASE role[t].kind = "t0" -> "chunking"
      [] role[t].kind = "chunk" -> IF rng[t].lo = 0 THEN "finishing" ELSE "chunking"
      [] role[t].kind = "finish" -> "done"

CommitStep(t) ==
    /\ FDB!Commit(t)
    /\ pc' = [pc EXCEPT ![t] = IF txn'[t].status = "committed" THEN "done" ELSE pc[t]]
    /\ ph' = IF txn'[t].status = "committed" /\ role[t].kind \in IndexerKinds
             THEN [ph EXCEPT ![role[t].who] = NextPhase(t)]
             ELSE ph
    /\ UNCHANGED <<role, failed, rng, cur>>

\* Other indexers' heartbeats the transaction read; each may be live or expired.
OthersBeat(t) == \E j \in Indexers \ {role[t].who} : Seen(t, HKey(j)) # FDB!Absent

UnbuiltRecs(t) == {r \in Recs : Seen(t, BKey(r)) = Unbuilt}

-----------------------------------------------------------------------------
\* User writes: save the record, and maintain the index entry unless disabled.
\* The index is idempotent, so a write-only index is maintained directly with
\* no range set check (StandardIndexMaintainer.updateWhileWriteOnly).

Maintain(t) ==
    \/ Seen(t, StateKey) = Readable
    \/ Seen(t, StateKey) = "WriteOnly" /\ WriterMaintainsWriteOnly

WriterStep(t) ==
    LET r == role[t].who
    IN  \/ /\ pc[t] = "w_state"
           /\ FDB!Read(t, StateKey)
           /\ Go(t, "w_load")
           /\ UNCHANGED <<role, failed, ph, rng, cur>>
        \/ /\ pc[t] = "w_load"
           /\ FDB!Read(t, RKey(r))
           /\ Go(t, "w_writeR")
           /\ UNCHANGED <<role, failed, ph, rng, cur>>
        \/ /\ pc[t] = "w_writeR"
           /\ FDB!Write(t, RKey(r), t)
           /\ Go(t, IF Maintain(t) THEN "w_writeE" ELSE "commit")
           /\ UNCHANGED <<role, failed, ph, rng, cur>>
        \/ /\ pc[t] = "w_writeE"
           /\ FDB!Write(t, EKey(r), t)
           /\ Go(t, "commit")
           /\ UNCHANGED <<role, failed, ph, rng, cur>>

-----------------------------------------------------------------------------
\* The first transaction of a build (IndexingBase.handleStateAndDoBuildIndexAsync).
\* A readable index is rebuilt: the state goes write-only and all index data,
\* the range set and every heartbeat are cleared. A write-only index is
\* continued: the heartbeats are checked.

T0Step(t) ==
    LET i == role[t].who
        prev == Seen(t, StateKey)
    IN  \/ /\ pc[t] = "t_state"
           /\ FDB!Read(t, StateKey)
           /\ Go(t, "t_hb")
           /\ UNCHANGED <<role, failed, ph, rng, cur>>
        \/ /\ pc[t] = "t_hb"
           /\ FDB!RangeRead(t, HKey(1), HKey(NumIndexers))
           /\ Go(t, "t_decide")
           /\ UNCHANGED <<role, failed, ph, rng, cur>>
        \/ pc[t] = "t_decide" /\ prev = Readable /\ Idle(t, "t_setState")
        \/ pc[t] = "t_decide" /\ prev = "WriteOnly" /\ ~ OthersBeat(t) /\ Idle(t, "t_hbwrite")
        \/ pc[t] = "t_decide" /\ prev = "WriteOnly" /\ OthersBeat(t)
           /\ (Idle(t, "t_hbwrite") \/ FailTxn(t))
        \/ /\ pc[t] = "t_setState"
           /\ FDB!Write(t, StateKey, "WriteOnly")
           /\ Go(t, "t_clearE")
           /\ UNCHANGED <<role, failed, ph, rng, cur>>
        \/ /\ pc[t] = "t_clearE"
           /\ FDB!ClearRange(t, EKey(1), EKey(NumRecs))
           /\ Go(t, "t_clearB")
           /\ UNCHANGED <<role, failed, ph, rng, cur>>
        \/ /\ pc[t] = "t_clearB"
           /\ FDB!ClearRange(t, BKey(1), BKey(NumRecs))
           /\ Go(t, "t_clearH")
           /\ UNCHANGED <<role, failed, ph, rng, cur>>
        \/ /\ pc[t] = "t_clearH"
           /\ FDB!ClearRange(t, HKey(1), HKey(NumIndexers))
           /\ Go(t, "t_hbwrite")
           /\ UNCHANGED <<role, failed, ph, rng, cur>>
        \/ /\ pc[t] = "t_hbwrite"
           /\ FDB!Write(t, HKey(i), "Beat")
           /\ Go(t, "commit")
           /\ UNCHANGED <<role, failed, ph, rng, cur>>

-----------------------------------------------------------------------------
\* A build chunk (IndexingMultiTargetByRecords.buildRangeOnly): read the state,
\* the whole range set and the heartbeats, scan the first missing records,
\* write their index entries and range set keys, and write the heartbeat.

ChunkStep(t) ==
    LET i == role[t].who
        un == UnbuiltRecs(t)
        lo == CHOOSE r \in un : \A s \in un : r <= s
    IN  \/ /\ pc[t] = "c_state"
           /\ FDB!Read(t, StateKey)
           /\ Go(t, "c_missing")
           /\ UNCHANGED <<role, failed, ph, rng, cur>>
        \/ /\ pc[t] = "c_missing"
           /\ FDB!RangeRead(t, BKey(1), BKey(NumRecs))
           /\ Go(t, "c_hb")
           /\ UNCHANGED <<role, failed, ph, rng, cur>>
        \/ /\ pc[t] = "c_hb"
           /\ FDB!RangeRead(t, HKey(1), HKey(NumIndexers))
           /\ Go(t, "c_decide")
           /\ UNCHANGED <<role, failed, ph, rng, cur>>
        \* The index is no longer write-only: the build cannot go on.
        \/ pc[t] = "c_decide" /\ Seen(t, StateKey) # "WriteOnly" /\ FailTxn(t)
        \* Another indexer's heartbeat is live: SynchronizedSessionLockedException.
        \/ pc[t] = "c_decide" /\ Seen(t, StateKey) = "WriteOnly" /\ OthersBeat(t) /\ FailTxn(t)
        \* Nothing is missing: the scan is over.
        \/ /\ pc[t] = "c_decide" /\ Seen(t, StateKey) = "WriteOnly" /\ un = {}
           /\ Go(t, "c_hbwrite")
           /\ UNCHANGED <<fdbVars, role, failed, ph, rng, cur>>
        \* Scan a run of missing records from the first one, as far as the limit allows.
        \/ /\ pc[t] = "c_decide" /\ Seen(t, StateKey) = "WriteOnly" /\ un # {}
           /\ \E hi \in lo .. NumRecs :
                /\ \A r \in lo .. hi : r \in un
                /\ rng' = [rng EXCEPT ![t] = [lo |-> lo, hi |-> hi]]
                /\ cur' = [cur EXCEPT ![t] = lo]
           /\ Go(t, "c_scan")
           /\ UNCHANGED <<fdbVars, role, failed, ph>>
        \/ /\ pc[t] = "c_scan"
           /\ IF ChunkRecordConflict
              THEN FDB!RangeRead(t, RKey(rng[t].lo), RKey(rng[t].hi))
              ELSE FDB!SnapshotRangeRead(t, RKey(rng[t].lo), RKey(rng[t].hi))
           /\ Go(t, "c_entry")
           /\ UNCHANGED <<role, failed, ph, rng, cur>>
        \/ /\ pc[t] = "c_entry"
           /\ IF Seen(t, RKey(cur[t])) = FDB!Absent
              THEN FDB!Clear(t, EKey(cur[t]))
              ELSE FDB!Write(t, EKey(cur[t]), Seen(t, RKey(cur[t])))
           /\ Go(t, "c_built")
           /\ UNCHANGED <<role, failed, ph, rng, cur>>
        \/ /\ pc[t] = "c_built"
           /\ FDB!Write(t, BKey(cur[t]), "Built")
           /\ IF cur[t] < rng[t].hi
              THEN /\ Go(t, "c_entry")
                   /\ cur' = [cur EXCEPT ![t] = cur[t] + 1]
              ELSE /\ Go(t, "c_hbwrite")
                   /\ UNCHANGED cur
           /\ UNCHANGED <<role, failed, ph, rng>>
        \/ /\ pc[t] = "c_hbwrite"
           /\ FDB!Write(t, HKey(i), "Beat")
           /\ Go(t, "commit")
           /\ UNCHANGED <<role, failed, ph, rng, cur>>

-----------------------------------------------------------------------------
\* Marking the index readable (markIndexReadable): the range set must be
\* complete, then the state, the range set and the heartbeats are cleared.

FinishStep(t) ==
    LET s == Seen(t, StateKey)
    IN  \/ /\ pc[t] = "f_state"
           /\ FDB!Read(t, StateKey)
           /\ Go(t, IF FinishChecksRangeSet THEN "f_missing" ELSE "f_decide")
           /\ UNCHANGED <<role, failed, ph, rng, cur>>
        \/ /\ pc[t] = "f_missing"
           /\ FDB!RangeRead(t, BKey(1), BKey(NumRecs))
           /\ Go(t, "f_decide")
           /\ UNCHANGED <<role, failed, ph, rng, cur>>
        \* Already readable: nothing to change.
        \/ pc[t] = "f_decide" /\ s = Readable /\ Idle(t, "commit")
        \* IndexNotBuiltException.
        \/ pc[t] = "f_decide" /\ s = "WriteOnly" /\ FinishChecksRangeSet /\ UnbuiltRecs(t) # {}
           /\ FailTxn(t)
        \/ pc[t] = "f_decide" /\ s = "WriteOnly" /\ (~ FinishChecksRangeSet \/ UnbuiltRecs(t) = {})
           /\ Idle(t, "f_clearS")
        \/ /\ pc[t] = "f_clearS"
           /\ FDB!Clear(t, StateKey)
           /\ Go(t, "f_clearB")
           /\ UNCHANGED <<role, failed, ph, rng, cur>>
        \/ /\ pc[t] = "f_clearB"
           /\ FDB!ClearRange(t, BKey(1), BKey(NumRecs))
           /\ Go(t, "f_clearH")
           /\ UNCHANGED <<role, failed, ph, rng, cur>>
        \/ /\ pc[t] = "f_clearH"
           /\ FDB!ClearRange(t, HKey(1), HKey(NumIndexers))
           /\ Go(t, "commit")
           /\ UNCHANGED <<role, failed, ph, rng, cur>>

Next ==
    \E t \in Txns :
        \/ \E p \in Progs : BeginTxn(t, p)
        \/ /\ txn[t].status = "active"
           /\ role[t] # NoRole
           /\ \/ role[t].kind = "writer" /\ WriterStep(t)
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

\* Every range the range set marks built holds the current record's entry,
\* in every committed version.
BuiltImpliesIndexed ==
    \A v \in 1 .. Len(store) :
        store[v][StateKey] = "WriteOnly" =>
            \A r \in Recs :
                store[v][BKey(r)] = "Built" => store[v][EKey(r)] = store[v][RKey(r)]

\* The headline property: a readable index holds an entry for every record.
ReadableImpliesIndexed ==
    \A v \in 1 .. Len(store) :
        store[v][StateKey] = Readable =>
            \A r \in Recs : store[v][EKey(r)] = store[v][RKey(r)]

\* The range set exists only while the index is being built.
BuiltOnlyWhileBuilding ==
    \A v \in 1 .. Len(store) :
        store[v][StateKey] # "WriteOnly" => \A r \in Recs : store[v][BKey(r)] = Unbuilt

-----------------------------------------------------------------------------
\* Reachability witnesses: each is expected to FAIL.

CommittedOf(kind) == {i \in 1 .. Len(history) : role[history[i].txn].kind = kind}

NeverReadable ==
    ~ \E v, w \in 1 .. Len(store) :
        /\ v < w
        /\ store[v][StateKey] = "WriteOnly"
        /\ store[w][StateKey] = Readable

OnlyOneIndexerProgressed ==
    \A i, j \in CommittedOf("chunk") : role[history[i].txn].who = role[history[j].txn].who

NoIndexerLockedOut == \A i \in Indexers : ph[i] # "failed"

NoChunkConflictAbort ==
    \A t \in Txns : ~ (role[t].kind = "chunk" /\ txn[t].status = "aborted" /\ t \notin failed)

NoWriterConflictAbort ==
    \A t \in Txns : ~ (role[t].kind = "writer" /\ txn[t].status = "aborted" /\ t \notin failed)

=============================================================================
