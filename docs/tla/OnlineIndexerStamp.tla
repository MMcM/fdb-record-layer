------------------------ MODULE OnlineIndexerStamp ------------------------
(* The indexing type stamp and the mismatch policies of the online indexer, over the FDBTransaction model: a build may continue the ranges of an earlier build only with a compatible method. *)

EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANTS
    Txns,                  \* transaction slots; each runs one program, retrying on conflict
    NumRecs,               \* records; the range set has one key for each
    Meth1, Meth2,          \* the method each indexer asks for: "R" by records, "M" mutual, "I" by index
    InitialState,          \* "readable", "legacy" (write-only, no stamp), "partlyR", "partlyM" or "partlyI"
    Mismatch,              \* the policy ifMismatchPrevious: "continue", "rebuild" or "error"
    AllowConversion,       \* whether the policy allows converting by-records and mutual (TakeoverTypes)
    AllowUnblock,          \* whether the policy allows a build to start over a blocked stamp
    StampReadConflict,     \* whether a chunk reads the stamp with a read conflict
    ChunkValidates,        \* whether a chunk checks the stamp at all
    SetupChecksStamp,      \* whether the first transaction checks the saved stamp
    LegacyCheckScanned,    \* whether a missing stamp on a write-only index is accepted only if no range is built
    ForceChecksScanned,    \* whether the fallback overwrite is allowed only if no range is built
    SourceUnusable,        \* whether a by-index chunk may find its source index unusable
    MaxAborts              \* TLC bound on aborts

ASSUME
    /\ NumRecs \in 1 .. 2
    /\ {Meth1, Meth2} \subseteq {"R", "M", "I"}
    /\ InitialState \in {"readable", "legacy", "partlyR", "partlyM", "partlyI"}
    /\ Mismatch \in {"continue", "rebuild", "error"}
    /\ {AllowConversion, AllowUnblock, StampReadConflict, ChunkValidates, SetupChecksStamp,
        LegacyCheckScanned, ForceChecksScanned, SourceUnusable} \subseteq BOOLEAN

VARIABLES store, history, txn, aborts, observed,  \* FDBTransaction state
          role,    \* role[t]: the program t runs: its kind, its indexer and its method
          pc,      \* pc[t]: the next step of t's program
          failed,  \* transactions that ended with an exception
          ix,      \* ix[i]: indexer i: phase, method, and what the catcher already tried
          aux      \* aux[t]: values a program computed: the chunk record, and whether it hit a
                   \* mismatch or an unusable source index

vars == <<store, history, txn, aborts, observed, role, pc, failed, ix, aux>>
fdbVars == <<store, history, txn, aborts, observed>>

Recs == 1 .. NumRecs
Indexers == 1 .. 2
Meth(i) == IF i = 1 THEN Meth1 ELSE Meth2

\* The index state key: absent is READABLE. Every key is a tuple of two strings.
SKey == <<"S", "0">>                \* index state; "WO" is write-only
KKey == <<"K", "0">>                \* the indexing type stamp: a method, with "!" when blocked
BKey(r) == <<"B", ToString(r)>>     \* the range set: record r is built, by a method

KeyOrder == <<SKey, KKey>> \o [r \in Recs |-> BKey(r)]

AllKeys == {KeyOrder[j] : j \in DOMAIN KeyOrder}

FDB == INSTANCE FDBTransaction
    WITH Keys <- AllKeys,
         Values <- {"WO", "BR", "BI", "R", "M", "I", "R!", "M!", "I!"},
         KeyOrder <- KeyOrder

Absent == FDB!Absent
Unbuilt == Absent

Blocked(s) == s \in {"R!", "M!", "I!"}
Base(s) == IF Blocked(s) THEN SubSeq(s, 1, 1) ELSE s

\* A by-records and a mutual build index primary key ranges. A by-index build
\* indexes ranges of the source index. The two kinds of ranges do not mix.
Tag(m) == IF m = "I" THEN "BI" ELSE "BR"

\* The conversions that need the policy: by records and mutual are
\* interchangeable. Nothing converts to or from a by-index build.
Conv(old, new) == \/ old = "M" /\ new = "R"
                  \/ old = "R" /\ new = "M"

Progs ==
    {[kind |-> k, who |-> i, m |-> m] : k \in {"t0", "chunk", "finish"}, i \in Indexers,
                                         m \in {"R", "M", "I"}}
    \* OnlineIndexer.blockIndexBuilds and unblockIndexBuilds.
    \cup {[kind |-> k, who |-> 0, m |-> "R"] : k \in {"block", "unblock"}}

IndexerKinds == {"t0", "chunk", "finish"}
NoRole == [kind |-> "none", who |-> 0, m |-> "R"]
NoAux == [lo |-> 0, pb |-> FALSE, us |-> FALSE]

Phases == {"start", "chunking", "finishing", "done", "failed"}
PcValues == {"idle", "done", "failed",
             "t_state", "t_stamp", "t_decide", "t_setS", "t_clearB", "t_writeK", "t_chkB", "t_chkdec",
             "c_state", "c_stamp", "c_missing", "c_decide", "c_write",
             "f_state", "f_missing", "f_decide", "f_clearS", "f_clearB", "f_clearK",
             "b_stamp", "b_decide", "b_write", "u_stamp", "u_decide", "u_write",
             "commit"}

InitIx(i) == [ph |-> "start", meth |-> Meth(i), force |-> FALSE, fb |-> FALSE, src |-> FALSE,
              rb |-> FALSE]

TypeOK ==
    /\ FDB!TypeOK
    /\ role \in [Txns -> Progs \cup {NoRole}]
    /\ pc \in [Txns -> PcValues]
    /\ failed \subseteq Txns
    /\ \A i \in Indexers : ix[i].ph \in Phases

\* The start. A legacy start is write-only with record 1 built by records and
\* no stamp, as an index built before stamps. A partly built start has a stamp.
Init ==
    /\ store = <<[k \in AllKeys |->
                    IF InitialState = "readable" THEN Absent
                    ELSE IF k = SKey THEN "WO"
                    ELSE IF k = BKey(1) THEN (IF InitialState = "partlyI" THEN "BI" ELSE "BR")
                    ELSE IF k = KKey THEN
                        CASE InitialState = "partlyR" -> "R"
                          [] InitialState = "partlyM" -> "M"
                          [] InitialState = "partlyI" -> "I"
                          [] OTHER -> Absent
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
    /\ ix = [i \in Indexers |-> InitIx(i)]
    /\ aux = [t \in Txns |-> NoAux]

-----------------------------------------------------------------------------
\* Step helpers

Seen(t, k) == observed[t][k].value
Go(t, n) == pc' = [pc EXCEPT ![t] = n]
A(t) == aux[t]

\* An FDB step that leaves everything else alone.
Fdb(t, n) ==
    /\ Go(t, n)
    /\ UNCHANGED <<role, failed, ix, aux>>

\* A step with no FDB operation.
Pure(t, n, a) ==
    /\ Go(t, n)
    /\ aux' = [aux EXCEPT ![t] = a]
    /\ UNCHANGED <<fdbVars, role, failed, ix>>

StartPc(kind) ==
    CASE kind = "t0" -> "t_state"
      [] kind = "chunk" -> "c_state"
      [] kind = "finish" -> "f_state"
      [] kind = "block" -> "b_stamp"
      [] kind = "unblock" -> "u_stamp"

\* An indexer runs one transaction at a time.
InFlight(i) ==
    \E u \in Txns :
        /\ role[u].kind \in IndexerKinds
        /\ role[u].who = i
        /\ pc[u] \notin {"done", "failed"}

\* An indexer transaction uses the method its indexer has now.
CanBegin(p) ==
    CASE p.kind \in {"block", "unblock"} -> TRUE
      [] p.kind = "t0" -> ix[p.who].ph = "start" /\ ~ InFlight(p.who) /\ p.m = ix[p.who].meth
      [] p.kind = "chunk" -> ix[p.who].ph = "chunking" /\ ~ InFlight(p.who) /\ p.m = ix[p.who].meth
      [] p.kind = "finish" -> ix[p.who].ph = "finishing" /\ ~ InFlight(p.who) /\ p.m = ix[p.who].meth

BeginTxn(t, p) ==
    /\ role[t] = NoRole
    /\ CanBegin(p)
    /\ FDB!Begin(t)
    /\ role' = [role EXCEPT ![t] = p]
    /\ Go(t, StartPc(p.kind))
    /\ UNCHANGED <<failed, ix, aux>>

RetryTxn(t) ==
    /\ role[t] # NoRole
    /\ t \notin failed
    /\ FDB!Retry(t)
    /\ Go(t, StartPc(role[t].kind))
    /\ aux' = [aux EXCEPT ![t] = NoAux]
    /\ UNCHANGED <<role, failed, ix>>

\* An exception that ends the build (the index is readable or not complete).
FailPlain(t) ==
    /\ FDB!Abort(t)
    /\ failed' = failed \cup {t}
    /\ Go(t, "failed")
    /\ ix' = [ix EXCEPT ![role[t].who].ph = "failed"]
    /\ UNCHANGED <<role, aux>>

\* indexingCatcher for a PartlyBuiltException, by ifMismatchPrevious. CONTINUE
\* falls back to a records scan if the saved method is by records, mutual or
\* unknown (a missing stamp counts as by records), and continues with the saved
\* by-index build if the indexer is by records. Both need that no fallback ran
\* yet. Otherwise the exception is thrown. REBUILD has no such guard: the Java
\* bounds it by INDEXING_ATTEMPTS_RECURSION_LIMIT, the model by Txns.
AfterMismatch(i, saved) ==
    LET cur == ix[i]
    IN  CASE Mismatch = "error" -> [cur EXCEPT !.ph = "failed"]
          [] Mismatch = "rebuild" -> [cur EXCEPT !.ph = "start", !.rb = TRUE]
          [] Mismatch = "continue" ->
               IF (saved = Absent \/ Base(saved) \in {"R", "M"}) /\ ~ cur.fb
               THEN [cur EXCEPT !.ph = "start", !.meth = "R", !.force = TRUE, !.fb = TRUE]
               ELSE IF saved # Absent /\ Base(saved) = "I" /\ cur.meth = "R" /\ ~ cur.fb
               THEN [cur EXCEPT !.ph = "start", !.meth = "I", !.src = TRUE]
               ELSE [cur EXCEPT !.ph = "failed"]

Caught(t, saved) ==
    /\ FDB!Abort(t)
    /\ failed' = failed \cup {t}
    /\ Go(t, "failed")
    /\ ix' = [ix EXCEPT ![role[t].who] = AfterMismatch(role[t].who, saved)]
    /\ aux' = [aux EXCEPT ![t].pb = TRUE]
    /\ UNCHANGED <<role>>

\* indexingCatcher for an UnusableSourceIndexException of a by-index build. If
\* the catcher had switched to the saved stamp's source index, it rebuilds by
\* the requested method. Otherwise it falls back to a records scan, once.
AfterUnusable(i) ==
    LET cur == ix[i]
    IN  IF cur.src
        THEN [cur EXCEPT !.ph = "start", !.meth = Meth(i), !.src = FALSE, !.rb = TRUE]
        ELSE IF ~ cur.fb
        THEN [cur EXCEPT !.ph = "start", !.meth = "R", !.force = TRUE, !.fb = TRUE]
        ELSE [cur EXCEPT !.ph = "failed"]

Unusable(t) ==
    /\ FDB!Abort(t)
    /\ failed' = failed \cup {t}
    /\ Go(t, "failed")
    /\ ix' = [ix EXCEPT ![role[t].who] = AfterUnusable(role[t].who)]
    /\ aux' = [aux EXCEPT ![t].us = TRUE]
    /\ UNCHANGED <<role>>

NextPhase(t) ==
    CASE role[t].kind = "t0" -> "chunking"
      [] role[t].kind = "chunk" -> IF aux[t].lo = 0 THEN "finishing" ELSE "chunking"
      [] role[t].kind = "finish" -> "done"

CommitStep(t) ==
    /\ FDB!Commit(t)
    /\ pc' = [pc EXCEPT ![t] = IF txn'[t].status = "committed" THEN "done" ELSE pc[t]]
    /\ ix' = IF txn'[t].status = "committed" /\ role[t].kind \in IndexerKinds
             THEN [ix EXCEPT ![role[t].who].ph = NextPhase(t)]
             ELSE ix
    /\ UNCHANGED <<role, failed, aux>>

UnbuiltRecs(t) == {r \in Recs : Seen(t, BKey(r)) = Unbuilt}

-----------------------------------------------------------------------------
\* The first transaction of a build (handleStateAndDoBuildIndexAsync and
\* setIndexingTypeOrThrow). A readable index, or a write-only index that the
\* policy rebuilds, is cleared and gets the new stamp. A write-only index that
\* is continued keeps its ranges, and the saved stamp decides, in this order:
\* equal; blocked; equal but for the block; an allowed conversion; the fallback
\* overwrite, only if no range is built; otherwise a PartlyBuiltException. A
\* missing stamp counts as by records: another method may take it only if no
\* range is built.

T0Step(t) ==
    LET i == role[t].who
        m == role[t].m
        s == Seen(t, SKey)
        saved == Seen(t, KKey)
        cur == ix[i]
    IN  \/ /\ pc[t] = "t_state" /\ FDB!Read(t, SKey) /\ Fdb(t, "t_stamp")
        \/ /\ pc[t] = "t_stamp" /\ FDB!Read(t, KKey) /\ Fdb(t, "t_decide")
        \/ pc[t] = "t_decide" /\ (s = Absent \/ cur.rb) /\ Pure(t, "t_setS", A(t))
        \/ pc[t] = "t_decide" /\ s = "WO" /\ ~ cur.rb /\ ~ SetupChecksStamp /\ Pure(t, "t_writeK", A(t))
        \/ pc[t] = "t_decide" /\ s = "WO" /\ ~ cur.rb /\ SetupChecksStamp /\
           \/ saved = m /\ Pure(t, "commit", A(t))
           \/ saved = Absent /\ saved # m /\ (m = "R" \/ ~ LegacyCheckScanned)
              /\ Pure(t, "t_writeK", A(t))
           \/ saved = Absent /\ m # "R" /\ LegacyCheckScanned /\ Pure(t, "t_chkB", A(t))
           \/ saved # Absent /\ saved # m /\ Blocked(saved) /\ ~ AllowUnblock /\ Caught(t, saved)
           \/ saved # Absent /\ saved # m /\ ~ (Blocked(saved) /\ ~ AllowUnblock)
              /\ Base(saved) = m /\ Pure(t, "t_writeK", A(t))
           \/ saved # Absent /\ saved # m /\ ~ (Blocked(saved) /\ ~ AllowUnblock)
              /\ Base(saved) # m /\ AllowConversion /\ Conv(Base(saved), m)
              /\ Pure(t, "t_writeK", A(t))
           \/ saved # Absent /\ saved # m /\ ~ (Blocked(saved) /\ ~ AllowUnblock)
              /\ Base(saved) # m /\ ~ (AllowConversion /\ Conv(Base(saved), m))
              /\ cur.force /\ ~ ForceChecksScanned /\ Pure(t, "t_writeK", A(t))
           \/ saved # Absent /\ saved # m /\ ~ (Blocked(saved) /\ ~ AllowUnblock)
              /\ Base(saved) # m /\ ~ (AllowConversion /\ Conv(Base(saved), m))
              /\ cur.force /\ ForceChecksScanned /\ Pure(t, "t_chkB", A(t))
           \/ saved # Absent /\ saved # m /\ ~ (Blocked(saved) /\ ~ AllowUnblock)
              /\ Base(saved) # m /\ ~ (AllowConversion /\ Conv(Base(saved), m))
              /\ ~ cur.force /\ Caught(t, saved)
        \/ /\ pc[t] = "t_setS" /\ FDB!Write(t, SKey, "WO") /\ Fdb(t, "t_clearB")
        \/ /\ pc[t] = "t_clearB"
           /\ FDB!ClearRange(t, BKey(1), BKey(NumRecs)) /\ Fdb(t, "t_writeK")
        \/ /\ pc[t] = "t_writeK" /\ FDB!Write(t, KKey, m) /\ Fdb(t, "commit")
        \* isWriteOnlyButNoRecordScanned: the first missing range is the whole key space.
        \/ /\ pc[t] = "t_chkB"
           /\ FDB!RangeRead(t, BKey(1), BKey(NumRecs)) /\ Fdb(t, "t_chkdec")
        \/ pc[t] = "t_chkdec" /\ UnbuiltRecs(t) = Recs /\ Pure(t, "t_writeK", A(t))
        \/ pc[t] = "t_chkdec" /\ UnbuiltRecs(t) # Recs /\ Caught(t, saved)

-----------------------------------------------------------------------------
\* A chunk (validateTypeStamp, then one record of the range set). The stamp is
\* read with a conflict. Only the method is compared. A missing stamp passes
\* only for a by-records chunk. A blocked stamp fails. With SourceUnusable, a
\* by-index chunk may instead throw UnusableSourceIndexException.

ChunkStep(t) ==
    LET m == role[t].m
        s == Seen(t, SKey)
        saved == Seen(t, KKey)
        un == UnbuiltRecs(t)
        lo == CHOOSE r \in un : \A x \in un : r <= x
        invalid == \/ saved = Absent /\ m # "R"
                   \/ saved # Absent /\ Base(saved) # m
                   \/ Blocked(saved)
    IN  \/ /\ pc[t] = "c_state" /\ FDB!Read(t, SKey) /\ Fdb(t, "c_stamp")
        \* validateSourceOrThrowEx: the source index is not usable, a check of
        \* the metadata and of the source index state.
        \/ pc[t] = "c_state" /\ m = "I" /\ SourceUnusable /\ Unusable(t)
        \/ /\ pc[t] = "c_stamp"
           /\ IF StampReadConflict THEN FDB!Read(t, KKey) ELSE FDB!SnapshotRead(t, KKey)
           /\ Fdb(t, "c_missing")
        \/ /\ pc[t] = "c_missing"
           /\ FDB!RangeRead(t, BKey(1), BKey(NumRecs)) /\ Fdb(t, "c_decide")
        \/ pc[t] = "c_decide" /\ s = Absent /\ FailPlain(t)
        \/ pc[t] = "c_decide" /\ s = "WO" /\ ChunkValidates /\ invalid /\ Caught(t, saved)
        \/ pc[t] = "c_decide" /\ s = "WO" /\ ~ (ChunkValidates /\ invalid) /\ un = {}
           /\ Pure(t, "commit", A(t))
        \/ pc[t] = "c_decide" /\ s = "WO" /\ ~ (ChunkValidates /\ invalid) /\ un # {}
           /\ Pure(t, "c_write", [A(t) EXCEPT !.lo = lo])
        \/ /\ pc[t] = "c_write"
           /\ FDB!Write(t, BKey(A(t).lo), Tag(m)) /\ Fdb(t, "commit")

-----------------------------------------------------------------------------
\* Marking readable: the range set must be complete; then the state, the range
\* set and the stamp are cleared. The stamp is not checked.

FinishStep(t) ==
    LET s == Seen(t, SKey)
    IN  \/ /\ pc[t] = "f_state" /\ FDB!Read(t, SKey) /\ Fdb(t, "f_missing")
        \/ /\ pc[t] = "f_missing"
           /\ FDB!RangeRead(t, BKey(1), BKey(NumRecs)) /\ Fdb(t, "f_decide")
        \/ pc[t] = "f_decide" /\ s = Absent /\ Pure(t, "commit", A(t))
        \/ pc[t] = "f_decide" /\ s = "WO" /\ UnbuiltRecs(t) # {} /\ FailPlain(t)
        \/ pc[t] = "f_decide" /\ s = "WO" /\ UnbuiltRecs(t) = {} /\ Pure(t, "f_clearS", A(t))
        \/ /\ pc[t] = "f_clearS" /\ FDB!Clear(t, SKey) /\ Fdb(t, "f_clearB")
        \/ /\ pc[t] = "f_clearB"
           /\ FDB!ClearRange(t, BKey(1), BKey(NumRecs)) /\ Fdb(t, "f_clearK")
        \/ /\ pc[t] = "f_clearK" /\ FDB!Clear(t, KKey) /\ Fdb(t, "commit")

\* blockIndexBuilds and unblockIndexBuilds change only a stamp that exists.
BlockStep(t) ==
    LET saved == Seen(t, KKey)
    IN  \/ /\ pc[t] = "b_stamp" /\ FDB!Read(t, KKey) /\ Fdb(t, "b_decide")
        \/ pc[t] = "b_decide" /\ saved = Absent /\ Pure(t, "commit", A(t))
        \/ pc[t] = "b_decide" /\ saved # Absent /\ Pure(t, "b_write", A(t))
        \/ /\ pc[t] = "b_write" /\ FDB!Write(t, KKey, Base(saved) \o "!") /\ Fdb(t, "commit")

UnblockStep(t) ==
    LET saved == Seen(t, KKey)
    IN  \/ /\ pc[t] = "u_stamp" /\ FDB!Read(t, KKey) /\ Fdb(t, "u_decide")
        \/ pc[t] = "u_decide" /\ ~ Blocked(saved) /\ Pure(t, "commit", A(t))
        \/ pc[t] = "u_decide" /\ Blocked(saved) /\ Pure(t, "u_write", A(t))
        \/ /\ pc[t] = "u_write" /\ FDB!Write(t, KKey, Base(saved)) /\ Fdb(t, "commit")

Next ==
    \E t \in Txns :
        \/ \E p \in Progs : BeginTxn(t, p)
        \/ /\ txn[t].status = "active"
           /\ role[t] # NoRole
           /\ \/ role[t].kind = "t0" /\ T0Step(t)
              \/ role[t].kind = "chunk" /\ ChunkStep(t)
              \/ role[t].kind = "finish" /\ FinishStep(t)
              \/ role[t].kind = "block" /\ BlockStep(t)
              \/ role[t].kind = "unblock" /\ UnblockStep(t)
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

\* The range set never holds ranges of two kinds.
NoMixedRanges ==
    \A v \in 1 .. Len(store) :
        ~ (/\ \E r \in Recs : store[v][BKey(r)] = "BR"
           /\ \E r \in Recs : store[v][BKey(r)] = "BI")

\* A stamp always names the kind of the ranges that exist.
StampMatchesRanges ==
    \A v \in 1 .. Len(store) :
        store[v][KKey] # Absent =>
            \A r \in Recs : store[v][BKey(r)] \in {Unbuilt, Tag(Base(store[v][KKey]))}

\* A chunk that commits a range ran under the stamp of its own method, and
\* the stamp was not blocked. store[i] is the version before history[i].
ChunkMatchesStamp ==
    \A i \in 1 .. Len(history) :
        role[history[i].txn].kind = "chunk" =>
            LET k == store[i][KKey]
            IN  /\ k = Absent => role[history[i].txn].m = "R"
                /\ k # Absent => (Base(k) = role[history[i].txn].m /\ ~ Blocked(k))

\* The range set and the stamp exist only while the index is being built.
BuildDataOnlyWhileBuilding ==
    \A v \in 1 .. Len(store) :
        store[v][SKey] = Absent =>
            /\ store[v][KKey] = Absent
            /\ \A r \in Recs : store[v][BKey(r)] = Unbuilt

-----------------------------------------------------------------------------
\* Reachability witnesses: each is expected to FAIL.

NoPartlyBuilt == \A t \in Txns : ~ (t \in failed /\ aux[t].pb)

NoFallback == \A i \in Indexers : ~ ix[i].fb

NoSourceRelaunch == \A i \in Indexers : ~ ix[i].src

NoRebuildRelaunch == \A i \in Indexers : ~ ix[i].rb

\* A source index was unusable, and the catcher fell back to a records scan
\* (or, for NoUnusableRebuild, rebuilt by the requested method).
NoUnusableFallback ==
    \A t \in Txns : ~ (aux[t].us /\ ix[role[t].who].fb)

NoUnusableRebuild ==
    \A t \in Txns : ~ (aux[t].us /\ ix[role[t].who].rb)

NeverFinished ==
    ~ \E v, w \in 1 .. Len(store) :
        v < w /\ store[v][SKey] = "WO" /\ store[w][SKey] = Absent

NoBlockedStamp == \A v \in 1 .. Len(store) : ~ Blocked(store[v][KKey])

\* A first transaction changed the method of a stamp that existed.
NoConversion ==
    \A i \in 1 .. Len(history) :
        ~ (/\ role[history[i].txn].kind = "t0"
           /\ KKey \in DOMAIN history[i].writes
           /\ store[i][KKey] # Absent
           /\ history[i].writes[KKey] # Absent
           /\ Base(store[i][KKey]) # Base(history[i].writes[KKey]))

NoChunkConflictAbort ==
    \A t \in Txns : ~ (role[t].kind = "chunk" /\ txn[t].status = "aborted" /\ t \notin failed)

=============================================================================
