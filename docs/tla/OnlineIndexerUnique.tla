---------------------------- MODULE OnlineIndexerUnique ----------------------------
(* Online build of a unique index and the READABLE_UNIQUE_PENDING state (StandardIndexMaintainer.checkUniqueness, markIndexReadableOrUniquePending, IndexStateCommitCheck) over the FDBTransaction model: duplicates are recorded as violations while the index builds. *)

EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Txns,                   \* transaction slots; each runs one program, retrying on conflict
    InitialState,           \* "disabled", "writeonly" or "readable"
    SeedMode,               \* "none", "dup" (records 1 and 2 share a value) or "distinct"
    ScriptName,             \* "none", or the name of a fixed serial scenario for witnesses
    AllowPending,           \* whether marking readable may go to READABLE_UNIQUE_PENDING
    ChunkChecksUniqueness,  \* whether a chunk records violations
    UserScanConflict,       \* whether a user write reads the entries of a value with a read conflict
    FinishScansViolations,  \* whether marking readable looks for violations
    AutoReadable,           \* whether resolving the last violation makes the index readable
    ClearOrphanViolation,   \* whether removing a violation clears the last orphan one
    MaxAborts               \* TLC bound on aborts

ASSUME
    /\ InitialState \in {"disabled", "writeonly", "readable"}
    /\ SeedMode \in {"none", "dup", "distinct"}
    /\ ScriptName \in {"none", "dup"}
    /\ {AllowPending, ChunkChecksUniqueness, UserScanConflict, FinishScansViolations,
        AutoReadable, ClearOrphanViolation} \subseteq BOOLEAN
    /\ ~ (InitialState = "readable" /\ SeedMode = "dup")

VARIABLES store, history, txn, aborts, observed,  \* FDBTransaction state
          role,    \* role[t]: the program t runs
          pc,      \* pc[t]: the next step of t's program
          failed,  \* transactions that ended with an exception
          ph,      \* the indexer's phase
          aux      \* aux[t]: values a program computed

vars == <<store, history, txn, aborts, observed, role, pc, failed, ph, aux>>
fdbVars == <<store, history, txn, aborts, observed>>

\* Two records and two index values, so a duplicate needs both records on one value.
Recs == {1, 2}
Vals == {1, 2}

\* Every key is a tuple of three strings, because TLC cannot order integers
\* against the strings Absent and Unwritten.
StateKey == <<"S", "0", "0">>
HKey == <<"H", "0", "0">>                 \* the indexer heartbeat
BKey(r) == <<"B", ToString(r), "0">>      \* the range set: record r is built
RKey(r) == <<"R", ToString(r), "0">>      \* record r; holds its index value
EKey(v, r) == <<"E", ToString(v), ToString(r)>>   \* the index entry for value v and record r
VKey(v, r) == <<"V", ToString(v), ToString(r)>>   \* the uniqueness violation of record r on value v

KeyOrder ==
    <<StateKey, HKey, BKey(1), BKey(2), RKey(1), RKey(2),
      EKey(1, 1), EKey(1, 2), EKey(2, 1), EKey(2, 2),
      VKey(1, 1), VKey(1, 2), VKey(2, 1), VKey(2, 2)>>

AllKeys == {KeyOrder[j] : j \in DOMAIN KeyOrder}

Num(s) == CHOOSE d \in Vals : ToString(d) = s
Other(r) == 3 - r

FDB == INSTANCE FDBTransaction
    WITH Keys <- AllKeys,
         Values <- {"In", "Built", "Beat", "WriteOnly", "Pending", "Disabled", "1", "2"},
         KeyOrder <- KeyOrder

Absent == FDB!Absent
Readable == Absent
Unbuilt == Absent

Progs ==
    {[kind |-> "save", who |-> r, val |-> v] : r \in Recs, v \in Vals}
    \cup {[kind |-> "delete", who |-> r, val |-> 0] : r \in Recs}
    \cup {[kind |-> k, who |-> 1, val |-> 0] : k \in {"t0", "chunk", "finish"}}

NoRole == [kind |-> "none", who |-> 0, val |-> 0]
NoAux == [lo |-> 0, hi |-> 0, cur |-> 0, old |-> 0, new |-> 0, auto |-> FALSE, cnt |-> 0]

\* A serial scenario for witnesses. "dup": the build of an index over two
\* records with one value goes to READABLE_UNIQUE_PENDING; then a delete of one
\* record resolves the violation and the index becomes readable.
DupScript ==
    <<[kind |-> "t0", who |-> 1, val |-> 0],
      [kind |-> "chunk", who |-> 1, val |-> 0],
      [kind |-> "chunk", who |-> 1, val |-> 0],
      [kind |-> "finish", who |-> 1, val |-> 0],
      [kind |-> "delete", who |-> 2, val |-> 0]>>
Script == IF ScriptName = "dup" THEN DupScript ELSE <<>>

Phases == {"start", "chunking", "finishing", "done", "failed"}
PcValues == {"idle", "done", "failed",
             "w_state", "w_load", "w_decide", "w_rm", "w_rmv1", "w_rmv2", "w_rmv3", "w_rmv4",
             "w_add", "w_addd", "w_viol1", "w_viol2", "w_adde", "w_wr",
             "w_auto1", "w_auto2", "w_auto3", "w_auto4", "w_auto5",
             "t_state", "t_hb", "t_decide", "t_setState", "t_clearE", "t_clearV", "t_clearB",
             "t_clearH", "t_hbwrite",
             "c_state", "c_missing", "c_hb", "c_decide", "c_scan", "c_uscan", "c_uviol", "c_uviol2",
             "c_uviol3", "c_entry",
             "c_built", "c_hbwrite",
             "f_state", "f_missing", "f_viol", "f_decide", "f_pend", "f_clearS", "f_clearB", "f_clearH",
             "commit"}

TypeOK ==
    /\ FDB!TypeOK
    /\ role \in [Txns -> Progs \cup {NoRole}]
    /\ pc \in [Txns -> PcValues]
    /\ failed \subseteq Txns
    /\ ph \in Phases

Init ==
    /\ store = <<[k \in AllKeys |->
                    IF k = StateKey THEN
                        (CASE InitialState = "disabled" -> "Disabled"
                           [] InitialState = "writeonly" -> "WriteOnly"
                           [] InitialState = "readable" -> Absent)
                    ELSE IF SeedMode # "none" /\ k = RKey(1) THEN "1"
                    ELSE IF SeedMode = "dup" /\ k = RKey(2) THEN "1"
                    ELSE IF SeedMode = "distinct" /\ k = RKey(2) THEN "2"
                    ELSE IF SeedMode = "distinct" /\ InitialState = "readable" /\ k = EKey(1, 1) THEN "In"
                    ELSE IF SeedMode = "distinct" /\ InitialState = "readable" /\ k = EKey(2, 2) THEN "In"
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
    /\ aux = [t \in Txns |-> NoAux]

-----------------------------------------------------------------------------
\* Step helpers

Seen(t, k) == observed[t][k].value
Go(t, n) == pc' = [pc EXCEPT ![t] = n]
A(t) == aux[t]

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
      [] kind = "finish" -> "f_state"

IndexerKinds == {"t0", "chunk", "finish"}
InFlight == \E u \in Txns : role[u].kind \in IndexerKinds /\ pc[u] \notin {"done", "failed"}

CanBegin(p) ==
    CASE p.kind \in {"save", "delete"} -> TRUE
      [] p.kind = "t0" -> ph = "start" /\ ~ InFlight
      [] p.kind = "chunk" -> ph = "chunking" /\ ~ InFlight
      [] p.kind = "finish" -> ph = "finishing" /\ ~ InFlight

Begun == Cardinality({u \in Txns : role[u] # NoRole})
AllDone == \A u \in Txns : role[u] = NoRole \/ pc[u] = "done"

BeginTxn(t, p) ==
    /\ role[t] = NoRole
    /\ CanBegin(p)
    /\ Script = <<>> \/ (Begun < Len(Script) /\ p = Script[Begun + 1] /\ AllDone)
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

\* An exception ends the transaction: a rejected user write, or the end of the build.
FailTxn(t) ==
    /\ FDB!Abort(t)
    /\ failed' = failed \cup {t}
    /\ Go(t, "failed")
    /\ ph' = IF role[t].kind \in IndexerKinds THEN "failed" ELSE ph
    /\ UNCHANGED <<role, aux>>

NextPhase(t) ==
    CASE role[t].kind = "t0" -> IF aux[t].cnt = 99 THEN "done" ELSE "chunking"
      [] role[t].kind = "chunk" -> IF aux[t].lo = 0 THEN "finishing" ELSE "chunking"
      [] role[t].kind = "finish" -> "done"

CommitStep(t) ==
    /\ FDB!Commit(t)
    /\ pc' = [pc EXCEPT ![t] = IF txn'[t].status = "committed" THEN "done" ELSE pc[t]]
    /\ ph' = IF txn'[t].status = "committed" /\ role[t].kind \in IndexerKinds
             THEN NextPhase(t) ELSE ph
    /\ UNCHANGED <<role, failed, aux>>

UnbuiltRecs(t) == {r \in Recs : Seen(t, BKey(r)) = Unbuilt}

ValOf(t, r) == IF Seen(t, RKey(r)) = Absent THEN 0 ELSE Num(Seen(t, RKey(r)))

\* The other record that already has an entry for value v, if any.
Dup(t, v, r) == Seen(t, EKey(v, Other(r))) # Absent

-----------------------------------------------------------------------------
\* User writes. A readable or write-only (or pending) index is maintained
\* directly, since the index is idempotent: the old entry is removed, with its
\* violation if the index is not readable; the new entry is added after a
\* uniqueness check. A duplicate in a readable or pending index throws; in a
\* write-only index it records a violation for each record.

WriterStep(t) ==
    LET r == role[t].who
        s == Seen(t, StateKey)
        a == A(t)
        old == a.old
        new == a.new
    IN  \/ /\ pc[t] = "w_state"
           /\ FDB!Read(t, StateKey)
           /\ Fdb(t, "w_load")
        \/ /\ pc[t] = "w_load"
           /\ FDB!Read(t, RKey(r))
           /\ Fdb(t, "w_decide")
        \/ pc[t] = "w_decide"
           /\ LET o == ValOf(t, r)
                  n == IF role[t].kind = "delete" THEN 0 ELSE role[t].val
                  base == [A(t) EXCEPT !.old = o, !.new = n, !.auto = FALSE]
              IN  \/ s = "Disabled" /\ Pure(t, "w_wr", base)
                  \/ s # "Disabled" /\ o > 0 /\ Pure(t, "w_rm", base)
                  \/ s # "Disabled" /\ o = 0 /\ n > 0 /\ Pure(t, "w_add", base)
                  \/ s # "Disabled" /\ o = 0 /\ n = 0 /\ Pure(t, "w_wr", base)
        \* Remove the old entry; outside a readable index, its violation too.
        \/ /\ pc[t] = "w_rm"
           /\ FDB!Clear(t, EKey(old, r))
           /\ Fdb(t, IF s = Readable THEN "w_add" ELSE "w_rmv1")
        \/ /\ pc[t] = "w_rmv1"
           /\ FDB!Clear(t, VKey(old, r))
           /\ Fdb(t, "w_rmv2")
        \* Scan the value's remaining violations, serializable, limit 2.
        \/ /\ pc[t] = "w_rmv2"
           /\ FDB!RangeRead(t, VKey(old, 1), VKey(old, 2))
           /\ Fdb(t, "w_rmv3")
        \/ pc[t] = "w_rmv3"
           /\ LET left == {x \in Recs : Seen(t, VKey(old, x)) # Absent}
              IN  \/ /\ Cardinality(left) = 1 /\ ClearOrphanViolation
                     /\ Pure(t, "w_rmv4", [A(t) EXCEPT !.auto = (s = "Pending" /\ AutoReadable)])
                  \/ /\ ~ (Cardinality(left) = 1 /\ ClearOrphanViolation)
                     /\ Pure(t, "w_add", A(t))
        \* One orphan violation is left: clear the whole value.
        \/ /\ pc[t] = "w_rmv4"
           /\ FDB!ClearRange(t, VKey(old, 1), VKey(old, 2))
           /\ Fdb(t, "w_add")
        \/ pc[t] = "w_add" /\ new = 0 /\ Pure(t, "w_wr", A(t))
        \/ /\ pc[t] = "w_add" /\ new > 0
           /\ IF UserScanConflict THEN FDB!RangeRead(t, EKey(new, 1), EKey(new, 2))
              ELSE FDB!SnapshotRangeRead(t, EKey(new, 1), EKey(new, 2))
           /\ Fdb(t, "w_addd")
        \/ pc[t] = "w_addd" /\ ~ Dup(t, new, r) /\ Pure(t, "w_adde", A(t))
        \/ pc[t] = "w_addd" /\ Dup(t, new, r) /\ s = "WriteOnly" /\ Pure(t, "w_viol1", A(t))
        \* A duplicate in a readable or pending index throws.
        \/ pc[t] = "w_addd" /\ Dup(t, new, r) /\ s # "WriteOnly" /\ FailTxn(t)
        \/ /\ pc[t] = "w_viol1"
           /\ FDB!Write(t, VKey(new, r), ToString(Other(r)))
           /\ Fdb(t, "w_viol2")
        \/ /\ pc[t] = "w_viol2"
           /\ FDB!Write(t, VKey(new, Other(r)), ToString(r))
           /\ Fdb(t, "w_adde")
        \/ /\ pc[t] = "w_adde"
           /\ FDB!Write(t, EKey(new, r), "In")
           /\ Fdb(t, "w_wr")
        \/ /\ pc[t] = "w_wr"
           /\ IF role[t].kind = "delete" THEN FDB!Clear(t, RKey(r)) ELSE FDB!Write(t, RKey(r), ToString(role[t].val))
           /\ Fdb(t, IF a.auto THEN "w_auto1" ELSE "commit")
        \* The commit check of a pending index (IndexStateCommitCheck): if no
        \* violation is left, the index becomes readable.
        \/ /\ pc[t] = "w_auto1"
           /\ FDB!RangeRead(t, VKey(1, 1), VKey(2, 2))
           /\ Fdb(t, "w_auto2")
        \/ pc[t] = "w_auto2"
           /\ LET none == \A v \in Vals, x \in Recs : Seen(t, VKey(v, x)) = Absent
              IN  \/ none /\ Pure(t, "w_auto3", A(t))
                  \/ ~ none /\ Pure(t, "commit", A(t))
        \/ /\ pc[t] = "w_auto3"
           /\ FDB!Clear(t, StateKey)
           /\ Fdb(t, "w_auto4")
        \/ /\ pc[t] = "w_auto4"
           /\ FDB!ClearRange(t, BKey(1), BKey(2))
           /\ Fdb(t, "w_auto5")
        \/ /\ pc[t] = "w_auto5"
           /\ FDB!Clear(t, HKey)
           /\ Fdb(t, "commit")

-----------------------------------------------------------------------------
\* The first transaction of a build: a disabled index is rebuilt (the state goes
\* write-only, and the entries, the violations, the range set and the heartbeat
\* are cleared); a write-only index is continued; a readable index is left alone.

T0Step(t) ==
    LET prev == Seen(t, StateKey)
    IN  \/ /\ pc[t] = "t_state"
           /\ FDB!Read(t, StateKey)
           /\ Fdb(t, "t_hb")
        \/ /\ pc[t] = "t_hb"
           /\ FDB!Read(t, HKey)
           /\ Fdb(t, "t_decide")
        \/ pc[t] = "t_decide" /\ prev = Readable /\ Pure(t, "commit", [A(t) EXCEPT !.cnt = 99])
        \/ pc[t] = "t_decide" /\ prev = "Disabled" /\ Pure(t, "t_setState", A(t))
        \/ pc[t] = "t_decide" /\ prev = "WriteOnly" /\ Pure(t, "t_hbwrite", A(t))
        \/ pc[t] = "t_decide" /\ prev = "Pending" /\ FailTxn(t)
        \/ /\ pc[t] = "t_setState"
           /\ FDB!Write(t, StateKey, "WriteOnly")
           /\ Fdb(t, "t_clearE")
        \/ /\ pc[t] = "t_clearE"
           /\ FDB!ClearRange(t, EKey(1, 1), EKey(2, 2))
           /\ Fdb(t, "t_clearV")
        \/ /\ pc[t] = "t_clearV"
           /\ FDB!ClearRange(t, VKey(1, 1), VKey(2, 2))
           /\ Fdb(t, "t_clearB")
        \/ /\ pc[t] = "t_clearB"
           /\ FDB!ClearRange(t, BKey(1), BKey(2))
           /\ Fdb(t, "t_clearH")
        \/ /\ pc[t] = "t_clearH"
           /\ FDB!Clear(t, HKey)
           /\ Fdb(t, "t_hbwrite")
        \/ /\ pc[t] = "t_hbwrite"
           /\ FDB!Write(t, HKey, "Beat")
           /\ Fdb(t, "commit")

-----------------------------------------------------------------------------
\* A build chunk: scan the first missing records; for each, check uniqueness
\* with a serializable read of the entries of its value, record a violation for
\* each record of a duplicate, write the entry and the range set key.

ChunkStep(t) ==
    LET un == UnbuiltRecs(t)
        lo == CHOOSE r \in un : \A s \in un : r <= s
        a == A(t)
        cur == a.cur
        v == ValOf(t, cur)
        s == Seen(t, StateKey)
    IN  \/ /\ pc[t] = "c_state"
           /\ FDB!Read(t, StateKey)
           /\ Fdb(t, "c_missing")
        \/ /\ pc[t] = "c_missing"
           /\ FDB!RangeRead(t, BKey(1), BKey(2))
           /\ Fdb(t, "c_hb")
        \/ /\ pc[t] = "c_hb"
           /\ FDB!Read(t, HKey)
           /\ Fdb(t, "c_decide")
        \/ pc[t] = "c_decide" /\ s # "WriteOnly" /\ FailTxn(t)
        \/ pc[t] = "c_decide" /\ s = "WriteOnly" /\ un = {}
           /\ Pure(t, "c_hbwrite", A(t))
        \/ /\ pc[t] = "c_decide" /\ s = "WriteOnly" /\ un # {}
           /\ \E hi \in lo .. 2 :
                /\ \A r \in lo .. hi : r \in un
                /\ Pure(t, "c_scan", [A(t) EXCEPT !.lo = lo, !.hi = hi, !.cur = lo])
        \/ /\ pc[t] = "c_scan"
           /\ FDB!RangeRead(t, RKey(a.lo), RKey(a.hi))
           /\ Fdb(t, "c_uscan")
        \* An absent record has no entry to add.
        \/ pc[t] = "c_uscan" /\ v = 0 /\ Pure(t, "c_built", A(t))
        \/ /\ pc[t] = "c_uscan" /\ v > 0
           /\ FDB!RangeRead(t, EKey(v, 1), EKey(v, 2))
           /\ Fdb(t, "c_uviol")
        \/ pc[t] = "c_uviol" /\ ChunkChecksUniqueness /\ Dup(t, v, cur) /\ Pure(t, "c_uviol2", A(t))
        \/ pc[t] = "c_uviol" /\ ~ (ChunkChecksUniqueness /\ Dup(t, v, cur)) /\ Pure(t, "c_entry", A(t))
        \/ /\ pc[t] = "c_uviol2"
           /\ FDB!Write(t, VKey(v, cur), ToString(Other(cur)))
           /\ Fdb(t, "c_uviol3")
        \/ /\ pc[t] = "c_uviol3"
           /\ FDB!Write(t, VKey(v, Other(cur)), ToString(cur))
           /\ Fdb(t, "c_entry")
        \/ /\ pc[t] = "c_entry"
           /\ FDB!Write(t, EKey(v, cur), "In")
           /\ Fdb(t, "c_built")
        \/ /\ pc[t] = "c_built"
           /\ FDB!Write(t, BKey(cur), "Built")
           /\ IF cur < a.hi
              THEN /\ Go(t, "c_uscan")
                   /\ aux' = [aux EXCEPT ![t] = [A(t) EXCEPT !.cur = cur + 1]]
              ELSE /\ Go(t, "c_hbwrite")
                   /\ UNCHANGED aux
           /\ UNCHANGED <<role, failed, ph>>
        \/ /\ pc[t] = "c_hbwrite"
           /\ FDB!Write(t, HKey, "Beat")
           /\ Fdb(t, "commit")

-----------------------------------------------------------------------------
\* Marking readable (checkAndUpdateBuiltIndexState): the range set must be
\* complete; then a serializable scan for violations decides. A violation goes
\* to READABLE_UNIQUE_PENDING if that is allowed, else it throws. With none, the
\* state, the range set and the heartbeat are cleared.

FinishStep(t) ==
    LET s == Seen(t, StateKey)
        unbuilt == UnbuiltRecs(t) # {}
        viol == \E v \in Vals, x \in Recs : Seen(t, VKey(v, x)) # Absent
    IN  \/ /\ pc[t] = "f_state"
           /\ FDB!Read(t, StateKey)
           /\ Fdb(t, "f_missing")
        \/ /\ pc[t] = "f_missing"
           /\ FDB!RangeRead(t, BKey(1), BKey(2))
           /\ Fdb(t, "f_viol")
        \/ /\ pc[t] = "f_viol"
           /\ IF FinishScansViolations THEN FDB!RangeRead(t, VKey(1, 1), VKey(2, 2)) ELSE UNCHANGED fdbVars
           /\ Fdb(t, "f_decide")
        \/ pc[t] = "f_decide" /\ s = Readable /\ Pure(t, "commit", A(t))
        \/ pc[t] = "f_decide" /\ s # Readable /\ unbuilt /\ FailTxn(t)
        \/ pc[t] = "f_decide" /\ s # Readable /\ ~ unbuilt /\ FinishScansViolations /\ viol /\ AllowPending
           /\ Pure(t, "f_pend", A(t))
        \/ pc[t] = "f_decide" /\ s # Readable /\ ~ unbuilt /\ FinishScansViolations /\ viol /\ ~ AllowPending
           /\ FailTxn(t)
        \/ pc[t] = "f_decide" /\ s # Readable /\ ~ unbuilt /\ ~ (FinishScansViolations /\ viol)
           /\ Pure(t, "f_clearS", A(t))
        \* The index goes to READABLE_UNIQUE_PENDING, keeping the build data.
        \/ /\ pc[t] = "f_pend"
           /\ FDB!Write(t, StateKey, "Pending")
           /\ Fdb(t, "commit")
        \/ /\ pc[t] = "f_clearS"
           /\ FDB!Clear(t, StateKey)
           /\ Fdb(t, "f_clearB")
        \/ /\ pc[t] = "f_clearB"
           /\ FDB!ClearRange(t, BKey(1), BKey(2))
           /\ Fdb(t, "f_clearH")
        \/ /\ pc[t] = "f_clearH"
           /\ FDB!Clear(t, HKey)
           /\ Fdb(t, "commit")

Next ==
    \E t \in Txns :
        \/ \E p \in Progs : BeginTxn(t, p)
        \/ /\ txn[t].status = "active"
           /\ role[t] # NoRole
           /\ \/ role[t].kind \in {"save", "delete"} /\ WriterStep(t)
              \/ role[t].kind = "t0" /\ T0Step(t)
              \/ role[t].kind = "chunk" /\ ChunkStep(t)
              \/ role[t].kind = "finish" /\ FinishStep(t)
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

Group(v, w) == {r \in Recs : store[w][EKey(v, r)] # Absent}
HasViolation(w) == \E v \in Vals, r \in Recs : store[w][VKey(v, r)] # Absent
BuildingStates == {"WriteOnly", "Pending"}

\* The headline property: a readable unique index has no duplicate and no violation.
UniqueWhenReadable ==
    \A w \in 1 .. Len(store) :
        store[w][StateKey] = Readable =>
            /\ ~ HasViolation(w)
            /\ \A v \in Vals : Cardinality(Group(v, w)) <= 1

\* While the index builds, the violations are exactly the duplicates: every
\* record of a duplicate has a violation, and no other record has one.
ViolationsMatchDuplicates ==
    \A w \in 1 .. Len(store) :
        store[w][StateKey] \in BuildingStates =>
            \A v \in Vals, r \in Recs :
                (store[w][VKey(v, r)] # Absent) <=>
                    (r \in Group(v, w) /\ Cardinality(Group(v, w)) >= 2)

\* The entries of a built record are exactly the entry of its value, and a readable
\* index has the entries of every record.
BuiltImpliesIndexed ==
    \A w \in 1 .. Len(store) :
        \A r \in Recs :
            ((store[w][StateKey] \in BuildingStates /\ store[w][BKey(r)] = "Built")
                \/ store[w][StateKey] = Readable) =>
                \A v \in Vals :
                    (store[w][EKey(v, r)] # Absent) <=> (store[w][RKey(r)] = ToString(v))

\* A pending index has a violation: once the last one is resolved, it is readable.
PendingHasViolations ==
    \A w \in 1 .. Len(store) : store[w][StateKey] = "Pending" => HasViolation(w)

\* The range set exists only while the index is being built.
BuiltOnlyWhileBuilding ==
    \A w \in 1 .. Len(store) :
        store[w][StateKey] \notin BuildingStates => \A r \in Recs : store[w][BKey(r)] = Unbuilt

\* A disabled index holds no index data.
DisabledHasNoIndexData ==
    \A w \in 1 .. Len(store) :
        store[w][StateKey] = "Disabled" =>
            \A v \in Vals, r \in Recs : store[w][EKey(v, r)] = Absent /\ store[w][VKey(v, r)] = Absent

-----------------------------------------------------------------------------
\* Reachability witnesses: each is expected to FAIL.

NoViolation == \A w \in 1 .. Len(store) : ~ HasViolation(w)

NeverPending == \A w \in 1 .. Len(store) : store[w][StateKey] # "Pending"

NeverReadableAfterBuild ==
    ~ \E v, w \in 1 .. Len(store) :
        v < w /\ store[v][StateKey] \in BuildingStates /\ store[w][StateKey] = Readable

NoAutoReadable ==
    ~ \E v, w \in 1 .. Len(store) :
        v < w /\ store[v][StateKey] = "Pending" /\ store[w][StateKey] = Readable

NoRejectedWrite ==
    \A t \in failed : role[t].kind \notin {"save", "delete"}

=============================================================================
