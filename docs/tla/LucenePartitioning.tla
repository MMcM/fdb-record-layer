---------------------------- MODULE LucenePartitioning ----------------------------
(* Lucene index partitioning (LucenePartitioner, LuceneRepartitionPlanner) over the FDBTransaction model: user saves and deletes, and rebalance transactions that split or remove partitions, contend through the partition metadata. *)

EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Txns,                \* transaction slots; each runs one program, retrying on conflict
    NumDocs,             \* documents, each with a primary key
    NumTs,               \* distinct partitioning field values
    NumParts,            \* partition ids that rebalance may allocate
    High,                \* the partition high watermark
    ScanConflictsRange,  \* whether an insert's partition lookup adds a read conflict
    WritersReadLock,     \* whether a writer reads the partition's lock key, so writers conflict
    RebalanceReadsMeta,  \* whether rebalance reads the partition metadata with a conflict
    DeleteDecrements,    \* whether a delete decrements the partition count
    ScriptName,          \* "none", or the name of a fixed serial scenario for witnesses
    MaxAborts            \* TLC bound on aborts

ASSUME
    /\ NumDocs \in 2 .. 3 /\ NumTs \in 1 .. 3 /\ NumParts \in 2 .. 3 /\ High \in 1 .. 2
    /\ {ScanConflictsRange, WritersReadLock, RebalanceReadsMeta, DeleteDecrements} \subseteq BOOLEAN
    /\ ScriptName \in {"none", "remove"}

VARIABLES store, history, txn, aborts, observed,  \* FDBTransaction state
          role,  \* role[t]: the program t runs
          pc,    \* pc[t]: the next step of t's program
          aux    \* aux[t]: values a program computed in earlier steps

vars == <<store, history, txn, aborts, observed, role, pc, aux>>
fdbVars == <<store, history, txn, aborts, observed>>

Docs == 1 .. NumDocs
Parts == 1 .. NumParts

\* A partition key is the pair (partitioning value, primary key), ordered
\* lexicographically; it is the integer (ts - 1) * NumDocs + doc.
NumK == NumTs * NumDocs
Ks == 1 .. NumK
PKey(d, ts) == (ts - 1) * NumDocs + d

\* The partition metadata is keyed by the partition's `from` key and holds
\* <<partition id, to, count>>, as in LucenePartitioner.
MKey(k) == <<"M", k, 0>>
\* The directory lock and file id sequence of a partition: every writer
\* of a partition reads and writes it.
KKey(p) == <<"K", p, 0>>
\* Document d in the Lucene directory of partition p; holds its partition key.
LKey(p, d) == <<"L", p, d>>
\* The record of document d; holds its partition key.
RKey(d) == <<"R", d, 0>>

KeyOrder ==
    [k \in Ks |-> MKey(k)]
    \o [p \in Parts |-> KKey(p)]
    \o [j \in 1 .. (NumParts * NumDocs) |->
            LKey(((j - 1) \div NumDocs) + 1, ((j - 1) % NumDocs) + 1)]
    \o [d \in Docs |-> RKey(d)]

AllKeys == {KeyOrder[j] : j \in DOMAIN KeyOrder}

\* Every value is a string, because TLC cannot order a tuple or an integer
\* against the strings Absent and Unwritten. ToString encodes; Dec decodes.
\* Metadata value: partition id, `to`, count.
MetaTuples == {<<i, t, c>> : i \in Parts, t \in Ks, c \in 0 .. (NumDocs + 1)}
MV(i, to, c) == ToString(<<i, to, c>>)
Dec(s) == CHOOSE m \in MetaTuples : ToString(m) = s
\* A partition key stored in a record or a directory.
KV(k) == ToString(k)
KOf(s) == CHOOSE k \in Ks : ToString(k) = s
MetaVals == {MV(m[1], m[2], m[3]) : m \in MetaTuples}

FDB == INSTANCE FDBTransaction
    WITH Keys <- AllKeys,
         Values <- MetaVals \cup {KV(k) : k \in Ks} \cup Txns,
         KeyOrder <- KeyOrder

Absent == FDB!Absent

Max(a, b) == IF a >= b THEN a ELSE b
SetMax(S) == CHOOSE x \in S : \A y \in S : y <= x
SetMin(S) == CHOOSE x \in S : \A y \in S : y >= x

Progs ==
    {[kind |-> "save", d |-> d, k |-> PKey(d, ts)] : d \in Docs, ts \in 1 .. NumTs}
    \cup {[kind |-> "delete", d |-> d, k |-> 0] : d \in Docs}
    \cup {[kind |-> "rebalance", d |-> 0, k |-> 0]}

NoRole == [kind |-> "none", d |-> 0, k |-> 0]

\* A serial scenario for witnesses: each program starts only when the
\* previous one is done. "remove" saves two documents into one partition,
\* splits it, deletes the second document, and removes the empty partition.
RemoveScript ==
    <<[kind |-> "save", d |-> 1, k |-> PKey(1, 1)],
      [kind |-> "save", d |-> 2, k |-> PKey(2, 1)],
      [kind |-> "rebalance", d |-> 0, k |-> 0],
      [kind |-> "delete", d |-> 2, k |-> 0],
      [kind |-> "rebalance", d |-> 0, k |-> 0]>>
Script == IF ScriptName = "remove" THEN RemoveScript ELSE <<>>
NoAux == [ok |-> 0, f |-> 0, pid |-> 0, kind |-> "none", d1 |-> 0, k1 |-> 0, k2 |-> 0,
          df |-> 0, did |-> 0, dc |-> 0, dto |-> 0]

PcValues == {"idle", "done",
             "s_readR", "s_decide",
             "x_meta", "x_find", "x_lockr", "x_docr", "x_del", "x_clr", "x_lockw", "x_cnt",
             "d_clearR",
             "i_scan", "i_conf", "i_old", "i_pick", "i_lock", "i_meta", "i_mc", "i_mw", "i_wm",
             "i_doc", "i_lockw", "i_rec",
             "r_meta", "r_plan", "r_docs", "r_dec",
             "r_rmmeta", "r_rmdocs", "r_rmnbr", "r_rmfix1", "r_rmfix2a", "r_rmfix2b",
             "r_ov1", "r_ov2", "r_ov3", "r_ov4", "r_ov5", "r_ov6", "r_ov7",
             "commit"}

TypeOK ==
    /\ FDB!TypeOK
    /\ role \in [Txns -> Progs \cup {NoRole}]
    /\ pc \in [Txns -> PcValues]

Init ==
    /\ FDB!Init
    /\ role = [t \in Txns |-> NoRole]
    /\ pc = [t \in Txns |-> "idle"]
    /\ aux = [t \in Txns |-> NoAux]

-----------------------------------------------------------------------------
\* Step helpers

Seen(t, k) == observed[t][k].value

\* The partitions (by `from`) a transaction has read, and their fields.
Froms(t) == {f \in Ks : Seen(t, MKey(f)) # Absent}
PId(t, f) == Dec(Seen(t, MKey(f)))[1]
PTo(t, f) == Dec(Seen(t, MKey(f)))[2]
PCount(t, f) == Dec(Seen(t, MKey(f)))[3]

Go(t, n) == pc' = [pc EXCEPT ![t] = n]
A(t) == aux[t]

\* An FDB step that leaves aux alone.
Fdb(t, n) ==
    /\ Go(t, n)
    /\ UNCHANGED <<role, aux>>

\* An FDB step that also records computed values.
FdbAux(t, n, a) ==
    /\ Go(t, n)
    /\ aux' = [aux EXCEPT ![t] = a]
    /\ UNCHANGED role

\* A step with no FDB operation.
Pure(t, n, a) ==
    /\ Go(t, n)
    /\ aux' = [aux EXCEPT ![t] = a]
    /\ UNCHANGED <<fdbVars, role>>

StartPc(kind) ==
    CASE kind = "save" -> "s_readR"
      [] kind = "delete" -> "s_readR"
      [] kind = "rebalance" -> "r_meta"

Begun == Cardinality({u \in Txns : role[u] # NoRole})
AllDone == \A u \in Txns : role[u] = NoRole \/ pc[u] = "done"

BeginTxn(t, p) ==
    /\ role[t] = NoRole
    /\ Script = <<>> \/ (Begun < Len(Script) /\ p = Script[Begun + 1] /\ AllDone)
    /\ FDB!Begin(t)
    /\ role' = [role EXCEPT ![t] = p]
    /\ Go(t, StartPc(p.kind))
    /\ UNCHANGED aux

RetryTxn(t) ==
    /\ role[t] # NoRole
    /\ FDB!Retry(t)
    /\ Go(t, StartPc(role[t].kind))
    /\ aux' = [aux EXCEPT ![t] = NoAux]
    /\ UNCHANGED role

CommitStep(t) ==
    /\ FDB!Commit(t)
    /\ pc' = [pc EXCEPT ![t] = IF txn'[t].status = "committed" THEN "done" ELSE pc[t]]
    /\ UNCHANGED <<role, aux>>

-----------------------------------------------------------------------------
\* Delete the old copy of a document (LuceneIndexMaintainer.tryDelete): find
\* the partition by the old record's key with a read of the whole partition
\* metadata, delete the document from that partition's directory, and
\* decrement the count (decrementCountAndSave).

DelPhase(t, after) ==
    LET d == role[t].d
        ok == A(t).ok
        pid == A(t).pid
        f == A(t).f
    IN  \/ /\ pc[t] = "x_meta"
           /\ FDB!RangeRead(t, MKey(1), MKey(NumK))
           /\ Fdb(t, "x_find")
        \/ /\ pc[t] = "x_find"
           /\ LET low == {g \in Froms(t) : g <= ok}
              IN  \/ low = {} /\ Pure(t, after, A(t))
                  \/ /\ low # {}
                     /\ Pure(t, "x_lockr",
                             [A(t) EXCEPT !.f = SetMax(low), !.pid = PId(t, SetMax(low))])
        \/ /\ pc[t] = "x_lockr"
           /\ IF WritersReadLock THEN FDB!Read(t, KKey(pid)) ELSE UNCHANGED fdbVars
           /\ Fdb(t, "x_docr")
        \/ /\ pc[t] = "x_docr"
           /\ FDB!Read(t, LKey(pid, d))
           /\ Fdb(t, "x_del")
        \* The document is not in that partition's directory: nothing to delete.
        \/ pc[t] = "x_del" /\ Seen(t, LKey(pid, d)) = Absent /\ Pure(t, after, A(t))
        \/ pc[t] = "x_del" /\ Seen(t, LKey(pid, d)) # Absent /\ Pure(t, "x_clr", A(t))
        \/ /\ pc[t] = "x_clr"
           /\ FDB!Clear(t, LKey(pid, d))
           /\ Fdb(t, "x_lockw")
        \/ /\ pc[t] = "x_lockw"
           /\ FDB!Write(t, KKey(pid), t)
           /\ Fdb(t, "x_cnt")
        \/ /\ pc[t] = "x_cnt"
           /\ \/ ~ DeleteDecrements /\ Pure(t, after, A(t))
              \/ /\ DeleteDecrements /\ PCount(t, f) = 0 /\ Pure(t, after, A(t))
              \/ /\ DeleteDecrements /\ PCount(t, f) > 0
                 /\ FDB!Write(t, MKey(f), MV(pid, PTo(t, f), PCount(t, f) - 1))
                 /\ Fdb(t, after)

-----------------------------------------------------------------------------
\* Add the new copy of a document (LucenePartitioner.addToAndSavePartitionMetadata):
\* find the partition with the largest `from` <= key (a limited reverse scan,
\* so its read conflict covers only the scanned range), or the oldest one,
\* or create the first; then widen its boundaries and increment its count.

InsPhase(t) ==
    LET d == role[t].d
        k == role[t].k
        pid == A(t).pid
        f == A(t).f
        newKey == k
    IN  \/ /\ pc[t] = "i_scan"
           /\ FDB!SnapshotRangeRead(t, MKey(1), MKey(k))
           /\ Fdb(t, "i_conf")
        \/ /\ pc[t] = "i_conf"
           /\ LET low == {g \in Froms(t) : g <= k}
              IN  \/ /\ low = {}
                     /\ Pure(t, "i_old", A(t))
                  \/ /\ low # {}
                     /\ IF ScanConflictsRange
                        THEN FDB!AddReadConflict(t, MKey(SetMax(low)), MKey(k))
                        ELSE UNCHANGED fdbVars
                     /\ Go(t, "i_lock")
                     /\ aux' = [aux EXCEPT ![t] = [A(t) EXCEPT !.f = SetMax(low),
                                                                 !.pid = PId(t, SetMax(low))]]
                     /\ UNCHANGED role
        \* No partition at or before the key: read all of them, take the oldest.
        \/ /\ pc[t] = "i_old"
           /\ FDB!RangeRead(t, MKey(1), MKey(NumK))
           /\ Fdb(t, "i_pick")
        \/ /\ pc[t] = "i_pick"
           /\ \/ /\ Froms(t) = {}
                 /\ Pure(t, "i_lock", [A(t) EXCEPT !.f = 0, !.pid = 1])
              \/ /\ Froms(t) # {}
                 /\ Pure(t, "i_lock", [A(t) EXCEPT !.f = SetMin(Froms(t)),
                                                    !.pid = PId(t, SetMin(Froms(t)))])
        \/ /\ pc[t] = "i_lock"
           /\ IF WritersReadLock THEN FDB!Read(t, KKey(pid)) ELSE UNCHANGED fdbVars
           /\ Fdb(t, "i_meta")
        \* The metadata is read once here, because a buffered clear of its key
        \* drops the transaction's record of the old value.
        \/ /\ pc[t] = "i_meta"
           /\ LET info == [A(t) EXCEPT !.dto = IF f = 0 THEN 0 ELSE PTo(t, f),
                                       !.dc = IF f = 0 THEN 0 ELSE PCount(t, f)]
              IN  \/ f = 0 /\ Pure(t, "i_wm", info)
                  \/ f # 0 /\ k < f /\ Pure(t, "i_mc", info)
                  \/ f # 0 /\ k >= f /\ Pure(t, "i_mw", info)
        \* A new first partition.
        \/ /\ pc[t] = "i_wm"
           /\ FDB!Write(t, MKey(k), MV(pid, k, 1))
           /\ Fdb(t, "i_doc")
        \* The key is older than the partition's `from`: re-key the metadata.
        \/ /\ pc[t] = "i_mc"
           /\ FDB!Clear(t, MKey(f))
           /\ Fdb(t, "i_mw")
        \/ /\ pc[t] = "i_mw"
           /\ FDB!Write(t, MKey(IF k < f THEN k ELSE f),
                        MV(pid, Max(A(t).dto, k), A(t).dc + 1))
           /\ Fdb(t, "i_doc")
        \/ /\ pc[t] = "i_doc"
           /\ FDB!Write(t, LKey(pid, d), KV(k))
           /\ Fdb(t, "i_lockw")
        \/ /\ pc[t] = "i_lockw"
           /\ FDB!Write(t, KKey(pid), t)
           /\ Fdb(t, "i_rec")
        \/ /\ pc[t] = "i_rec"
           /\ FDB!Write(t, RKey(d), KV(k))
           /\ Fdb(t, "commit")

\* A save or delete of one document.
UserStep(t) ==
    LET d == role[t].d
        old == Seen(t, RKey(d))
        isSave == role[t].kind = "save"
        afterDel == IF isSave THEN "i_scan" ELSE "d_clearR"
    IN  \/ /\ pc[t] = "s_readR"
           /\ FDB!Read(t, RKey(d))
           /\ Fdb(t, "s_decide")
        \/ pc[t] = "s_decide" /\ old = Absent /\ isSave /\ Pure(t, "i_scan", A(t))
        \/ pc[t] = "s_decide" /\ old = Absent /\ ~ isSave /\ Pure(t, "commit", A(t))
        \/ pc[t] = "s_decide" /\ old # Absent /\ Pure(t, "x_meta", [A(t) EXCEPT !.ok = KOf(old)])
        \/ DelPhase(t, afterDel)
        \/ /\ pc[t] = "d_clearR"
           /\ FDB!Clear(t, RKey(d))
           /\ Fdb(t, "commit")
        \/ InsPhase(t)

-----------------------------------------------------------------------------
\* Rebalance (LuceneRepartitionPlanner, LucenePartitioner.processPartitionRebalancing):
\* one transaction reads all the partition metadata, picks a partition, and
\* either removes it (it is empty and has a neighbor) or, if its count is over
\* the high watermark, moves its oldest document to the older neighbor (if
\* that has room) or to a new partition. The watermark Low is 0, and one
\* document moves at a time.

RebalanceStep(t) ==
    LET pid == A(t).pid
        f == A(t).f
        present == {d \in Docs : Seen(t, LKey(pid, d)) # Absent}
        dkey(d) == KOf(Seen(t, LKey(pid, d)))
        d1 == CHOOSE d \in present : \A e \in present : dkey(d) <= dkey(e)
        rest == present \ {d1}
        k2 == dkey(CHOOSE d \in rest : \A e \in rest : dkey(d) <= dkey(e))
        older == {g \in Froms(t) : g < f}
        newer == {g \in Froms(t) : g > f}
        g == SetMax(older)
        h == SetMin(newer)
        ids == {PId(t, x) : x \in Froms(t)}
        newId == SetMax(ids) + 1
        roomInOlder == older # {} /\ PCount(t, g) + 1 <= High
    IN  \/ /\ pc[t] = "r_meta"
           /\ IF RebalanceReadsMeta
              THEN FDB!RangeRead(t, MKey(1), MKey(NumK))
              ELSE FDB!SnapshotRangeRead(t, MKey(1), MKey(NumK))
           /\ Fdb(t, "r_plan")
        \* Nothing to do for any partition.
        \/ pc[t] = "r_plan" /\ Pure(t, "commit", A(t))
        \* An empty partition with a neighbor: remove it.
        \/ \E x \in Froms(t) :
              /\ pc[t] = "r_plan" /\ PCount(t, x) = 0
              /\ \E y \in Froms(t) : y # x
              /\ Pure(t, "r_docs", [A(t) EXCEPT !.kind = "remove", !.f = x, !.pid = PId(t, x)])
        \* A partition over the watermark: move its oldest document.
        \/ \E x \in Froms(t) :
              /\ pc[t] = "r_plan" /\ PCount(t, x) > High
              /\ Pure(t, "r_docs", [A(t) EXCEPT !.kind = "overflow", !.f = x, !.pid = PId(t, x)])
        \/ /\ pc[t] = "r_docs"
           /\ FDB!RangeRead(t, LKey(pid, 1), LKey(pid, NumDocs))
           /\ Fdb(t, "r_dec")
        \* Remove only if the directory is really empty (numDocs() == 0).
        \/ pc[t] = "r_dec" /\ A(t).kind = "remove" /\ present = {} /\ Pure(t, "r_rmmeta", A(t))
        \/ pc[t] = "r_dec" /\ A(t).kind = "remove" /\ present # {} /\ Pure(t, "commit", A(t))
        \/ /\ pc[t] = "r_rmmeta"
           /\ FDB!Clear(t, MKey(f))
           /\ Fdb(t, "r_rmdocs")
        \/ /\ pc[t] = "r_rmdocs"
           /\ FDB!ClearRange(t, LKey(pid, 1), LKey(pid, NumDocs))
           /\ Fdb(t, "r_rmnbr")
        \* The older neighbor takes over the removed range; with only a newer
        \* neighbor, that one is re-keyed to the removed `from`.
        \/ pc[t] = "r_rmnbr" /\ older # {} /\ Pure(t, "r_rmfix1", A(t))
        \/ pc[t] = "r_rmnbr" /\ older = {} /\ newer # {} /\ Pure(t, "r_rmfix2a", A(t))
        \/ pc[t] = "r_rmnbr" /\ older = {} /\ newer = {} /\ Pure(t, "commit", A(t))
        \/ /\ pc[t] = "r_rmfix1"
           /\ FDB!Write(t, MKey(g), MV(PId(t, g), PTo(t, f), PCount(t, g)))
           /\ Fdb(t, "commit")
        \/ /\ pc[t] = "r_rmfix2a"
           /\ FDB!Clear(t, MKey(h))
           /\ Fdb(t, "r_rmfix2b")
        \/ /\ pc[t] = "r_rmfix2b"
           /\ FDB!Write(t, MKey(f), MV(PId(t, h), PTo(t, h), PCount(t, h)))
           /\ Fdb(t, "commit")
        \* Overflow: needs two documents, the second defines the new boundary.
        \/ pc[t] = "r_dec" /\ A(t).kind = "overflow" /\ Cardinality(present) < 2
           /\ Pure(t, "commit", A(t))
        \/ pc[t] = "r_dec" /\ A(t).kind = "overflow" /\ Cardinality(present) >= 2
           /\ roomInOlder
           /\ Pure(t, "r_ov1", [A(t) EXCEPT !.d1 = d1, !.k1 = dkey(d1), !.k2 = k2,
                                              !.df = g, !.did = PId(t, g), !.dc = PCount(t, g),
                                              !.dto = PTo(t, g)])
        \/ pc[t] = "r_dec" /\ A(t).kind = "overflow" /\ Cardinality(present) >= 2
           /\ ~ roomInOlder /\ newId <= NumParts
           /\ Pure(t, "r_ov1", [A(t) EXCEPT !.d1 = d1, !.k1 = dkey(d1), !.k2 = k2,
                                              !.df = 0, !.did = newId, !.dc = 0, !.dto = 0])
        \/ pc[t] = "r_dec" /\ A(t).kind = "overflow" /\ Cardinality(present) >= 2
           /\ ~ roomInOlder /\ newId > NumParts
           /\ Pure(t, "commit", A(t))
        \/ /\ pc[t] = "r_ov1"
           /\ FDB!Clear(t, MKey(f))
           /\ Fdb(t, "r_ov2")
        \* The source keeps the rest; its new `from` is the second document's key.
        \/ /\ pc[t] = "r_ov2"
           /\ FDB!Write(t, MKey(A(t).k2), MV(pid, PTo(t, f), PCount(t, f) - 1))
           /\ Fdb(t, "r_ov3")
        \/ /\ pc[t] = "r_ov3"
           /\ FDB!Clear(t, LKey(pid, A(t).d1))
           /\ Fdb(t, "r_ov4")
        \/ /\ pc[t] = "r_ov4"
           /\ FDB!Write(t, KKey(pid), t)
           /\ Fdb(t, "r_ov5")
        \/ /\ pc[t] = "r_ov5"
           /\ IF A(t).df = 0
              THEN FDB!Write(t, MKey(A(t).k1), MV(A(t).did, A(t).k1, 1))
              ELSE FDB!Write(t, MKey(A(t).df), MV(A(t).did, Max(A(t).dto, A(t).k1), A(t).dc + 1))
           /\ Fdb(t, "r_ov6")
        \/ /\ pc[t] = "r_ov6"
           /\ FDB!Write(t, LKey(A(t).did, A(t).d1), KV(A(t).k1))
           /\ Fdb(t, "r_ov7")
        \/ /\ pc[t] = "r_ov7"
           /\ FDB!Write(t, KKey(A(t).did), t)
           /\ Fdb(t, "commit")

Next ==
    \E t \in Txns :
        \/ \E p \in Progs : BeginTxn(t, p)
        \/ /\ txn[t].status = "active"
           /\ role[t] # NoRole
           /\ \/ role[t].kind \in {"save", "delete"} /\ UserStep(t)
              \/ role[t].kind = "rebalance" /\ RebalanceStep(t)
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

MFroms(v) == {f \in Ks : store[v][MKey(f)] # Absent}
Info(v, f) == Dec(store[v][MKey(f)])
IdsOf(v) == {Info(v, f)[1] : f \in MFroms(v)}
DocsIn(v, p) == {d \in Docs : store[v][LKey(p, d)] # Absent}

\* A document is in at most one partition's directory.
AtMostOnePartition ==
    \A v \in 1 .. Len(store) :
        \A d \in Docs : Cardinality({p \in Parts : store[v][LKey(p, d)] # Absent}) <= 1

\* A partition's stored count is the number of documents in its directory.
CountsMatch ==
    \A v \in 1 .. Len(store) :
        \A f \in MFroms(v) : Info(v, f)[3] = Cardinality(DocsIn(v, Info(v, f)[1]))

\* Partition ids are unique, and a directory with documents has a partition.
IdsConsistent ==
    \A v \in 1 .. Len(store) :
        /\ Cardinality(MFroms(v)) = Cardinality(IdsOf(v))
        /\ \A p \in Parts : DocsIn(v, p) # {} => p \in IdsOf(v)

\* Every document key lies within its partition's [from, to].
InRange ==
    \A v \in 1 .. Len(store) :
        \A f \in MFroms(v) :
            \A d \in DocsIn(v, Info(v, f)[1]) :
                /\ f <= KOf(store[v][LKey(Info(v, f)[1], d)])
                /\ KOf(store[v][LKey(Info(v, f)[1], d)]) <= Info(v, f)[2]

\* Partition ranges do not overlap.
RangesDisjoint ==
    \A v \in 1 .. Len(store) :
        \A f, g \in MFroms(v) :
            f # g => (Info(v, f)[2] < g \/ Info(v, g)[2] < f)

\* The index holds exactly the records: a record is in one partition with its
\* key, and a deleted record is in none.
IndexMatchesRecords ==
    \A v \in 1 .. Len(store) :
        \A d \in Docs :
            LET r == store[v][RKey(d)]
            IN  IF r = Absent
                THEN \A p \in Parts : store[v][LKey(p, d)] = Absent
                ELSE Cardinality({p \in Parts : store[v][LKey(p, d)] = r}) = 1

-----------------------------------------------------------------------------
\* Reachability witnesses: each is expected to FAIL.

CommittedKind(kind) == {i \in 1 .. Len(history) : role[history[i].txn].kind = kind}

NoSecondPartition == \A v \in 1 .. Len(store) : Cardinality(MFroms(v)) < 2

NoPartitionRemoved ==
    \A v \in 2 .. Len(store) : Cardinality(MFroms(v)) >= Cardinality(MFroms(v - 1))

NoRebalanceCommit == CommittedKind("rebalance") = {}

NoSaveConflictAbort ==
    \A t \in Txns : ~ (role[t].kind = "save" /\ txn[t].status = "aborted")

NoRebalanceConflictAbort ==
    \A t \in Txns : ~ (role[t].kind = "rebalance" /\ txn[t].status = "aborted")

=============================================================================
