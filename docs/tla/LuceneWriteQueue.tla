---------------------------- MODULE LuceneWriteQueue ----------------------------
(* The Lucene pending write queue (LuceneIndexMaintainer, PendingWriteQueue, FDBDirectoryWrapper.drainPendingQueue) over the FDBTransaction model: user writes enqueue while a merge is under way, and the merge drains the queue and clears its indicator. *)

EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Txns,                  \* transaction slots; each runs one program, retrying on conflict
    IndicatorConflict,     \* whether a user write reads the merge indicator with a read conflict
    ClearChecksQueue,      \* whether clearing the indicator checks that the queue is empty
    ClearQueueConflict,    \* whether that check reads the queue with a read conflict
    DrainSnapshot,         \* whether drain reads the queue at snapshot isolation
    DrainOldestFirst,      \* whether drain applies the oldest entry first
    MaxAborts              \* TLC bound on aborts

ASSUME {IndicatorConflict, ClearChecksQueue, ClearQueueConflict, DrainSnapshot, DrainOldestFirst}
    \subseteq BOOLEAN

VARIABLES store, history, txn, aborts, observed,  \* FDBTransaction state
          role,    \* role[t]: the program t runs
          pc,      \* pc[t]: the next step of t's program
          failed,  \* transactions that ended with an exception and are not retried
          ph,      \* the merger's phase: "start", "drain", "clear", "done" or "failed"
          aux      \* aux[t]: the queue entry a drain transaction picked, or "none"

vars == <<store, history, txn, aborts, observed, role, pc, failed, ph, aux>>
fdbVars == <<store, history, txn, aborts, observed>>

\* Keys are tuples of a string and a string or a transaction, never an integer,
\* because TLC cannot order integers against the strings Absent and Unwritten.
IndKey == <<"IND", "0">>   \* the ongoing-merge indicator
SegKey == <<"SEG", "0">>   \* the directory's file list and id sequence
DocKey == <<"DOC", "0">>   \* the document in the Lucene directory
RecKey == <<"REC", "0">>   \* the record
QKey(t) == <<"Q", t>>      \* the queue entry written by transaction t

TxnSeq == CHOOSE s \in [1 .. Cardinality(Txns) -> Txns] :
    \A i, j \in DOMAIN s : i # j => s[i] # s[j]
QFirst == QKey(TxnSeq[1])
QLast == QKey(TxnSeq[Cardinality(Txns)])

KeyOrder ==
    <<IndKey, SegKey, DocKey, RecKey>>
    \o [j \in 1 .. Cardinality(Txns) |-> QKey(TxnSeq[j])]

FDB == INSTANCE FDBTransaction
    WITH Keys <- {KeyOrder[j] : j \in DOMAIN KeyOrder},
         Values <- Txns \cup {"on", "del"},
         KeyOrder <- KeyOrder

Absent == FDB!Absent

\* The writer's value: its own transaction id. A delete is the entry "del".
Progs == {[kind |-> k] : k \in {"save", "delete", "mset", "mdrain", "mclear"}}
NoRole == [kind |-> "none"]

PcValues == {"idle", "done", "failed", "m_set",
             "w_ind", "w_decide", "w_seg", "w_segw", "w_doc", "w_enq", "w_rec",
             "d_scan", "d_decide", "d_seg", "d_segw", "d_apply", "d_clr1", "d_clr2",
             "c_q", "c_decide", "c_clr", "commit"}

TypeOK ==
    /\ FDB!TypeOK
    /\ role \in [Txns -> Progs \cup {NoRole}]
    /\ pc \in [Txns -> PcValues]
    /\ failed \subseteq Txns
    /\ ph \in {"start", "drain", "clear", "done", "failed"}
    /\ aux \in [Txns -> Txns \cup {"none"}]

Init ==
    /\ FDB!Init
    /\ role = [t \in Txns |-> NoRole]
    /\ pc = [t \in Txns |-> "idle"]
    /\ failed = {}
    /\ ph = "start"
    /\ aux = [t \in Txns |-> "none"]

-----------------------------------------------------------------------------
\* Step helpers

Seen(t, k) == observed[t][k].value
Go(t, n) == pc' = [pc EXCEPT ![t] = n]

\* Entries a transaction has seen in the queue.
Entries(t) == {e \in Txns : Seen(t, QKey(e)) # Absent}

\* Queue order is key order, which is commit order (versionstamps): the first
\* version of the store in which the entry exists.
FirstVersion(e) == CHOOSE w \in 1 .. Len(store) :
    /\ store[w][QKey(e)] # Absent
    /\ \A u \in 1 .. (w - 1) : store[u][QKey(e)] = Absent
Older(e, f) == FirstVersion(e) < FirstVersion(f)

\* A step with no FDB operation.
Pure(t, n, a) ==
    /\ Go(t, n)
    /\ aux' = [aux EXCEPT ![t] = a]
    /\ UNCHANGED <<fdbVars, role, failed, ph>>

\* An FDB step that leaves everything else alone.
Fdb(t, n) ==
    /\ Go(t, n)
    /\ UNCHANGED <<role, failed, ph, aux>>

StartPc(kind) ==
    CASE kind \in {"save", "delete"} -> "w_ind"
      [] kind = "mset" -> "m_set"
      [] kind = "mdrain" -> "d_scan"
      [] kind = "mclear" -> "c_q"

MergerKinds == {"mset", "mdrain", "mclear"}

InFlight ==
    \E u \in Txns : role[u].kind \in MergerKinds /\ pc[u] \notin {"done", "failed"}

CanBegin(p) ==
    CASE p.kind \in {"save", "delete"} -> TRUE
      [] p.kind = "mset" -> ph = "start" /\ ~ InFlight
      [] p.kind = "mdrain" -> ph = "drain" /\ ~ InFlight
      [] p.kind = "mclear" -> ph = "clear" /\ ~ InFlight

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
    /\ aux' = [aux EXCEPT ![t] = "none"]
    /\ UNCHANGED <<role, failed, ph>>

\* After a merger transaction commits, the merger moves on.
NextPhase(t) ==
    CASE role[t].kind = "mset" -> "drain"
      [] role[t].kind = "mdrain" -> IF aux[t] = "none" THEN "clear" ELSE "drain"
      [] role[t].kind = "mclear" -> "done"

CommitStep(t) ==
    /\ FDB!Commit(t)
    /\ pc' = [pc EXCEPT ![t] = IF txn'[t].status = "committed" THEN "done" ELSE pc[t]]
    /\ ph' = IF txn'[t].status = "committed" /\ role[t].kind \in MergerKinds
             THEN NextPhase(t) ELSE ph
    /\ UNCHANGED <<role, failed, aux>>

-----------------------------------------------------------------------------
\* User writes (LuceneIndexMaintainer.update): read the indicator. If it is
\* set, enqueue the write (the queue entry carries the document operation);
\* if not, write the document into the directory. Either way the record is
\* saved in the same transaction.

WriterStep(t) ==
    LET isDel == role[t].kind = "delete"
        indicatorOn == Seen(t, IndKey) # Absent
    IN  \/ /\ pc[t] = "w_ind"
           /\ IF IndicatorConflict THEN FDB!Read(t, IndKey) ELSE FDB!SnapshotRead(t, IndKey)
           /\ Fdb(t, "w_decide")
        \/ pc[t] = "w_decide" /\ indicatorOn /\ Pure(t, "w_enq", aux[t])
        \/ pc[t] = "w_decide" /\ ~ indicatorOn /\ Pure(t, "w_seg", aux[t])
        \* Enqueue: a unique key per transaction, so enqueues never conflict.
        \/ /\ pc[t] = "w_enq"
           /\ FDB!Write(t, QKey(t), IF isDel THEN "del" ELSE t)
           /\ Fdb(t, "w_rec")
        \* Direct write: the directory's file list is read and written.
        \/ /\ pc[t] = "w_seg"
           /\ FDB!Read(t, SegKey)
           /\ Fdb(t, "w_segw")
        \/ /\ pc[t] = "w_segw"
           /\ FDB!Write(t, SegKey, t)
           /\ Fdb(t, "w_doc")
        \/ /\ pc[t] = "w_doc"
           /\ IF isDel THEN FDB!Clear(t, DocKey) ELSE FDB!Write(t, DocKey, t)
           /\ Fdb(t, "w_rec")
        \/ /\ pc[t] = "w_rec"
           /\ IF isDel THEN FDB!Clear(t, RecKey) ELSE FDB!Write(t, RecKey, t)
           /\ Fdb(t, "commit")

\* mergeIndex sets the indicator and commits it before it starts to merge; user
\* writes that read it afterwards enqueue. In the Java the write is buffered in
\* the agile context and commits with the file lock acquisition, which also
\* reads and writes the lock key; the lock is not modelled.
MergerSetStep(t) ==
    /\ pc[t] = "m_set"
    /\ FDB!Write(t, IndKey, "on")
    /\ Fdb(t, "commit")

-----------------------------------------------------------------------------
\* Drain (FDBDirectoryWrapper.drainPendingQueueNow): each transaction reads the
\* queue (at snapshot isolation, so it does not conflict with enqueues), applies
\* the oldest entry to the directory, and clears the entry with a read conflict
\* on its key so two drainers cannot both apply it.

DrainStep(t) ==
    LET es == Entries(t)
        oldest == CHOOSE e \in es : \A f \in es : e = f \/ Older(e, f)
        newest == CHOOSE e \in es : \A f \in es : e = f \/ Older(f, e)
        pick == IF DrainOldestFirst THEN oldest ELSE newest
        e == aux[t]
        val == Seen(t, QKey(e))
    IN  \/ /\ pc[t] = "d_scan"
           /\ IF DrainSnapshot
              THEN FDB!SnapshotRangeRead(t, QFirst, QLast)
              ELSE FDB!RangeRead(t, QFirst, QLast)
           /\ Fdb(t, "d_decide")
        \* An empty queue: this pass is over.
        \/ pc[t] = "d_decide" /\ es = {} /\ Pure(t, "commit", "none")
        \/ pc[t] = "d_decide" /\ es # {} /\ Pure(t, "d_seg", pick)
        \/ /\ pc[t] = "d_seg"
           /\ FDB!Read(t, SegKey)
           /\ Fdb(t, "d_segw")
        \/ /\ pc[t] = "d_segw"
           /\ FDB!Write(t, SegKey, t)
           /\ Fdb(t, "d_apply")
        \/ /\ pc[t] = "d_apply"
           /\ IF val = "del" THEN FDB!Clear(t, DocKey) ELSE FDB!Write(t, DocKey, val)
           /\ Fdb(t, "d_clr1")
        \/ /\ pc[t] = "d_clr1"
           /\ FDB!AddReadConflict(t, QKey(e), QKey(e))
           /\ Fdb(t, "d_clr2")
        \/ /\ pc[t] = "d_clr2"
           /\ FDB!Clear(t, QKey(e))
           /\ Fdb(t, "commit")

-----------------------------------------------------------------------------
\* Clearing the indicator (clearOngoingMergeIndicatorIfQueueEmptyAsync): read
\* the queue without snapshot, so a late enqueue conflicts; if it is not empty,
\* throw, and the drain loop goes round again; if it is empty, clear the key.

ClearStep(t) ==
    LET es == Entries(t)
    IN  \/ /\ pc[t] = "c_q"
           /\ IF ~ ClearChecksQueue THEN UNCHANGED fdbVars
              ELSE IF ClearQueueConflict THEN FDB!RangeRead(t, QFirst, QLast)
                   ELSE FDB!SnapshotRangeRead(t, QFirst, QLast)
           /\ Fdb(t, "c_decide")
        \* The queue is not empty: the exception sends the merger back to drain.
        \/ /\ pc[t] = "c_decide" /\ es # {}
           /\ FDB!Abort(t)
           /\ failed' = failed \cup {t}
           /\ ph' = "drain"
           /\ Go(t, "failed")
           /\ UNCHANGED <<role, aux>>
        \/ pc[t] = "c_decide" /\ es = {} /\ Pure(t, "c_clr", aux[t])
        \/ /\ pc[t] = "c_clr"
           /\ FDB!Clear(t, IndKey)
           /\ Fdb(t, "commit")

Next ==
    \E t \in Txns :
        \/ \E p \in Progs : BeginTxn(t, p)
        \/ /\ txn[t].status = "active"
           /\ role[t] # NoRole
           /\ \/ role[t].kind \in {"save", "delete"} /\ WriterStep(t)
              \/ role[t].kind = "mset" /\ MergerSetStep(t)
              \/ role[t].kind = "mdrain" /\ DrainStep(t)
              \/ role[t].kind = "mclear" /\ ClearStep(t)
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

\* What a query sees: the directory with the queue replayed on top, oldest
\* entry first. The newest entry for the document wins.
EffectiveDoc(v) ==
    IF QueueIn(v) = {} THEN store[v][DocKey]
    ELSE LET newest == CHOOSE e \in QueueIn(v) :
                           \A f \in QueueIn(v) : e = f \/ FirstVersion(f) < FirstVersion(e)
         IN  IF store[v][QKey(newest)] = "del" THEN Absent ELSE store[v][QKey(newest)]

\* The replayed index equals the record in every committed version: no queued
\* write is lost, duplicated or reordered, and a drain never undoes a newer write.
EffectiveMatchesRecord ==
    \A v \in 1 .. Len(store) : EffectiveDoc(v) = store[v][RecKey]

\* A queue entry exists only while the indicator is set, or nobody would drain it.
QueueImpliesIndicator ==
    \A v \in 1 .. Len(store) : QueueIn(v) # {} => store[v][IndKey] # Absent

\* A user write goes straight to the directory only when the queue is empty,
\* or it would overtake queued writes.
DirectWriteOnlyWhenQueueEmpty ==
    \A i \in 1 .. Len(history) :
        (role[history[i].txn].kind \in {"save", "delete"}
            /\ DocKey \in DOMAIN history[i].writes) => QueueIn(i) = {}

-----------------------------------------------------------------------------
\* Reachability witnesses: each is expected to FAIL.

CommittedKind(kind) == {i \in 1 .. Len(history) : role[history[i].txn].kind = kind}

NoEnqueue == \A v \in 1 .. Len(store) : QueueIn(v) = {}

NoDrained ==
    ~ \E v, w \in 1 .. Len(store) : v < w /\ QueueIn(v) # {} /\ QueueIn(w) = {}
                                    /\ store[w][DocKey] # Absent

NoIndicatorCleared ==
    ~ \E v, w \in 1 .. Len(store) : v < w /\ store[v][IndKey] # Absent /\ store[w][IndKey] = Absent

NoClearRetry == ph # "drain" \/ ~ (\E t \in failed : role[t].kind = "mclear")

NoDrainConflictAbort ==
    \A t \in Txns : ~ (role[t].kind = "mdrain" /\ txn[t].status = "aborted" /\ t \notin failed)

NoWriterConflictAbort ==
    \A t \in Txns :
        ~ (role[t].kind \in {"save", "delete"} /\ txn[t].status = "aborted" /\ t \notin failed)

=============================================================================
