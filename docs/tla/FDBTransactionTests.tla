-------------------------- MODULE FDBTransactionTests --------------------------
(* Named scenarios: a step-counted script per scenario, checked by an
   invariant and a ReachesEnd property. Run each with its own .cfg. *)

EXTENDS FDBTransaction

CONSTANTS k1, k2, k3, v1, v2, t1, t2, t3

\* Every two-key scenario's config binds KeyOrder to this: k1 before k2.
KeyOrderDef == <<k1, k2>>

\* The three-key RangeBoundsConflict and RangeBoundsLowerConflict scenarios'
\* configs bind KeyOrder to this instead: k1, then k2, then k3.
KeyOrderDef3 == <<k1, k2, k3>>

VARIABLE step

TestVars == <<store, history, txn, aborts, observed, step>>

\* Every scenario's Init: the model's Init, with the step counter at 0.
TestInit == Init /\ step = 0

-----------------------------------------------------------------------------
\* Lost update: t1 and t2 both read and write k1 from the same read version;
\* the second commit must be rejected.

LostUpdateNext ==
    \/ /\ step = 0 /\ Begin(t1) /\ step' = 1
    \/ /\ step = 1 /\ Begin(t2) /\ step' = 2
    \/ /\ step = 2 /\ Read(t1, k1) /\ step' = 3
    \/ /\ step = 3 /\ Read(t2, k1) /\ step' = 4
    \/ /\ step = 4 /\ Write(t1, k1, v1) /\ step' = 5
    \/ /\ step = 5 /\ Write(t2, k1, v2) /\ step' = 6
    \/ /\ step = 6 /\ Commit(t1) /\ step' = 7
    \/ /\ step = 7 /\ Commit(t2) /\ step' = 8

LostUpdateSpec == TestInit /\ [][LostUpdateNext]_TestVars /\ WF_TestVars(LostUpdateNext)

LostUpdateExpected ==
    step = 8 => /\ txn[t1].status = "committed"
                /\ txn[t2].status = "aborted"
                /\ Len(store) = 2

\* Catches a script that stalls before its last step; see "Scenarios reach
\* their final step" in the README.
LostUpdateReachesEnd == <>(step = 8)

-----------------------------------------------------------------------------
\* Read-only commit: t1 reads k1, then t2 commits a conflicting write to k1;
\* t1's later commit has no writes, so it still commits, unaffected by that
\* conflict, and adds no new store version.

ReadOnlyCommitNext ==
    \/ /\ step = 0 /\ Begin(t1) /\ step' = 1
    \/ /\ step = 1 /\ Read(t1, k1) /\ step' = 2
    \/ /\ step = 2 /\ Begin(t2) /\ step' = 3
    \/ /\ step = 3 /\ Write(t2, k1, v1) /\ step' = 4
    \/ /\ step = 4 /\ Commit(t2) /\ step' = 5
    \/ /\ step = 5 /\ Commit(t1) /\ step' = 6

ReadOnlyCommitSpec == TestInit /\ [][ReadOnlyCommitNext]_TestVars /\ WF_TestVars(ReadOnlyCommitNext)

ReadOnlyCommitExpected ==
    step = 6 => /\ txn[t1].status = "committed"
                /\ txn[t2].status = "committed"
                /\ aborts = 0
                /\ Len(store) = 2

ReadOnlyCommitReachesEnd == <>(step = 6)

-----------------------------------------------------------------------------
\* Write skew, normal reads: t1 reads k2 and writes k1; t2 reads k1 and writes
\* k2. Each one's read key is the other's write key, so the second commit
\* conflicts.

WriteSkewNormalReadsNext ==
    \/ /\ step = 0 /\ Begin(t1) /\ step' = 1
    \/ /\ step = 1 /\ Begin(t2) /\ step' = 2
    \/ /\ step = 2 /\ Read(t1, k2) /\ step' = 3
    \/ /\ step = 3 /\ Read(t2, k1) /\ step' = 4
    \/ /\ step = 4 /\ Write(t1, k1, v1) /\ step' = 5
    \/ /\ step = 5 /\ Write(t2, k2, v2) /\ step' = 6
    \/ /\ step = 6 /\ Commit(t1) /\ step' = 7
    \/ /\ step = 7 /\ Commit(t2) /\ step' = 8

WriteSkewNormalReadsSpec == TestInit /\ [][WriteSkewNormalReadsNext]_TestVars /\ WF_TestVars(WriteSkewNormalReadsNext)

WriteSkewNormalReadsExpected ==
    step = 8 => /\ txn[t1].status = "committed"
                /\ txn[t2].status = "aborted"

WriteSkewNormalReadsReachesEnd == <>(step = 8)

-----------------------------------------------------------------------------
\* Write skew, snapshot reads: the same script, but each read is a snapshot
\* read, so it adds no conflict and both commits succeed. This is the anomaly
\* that snapshot reads allow and that normal reads, above, block.

WriteSkewSnapshotReadsNext ==
    \/ /\ step = 0 /\ Begin(t1) /\ step' = 1
    \/ /\ step = 1 /\ Begin(t2) /\ step' = 2
    \/ /\ step = 2 /\ SnapshotRead(t1, k2) /\ step' = 3
    \/ /\ step = 3 /\ SnapshotRead(t2, k1) /\ step' = 4
    \/ /\ step = 4 /\ Write(t1, k1, v1) /\ step' = 5
    \/ /\ step = 5 /\ Write(t2, k2, v2) /\ step' = 6
    \/ /\ step = 6 /\ Commit(t1) /\ step' = 7
    \/ /\ step = 7 /\ Commit(t2) /\ step' = 8

WriteSkewSnapshotReadsSpec == TestInit /\ [][WriteSkewSnapshotReadsNext]_TestVars /\ WF_TestVars(WriteSkewSnapshotReadsNext)

WriteSkewSnapshotReadsExpected ==
    step = 8 => /\ txn[t1].status = "committed"
                /\ txn[t2].status = "committed"

WriteSkewSnapshotReadsReachesEnd == <>(step = 8)

-----------------------------------------------------------------------------
\* Blind writes: t1 and t2 write disjoint keys with no reads at all. Disjoint
\* writes never conflict, so both commit.

BlindWritesNext ==
    \/ /\ step = 0 /\ Begin(t1) /\ step' = 1
    \/ /\ step = 1 /\ Begin(t2) /\ step' = 2
    \/ /\ step = 2 /\ Write(t1, k1, v1) /\ step' = 3
    \/ /\ step = 3 /\ Write(t2, k2, v2) /\ step' = 4
    \/ /\ step = 4 /\ Commit(t1) /\ step' = 5
    \/ /\ step = 5 /\ Commit(t2) /\ step' = 6

BlindWritesSpec == TestInit /\ [][BlindWritesNext]_TestVars /\ WF_TestVars(BlindWritesNext)

BlindWritesExpected ==
    step = 6 => /\ txn[t1].status = "committed"
                /\ txn[t2].status = "committed"
                /\ Len(store) = 3

BlindWritesReachesEnd == <>(step = 6)

-----------------------------------------------------------------------------
\* Read-your-writes: a read after a write on the same key sees the write, not
\* the stored snapshot.

ReadYourWritesNext ==
    \/ /\ step = 0 /\ Begin(t1) /\ step' = 1
    \/ /\ step = 1 /\ Write(t1, k1, v1) /\ step' = 2
    \/ /\ step = 2 /\ Read(t1, k1) /\ step' = 3

ReadYourWritesSpec == TestInit /\ [][ReadYourWritesNext]_TestVars /\ WF_TestVars(ReadYourWritesNext)

ReadYourWritesExpected ==
    step = 3 => /\ observed[t1][k1].seen
                /\ observed[t1][k1].value = v1
                /\ observed[t1][k1].fromBuffer

ReadYourWritesReachesEnd == <>(step = 3)

-----------------------------------------------------------------------------
\* Clear: t2 clears k1, which t1's earlier commit had set to a value; the
\* final store must show k1 Absent. A read right after that clear, in the
\* same transaction, must see Absent through the observed map. A clear on
\* k2 followed by a write to k2 in the same transaction must keep the write.

ClearKeyNext ==
    \/ /\ step = 0 /\ Begin(t1) /\ step' = 1
    \/ /\ step = 1 /\ Write(t1, k1, v1) /\ step' = 2
    \/ /\ step = 2 /\ Write(t1, k2, v1) /\ step' = 3
    \/ /\ step = 3 /\ Commit(t1) /\ step' = 4
    \/ /\ step = 4 /\ Begin(t2) /\ step' = 5
    \/ /\ step = 5 /\ Clear(t2, k1) /\ step' = 6
    \/ /\ step = 6 /\ Read(t2, k1) /\ step' = 7
    \/ /\ step = 7 /\ Clear(t2, k2) /\ step' = 8
    \/ /\ step = 8 /\ Write(t2, k2, v2) /\ step' = 9
    \/ /\ step = 9 /\ Commit(t2) /\ step' = 10

ClearKeySpec == TestInit /\ [][ClearKeyNext]_TestVars /\ WF_TestVars(ClearKeyNext)

ClearKeyExpected ==
    step = 10 => /\ txn[t1].status = "committed"
                 /\ txn[t2].status = "committed"
                 /\ observed[t2][k1].seen
                 /\ observed[t2][k1].value = Absent
                 /\ observed[t2][k1].fromBuffer
                 /\ Len(store) = 3
                 /\ store[3][k1] = Absent
                 /\ store[3][k2] = v2
                 /\ history[2].writes = (k1 :> Absent @@ k2 :> v2)

ClearKeyReachesEnd == <>(step = 10)

-----------------------------------------------------------------------------
\* Aborted transaction: an abort after a write leaves the store and the
\* commit history unchanged, and a later transaction sees none of it. t2
\* begins after t1's abort, reads k1 (must see the pre-abort value, Absent,
\* not t1's discarded write), then writes and commits k2; the final store and
\* history must hold only t2's commit.

AbortedNoTraceNext ==
    \/ /\ step = 0 /\ Begin(t1) /\ step' = 1
    \/ /\ step = 1 /\ Write(t1, k1, v1) /\ step' = 2
    \/ /\ step = 2 /\ Abort(t1) /\ step' = 3
    \/ /\ step = 3 /\ Begin(t2) /\ step' = 4
    \/ /\ step = 4 /\ Read(t2, k1) /\ step' = 5
    \/ /\ step = 5 /\ Write(t2, k2, v2) /\ step' = 6
    \/ /\ step = 6 /\ Commit(t2) /\ step' = 7

AbortedNoTraceSpec == TestInit /\ [][AbortedNoTraceNext]_TestVars /\ WF_TestVars(AbortedNoTraceNext)

AbortedNoTraceExpected ==
    step = 7 => /\ txn[t1].status = "aborted"
                /\ txn[t2].status = "committed"
                /\ observed[t2][k1].seen
                /\ observed[t2][k1].value = Absent
                /\ Len(store) = 2
                /\ store[2][k1] = Absent
                /\ store[2][k2] = v2
                /\ Len(history) = 1
                /\ history[1].txn = t2
                /\ history[1].readSet = {k1}
                /\ history[1].writes = (k2 :> v2)
                /\ history[1].writeConflictKeys = {}

AbortedNoTraceReachesEnd == <>(step = 7)

-----------------------------------------------------------------------------
\* Range read conflict: t1's range read covers k2 without naming it in a
\* point read; t2's write to k2 still conflicts with it.

RangeReadConflictNext ==
    \/ /\ step = 0 /\ Begin(t1) /\ step' = 1
    \/ /\ step = 1 /\ Begin(t2) /\ step' = 2
    \/ /\ step = 2 /\ RangeRead(t1, k1, k2) /\ step' = 3
    \/ /\ step = 3 /\ Write(t2, k2, v2) /\ step' = 4
    \/ /\ step = 4 /\ Commit(t2) /\ step' = 5
    \/ /\ step = 5 /\ Write(t1, k1, v1) /\ step' = 6
    \/ /\ step = 6 /\ Commit(t1) /\ step' = 7

RangeReadConflictSpec == TestInit /\ [][RangeReadConflictNext]_TestVars /\ WF_TestVars(RangeReadConflictNext)

RangeReadConflictExpected ==
    step = 7 => /\ txn[t1].status = "aborted"
                /\ txn[t2].status = "committed"
                /\ Len(store) = 2

RangeReadConflictReachesEnd == <>(step = 7)

-----------------------------------------------------------------------------
\* Range bounds: a range read/clear over [k1, k2] must ignore k3 but include
\* k2. t1's range read, retaken after a conflict abort, proves both: the
\* first commit aborts on k2's write, the second commits despite k3's write.
\* A RangeKeys ignoring lo/hi would abort the second commit too.

RangeBoundsConflictNext ==
    \/ /\ step = 0 /\ Begin(t1) /\ step' = 1
    \/ /\ step = 1 /\ RangeRead(t1, k1, k2) /\ step' = 2
    \/ /\ step = 2 /\ Begin(t2) /\ step' = 3
    \/ /\ step = 3 /\ Write(t2, k2, v1) /\ step' = 4
    \/ /\ step = 4 /\ Commit(t2) /\ step' = 5
    \/ /\ step = 5 /\ Write(t1, k1, v2) /\ step' = 6
    \/ /\ step = 6 /\ Commit(t1) /\ step' = 7
    \/ /\ step = 7 /\ Retry(t1) /\ step' = 8
    \/ /\ step = 8 /\ RangeRead(t1, k1, k2) /\ step' = 9
    \/ /\ step = 9 /\ Begin(t3) /\ step' = 10
    \/ /\ step = 10 /\ Write(t3, k3, v2) /\ step' = 11
    \/ /\ step = 11 /\ Commit(t3) /\ step' = 12
    \/ /\ step = 12 /\ Write(t1, k1, v1) /\ step' = 13
    \/ /\ step = 13 /\ Commit(t1) /\ step' = 14

RangeBoundsConflictSpec == TestInit /\ [][RangeBoundsConflictNext]_TestVars /\ WF_TestVars(RangeBoundsConflictNext)

RangeBoundsConflictExpected ==
    step = 14 => /\ txn[t1].status = "committed"
                 /\ txn[t2].status = "committed"
                 /\ txn[t3].status = "committed"
                 /\ aborts = 1

RangeBoundsConflictReachesEnd == <>(step = 14)

-----------------------------------------------------------------------------
\* Range bounds, lower edge: a range read over [k2, k3] must ignore k1, just
\* below lo, but conflict with k2, lo itself. t1's range read, retaken after
\* a conflict abort, proves both: the first commit aborts on k2's write, the
\* second commits despite k1's write. A RangeKeys dropping its lower bound
\* would conflict on the second commit too.

RangeBoundsLowerConflictNext ==
    \/ /\ step = 0 /\ Begin(t1) /\ step' = 1
    \/ /\ step = 1 /\ RangeRead(t1, k2, k3) /\ step' = 2
    \/ /\ step = 2 /\ Begin(t2) /\ step' = 3
    \/ /\ step = 3 /\ Write(t2, k2, v1) /\ step' = 4
    \/ /\ step = 4 /\ Commit(t2) /\ step' = 5
    \/ /\ step = 5 /\ Write(t1, k3, v2) /\ step' = 6
    \/ /\ step = 6 /\ Commit(t1) /\ step' = 7
    \/ /\ step = 7 /\ Retry(t1) /\ step' = 8
    \/ /\ step = 8 /\ RangeRead(t1, k2, k3) /\ step' = 9
    \/ /\ step = 9 /\ Begin(t3) /\ step' = 10
    \/ /\ step = 10 /\ Write(t3, k1, v1) /\ step' = 11
    \/ /\ step = 11 /\ Commit(t3) /\ step' = 12
    \/ /\ step = 12 /\ Write(t1, k3, v1) /\ step' = 13
    \/ /\ step = 13 /\ Commit(t1) /\ step' = 14

RangeBoundsLowerConflictSpec == TestInit /\ [][RangeBoundsLowerConflictNext]_TestVars /\ WF_TestVars(RangeBoundsLowerConflictNext)

RangeBoundsLowerConflictExpected ==
    step = 14 => /\ txn[t1].status = "committed"
                 /\ txn[t2].status = "committed"
                 /\ txn[t3].status = "committed"
                 /\ aborts = 1
                 /\ Len(store) = 4
                 /\ store[4][k1] = v1
                 /\ store[4][k2] = v1
                 /\ store[4][k3] = v1

RangeBoundsLowerConflictReachesEnd == <>(step = 14)

-----------------------------------------------------------------------------
\* Range clear conflict: t2's range clear covers k2 without writing it with a
\* point Clear; t1's earlier point read of k2 still conflicts with it.

ClearRangeConflictNext ==
    \/ /\ step = 0 /\ Begin(t1) /\ step' = 1
    \/ /\ step = 1 /\ Read(t1, k2) /\ step' = 2
    \/ /\ step = 2 /\ Begin(t2) /\ step' = 3
    \/ /\ step = 3 /\ ClearRange(t2, k1, k2) /\ step' = 4
    \/ /\ step = 4 /\ Commit(t2) /\ step' = 5
    \/ /\ step = 5 /\ Write(t1, k1, v1) /\ step' = 6
    \/ /\ step = 6 /\ Commit(t1) /\ step' = 7

ClearRangeConflictSpec == TestInit /\ [][ClearRangeConflictNext]_TestVars /\ WF_TestVars(ClearRangeConflictNext)

ClearRangeConflictExpected ==
    step = 7 => /\ txn[t1].status = "aborted"
                /\ txn[t2].status = "committed"
                /\ Len(store) = 2

ClearRangeConflictReachesEnd == <>(step = 7)

-----------------------------------------------------------------------------
\* Snapshot range read: the same script as RangeReadConflict, but t1's range
\* read is a snapshot read; it adds no conflict, so both commits succeed,
\* unlike the point-conflicting RangeReadConflict scenario above.

SnapshotRangeReadNext ==
    \/ /\ step = 0 /\ Begin(t1) /\ step' = 1
    \/ /\ step = 1 /\ Begin(t2) /\ step' = 2
    \/ /\ step = 2 /\ SnapshotRangeRead(t1, k1, k2) /\ step' = 3
    \/ /\ step = 3 /\ Write(t2, k2, v2) /\ step' = 4
    \/ /\ step = 4 /\ Commit(t2) /\ step' = 5
    \/ /\ step = 5 /\ Write(t1, k1, v1) /\ step' = 6
    \/ /\ step = 6 /\ Commit(t1) /\ step' = 7

SnapshotRangeReadSpec == TestInit /\ [][SnapshotRangeReadNext]_TestVars /\ WF_TestVars(SnapshotRangeReadNext)

SnapshotRangeReadExpected ==
    step = 7 => /\ txn[t1].status = "committed"
                /\ txn[t2].status = "committed"
                /\ Len(store) = 3

SnapshotRangeReadReachesEnd == <>(step = 7)

-----------------------------------------------------------------------------
\* Explicit read conflict: t1 adds a read conflict on k2 with AddReadConflict,
\* never reading it; t2's write to k2 still conflicts with it, the same as a
\* real range read would (RangeReadConflict above).

AddReadConflictNext ==
    \/ /\ step = 0 /\ Begin(t1) /\ step' = 1
    \/ /\ step = 1 /\ Begin(t2) /\ step' = 2
    \/ /\ step = 2 /\ AddReadConflict(t1, k2, k2) /\ step' = 3
    \/ /\ step = 3 /\ Write(t2, k2, v2) /\ step' = 4
    \/ /\ step = 4 /\ Commit(t2) /\ step' = 5
    \/ /\ step = 5 /\ Write(t1, k1, v1) /\ step' = 6
    \/ /\ step = 6 /\ Commit(t1) /\ step' = 7

AddReadConflictSpec == TestInit /\ [][AddReadConflictNext]_TestVars /\ WF_TestVars(AddReadConflictNext)

AddReadConflictExpected ==
    step = 7 => /\ txn[t1].status = "aborted"
                /\ txn[t2].status = "committed"
                /\ Len(store) = 2

AddReadConflictReachesEnd == <>(step = 7)

-----------------------------------------------------------------------------
\* Explicit write conflict: t2 marks k1 as a write conflict with
\* AddWriteConflict, never changing its value; t1's earlier read of k1 still
\* conflicts with it, and the store value t2 leaves behind is unchanged.

AddWriteConflictNext ==
    \/ /\ step = 0 /\ Begin(t1) /\ step' = 1
    \/ /\ step = 1 /\ Begin(t2) /\ step' = 2
    \/ /\ step = 2 /\ Read(t1, k1) /\ step' = 3
    \/ /\ step = 3 /\ AddWriteConflict(t2, k1, k1) /\ step' = 4
    \/ /\ step = 4 /\ Commit(t2) /\ step' = 5
    \/ /\ step = 5 /\ Write(t1, k2, v1) /\ step' = 6
    \/ /\ step = 6 /\ Commit(t1) /\ step' = 7

AddWriteConflictSpec == TestInit /\ [][AddWriteConflictNext]_TestVars /\ WF_TestVars(AddWriteConflictNext)

AddWriteConflictExpected ==
    step = 7 => /\ txn[t1].status = "aborted"
                /\ txn[t2].status = "committed"
                /\ Len(store) = 2
                /\ store[2][k1] = Absent

AddWriteConflictReachesEnd == <>(step = 7)

-----------------------------------------------------------------------------
\* Unknown result, applied: t1 reads k1 and writes v1, and its commit applies
\* but reports an unknown result. Its retry reads k1 again, now seeing its
\* own first attempt's v1, writes v2, and commits: t1 is in history twice.
\* A transaction body that is not idempotent gets applied twice.

UnknownCommitAppliedNext ==
    \/ /\ step = 0 /\ Begin(t1) /\ step' = 1
    \/ /\ step = 1 /\ Read(t1, k1) /\ step' = 2
    \/ /\ step = 2 /\ Write(t1, k1, v1) /\ step' = 3
    \/ /\ step = 3 /\ CommitUnknownApplied(t1) /\ step' = 4
    \/ /\ step = 4 /\ Retry(t1) /\ step' = 5
    \/ /\ step = 5 /\ Read(t1, k1) /\ step' = 6
    \/ /\ step = 6 /\ Write(t1, k1, v2) /\ step' = 7
    \/ /\ step = 7 /\ Commit(t1) /\ step' = 8

UnknownCommitAppliedSpec == TestInit /\ [][UnknownCommitAppliedNext]_TestVars /\ WF_TestVars(UnknownCommitAppliedNext)

UnknownCommitAppliedExpected ==
    /\ step = 4 => /\ txn[t1].status = "unknown"
                   /\ Len(store) = 2
    /\ step = 8 => /\ txn[t1].status = "committed"
                   /\ Len(history) = 2
                   /\ history[1].txn = t1 /\ history[2].txn = t1
                   /\ observed[t1][k1].value = v1
                   /\ store[3][k1] = v2
                   /\ ~CommitsAtMostOnce

UnknownCommitAppliedReachesEnd == <>(step = 8)

-----------------------------------------------------------------------------
\* Unknown result, not applied: the same script, but the first commit does
\* not apply. The retry sees k1 still Absent and commits once.

UnknownCommitNotAppliedNext ==
    \/ /\ step = 0 /\ Begin(t1) /\ step' = 1
    \/ /\ step = 1 /\ Read(t1, k1) /\ step' = 2
    \/ /\ step = 2 /\ Write(t1, k1, v1) /\ step' = 3
    \/ /\ step = 3 /\ CommitUnknownNotApplied(t1) /\ step' = 4
    \/ /\ step = 4 /\ Retry(t1) /\ step' = 5
    \/ /\ step = 5 /\ Read(t1, k1) /\ step' = 6
    \/ /\ step = 6 /\ Write(t1, k1, v2) /\ step' = 7
    \/ /\ step = 7 /\ Commit(t1) /\ step' = 8

UnknownCommitNotAppliedSpec == TestInit /\ [][UnknownCommitNotAppliedNext]_TestVars /\ WF_TestVars(UnknownCommitNotAppliedNext)

UnknownCommitNotAppliedExpected ==
    /\ step = 4 => /\ txn[t1].status = "unknown"
                   /\ Len(store) = 1
    /\ step = 8 => /\ txn[t1].status = "committed"
                   /\ Len(history) = 1
                   /\ observed[t1][k1].value = Absent
                   /\ store[2][k1] = v2
                   /\ CommitsAtMostOnce

UnknownCommitNotAppliedReachesEnd == <>(step = 8)

=============================================================================
