------------------------- MODULE SynchronizedSession -------------------------
(* SynchronizedSession and SynchronizedSessionRunner over the FDBTransaction
   model: sessions contend for one lock by transaction, and only the holder may
   commit work. *)

EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Sessions,      \* session ids; a session initializes at most once
    Txns,          \* transaction slots; each runs one program, retrying on conflict
    LockKey,       \* the session id key of the lock subspace
    LeaseKey,      \* the lease end time key; ordered right after LockKey
    DataKey,       \* the key the guarded work writes
    LeaseValue,    \* stands for every lease end time: expiry is modelled as arbitrary
    NoSession,     \* the session of a transaction outside any session
    AllowEndAny,   \* whether a transaction may run endAnySession
    WorkLockRead,  \* "normal" or "snapshot": how a work transaction reads the lock
    InitLockRead,  \* "normal" or "snapshot": how initialization reads the lock
    MaxAborts      \* TLC bound on aborts

ASSUME
    /\ NoSession \notin Sessions
    /\ AllowEndAny \in BOOLEAN
    /\ WorkLockRead \in {"normal", "snapshot"}
    /\ InitLockRead \in {"normal", "snapshot"}
    /\ Cardinality({LockKey, LeaseKey, DataKey}) = 3

VARIABLES store, history, txn, aborts, observed,  \* FDBTransaction state
          role,    \* role[t]: the program t runs and for which session
          pc,      \* pc[t]: next step of t's program; 0 when not running
          sess,    \* sess[s]: "new", "active", "lost" (lost the lock), "ended" (never held)
          failed   \* transactions that ended with SynchronizedSessionLockedException

vars == <<store, history, txn, aborts, observed, role, pc, sess, failed>>

\* Lease expiry is arbitrary here, not clock based, so safety is checked for
\* every possible clock; the Java class does not depend on synchronized clocks.
FDB == INSTANCE FDBTransaction
    WITH Keys <- {LockKey, LeaseKey, DataKey},
         Values <- Sessions \cup {LeaseValue},
         KeyOrder <- <<LockKey, LeaseKey, DataKey>>

Kinds == {"init", "work", "release", "endAny"}
NoRole == [kind |-> "none", session |-> NoSession]
Roles == [kind: Kinds \cup {"none"}, session: Sessions \cup {NoSession}]
SessionStates == {"new", "active", "lost", "ended"}

TypeOK ==
    /\ FDB!TypeOK
    /\ role \in [Txns -> Roles]
    /\ pc \in [Txns -> 0 .. 5]
    /\ sess \in [Sessions -> SessionStates]
    /\ failed \subseteq Txns

Init ==
    /\ FDB!Init
    /\ role = [t \in Txns |-> NoRole]
    /\ pc = [t \in Txns |-> 0]
    /\ sess = [s \in Sessions |-> "new"]
    /\ failed = {}

-----------------------------------------------------------------------------
\* Transaction programs

\* What t's earlier reads saw.
SeenLock(t) == observed[t][LockKey].value
SeenLease(t) == observed[t][LeaseKey].value

GoTo(t, n) == pc' = [pc EXCEPT ![t] = n]

\* Starts a program for session s. Only a new session initializes, and only
\* once; work and release need a session whose initialization committed.
CanStart(kind, s) ==
    CASE kind = "init" ->
            /\ s \in Sessions
            /\ sess[s] = "new"
            /\ ~ \E u \in Txns : role[u] = [kind |-> "init", session |-> s]
      [] kind \in {"work", "release"} ->
            /\ s \in Sessions
            /\ sess[s] \in {"active", "lost"}
      [] kind = "endAny" -> AllowEndAny /\ s = NoSession

BeginTxn(t, kind, s) ==
    /\ role[t] = NoRole
    /\ CanStart(kind, s)
    /\ FDB!Begin(t)
    /\ role' = [role EXCEPT ![t] = [kind |-> kind, session |-> s]]
    /\ GoTo(t, 1)
    /\ UNCHANGED <<sess, failed>>

\* A SynchronizedSessionLockedException: the transaction aborts for good and
\* the session ends. A conflict abort is different: the runner retries.
FailTxn(t) ==
    /\ FDB!Abort(t)
    /\ failed' = failed \cup {t}
    /\ sess' = [sess EXCEPT ![role[t].session] =
                    IF role[t].kind = "init" THEN "ended" ELSE "lost"]
    /\ GoTo(t, 0)
    /\ UNCHANGED role

CommitStep(t) ==
    /\ FDB!Commit(t)
    /\ pc' = [pc EXCEPT ![t] = IF txn'[t].status = "committed" THEN 0 ELSE pc[t]]
    /\ sess' = IF txn'[t].status = "committed" /\ role[t].kind = "init"
               THEN [sess EXCEPT ![role[t].session] = "active"]
               ELSE sess
    /\ UNCHANGED <<role, failed>>

RetryTxn(t) ==
    /\ role[t] # NoRole
    /\ t \notin failed
    /\ FDB!Retry(t)
    /\ GoTo(t, 1)
    /\ UNCHANGED <<role, sess, failed>>

ReadLock(t, mode) ==
    IF mode = "normal" THEN FDB!Read(t, LockKey) ELSE FDB!SnapshotRead(t, LockKey)

\* A step that only moves the program counter.
Skip(t, n) ==
    /\ GoTo(t, n)
    /\ UNCHANGED <<store, history, txn, aborts, observed, role, sess, failed>>

\* initializeSessionAsync: read the lock, snapshot-read the lease, then take
\* the lock if it is free, has no lease, or its lease may have expired.
InitTake(t) ==
    /\ FDB!Write(t, LockKey, role[t].session)
    /\ GoTo(t, 4)
    /\ UNCHANGED <<role, sess, failed>>

InitDecide(t) ==
    LET s == role[t].session
        lock == SeenLock(t)
        lease == SeenLease(t)
    IN  \/ lock = FDB!Absent /\ InitTake(t)
        \/ lock = s /\ FailTxn(t)
        \/ lock # FDB!Absent /\ lock # s /\ lease = FDB!Absent /\ InitTake(t)
        \/ lock # FDB!Absent /\ lock # s /\ lease # FDB!Absent /\ (InitTake(t) \/ FailTxn(t))

InitStep(t) ==
    \/ pc[t] = 1 /\ ReadLock(t, InitLockRead) /\ GoTo(t, 2) /\ UNCHANGED <<role, sess, failed>>
    \/ pc[t] = 2 /\ FDB!SnapshotRead(t, LeaseKey) /\ GoTo(t, 3) /\ UNCHANGED <<role, sess, failed>>
    \/ pc[t] = 3 /\ InitDecide(t)
    \/ pc[t] = 4 /\ FDB!Write(t, LeaseKey, LeaseValue) /\ GoTo(t, 5)
                 /\ UNCHANGED <<role, sess, failed>>
    \/ pc[t] = 5 /\ CommitStep(t)

\* checkLockAsync, the work, then updateLockSessionLeaseEndTime. The lease
\* write is a blind write, so work transactions of one session never conflict.
WorkStep(t) ==
    \/ pc[t] = 1 /\ ReadLock(t, WorkLockRead) /\ GoTo(t, 2) /\ UNCHANGED <<role, sess, failed>>
    \/ pc[t] = 2 /\ SeenLock(t) = role[t].session /\ Skip(t, 3)
    \/ pc[t] = 2 /\ SeenLock(t) # role[t].session /\ FailTxn(t)
    \/ pc[t] = 3 /\ FDB!Write(t, DataKey, role[t].session) /\ GoTo(t, 4)
                 /\ UNCHANGED <<role, sess, failed>>
    \/ pc[t] = 4 /\ FDB!Write(t, LeaseKey, LeaseValue) /\ GoTo(t, 5)
                 /\ UNCHANGED <<role, sess, failed>>
    \/ pc[t] = 5 /\ CommitStep(t)

\* releaseLock: clear the lock subspace only if this session still holds it.
ReleaseStep(t) ==
    \/ pc[t] = 1 /\ FDB!Read(t, LockKey) /\ GoTo(t, 2) /\ UNCHANGED <<role, sess, failed>>
    \/ pc[t] = 2 /\ SeenLock(t) = role[t].session
                 /\ FDB!ClearRange(t, LockKey, LeaseKey) /\ GoTo(t, 3)
                 /\ UNCHANGED <<role, sess, failed>>
    \/ pc[t] = 2 /\ SeenLock(t) # role[t].session /\ Skip(t, 3)
    \/ pc[t] = 3 /\ CommitStep(t)

\* endAnySession: an unconditional clear of the lock subspace.
EndAnyStep(t) ==
    \/ pc[t] = 1 /\ FDB!ClearRange(t, LockKey, LeaseKey) /\ GoTo(t, 2)
                 /\ UNCHANGED <<role, sess, failed>>
    \/ pc[t] = 2 /\ CommitStep(t)

Next ==
    \E t \in Txns :
        \/ \E kind \in Kinds, s \in Sessions \cup {NoSession} : BeginTxn(t, kind, s)
        \/ /\ txn[t].status = "active"
           /\ \/ role[t].kind = "init" /\ InitStep(t)
              \/ role[t].kind = "work" /\ WorkStep(t)
              \/ role[t].kind = "release" /\ ReleaseStep(t)
              \/ role[t].kind = "endAny" /\ EndAnyStep(t)
        \/ RetryTxn(t)

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* TLC configuration helpers

\* Txns and Sessions are interchangeable until a role is assigned.
Perms == Permutations(Txns) \cup Permutations(Sessions)

BoundedAborts == aborts <= MaxAborts

-----------------------------------------------------------------------------
\* Properties

\* The FDBTransaction invariants, kept so a model slip shows up here too.
BaseMonotonicVersions == FDB!MonotonicVersions
BaseSerializableHistory == FDB!SerializableHistory
BaseSnapshotConsistency == FDB!SnapshotConsistency

WorkCommits == {i \in 1 .. Len(history) : role[history[i].txn].kind = "work"}
InitCommits == {i \in 1 .. Len(history) : role[history[i].txn].kind = "init"}
CommitSession(i) == role[history[i].txn].session

\* Mutual exclusion: a work transaction commits only while its own session
\* holds the lock. history[i] commits to store[i + 1], so store[i] is the
\* version it replaced.
WorkUnderLock ==
    \A i \in WorkCommits : store[i][LockKey] = CommitSession(i)

\* The same fact seen from the data: whichever session wrote DataKey held
\* the lock in the version it replaced.
DataWritesUnderLock ==
    \A v \in 2 .. Len(store) :
        store[v][DataKey] # store[v - 1][DataKey] => store[v][DataKey] = store[v - 1][LockKey]

\* A session that lost the lock never holds it again: new sessions get new ids.
LockNeverReturns ==
    \A s \in Sessions :
        \A i, j, k \in 1 .. Len(store) :
            (i < j /\ j < k /\ store[i][LockKey] = s /\ store[k][LockKey] = s) =>
                store[j][LockKey] = s

\* Work commits never interleave between sessions: a session's commits are
\* contiguous among all work commits.
NoInterleavedSessions ==
    \A i, j, k \in WorkCommits :
        (i < j /\ j < k /\ CommitSession(i) = CommitSession(k)) =>
            CommitSession(j) = CommitSession(i)

\* A successful initialization replaced the lock it read: no other commit
\* changed the lock between its read version and its own commit.
InitDecisionCurrent ==
    \A i \in InitCommits :
        store[history[i].readVersion][LockKey] = store[i][LockKey]

-----------------------------------------------------------------------------
\* Reachability witnesses: each is expected to FAIL, which shows the
\* interesting interleaving is reachable and the checks above are not vacuous.

NoTakeoverHappened ==
    ~ \E i, j \in 1 .. Len(store) :
        /\ i < j
        /\ store[i][LockKey] \in Sessions
        /\ store[j][LockKey] \in Sessions
        /\ store[i][LockKey] # store[j][LockKey]

NoWorkerLostLock == \A t \in failed : role[t].kind # "work"

NoWorkConflictAbort ==
    \A t \in Txns : ~ (role[t].kind = "work" /\ txn[t].status = "aborted" /\ t \notin failed)

=============================================================================
