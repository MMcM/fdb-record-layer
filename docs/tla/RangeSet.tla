---------------------------- MODULE RangeSet ----------------------------
(* The RangeSet data structure of fdb-extensions over the FDBTransaction model: a set of key ranges stored as begin -> end entries, with insertRange, contains, missingRanges, and clear running in concurrent transactions. *)

EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANTS
    Txns,                   \* transaction slots; each runs one program, retrying on conflict
    NumPoints,              \* the key space is the points 0 .. NumPoints - 1; a range is [b, e) with 0 <= b < e <= NumPoints
    MissingLimit,           \* the limit that a missingRanges program passes
    ContainsMode,           \* "normal", "snapshot", or "snapshotThenConflict" (addReadConflictKey after a snapshot check)
    MissingConflict,        \* whether missingRanges and the chunk add the read conflict range
    InsertReadConflict,     \* whether insertRange adds the read conflict range [begin, end)
    InsertWriteConflict,    \* whether insertRange adds a write conflict range for what it adds
    ConsolidateConflict,    \* whether the consolidating insert adds a read conflict on the entry it extends
    WithClear,              \* whether a program may clear the set
    MaxAborts               \* TLC bound on aborts

ASSUME
    /\ NumPoints \in 2 .. 4
    /\ MissingLimit \in 1 .. 9
    /\ ContainsMode \in {"normal", "snapshot", "snapshotThenConflict"}
    /\ {MissingConflict, InsertReadConflict, InsertWriteConflict, ConsolidateConflict, WithClear}
         \subseteq BOOLEAN

VARIABLES store, history, txn, aborts, observed,  \* FDBTransaction state
          role,    \* role[t]: the program t runs
          pc,      \* pc[t]: the next step of t's program
          aux      \* aux[t]: values a program computed: the result, the gaps to write, the chunk range

vars == <<store, history, txn, aborts, observed, role, pc, aux>>
fdbVars == <<store, history, txn, aborts, observed>>

Points == 0 .. NumPoints - 1
N == NumPoints

\* The entry of a range that begins at point b: its key is the packed begin and
\* its value is the end. Each key is a tuple of strings, or a string and a transaction.
SK(b) == <<"K", ToString(b)>>
OK(t) == <<"O", t>>               \* a write that depends on a result, to make a commit conflict-checked

TxnSeq == CHOOSE s \in [1 .. Cardinality(Txns) -> Txns] :
    \A i, j \in DOMAIN s : i # j => s[i] # s[j]

KeyOrder == [i \in 1 .. N |-> SK(i - 1)] \o [j \in 1 .. Cardinality(Txns) |-> OK(TxnSeq[j])]

AllKeys == {KeyOrder[j] : j \in DOMAIN KeyOrder}

FDB == INSTANCE FDBTransaction
    WITH Keys <- AllKeys,
         Values <- {ToString(e) : e \in 1 .. N} \cup {"1"},
         KeyOrder <- KeyOrder

Absent == FDB!Absent

NumOf(s) == CHOOSE e \in 1 .. N : ToString(e) = s

\* The program of a transaction. For an insert, a is the begin, z the end and f
\* requireEmpty. For contains, a is the point. For missing, a and z are the bounds.
Progs ==
    {[kind |-> "insert", a |-> b, z |-> e, f |-> r] : b \in Points, e \in 1 .. N, r \in BOOLEAN}
    \cup {[kind |-> "contains", a |-> c, z |-> 0, f |-> FALSE] : c \in Points}
    \cup {[kind |-> "missing", a |-> b, z |-> e, f |-> FALSE] : b \in Points, e \in 1 .. N}
    \* The indexer's chunk: the first missing range, then an insert into it with requireEmpty.
    \cup {[kind |-> "chunk", a |-> 0, z |-> N, f |-> TRUE]}
    \cup (IF WithClear THEN {[kind |-> "clear", a |-> 0, z |-> N, f |-> FALSE]} ELSE {})
NoRole == [kind |-> "none", a |-> 0, z |-> 0, f |-> FALSE]
ValidProg(p) == p.kind \in {"contains", "chunk", "clear", "none"} \/ p.a < p.z

NoAux == [res |-> "", n |-> 0, gaps |-> <<>>, idx |-> 0, ib |-> 0, ie |-> 0]

PcValues == {"idle", "done",
             "i_rc", "i_before", "i_after", "i_decide", "i_cons", "i_wr", "i_wc", "i_gw", "i_gwc",
             "k_conf", "k_read", "k_decide", "k_late", "k_mark",
             "m_rc", "m_before", "m_after", "m_decide", "m_mark",
             "ch_rc", "ch_before", "ch_after", "ch_decide",
             "cl", "commit"}

TypeOK ==
    /\ FDB!TypeOK
    /\ role \in [Txns -> Progs \cup {NoRole}]
    /\ pc \in [Txns -> PcValues]

Init ==
    /\ store = <<[k \in AllKeys |-> Absent]>>
    /\ history = <<>>
    /\ txn = [t \in Txns |-> [status |-> "idle", readVersion |-> 1,
                               readSet |-> {}, writeBuffer |-> FDB!EmptyBuffer,
                               writeConflictKeys |-> {}]]
    /\ aborts = 0
    /\ observed = [t \in Txns |-> FDB!EmptyObserved]
    /\ role = [t \in Txns |-> NoRole]
    /\ pc = [t \in Txns |-> "idle"]
    /\ aux = [t \in Txns |-> NoAux]

-----------------------------------------------------------------------------
\* The algorithms. A view maps each point to the end of the entry that begins
\* there, or 0 if there is none; it covers only what a transaction has read.

Seen(t, k) == observed[t][k].value

\* The view of the points lo .. hi that t has read.
ViewOf(t, lo, hi) == [p \in Points |-> IF p \in lo .. hi /\ Seen(t, SK(p)) # Absent
                                        THEN NumOf(Seen(t, SK(p))) ELSE 0]

\* The last entry that begins at or before b, or -1.
BeforeKey(v, b) ==
    IF \E p \in 0 .. b : v[p] > 0 THEN CHOOSE p \in 0 .. b : v[p] > 0 /\ \A q \in p + 1 .. b : v[q] = 0
    ELSE -1

\* Where the scan of the gaps starts: after the entry before, if it reaches past b.
StartAt(v, b) ==
    IF BeforeKey(v, b) >= 0 /\ b < v[BeforeKey(v, b)] THEN v[BeforeKey(v, b)] ELSE b

\* The gaps that MissingRangeIterator finds, and that insertRange fills: walk
\* the entries that begin inside (b, e) in order.
RECURSIVE Walk(_, _, _, _)
Walk(v, cur, p, e) ==
    IF p > e - 1 THEN (IF cur < e THEN <<<<cur, e>>>> ELSE <<>>)
    ELSE IF v[p] = 0 THEN Walk(v, cur, p + 1, e)
    ELSE (IF cur < p THEN <<<<cur, p>>>> ELSE <<>>) \o Walk(v, v[p], p + 1, e)

Gaps(v, b, e) == Walk(v, StartAt(v, b), b + 1, e)

Trunc(s, n) == IF Len(s) <= n THEN s ELSE SubSeq(s, 1, n)

\* Results are strings so that TLC can compare the states of different transactions.
RECURSIVE Enc(_)
Enc(s) == IF s = <<>> THEN "" ELSE ToString(s[1][1]) \o "-" \o ToString(s[1][2]) \o ";" \o Enc(Tail(s))
YN(x) == IF x THEN "T" ELSE "F"

AfterAny(v, b, e) == \E p \in b + 1 .. e - 1 : v[p] > 0

\* The abstract set: the points that some entry covers.
Cov(v) == {c \in Points : \E b \in Points : v[b] > 0 /\ b <= c /\ c < v[b]}

FS(i) == [p \in Points |-> IF store[i][SK(p)] = Absent THEN 0 ELSE NumOf(store[i][SK(p)])]

\* The gaps of a set within [b, e), as a sequence in order, from the set alone.
AbsGapSet(S, b, e) ==
    {x \in (b .. e - 1) \X (b + 1 .. e) : x[1] < x[2]}
AbsGapSeq(S, b, e) ==
    LET gs == {x \in AbsGapSet(S, b, e) :
                /\ \A c \in x[1] .. x[2] - 1 : c \notin S
                /\ (x[1] = b \/ (x[1] - 1) \in S)
                /\ (x[2] = e \/ x[2] \in S)}
    IN  IF gs = {} THEN <<>>
        ELSE CHOOSE s \in [1 .. Cardinality(gs) -> gs] :
                /\ \A i, j \in DOMAIN s : i # j => s[i] # s[j]
                /\ \A i, j \in DOMAIN s : i < j => s[i][1] < s[j][1]

-----------------------------------------------------------------------------
\* Step helpers

Go(t, n) == pc' = [pc EXCEPT ![t] = n]
A(t) == aux[t]

Fdb(t, n) ==
    /\ Go(t, n)
    /\ UNCHANGED <<role, aux>>

Pure(t, n, a) ==
    /\ Go(t, n)
    /\ aux' = [aux EXCEPT ![t] = a]
    /\ UNCHANGED <<fdbVars, role>>

NoOp == UNCHANGED fdbVars

StartPc(kind) ==
    CASE kind = "insert" -> "i_rc"
      [] kind = "contains" -> "k_conf"
      [] kind = "missing" -> "m_rc"
      [] kind = "chunk" -> "ch_rc"
      [] kind = "clear" -> "cl"

BeginTxn(t, p) ==
    /\ role[t] = NoRole
    /\ ValidProg(p)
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
\* insertRange(begin, end, requireEmpty). For a chunk the range is in aux.

IP(t) == IF role[t].kind = "insert"
         THEN [b |-> role[t].a, e |-> role[t].z, req |-> role[t].f]
         ELSE [b |-> aux[t].ib, e |-> aux[t].ie, req |-> TRUE]

InsertStep(t) ==
    LET p == IP(t)
        v == ViewOf(t, 0, p.e - 1)
        bk == BeforeKey(v, p.b)
        covered == bk >= 0 /\ p.b < v[bk]
        gaps == Gaps(v, p.b, p.e)
        consolidate == bk >= 0 /\ v[bk] = p.b
        a == A(t)
    IN  \/ /\ pc[t] = "i_rc"
           /\ IF InsertReadConflict THEN FDB!AddReadConflict(t, SK(p.b), SK(p.e - 1)) ELSE NoOp
           /\ Fdb(t, "i_before")
        \/ /\ pc[t] = "i_before"
           /\ FDB!SnapshotRangeRead(t, SK(0), SK(p.b))
           /\ Fdb(t, "i_after")
        \/ /\ pc[t] = "i_after"
           /\ IF p.b + 1 <= p.e - 1 THEN FDB!SnapshotRangeRead(t, SK(p.b + 1), SK(p.e - 1)) ELSE NoOp
           /\ Fdb(t, "i_decide")
        \* requireEmpty: nothing may overlap; then one entry is written.
        \/ pc[t] = "i_decide" /\ p.req /\ (covered \/ AfterAny(v, p.b, p.e))
           /\ Pure(t, "commit", [a EXCEPT !.res = "F"])
        \/ pc[t] = "i_decide" /\ p.req /\ ~ (covered \/ AfterAny(v, p.b, p.e))
           /\ Pure(t, "i_cons", [a EXCEPT !.res = "T"])
        \* Otherwise: write each gap.
        \/ pc[t] = "i_decide" /\ ~ p.req /\ gaps = <<>> /\ Pure(t, "commit", [a EXCEPT !.res = "F"])
        \/ pc[t] = "i_decide" /\ ~ p.req /\ gaps # <<>>
           /\ Pure(t, "i_gw", [a EXCEPT !.res = "T", !.gaps = gaps, !.idx = 1])
        \/ /\ pc[t] = "i_cons"
           /\ IF consolidate /\ ConsolidateConflict THEN FDB!AddReadConflict(t, SK(bk), SK(bk)) ELSE NoOp
           /\ Fdb(t, "i_wr")
        \/ /\ pc[t] = "i_wr"
           /\ FDB!Write(t, IF consolidate THEN SK(bk) ELSE SK(p.b), ToString(p.e))
           /\ Fdb(t, "i_wc")
        \/ /\ pc[t] = "i_wc"
           /\ IF InsertWriteConflict THEN FDB!AddWriteConflict(t, SK(p.b), SK(p.e - 1)) ELSE NoOp
           /\ Fdb(t, "commit")
        \/ /\ pc[t] = "i_gw"
           /\ FDB!Write(t, SK(a.gaps[a.idx][1]), ToString(a.gaps[a.idx][2]))
           /\ Fdb(t, "i_gwc")
        \/ /\ pc[t] = "i_gwc"
           /\ IF InsertWriteConflict
              THEN FDB!AddWriteConflict(t, SK(a.gaps[a.idx][1]), SK(a.gaps[a.idx][2] - 1))
              ELSE NoOp
           /\ IF a.idx < Len(a.gaps)
              THEN /\ Go(t, "i_gw") /\ aux' = [aux EXCEPT ![t] = [a EXCEPT !.idx = a.idx + 1]]
              ELSE /\ Go(t, "commit") /\ UNCHANGED aux
           /\ UNCHANGED role

\* contains(key): a read conflict on the key alone, then a snapshot read of the
\* entry before it. Then a write that depends on the answer.

ContainsStep(t) ==
    LET c == role[t].a
        v == ViewOf(t, 0, c)
        bk == BeforeKey(v, c)
        a == A(t)
    IN  \/ /\ pc[t] = "k_conf"
           /\ IF ContainsMode = "normal" THEN FDB!AddReadConflict(t, SK(c), SK(c)) ELSE NoOp
           /\ Fdb(t, "k_read")
        \/ /\ pc[t] = "k_read" /\ FDB!SnapshotRangeRead(t, SK(0), SK(c)) /\ Fdb(t, "k_decide")
        \/ pc[t] = "k_decide" /\ Pure(t, "k_late", [a EXCEPT !.res = YN(bk >= 0 /\ c < v[bk])])
        \/ /\ pc[t] = "k_late"
           /\ IF ContainsMode = "snapshotThenConflict" THEN FDB!AddReadConflict(t, SK(c), SK(c)) ELSE NoOp
           /\ Fdb(t, "k_mark")
        \/ /\ pc[t] = "k_mark" /\ FDB!Write(t, OK(t), "1") /\ Fdb(t, "commit")

\* missingRanges(begin, end, limit): a read conflict range over [begin, end),
\* snapshot reads, then the gaps, cut at the limit.

MissingStep(t) ==
    LET b == role[t].a
        e == role[t].z
        v == ViewOf(t, 0, e - 1)
        a == A(t)
    IN  \/ /\ pc[t] = "m_rc"
           /\ IF MissingConflict THEN FDB!AddReadConflict(t, SK(b), SK(e - 1)) ELSE NoOp
           /\ Fdb(t, "m_before")
        \/ /\ pc[t] = "m_before" /\ FDB!SnapshotRangeRead(t, SK(0), SK(b)) /\ Fdb(t, "m_after")
        \/ /\ pc[t] = "m_after"
           /\ IF b + 1 <= e - 1 THEN FDB!SnapshotRangeRead(t, SK(b + 1), SK(e - 1)) ELSE NoOp
           /\ Fdb(t, "m_decide")
        \/ pc[t] = "m_decide" /\ Pure(t, "m_mark", [a EXCEPT !.res = Enc(Trunc(Gaps(v, b, e), MissingLimit)), !.n = Len(Trunc(Gaps(v, b, e), MissingLimit))])
        \/ /\ pc[t] = "m_mark" /\ FDB!Write(t, OK(t), "1") /\ Fdb(t, "commit")

\* The chunk: the first missing range of the whole key space, then an insert of
\* a prefix of it with requireEmpty, in the same transaction.

ChunkStep(t) ==
    LET v == ViewOf(t, 0, N - 1)
        gaps == Gaps(v, 0, N)
        a == A(t)
    IN  \/ /\ pc[t] = "ch_rc"
           /\ IF MissingConflict THEN FDB!AddReadConflict(t, SK(0), SK(N - 1)) ELSE NoOp
           /\ Fdb(t, "ch_before")
        \/ /\ pc[t] = "ch_before" /\ FDB!SnapshotRangeRead(t, SK(0), SK(0)) /\ Fdb(t, "ch_after")
        \/ /\ pc[t] = "ch_after"
           /\ IF N >= 2 THEN FDB!SnapshotRangeRead(t, SK(1), SK(N - 1)) ELSE NoOp
           /\ Fdb(t, "ch_decide")
        \/ pc[t] = "ch_decide" /\ gaps = <<>> /\ Pure(t, "commit", a)
        \/ /\ pc[t] = "ch_decide" /\ gaps # <<>>
           /\ \E h \in gaps[1][1] + 1 .. gaps[1][2] :
                Pure(t, "i_rc", [a EXCEPT !.ib = gaps[1][1], !.ie = h])

\* Clearing the set (RangeSet.clear) clears the subspace.
ClearStep(t) ==
    /\ pc[t] = "cl" /\ FDB!ClearRange(t, SK(0), SK(N - 1)) /\ Fdb(t, "commit")

Next ==
    \E t \in Txns :
        \/ \E p \in Progs : BeginTxn(t, p)
        \/ /\ txn[t].status = "active"
           /\ role[t] # NoRole
           /\ \/ role[t].kind \in {"insert", "chunk"} /\ pc[t] \in {"i_rc", "i_before", "i_after",
                  "i_decide", "i_cons", "i_wr", "i_wc", "i_gw", "i_gwc"} /\ InsertStep(t)
              \/ role[t].kind = "contains" /\ ContainsStep(t)
              \/ role[t].kind = "missing" /\ MissingStep(t)
              \/ role[t].kind = "chunk" /\ ChunkStep(t)
              \/ role[t].kind = "clear" /\ ClearStep(t)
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

\* The entries are valid and no two cover the same point.
Disjoint ==
    \A i \in 1 .. Len(store) :
        LET v == FS(i)
        IN  \A b \in Points :
                v[b] > 0 =>
                    /\ b < v[b]
                    /\ \A c \in Points : (c # b /\ v[c] > 0) => (v[c] <= b \/ c >= v[b])

Span(b, e) == b .. e - 1

\* The result that a committed transaction returned is the abstract operation
\* on the set at the version before its commit.
ResultCurrent ==
    \A i \in 1 .. Len(history) :
        LET t == history[i].txn
            r == role[t]
            S == Cov(FS(i))
        IN  CASE r.kind = "contains" -> aux[t].res = YN(r.a \in S)
              [] r.kind = "missing" -> aux[t].res = Enc(Trunc(AbsGapSeq(S, r.a, r.z), MissingLimit))
              [] r.kind = "insert" /\ r.f -> aux[t].res = YN(Span(r.a, r.z) \cap S = {})
              [] r.kind = "insert" /\ ~ r.f -> aux[t].res = YN(~ (Span(r.a, r.z) \subseteq S))
              [] OTHER -> TRUE

\* An insert that reports no change committed no write; it saw the set at its read version.
ReadOnlyInsertCurrent ==
    \A t \in Txns :
        (role[t].kind = "insert" /\ txn[t].status = "committed" /\ aux[t].res = "F") =>
            LET S == Cov(FS(txn[t].readVersion))
                r == role[t]
            IN  IF r.f THEN Span(r.a, r.z) \cap S # {} ELSE Span(r.a, r.z) \subseteq S

\* An insert adds its range to the set and nothing else.
InsertEffect ==
    \A i \in 1 .. Len(history) :
        LET t == history[i].txn
            r == role[t]
            S == Cov(FS(i))
            S2 == Cov(FS(i + 1))
        IN  CASE r.kind = "insert" -> S2 = S \cup Span(r.a, r.z)
              [] r.kind = "chunk" -> S2 = S \cup Span(aux[t].ib, aux[t].ie)
              [] r.kind \in {"contains", "missing"} -> S2 = S
              [] OTHER -> TRUE

\* The chunk always inserts into a range that is empty when it commits: the
\* indexer never indexes a range that is already built.
ChunkInsertsEmpty ==
    \A i \in 1 .. Len(history) :
        role[history[i].txn].kind = "chunk" =>
            Span(aux[history[i].txn].ib, aux[history[i].txn].ie) \cap Cov(FS(i)) = {}

-----------------------------------------------------------------------------
\* Reachability witnesses: each is expected to FAIL.

NoInsertRefused ==
    \A t \in Txns : ~ (role[t].kind = "insert" /\ role[t].f /\ txn[t].status = "committed"
                       /\ aux[t].res = "F")

\* An insert extended the entry before it, instead of writing a new one.
NoConsolidation ==
    \A i \in 1 .. Len(history) :
        ~ (role[history[i].txn].kind \in {"insert", "chunk"}
           /\ \E b \in Points : SK(b) \in DOMAIN history[i].writes
                /\ b < IP(history[i].txn).b)

\* A plain insert (not the chunk) extended the entry before it.
NoConsolidationByInsert ==
    \A i \in 1 .. Len(history) :
        ~ (role[history[i].txn].kind = "insert"
           /\ \E b \in Points : SK(b) \in DOMAIN history[i].writes /\ b < role[history[i].txn].a)

\* Two entries that touch: the set is not stored in its smallest form.
NoAdjacentEntries ==
    \A i \in 1 .. Len(store) :
        LET v == FS(i)
        IN  ~ \E b, c \in Points : v[b] > 0 /\ v[c] > 0 /\ v[b] = c

\* A non-empty-allowed insert filled two gaps.
NoTwoGaps ==
    \A i \in 1 .. Len(history) :
        ~ (role[history[i].txn].kind = "insert" /\ ~ role[history[i].txn].f
           /\ Cardinality({b \in Points : SK(b) \in DOMAIN history[i].writes}) >= 2)

\* A committed missingRanges whose limit cut off at least one more gap that
\* existed at the version before its commit.
NoTruncatedMissing ==
    \A i \in 1 .. Len(history) :
        LET t == history[i].txn
        IN  ~ (role[t].kind = "missing"
               /\ Len(AbsGapSeq(Cov(FS(i)), role[t].a, role[t].z)) > MissingLimit)

NoConflictAbort ==
    \A t \in Txns : ~ (role[t].kind # "none" /\ txn[t].status = "aborted")

NoClearWithEntries ==
    \A i \in 1 .. Len(history) :
        ~ (role[history[i].txn].kind = "clear" /\ \E b \in Points : store[i][SK(b)] # Absent)

=============================================================================
