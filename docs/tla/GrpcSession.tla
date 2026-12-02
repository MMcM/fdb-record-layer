------------------------------ MODULE GrpcSession ------------------------------
(* The transactional (autoCommit=off) session of the Relational JDBC client and server: JDBCRelationalConnection, StatefulServerConnection, TransactionRequestHandler and FRL, over one gRPC stream. *)

EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Threads,                      \* client threads that share the connection
    NumWrites,                    \* statements that write; each has a unique id
    MaxReqs,                      \* bound on requests sent over the stream
    Schemas,                      \* schema names the client may select
    ClientMaySetSchema,           \* whether the client changes its schema during the run
    CloseCommitsActiveTxn,        \* mutation: closing the token commits instead of rolling back
    EnableAutoCommitSkipsCommit   \* mutation: enabling autoCommit leaves the work uncommitted

ASSUME
    /\ Threads # {} /\ NumWrites \in 1 .. 3 /\ MaxReqs \in 1 .. 8
    /\ Cardinality(Schemas) \in 1 .. 2
    /\ {ClientMaySetSchema, CloseCommitsActiveTxn, EnableAutoCommitSkipsCommit} \subseteq BOOLEAN

VARIABLES
    cMode,       \* client: "auto" or "txn" (autoCommit off)
    cStream,     \* client: "none", "open" or "closed"
    cSchema,     \* client: the connection's current schema
    cOut,        \* client: cOut[th] is the request thread th waits for
    cTxn,        \* client: writes the server acknowledged in the open transaction
    cDone,       \* client: writes the client believes committed
    cRolled,     \* client: writes the client believes rolled back
    cAttempt,    \* client: writes whose transaction the client asked to commit
    cSchemaOf,   \* client: the schema the client had when it sent each write
    cMismatch,   \* a thread consumed the response to another thread's request
    usedW,       \* writes already sent
    nextId,      \* the next request id
    reqQ,        \* requests sent, not yet handled by the server
    respQ,       \* responses sent, not yet consumed by the client
    sStream,     \* server handler: "none", "open" or "closed"
    sTok,        \* server handler: "none", "live" or "closed" (TransactionalToken)
    sSchema,     \* server handler: the schema the token's connection was opened with
    sTxn,        \* server handler: "none" or "active" (the embedded transaction)
    sBuf,        \* server handler: pairs <<write, schema>> in the open transaction
    db,          \* committed pairs <<write, schema>>
    srvFailed    \* some server commit failed

clientVars == <<cMode, cStream, cSchema, cOut, cTxn, cDone, cRolled, cAttempt, cSchemaOf,
                cMismatch, usedW, nextId>>
serverVars == <<sStream, sTok, sSchema, sTxn, sBuf, db, srvFailed>>
chanVars == <<reqQ, respQ>>
vars == <<clientVars, serverVars, chanVars>>

Writes == 1 .. NumWrites
Kinds == {"exec", "commit", "rollback", "enableAuto"}
NoSchema == "none"
NoReq == [id |-> 0, kind |-> "none", w |-> 0, schema |-> NoSchema, th |-> 0]
Reqs == [id: 1 .. MaxReqs, kind: Kinds, w: 0 .. NumWrites, schema: Schemas, th: Threads]
Resps == [id: 1 .. MaxReqs, kind: Kinds, ok: BOOLEAN, w: 0 .. NumWrites]
Pairs == Writes \X Schemas

DbWrites == {p[1] : p \in db}

TypeOK ==
    /\ cMode \in {"auto", "txn"}
    /\ cStream \in {"none", "open", "closed"}
    /\ cSchema \in Schemas
    /\ cOut \in [Threads -> Reqs \cup {NoReq}]
    /\ {cTxn, cDone, cRolled, cAttempt, usedW} \subseteq SUBSET Writes
    /\ cSchemaOf \in [Writes -> Schemas \cup {NoSchema}]
    /\ cMismatch \in BOOLEAN
    /\ nextId \in 1 .. MaxReqs + 1
    /\ reqQ \in Seq(Reqs)
    /\ respQ \in Seq(Resps)
    /\ sStream \in {"none", "open", "closed"}
    /\ sTok \in {"none", "live", "closed"}
    /\ sSchema \in Schemas \cup {NoSchema}
    /\ sTxn \in {"none", "active"}
    /\ sBuf \in SUBSET Pairs
    /\ db \in SUBSET Pairs
    /\ srvFailed \in BOOLEAN

Init ==
    /\ cMode = "auto"
    /\ cStream = "none"
    /\ cSchema = CHOOSE s \in Schemas : TRUE
    /\ cOut = [th \in Threads |-> NoReq]
    /\ cTxn = {} /\ cDone = {} /\ cRolled = {} /\ cAttempt = {}
    /\ cSchemaOf = [w \in Writes |-> NoSchema]
    /\ cMismatch = FALSE
    /\ usedW = {}
    /\ nextId = 1
    /\ reqQ = <<>> /\ respQ = <<>>
    /\ sStream = "none" /\ sTok = "none" /\ sSchema = NoSchema
    /\ sTxn = "none" /\ sBuf = {} /\ db = {} /\ srvFailed = FALSE

-----------------------------------------------------------------------------
\* Client

Idle == \A th \in Threads : cOut[th] = NoReq

\* setAutoCommit(false): a new StatefulServerConnection opens a stream, and the
\* server creates a new TransactionRequestHandler with no token.
EnterTxnMode ==
    /\ cMode = "auto"
    /\ cStream \in {"none", "closed"}
    /\ sStream \in {"none", "closed"}
    /\ cMode' = "txn" /\ cStream' = "open"
    /\ sStream' = "open" /\ sTok' = "none" /\ sSchema' = NoSchema
    /\ sTxn' = "none" /\ sBuf' = {}
    /\ UNCHANGED <<cSchema, cOut, cTxn, cDone, cRolled, cAttempt, cSchemaOf, cMismatch,
                   usedW, nextId, db, srvFailed, chanVars>>

\* An autoCommit statement: a plain RPC; the server opens its own connection
\* with the request's schema and commits it.
AutoExec(w) ==
    /\ cMode = "auto" /\ Idle
    /\ w \notin usedW
    /\ usedW' = usedW \cup {w}
    /\ cSchemaOf' = [cSchemaOf EXCEPT ![w] = cSchema]
    /\ db' = db \cup {<<w, cSchema>>}
    /\ cAttempt' = cAttempt \cup {w}
    /\ cDone' = cDone \cup {w}
    /\ UNCHANGED <<cMode, cStream, cSchema, cOut, cTxn, cRolled, cMismatch, nextId,
                   sStream, sTok, sSchema, sTxn, sBuf, srvFailed, chanVars>>

\* JDBCRelationalConnection.setSchema only sets a field of the client.
SetSchema(s) ==
    /\ ClientMaySetSchema /\ Idle
    /\ s # cSchema
    /\ cSchema' = s
    /\ UNCHANGED <<cMode, cStream, cOut, cTxn, cDone, cRolled, cAttempt, cSchemaOf, cMismatch,
                   usedW, nextId, serverVars, chanVars>>

\* sendRequest: send one request on the stream and wait for a response.
Send(th, kind, w) ==
    /\ cMode = "txn" /\ cStream = "open" /\ cOut[th] = NoReq
    /\ nextId <= MaxReqs
    /\ kind = "exec" => w \in Writes \ usedW
    /\ kind # "exec" => w = 0
    /\ LET r == [id |-> nextId, kind |-> kind, w |-> w, schema |-> cSchema, th |-> th]
       IN  /\ reqQ' = Append(reqQ, r)
           /\ cOut' = [cOut EXCEPT ![th] = r]
    /\ nextId' = nextId + 1
    /\ usedW' = IF kind = "exec" THEN usedW \cup {w} ELSE usedW
    /\ cSchemaOf' = IF kind = "exec" THEN [cSchemaOf EXCEPT ![w] = cSchema] ELSE cSchemaOf
    /\ cAttempt' = IF kind \in {"commit", "enableAuto"} THEN cAttempt \cup cTxn ELSE cAttempt
    /\ UNCHANGED <<cMode, cStream, cSchema, cTxn, cDone, cRolled, cMismatch, serverVars, respQ>>

\* The response at the head of the queue goes to whichever thread polls first.
Consume(th) ==
    /\ respQ # <<>> /\ cOut[th] # NoReq /\ cStream = "open"
    /\ LET resp == Head(respQ)
           mine == resp.id = cOut[th].id
       IN  /\ cMismatch' = (cMismatch \/ ~ mine)
           /\ respQ' = Tail(respQ)
           /\ cOut' = [cOut EXCEPT ![th] = NoReq]
           /\ IF ~ mine
              THEN UNCHANGED <<cMode, cStream, cTxn, cDone, cRolled>>
              ELSE CASE resp.kind = "exec" ->
                        /\ cTxn' = IF resp.ok THEN cTxn \cup {resp.w} ELSE cTxn
                        /\ UNCHANGED <<cMode, cStream, cDone, cRolled>>
                     [] resp.kind = "commit" ->
                        /\ cDone' = IF resp.ok THEN cDone \cup cTxn ELSE cDone
                        /\ cTxn' = {}
                        /\ UNCHANGED <<cMode, cStream, cRolled>>
                     [] resp.kind = "rollback" ->
                        /\ cRolled' = IF resp.ok THEN cRolled \cup cTxn ELSE cRolled
                        /\ cTxn' = IF resp.ok THEN {} ELSE cTxn
                        /\ UNCHANGED <<cMode, cStream, cDone>>
                     [] resp.kind = "enableAuto" ->
                        IF resp.ok
                        THEN \* The client switches to autoCommit and closes the stream.
                             /\ cDone' = cDone \cup cTxn
                             /\ cTxn' = {}
                             /\ cMode' = "auto" /\ cStream' = "closed"
                             /\ UNCHANGED cRolled
                        ELSE /\ cTxn' = {}
                             /\ UNCHANGED <<cMode, cStream, cDone, cRolled>>
    /\ UNCHANGED <<cSchema, cAttempt, cSchemaOf, usedW, nextId, serverVars, reqQ>>

\* The client gives up waiting (a 30 second timeout) and closes the stream
\* with an error. The requests the server has not handled are lost.
Timeout(th) ==
    /\ cOut[th] # NoReq /\ cStream = "open"
    /\ cStream' = "closed"
    /\ cOut' = [t \in Threads |-> NoReq]
    /\ cTxn' = {}
    /\ reqQ' = <<>> /\ respQ' = <<>>
    /\ UNCHANGED <<cMode, cSchema, cDone, cRolled, cAttempt, cSchemaOf, cMismatch, usedW, nextId,
                   serverVars>>

\* JDBCRelationalConnection.close with the stream open and no request waiting.
ClientClose ==
    /\ cStream = "open" /\ Idle
    /\ cStream' = "closed"
    /\ cTxn' = {}
    /\ UNCHANGED <<cMode, cSchema, cOut, cDone, cRolled, cAttempt, cSchemaOf, cMismatch, usedW,
                   nextId, serverVars, chanVars>>

\* The server ended the stream with an error: the client gets onError.
ClientStreamError ==
    /\ cStream = "open" /\ sStream = "closed"
    /\ cStream' = "closed"
    /\ cOut' = [t \in Threads |-> NoReq]
    /\ cTxn' = {}
    /\ reqQ' = <<>> /\ respQ' = <<>>
    /\ UNCHANGED <<cMode, cSchema, cDone, cRolled, cAttempt, cSchemaOf, cMismatch, usedW, nextId,
                   serverVars>>

-----------------------------------------------------------------------------
\* Server

\* TransactionalToken.close: closing the embedded connection rolls back an
\* active transaction (EmbeddedRelationalConnection.close).
CloseHandler ==
    /\ sStream' = "closed"
    /\ sTok' = IF sTok = "live" THEN "closed" ELSE sTok
    /\ db' = IF CloseCommitsActiveTxn /\ sTok = "live" THEN db \cup sBuf ELSE db
    /\ sTxn' = "none" /\ sBuf' = {}

\* onCompleted or onError: the handler closes its token.
ServerEnd ==
    /\ sStream = "open" /\ cStream = "closed"
    /\ CloseHandler
    /\ UNCHANGED <<sSchema, srvFailed, clientVars, chanVars>>

\* A RuntimeException in onNext (JDBCService.handleUncaughtException) ends the
\* stream with an error; the request had no effect.
ServerInternalError ==
    /\ sStream = "open" /\ reqQ # <<>>
    /\ CloseHandler
    /\ reqQ' = <<>> /\ respQ' = <<>>
    /\ UNCHANGED <<sSchema, srvFailed, clientVars>>

Reply(r, ok) == respQ' = Append(respQ, [id |-> r.id, kind |-> r.kind, ok |-> ok, w |-> r.w])

\* execute and insert: a missing or expired token is created from the request's
\* database and schema; later requests do not change the token's schema.
HandleExec(r) ==
    /\ sTok' = "live"
    /\ sSchema' = IF sTok = "live" THEN sSchema ELSE r.schema
    /\ \/ /\ sTxn' = "active"
          /\ sBuf' = sBuf \cup {<<r.w, sSchema'>>}
          /\ Reply(r, TRUE)
       \/ /\ UNCHANGED <<sTxn, sBuf>>   \* a SQL error returned as payload
          /\ Reply(r, FALSE)
    /\ UNCHANGED <<db, srvFailed>>

\* commit: FRL.assertValidToken rejects a missing or closed token; the embedded
\* connection rejects a commit with no active transaction. A failed commit
\* still ends the transaction (commitInternal).
HandleCommit(r) ==
    /\ UNCHANGED sSchema /\ UNCHANGED sTok
    /\ \/ /\ (sTok # "live" \/ sTxn = "none")
          /\ Reply(r, FALSE)
          /\ UNCHANGED <<sTxn, sBuf, db, srvFailed>>
       \/ /\ sTok = "live" /\ sTxn = "active"
          /\ sTxn' = "none" /\ sBuf' = {}
          /\ \/ db' = db \cup sBuf /\ Reply(r, TRUE) /\ UNCHANGED srvFailed
             \/ UNCHANGED db /\ Reply(r, FALSE) /\ srvFailed' = TRUE

HandleRollback(r) ==
    /\ UNCHANGED sSchema /\ UNCHANGED sTok /\ UNCHANGED <<db, srvFailed>>
    /\ \/ /\ (sTok # "live" \/ sTxn = "none")
          /\ Reply(r, FALSE)
          /\ UNCHANGED <<sTxn, sBuf>>
       \/ /\ sTok = "live" /\ sTxn = "active"
          /\ sTxn' = "none" /\ sBuf' = {}
          /\ Reply(r, TRUE)

\* enableAutoCommit: with no token there is nothing to update. With a token,
\* setAutoCommit(true) commits the open transaction first, and a failed commit
\* leaves autoCommit off.
HandleEnableAuto(r) ==
    /\ UNCHANGED sSchema /\ UNCHANGED sTok
    /\ \/ /\ sTok = "none"
          /\ Reply(r, TRUE)
          /\ UNCHANGED <<sTxn, sBuf, db, srvFailed>>
       \/ /\ sTok = "closed"
          /\ Reply(r, FALSE)
          /\ UNCHANGED <<sTxn, sBuf, db, srvFailed>>
       \/ /\ sTok = "live" /\ sTxn = "none"
          /\ Reply(r, TRUE)
          /\ UNCHANGED <<sTxn, sBuf, db, srvFailed>>
       \/ /\ sTok = "live" /\ sTxn = "active" /\ EnableAutoCommitSkipsCommit
          /\ Reply(r, TRUE)
          /\ UNCHANGED <<sTxn, sBuf, db, srvFailed>>
       \/ /\ sTok = "live" /\ sTxn = "active" /\ ~ EnableAutoCommitSkipsCommit
          /\ sTxn' = "none" /\ sBuf' = {}
          /\ \/ db' = db \cup sBuf /\ Reply(r, TRUE) /\ UNCHANGED srvFailed
             \/ UNCHANGED db /\ Reply(r, FALSE) /\ srvFailed' = TRUE

ServerHandle ==
    /\ sStream = "open" /\ reqQ # <<>>
    /\ LET r == Head(reqQ)
       IN  /\ reqQ' = Tail(reqQ)
           /\ \/ r.kind = "exec" /\ HandleExec(r)
              \/ r.kind = "commit" /\ HandleCommit(r)
              \/ r.kind = "rollback" /\ HandleRollback(r)
              \/ r.kind = "enableAuto" /\ HandleEnableAuto(r)
    /\ UNCHANGED <<sStream, clientVars>>

Next ==
    \/ EnterTxnMode
    \/ \E w \in Writes : AutoExec(w)
    \/ \E s \in Schemas : SetSchema(s)
    \/ \E th \in Threads, k \in Kinds, w \in 0 .. NumWrites : Send(th, k, w)
    \/ \E th \in Threads : Consume(th)
    \/ \E th \in Threads : Timeout(th)
    \/ ClientClose
    \/ ClientStreamError
    \/ ServerEnd
    \/ ServerInternalError
    \/ ServerHandle

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Properties

\* Every commit the client was told succeeded is in the database.
AckedCommitDurable == cDone \subseteq DbWrites

\* Nothing the client was told was rolled back is in the database.
RolledBackAbsent == cRolled \cap DbWrites = {}

\* Nothing is committed unless the client asked for it: a closed stream rolls
\* back, never commits.
NoPhantomCommit == DbWrites \subseteq cAttempt

\* A statement runs against the schema the client had when it sent it.
SchemaConsistency ==
    /\ \A p \in db : p[2] = cSchemaOf[p[1]]
    /\ \A p \in sBuf : p[2] = cSchemaOf[p[1]]

\* A closed handler holds no token, no transaction and no buffered work.
CleanClose ==
    sStream = "closed" => (sTok # "live" /\ sTxn = "none" /\ sBuf = {})

\* A thread only consumes the response to its own request.
NoMismatch == ~ cMismatch

-----------------------------------------------------------------------------
\* Reachability witnesses: each is expected to FAIL.

NothingAcked == cDone = {}

NoRollbackAcked == cRolled = {}

NoCommitFailure == ~ srvFailed

\* The client timed out, or lost the response, and the server committed anyway.
NoUnknownCommit == (DbWrites \cap cAttempt) \subseteq cDone

=============================================================================
