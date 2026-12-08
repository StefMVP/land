----------------------------- MODULE LandQueue -----------------------------
EXTENDS Naturals, FiniteSets

CONSTANTS
    Subs,           \* Finite set of submission IDs
    MaxInterrupts   \* Circuit breaker threshold (e.g. 3)

VARIABLES
    status,         \* [Subs -> {"queued", "verifying", "landed", "rejected", "cancelled"}]
    interrupts,     \* [Subs -> 0..MaxInterrupts]
    inBatch,        \* Subset of Subs currently in an active verifying batch
    receipted,      \* Subset of Subs with verified signed receipt
    mirrorRefs,     \* Subset of Subs whose refs/land/sub/<sha> still exists in mirror
    waitLabel,      \* [Subs -> BOOLEAN] explicit terminal waiting=land:<id> label
    notified        \* [Subs -> BOOLEAN] idempotent wake delivered

vars == <<status, interrupts, inBatch, receipted, mirrorRefs, waitLabel, notified>>

Terminal == {"landed", "rejected", "cancelled"}

TypeOK ==
    /\ status \in [Subs -> {"queued", "verifying", "landed", "rejected", "cancelled"}]
    /\ interrupts \in [Subs -> 0..MaxInterrupts]
    /\ inBatch \subseteq Subs
    /\ receipted \subseteq Subs
    /\ mirrorRefs \subseteq Subs
    /\ waitLabel \in [Subs -> BOOLEAN]
    /\ notified \in [Subs -> BOOLEAN]

Init ==
    /\ status = [s \in Subs |-> "queued"]
    /\ interrupts = [s \in Subs |-> 0]
    /\ inBatch = {}
    /\ receipted = {}
    /\ mirrorRefs = Subs
    /\ waitLabel = [s \in Subs |-> TRUE]
    /\ notified = [s \in Subs |-> FALSE]

StartBatch(B) ==
    /\ inBatch = {}
    /\ B # {}
    /\ B \subseteq {s \in Subs : status[s] = "queued"}
    /\ status' = [s \in Subs |-> IF s \in B THEN "verifying" ELSE status[s]]
    /\ inBatch' = B
    /\ UNCHANGED <<interrupts, receipted, mirrorRefs, waitLabel, notified>>

CancelQueued(s) ==
    /\ s \in Subs
    /\ status[s] = "queued"
    /\ s \notin inBatch
    /\ status' = [status EXCEPT ![s] = "cancelled"]
    /\ mirrorRefs' = mirrorRefs \ {s}
    /\ waitLabel' = [waitLabel EXCEPT ![s] = FALSE]
    /\ UNCHANGED <<interrupts, inBatch, receipted, notified>>

ConflictReject(s) ==
    /\ s \in Subs
    /\ status[s] = "queued"
    /\ s \notin inBatch
    /\ status' = [status EXCEPT ![s] = "rejected"]
    /\ mirrorRefs' = mirrorRefs \ {s}
    /\ UNCHANGED <<interrupts, inBatch, receipted, waitLabel, notified>>

\* Multi-commit batch assembly with conflict isolation: conflicting subset C is
\* rejected and pruned while non-conflicting siblings B enter verifying together.
AssembleBatchWithConflicts(B, C) ==
    /\ inBatch = {}
    /\ B # {}
    /\ C # {}
    /\ B \cap C = {}
    /\ (B \cup C) \subseteq {s \in Subs : status[s] = "queued"}
    /\ status' = [s \in Subs |->
          IF s \in B THEN "verifying"
          ELSE IF s \in C THEN "rejected"
          ELSE status[s]]
    /\ inBatch' = B
    /\ mirrorRefs' = mirrorRefs \ C
    /\ UNCHANGED <<interrupts, receipted, waitLabel, notified>>

VerifyPassLand ==
    /\ inBatch # {}
    /\ receipted' = receipted \cup inBatch
    /\ status' = [s \in Subs |-> IF s \in inBatch THEN "landed" ELSE status[s]]
    /\ mirrorRefs' = mirrorRefs \ inBatch
    /\ inBatch' = {}
    /\ UNCHANGED <<interrupts, waitLabel, notified>>

StaleBaseRequeue ==
    /\ inBatch # {}
    /\ status' = [s \in Subs |-> IF s \in inBatch THEN "queued" ELSE status[s]]
    /\ inBatch' = {}
    /\ UNCHANGED <<interrupts, receipted, mirrorRefs, waitLabel, notified>>

VerifyFailSingle ==
    /\ Cardinality(inBatch) = 1
    /\ status' = [s \in Subs |-> IF s \in inBatch THEN "rejected" ELSE status[s]]
    /\ mirrorRefs' = mirrorRefs \ inBatch
    /\ inBatch' = {}
    /\ UNCHANGED <<interrupts, receipted, waitLabel, notified>>

VerifyFailBisect ==
    /\ Cardinality(inBatch) > 1
    /\ status' = [s \in Subs |-> IF s \in inBatch THEN "queued" ELSE status[s]]
    /\ inBatch' = {}
    /\ UNCHANGED <<interrupts, receipted, mirrorRefs, waitLabel, notified>>

DaemonCrashRecover ==
    /\ inBatch # {}
    /\ interrupts' = [s \in Subs |-> IF s \in inBatch THEN interrupts[s] + 1 ELSE interrupts[s]]
    /\ status' = [s \in Subs |->
          IF s \in inBatch THEN
              IF interrupts[s] + 1 >= MaxInterrupts THEN "rejected" ELSE "queued"
          ELSE status[s]]
    /\ mirrorRefs' = mirrorRefs \ {s \in inBatch : interrupts[s] + 1 >= MaxInterrupts}
    /\ inBatch' = {}
    /\ UNCHANGED <<receipted, waitLabel, notified>>

FlushNotify(s) ==
    /\ s \in Subs
    /\ status[s] \in Terminal
    /\ notified[s] = FALSE
    /\ notified' = [notified EXCEPT ![s] = TRUE]
    /\ waitLabel' = [waitLabel EXCEPT ![s] = FALSE]
    /\ UNCHANGED <<status, interrupts, inBatch, receipted, mirrorRefs>>

Next ==
    \/ \E B \in SUBSET Subs : StartBatch(B)
    \/ \E B \in SUBSET Subs, C \in SUBSET Subs : AssembleBatchWithConflicts(B, C)
    \/ \E s \in Subs : CancelQueued(s)
    \/ \E s \in Subs : ConflictReject(s)
    \/ VerifyPassLand
    \/ StaleBaseRequeue
    \/ VerifyFailSingle
    \/ VerifyFailBisect
    \/ DaemonCrashRecover
    \/ \E s \in Subs : FlushNotify(s)

Spec == Init /\ [][Next]_vars

\* Unsafe mutant action: marks batch landed without recording signed receipt.
UnsafeVerifyPassWithoutReceipt ==
    /\ inBatch # {}
    /\ status' = [s \in Subs |-> IF s \in inBatch THEN "landed" ELSE status[s]]
    /\ mirrorRefs' = mirrorRefs \ inBatch
    /\ inBatch' = {}
    /\ UNCHANGED <<interrupts, receipted, waitLabel, notified>>

UnsafeNext == Next \/ UnsafeVerifyPassWithoutReceipt
UnsafeSpec == Init /\ [][UnsafeNext]_vars

\* ---- Safety Invariants ----

NoLandWithoutReceipt ==
    \A s \in Subs : status[s] = "landed" => s \in receipted

CircuitBreakerBounded ==
    \A s \in Subs :
        /\ interrupts[s] <= MaxInterrupts
        /\ (interrupts[s] = MaxInterrupts => status[s] = "rejected")

NotifiedImpliesTerminal ==
    \A s \in Subs : notified[s] = TRUE => status[s] \in Terminal

NotifiedClearsWaitLabel ==
    \A s \in Subs : notified[s] = TRUE => waitLabel[s] = FALSE

TerminalNeverInBatch ==
    \A s \in Subs : status[s] \in Terminal => s \notin inBatch

InBatchMatchesVerifying ==
    \A s \in Subs : (s \in inBatch) <=> (status[s] = "verifying")

TerminalPrunesMirrorRef ==
    \A s \in Subs : status[s] \in Terminal => s \notin mirrorRefs

ActiveRetainsMirrorRef ==
    \A s \in Subs : status[s] \notin Terminal => s \in mirrorRefs

ConflictDoesNotRejectBatchMembers ==
    \A s \in inBatch : status[s] = "verifying" /\ s \in mirrorRefs

=============================================================================
