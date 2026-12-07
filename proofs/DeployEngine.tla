--------------------------- MODULE DeployEngine ---------------------------
EXTENDS Naturals, FiniteSets

CONSTANTS
    Shas,           \* Finite set of landed commit SHAs
    MaxFailures     \* Per-SHA failure cap (e.g. 2)

VARIABLES
    deployState,    \* [Shas -> {"idle", "running", "succeeded", "shadow_built", "build_failed", "release_failed", "interrupted"}]
    hasManifest,    \* [Shas -> BOOLEAN] immutable digest manifest built
    receipted,      \* Subset of Shas with signed deploy receipt
    failures,       \* [Shas -> 0..MaxFailures]
    detEnvFailed,   \* [Shas -> BOOLEAN] deterministic env error circuit breaker tripped
    activeDeploy,   \* Shas \cup {0} (at most one active deploy; 0 = idle)
    liveSha         \* Shas \cup {0} (currently released SHA; 0 = none)

vars == <<deployState, hasManifest, receipted, failures, detEnvFailed, activeDeploy, liveSha>>

States == {"idle", "running", "succeeded", "shadow_built", "build_failed", "release_failed", "interrupted"}

TypeOK ==
    /\ deployState \in [Shas -> States]
    /\ hasManifest \in [Shas -> BOOLEAN]
    /\ receipted \subseteq Shas
    /\ failures \in [Shas -> 0..MaxFailures]
    /\ detEnvFailed \in [Shas -> BOOLEAN]
    /\ activeDeploy \in Shas \cup {0}
    /\ liveSha \in Shas \cup {0}

Init ==
    /\ deployState = [s \in Shas |-> "idle"]
    /\ hasManifest = [s \in Shas |-> FALSE]
    /\ receipted = {}
    /\ failures = [s \in Shas |-> 0]
    /\ detEnvFailed = [s \in Shas |-> FALSE]
    /\ activeDeploy = 0
    /\ liveSha = 0

StartDeploy(s) ==
    /\ activeDeploy = 0
    /\ s \in Shas
    /\ deployState[s] \notin {"succeeded", "shadow_built"}
    /\ failures[s] < MaxFailures
    /\ detEnvFailed[s] = FALSE
    /\ activeDeploy' = s
    /\ deployState' = [deployState EXCEPT ![s] = "running"]
    /\ UNCHANGED <<hasManifest, receipted, failures, detEnvFailed, liveSha>>

BuildFailTransient(s) ==
    /\ activeDeploy = s
    /\ failures[s] < MaxFailures
    /\ failures' = [failures EXCEPT ![s] = failures[s] + 1]
    /\ deployState' = [deployState EXCEPT ![s] = "build_failed"]
    /\ activeDeploy' = 0
    /\ UNCHANGED <<hasManifest, receipted, detEnvFailed, liveSha>>

BuildFailDeterministicEnv(s) ==
    /\ activeDeploy = s
    /\ failures[s] < MaxFailures
    /\ failures' = [failures EXCEPT ![s] = failures[s] + 1]
    /\ detEnvFailed' = [detEnvFailed EXCEPT ![s] = TRUE]
    /\ deployState' = [deployState EXCEPT ![s] = "build_failed"]
    /\ activeDeploy' = 0
    /\ UNCHANGED <<hasManifest, receipted, liveSha>>

ShadowBuildPass(s) ==
    /\ activeDeploy = s
    /\ hasManifest' = [hasManifest EXCEPT ![s] = TRUE]
    /\ receipted' = receipted \cup {s}
    /\ deployState' = [deployState EXCEPT ![s] = "shadow_built"]
    /\ activeDeploy' = 0
    /\ UNCHANGED <<failures, detEnvFailed, liveSha>>

BuildAndReleasePass(s) ==
    /\ activeDeploy = s
    /\ hasManifest' = [hasManifest EXCEPT ![s] = TRUE]
    /\ receipted' = receipted \cup {s}
    /\ deployState' = [deployState EXCEPT ![s] = "succeeded"]
    /\ liveSha' = s
    /\ activeDeploy' = 0
    /\ UNCHANGED <<failures, detEnvFailed>>

BuildPassReleaseFail(s) ==
    /\ activeDeploy = s
    /\ failures[s] < MaxFailures
    /\ hasManifest' = [hasManifest EXCEPT ![s] = TRUE]
    /\ failures' = [failures EXCEPT ![s] = failures[s] + 1]
    /\ deployState' = [deployState EXCEPT ![s] = "release_failed"]
    /\ activeDeploy' = 0
    /\ UNCHANGED <<receipted, detEnvFailed, liveSha>>

DaemonCrashRecover(s) ==
    /\ activeDeploy = s
    /\ deployState' = [deployState EXCEPT ![s] = "interrupted"]
    /\ activeDeploy' = 0
    /\ UNCHANGED <<hasManifest, receipted, failures, detEnvFailed, liveSha>>

Rollback(s) ==
    /\ activeDeploy = 0
    /\ s \in Shas
    /\ deployState[s] = "succeeded"
    /\ hasManifest[s] = TRUE
    /\ liveSha' = s
    /\ UNCHANGED <<deployState, hasManifest, receipted, failures, detEnvFailed, activeDeploy>>

Next ==
    \/ \E s \in Shas : StartDeploy(s)
    \/ \E s \in Shas : BuildFailTransient(s)
    \/ \E s \in Shas : BuildFailDeterministicEnv(s)
    \/ \E s \in Shas : ShadowBuildPass(s)
    \/ \E s \in Shas : BuildAndReleasePass(s)
    \/ \E s \in Shas : BuildPassReleaseFail(s)
    \/ \E s \in Shas : DaemonCrashRecover(s)
    \/ \E s \in Shas : Rollback(s)

Spec == Init /\ [][Next]_vars

\* Unsafe mutant action: releases a SHA without a built immutable manifest.
UnsafeReleaseWithoutManifest(s) ==
    /\ activeDeploy = s
    /\ hasManifest[s] = FALSE
    /\ receipted' = receipted \cup {s}
    /\ deployState' = [deployState EXCEPT ![s] = "succeeded"]
    /\ liveSha' = s
    /\ activeDeploy' = 0
    /\ UNCHANGED <<hasManifest, failures, detEnvFailed>>

UnsafeNext == Next \/ (\E s \in Shas : UnsafeReleaseWithoutManifest(s))
UnsafeSpec == Init /\ [][UnsafeNext]_vars

\* ---- Safety Invariants ----

NoReleaseWithoutManifest ==
    \A s \in Shas :
        (deployState[s] = "succeeded" \/ liveSha = s) => hasManifest[s] = TRUE

SucceededHasReceipt ==
    \A s \in Shas :
        deployState[s] \in {"succeeded", "shadow_built"} => s \in receipted

ActiveMatchesRunning ==
    \A s \in Shas :
        (activeDeploy = s) <=> (deployState[s] = "running")

FailureCountBounded ==
    \A s \in Shas : failures[s] <= MaxFailures

DeterministicEnvNeverReruns ==
    \A s \in Shas : detEnvFailed[s] = TRUE => deployState[s] # "running"

=============================================================================
