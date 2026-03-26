# CanaryLease Architecture (v0 draft)

## Goal

CanaryLease is a rollout and validation framework that lets a controller safely push candidate packages to a subset of nodes, let those nodes validate locally, and either promote or roll back based on the outcome.

## Core idea

All automatic change passes through the same loop:

1. Select candidate artifact
2. Select target nodes
3. Grant a short-lived lease for a rollout attempt
4. Node installs or switches to candidate
5. Node runs local smoke tests
6. Node either keeps the candidate temporarily or rolls back immediately
7. Controller aggregates results
8. Controller either expands rollout, aborts, or promotes to stable

## Main components

### 1. Controller
Responsibilities:
- register artifacts
- define rollout plans
- pick canary nodes
- issue leases
- collect node reports
- decide expand / stop / promote

The controller is the decision-maker, not the executor.

### 2. Node Agent
Responsibilities:
- poll or receive rollout tasks
- acquire and honor lease constraints
- fetch candidate artifact
- switch local version
- run smoke tests
- perform local rollback on failure
- report outcome back to controller

The node agent must be able to protect the node even if the controller becomes unavailable.

### 3. Artifact Store
Responsibilities:
- store stable and candidate artifacts
- expose metadata such as version, checksum, channel, and compatibility

### 4. Smoke Hook Layer
Responsibilities:
- define per-service local validation commands
- expose a simple pass/fail result and optional metrics

This layer stays service-specific while the rest of the system stays generic.

## Core objects

### Artifact
A versioned deployable unit.

Examples:
- package
- bundle
- service release

### Rollout Plan
Defines what to try and where.

Includes:
- candidate artifact
- target group
- rollout stages
- smoke profile
- success threshold
- rollback conditions

### Lease
A short-lived authorization that lets a node attempt one rollout action within a bounded scope.

Lease should constrain:
- which artifact can be applied
- which node can apply it
- how long the attempt may run
- what actions are permitted

### Report
A node-produced result after a rollout attempt.

Includes:
- node id
- candidate version
- smoke result
- rollback status
- timing
- optional logs/metrics summary

## Architectural principles

### A. Node-local validation
Smoke tests must run on the node itself.

### B. Node-local rollback
Rollback must not depend on controller reachability.

### C. Small blast radius first
Every rollout starts with a small canary set.

### D. Lease-bounded execution
Node permission to switch versions is temporary and scoped.

### E. Generic core, service-specific validation
The framework should not hardcode mihomo, OpenWrt, or any one service.

## Suggested first version

The first version should support:
- one controller process
- one simple agent per node
- package artifact registration
- single canary stage
- local smoke command
- auto rollback
- manual promotion to stable

## v0 communication model

For v0, CanaryLease should use a simple HTTP polling model:
- the controller exposes HTTP endpoints for rollout tasks, lease issuance, and report submission
- each node agent polls the controller on a fixed interval for new work
- report submission is node-initiated over HTTP
- no bidirectional streaming or message bus is required in v0

Why this choice:
- easy to implement and debug
- friendly to simple server and home lab environments
- keeps controller and agent loosely coupled
- sufficient for canary-sized rollout orchestration

More advanced transport options can be considered later if scale or latency demands them.

## v0 scoring model

CanaryLease should support a simple numeric rollout score even in v0.

The controller computes a rollout decision score from node reports and build metadata using a weighted model:
- smoke result: 50%
- rollback status: 20%
- unit test result from build pipeline metadata: 20%
- coverage floor/status from build pipeline metadata: 10%

For v0, the weights are global and static.

Numeric decision thresholds for v0:
- **80-100** -> promote-eligible if there are no rollback-failure events
- **60-79** -> hold for manual review, partial rewrite, or retry
- **0-59** -> reject candidate

Additional v0 guards:
- any rollback failure forces critical/manual review regardless of score
- checksum mismatch or artifact corruption forces rejection for that attempt
- a candidate with mixed node outcomes cannot auto-promote in v0

This keeps the system aligned with a score-based review loop instead of only pass/fail gating.

## v0 execution state model

A rollout attempt should follow a small, explicit state machine:
- **idle** -> no active lease or rollout work
- **lease_acquired** -> node has accepted a bounded rollout attempt
- **artifact_ready** -> candidate artifact downloaded and verified
- **switching** -> node is applying or activating the candidate
- **smoke_testing** -> node is executing local validation hooks
- **accepted_local** -> node completed local checks successfully
- **rolled_back** -> node restored stable baseline after failure or expiry
- **reported** -> node submitted final result to controller
- **interrupted** -> node restarted or crashed during an incomplete attempt

Canonical happy path:
1. controller issues rollout task
2. node acquires lease
3. node downloads and verifies artifact
4. node switches to candidate
5. node runs smoke test
6. node marks accepted_local
7. node reports outcome
8. controller decides whether candidate remains canary-only, expands later, or becomes stable

Canonical failure path:
1. node acquires lease
2. node switches to candidate
3. smoke test fails or lease expires
4. node restores stable baseline
5. node reports rolled_back result
6. controller marks candidate for hold or rejection

## v0 crash recovery and idempotency

The node agent must persist enough local state to recover safely after interruption.

At minimum, local persisted state should record:
- current rollout attempt id
- lease id and expiry time
- last known stable artifact version
- candidate artifact version
- current execution state
- whether rollback completed

Recovery rules for v0:
- on startup, if no interrupted attempt exists, resume idle state
- on startup, if an interrupted attempt exists and stable baseline is known, prefer restoring the stable baseline before accepting new work
- if rollback had already completed, agent should only report final state and clear local markers
- repeated delivery of the same rollout attempt id must not cause duplicate mutation after terminal state is reached
- the controller may retry report collection, but the node must treat rollout application as idempotent once a terminal result exists

This ensures restart behavior is explicit enough to implement without guessing.

## v0 minimal API and data model

The first version only needs a very small controller-agent contract.

Suggested controller endpoints:
- `POST /artifacts` -> register candidate or stable artifact metadata
- `GET /nodes/{id}/rollout-task` -> agent polls for current rollout task
- `POST /leases/{id}/ack` -> agent acknowledges accepted lease
- `POST /reports` -> agent submits rollout result

Minimal core objects:
- **Artifact**: id, version, channel, checksum, location
- **Lease**: id, node_id, artifact_id, issued_at, expires_at, allowed_actions
- **RolloutTask**: id, target_node, artifact_id, smoke_profile, lease_id
- **Report**: attempt_id, node_id, artifact_id, final_state, smoke_result, rollback_status, score_inputs, timestamps

## Failure modes to handle early

The architecture should explicitly account for a few common failure paths:
- **lease expiry during execution**: node must stop further mutation, attempt safe rollback, and report expiry
- **controller unavailable**: node may finish local smoke test and protect itself locally, but must not expand rollout on its own
- **artifact download failure or checksum mismatch**: node aborts attempt without switching baseline
- **candidate fails smoke test**: node performs immediate local rollback and reports failure
- **rollback failure**: node reports critical failure state for operator attention
- **agent crash during attempt**: on restart, agent should detect incomplete local state and prefer restoring known stable baseline

## Out of scope for v0

- AI-generated candidates
- multi-object configuration experiments
- traffic shifting
- deep policy engine
- fully autonomous rollout expansion
