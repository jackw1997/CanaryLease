# CanaryLease Phase 3 Plan

> Generated from 4-model parallel review (Sonnet 4.6, GPT 5.4, GLM 5, Kimi K2.5)
> Date: 2026-03-27

## Consensus Summary

All 4 reviewers converged on the same core priorities:
- Controller persistence (4/4 top priority)
- Real artifact download + deploy execution (4/4)
- Failure path E2E testing (4/4)

## Slices

### Slice 1: Controller State Persistence
- **Scope**: Persist all controller stores (artifacts, leases, tasks, reports, nodes, promotions, counters) to disk. JSON snapshot on mutation (matching agent's PersistedState pattern). Atomic write. Restore on startup with counter rehydration.
- **Complexity**: M
- **Depends**: none
- **Status**: planned

### Slice 2: Agent Artifact Download + Checksum Verification
- **Scope**: Implement real HTTP(S) download from artifact.location. SHA-256 checksum verification. Staging directory with atomic rename. Download timeout and retry. Replace the current ArtifactReady no-op.
- **Complexity**: M
- **Depends**: none
- **Status**: planned

### Slice 3: Agent Switch/Deploy Command Execution
- **Scope**: Add deploy_command to AgentConfig. Execute during Switching state with env vars (CANARYLEASE_ARTIFACT_PATH, CANARYLEASE_VERSION). Capture exit code + stderr. Non-zero → immediate rollback. Mirrors existing rollback_command pattern.
- **Complexity**: S
- **Depends**: slice-2
- **Status**: planned

### Slice 4: execute_rollout() Refactor
- **Scope**: Refactor the 200-line execute_rollout() into typed RolloutOutcome pattern. Extract repeated early-return branches into unified submit-and-finalize. Prep for slices 2+3 adding more branches.
- **Complexity**: S
- **Depends**: none
- **Status**: planned

### Slice 5: Failure Path E2E Tests
- **Scope**: Integration tests: (a) smoke fail → rollback → reject, (b) soak anomaly → rollback, (c) lease expiry mid-rollout, (d) rollback command failure, (e) duplicate report handling.
- **Complexity**: M
- **Depends**: slice-3, slice-4
- **Status**: planned

### Slice 6: Controller Lease Expiry Enforcement
- **Scope**: Background task (tokio::spawn, 60s interval) to clean expired leases and cancel orphaned tasks. GET /nodes/:id/rollout-task validates lease before returning task. Fixes server-side enforcement gap.
- **Complexity**: S
- **Depends**: slice-1
- **Status**: planned

### Slice 7: Process Supervision (launchd + systemd)
- **Scope**: launchd plist for Mac mini controller. Systemd units for agent hosts. Graceful shutdown with state save. Auto-restart. Log paths. Install script.
- **Complexity**: S
- **Depends**: slice-1
- **Status**: planned

### Slice 8: Multi-node Rollout Aggregation
- **Scope**: RolloutPlan struct (target_nodes, success_threshold). Per-plan report aggregation. Only promote when canary set passes threshold. Abort remaining on failure. Fix single-report-promotes-all bug.
- **Complexity**: L
- **Depends**: slice-1, slice-5
- **Status**: planned

## Architecture Risks (cross-reviewer consensus)

| Risk | Severity | Reviewers |
|------|----------|-----------|
| Arc<Mutex<Controller>> bottleneck | Medium | 4/4 |
| Single report triggers promotion | High | GPT 5.4, Sonnet |
| No API authentication | Medium | Sonnet, GLM 5 |
| Counter reset on restart | High | Sonnet |
| No artifact GC | Low | Kimi, GLM 5 |

## Design Debt (to address during execution)

- [ ] Attempt identity model (GPT 5.4)
- [ ] Report idempotency (GPT 5.4, GLM 5)
- [ ] smoke_passed() loses non-critical details (Sonnet)
- [ ] State file versioning (Kimi)
- [ ] Typed AgentError enum (Sonnet)
- [ ] Score weights should be configurable (Kimi, GLM 5)

## Execution Order

```
Slice 1 (persistence) ──┬──→ Slice 6 (lease cleanup) ──→ Slice 7 (service mgmt)
                         │
Slice 4 (refactor) ──────┤
                         │
Slice 2 (download) ──→ Slice 3 (deploy) ──→ Slice 5 (failure E2E) ──→ Slice 8 (multi-node)
```

Parallel tracks: [1,4] can run simultaneously, then [2,6] can run simultaneously.
