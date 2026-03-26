# CanaryLease

CanaryLease is a controlled rollout framework for server and edge environments.

It is designed for a simple workflow:

1. Build or publish a candidate package
2. Roll it out to a small set of nodes first
3. Let each node run local smoke tests
4. Automatically roll back on failure
5. Promote the candidate to stable only after successful canary validation

## Why

Homeops needs a safe experimentation and rollout substrate, not just another deploy script.

For v0, CanaryLease provides:
- a central controller for rollout decisions
- a node agent on each server for local execution
- short-lived rollout authorization (lease)
- node-local smoke testing
- automatic local rollback
- staged promotion from candidate to stable

This repo is intentionally focused on package rollout first. It does not attempt to solve AI-generated changes, traffic shaping, or generalized policy experiments in v0.

## High-level architecture

- **Controller**: runs on the build/publish machine, manages candidates, rollout tasks, and promotion decisions
- **Node Agent**: runs on each server, downloads candidates, switches versions, runs smoke tests, and rolls back locally when needed
- **Artifact Store**: stores stable/candidate packages and metadata
- **Smoke Hooks**: service-specific validation scripts or commands executed on target nodes

## Initial scope

The first version should focus on package rollout only:
- one controller
- one node agent
- candidate vs stable artifacts
- local smoke test hook
- automatic rollback
- simple staged rollout

Configuration and policy experiments can come later.

## Design references

CanaryLease is informed by several adjacent ecosystems:
- Argo Rollouts / Flagger for progressive delivery ideas
- Eclipse hawkBit for control-plane-to-node rollout orchestration
- SWUpdate / RAUC / Mender for node-side update and rollback patterns

It is not intended to be Kubernetes-specific.
