# Multi-endpoint sync implementation

This is the execution checklist for the architecture review. Existing backup
jobs remain supported. A hub is an optional control plane, not a mandatory file
relay. No live cloud credentials are required for automated acceptance tests.

## Milestones

- [x] 1. Reliability: incomplete scans, stable uploads, validated checkpoints,
  safe restore, version resolution, archive replay, dry runs, provider contracts,
  credential rotation, and regression tests.
- [x] 2. Shared runtime: durable scheduling/retries/events, cancellation,
  account sessions, cross-process coordination, and thin CLI/Tauri/FFI hosts.
- [x] 3. Repository and endpoint model: device/dataset/replica identity, portable
  byte sources, remote discovery/import, explicit modes and writer ownership.
- [x] 4. Bidirectional and cloud-to-cloud sync: common baselines, tombstones,
  conflict preservation, portable paths, interruption recovery, offline rules.
- [x] 5. Optional hub and workbench: authenticated devices, durable commands,
  restricted execution, status, cancellation, and an HTTP administration UI.
- [x] 6. Acceptance: integration tests, frontend builds, platform/CI wiring,
  migration/security/protocol documentation, and final regression review.

## Safety requirements

- An incomplete scan never authorizes deletion or garbage collection.
- New jobs verify transferred revisions before committing manifests; explicit
  legacy verification opt-outs remain documented weaker modes.
- A checkpoint belongs to one content revision, destination, and operation.
- Restores do not follow destination symlinks and only publish verified files.
- One executor owns each mutable repository; locks are not a substitute for a
  shared sync baseline. Unsupported atomic storage operations fail explicitly.
- Remote control cannot select arbitrary local paths or read credentials.
- Independent jobs can run without a hub; coordinated work cannot silently
  acquire a second writer while disconnected.
- Failures, cancellations and partial results remain distinguishable in all UIs.

## Validation boundaries

Unit and integration tests use temporary directories, memory providers and local
HTTP servers. Actual cloud account interoperability and Android background
behavior require credentials/devices and are not implied by passing these tests.

## Completion evidence

Final local acceptance on 2026-10-25: 91 Rust tests, strict workspace lint/check,
real HTTP WebDAV and FFI smoke tests, desktop/mobile workbench browser checks,
TypeScript/Vite and native Linux Tauri checks, ARM64 JNI/Kotlin APK build and ABI
validation. CI/release workflows and deployment examples passed static checks;
hosted CI and real devices were not run here.

The requirement-by-requirement test mapping, reproducible commands and explicit
unverified boundaries are in [acceptance.md](acceptance.md). Milestone completion
means the implementation and available acceptance are complete, not that future
platform/provider certification or the follow-on roadmap is complete.
