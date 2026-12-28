# Architecture Evolution Acceptance

The architecture baseline was recorded on 2026-10-25 (Asia/Shanghai). Follow-on
checks are recorded separately by date in this document.
This is development acceptance, not a claim that the old v0.1.0 release assets
contain these changes or that every cloud/platform has passed production testing.

## Architecture Baseline: 2026-10-25

All six milestones in [implementation-plan.md](implementation-plan.md) are
implemented and have passed the locally available checks. The architecture stays
a modular Rust application with thin hosts. The hub is optional and transports
commands/summaries, never user files or cloud credentials.

| Check | Observed result |
| --- | --- |
| Workspace rustfmt | Passed |
| Workspace `cargo check --locked` | Passed |
| Workspace clippy, all targets, `-D warnings` | Passed |
| Workspace Rust tests | 91 passed, 0 failed, 0 ignored; doc tests passed |
| CLI and native FFI library build | Passed |
| Real HTTP WebDAV acceptance | Passed using a local fixture, not a mocked provider trait |
| Python ctypes / C ABI acceptance | Passed |
| Workbench browser acceptance | Passed in headless Chrome at desktop and mobile viewport sizes |
| Desktop locked pnpm install, TypeScript and Vite production build | Passed |
| Native Linux Tauri host `cargo check --locked` and rustfmt | Passed |
| Android ARM64 Rust/JNI cross-build | Passed |
| Android Kotlin and Gradle `assembleDebug` | Passed |
| Android APK ABI inspection and missing-JNI build rejection | Passed |
| CI/release workflow static validation | YAML parsing and actionlint 1.7.7 passed |
| Python/JavaScript syntax and systemd example validation | Passed |
| Whitespace / patch validation | `git diff --check` passed |

Local tooling: Linux x86_64, Rust 1.97.0, Node 24.20.0, pnpm 11.7.0, Python
3.14.4, Playwright 1.56.0, JDK 17, Gradle 8.9, Android SDK 35 and NDK
26.1.10909125. Native desktop development headers were supplied from a temporary
directory through `PKG_CONFIG_PATH`. The declared Rust minima (core 1.88,
desktop 1.90) follow the locked dependency requirements; these minimum compiler
versions were not independently tested here.

## Device Pairing Follow-On: 2026-10-30

Device token rotation and explicit re-pairing of revoked nodes are implemented
in the admin API and workbench. Credential changes retire unfinished commands
atomically, while preserving terminal history and device identity. Delivered work
is reported as unconfirmed, not successfully cancelled. New local pairings
isolate prior result queues/cancellation cutoffs and atomically publish their
credential reference with configuration.

| Check | Observed result on 2026-10-30 |
| --- | --- |
| Workspace rustfmt, locked check and strict all-target clippy | Passed |
| Workspace Rust tests | 101 passed, 0 failed, 0 ignored; doc tests passed |
| CLI and native FFI library build | Passed |
| Real HTTP WebDAV and Python ctypes / C ABI acceptance | Passed |
| Desktop TypeScript and Vite production build | Passed |
| Workbench browser acceptance at desktop/mobile sizes | Passed in headless Google Chrome with Playwright 1.56.0 |
| Native Linux Tauri check | Attempted; blocked by missing `javascriptcoregtk-4.1.pc` / JavaScriptCoreGTK 4.1 development library |
| Android, Windows/macOS and hosted CI/release execution | Not rerun in this follow-on work |

The 10 new Rust tests comprise an atomic document-batch rollback test in
`crates/mysync-index/src/lib.rs` and nine tests in
`crates/mysync-hub/tests/pairing.rs`. They cover admin-only/strict rotation,
old-token rejection, explicit revoked-device reactivation, terminal history and
other-device isolation, hub restart durability, injected SQLite failures for
credential/queue updates and local re-pairing, legacy/allowlist-only retry
compatibility, URL/credential binding, and actual local sync after quarantining
old results and cancellation cutoffs.

The extended browser script tests rotation/re-pairing, unchanged device identity,
unconfirmed command outcomes, one-time-secret clearing, and a deliberately
delayed token response arriving after logout. It verifies that a new session
cannot display that response, that no browser token storage is used, and that the
pairing panel fits a 390px mobile viewport. Screenshots remove the secret and
disable animations for stable visual evidence.

The prior platform-build evidence remains historical, not proof of a successful
native rebuild on this date. Live cloud accounts and real-device behavior remain
unverified. Reproduce the new targeted checks with
`cargo test --locked -p mysync-hub -p mysync-index` and the browser command in
the Reproduce section; the full workspace/smoke commands remain unchanged.

## Deletion Safety Follow-On: 2026-11-29

Using the real CLI and local HTTP WebDAV fixture, a 404 while listing a nested
directory previously produced a successful sync reporting one deletion despite
the file still existing on both sides at scan time. The regression now requires
a failed run with both files and the last committed baseline intact. It also
checks that genuine deletions still propagate and are archived in both directions.

On Linux, all 107 workspace tests, strict all-target Clippy, rustfmt, locked
CLI/FFI builds, and both the WebDAV and C ABI smoke tests passed. No commercial
cloud accounts, desktop installations or Android devices were tested in this pass.

## Incomplete ID-Provider Listings: 2026-12-28

Google Drive and Wopan directory listings now fail instead of returning the subset
collected so far. Unit regressions in `crates/mysync-providers` cover a Drive HTTP
failure (404 mapped to `NotFound`) in the middle of pagination, a repeated
`nextPageToken` and a token cycle, plus a Wopan full page containing only already
seen IDs. A subsequent normal page sequence still completes. Wopan's name lookup
also errors on a repeated page rather than concluding the requested child is absent.
No live cloud account was used for these cases; they simulate provider responses.

On Linux, all 113 workspace tests, strict all-target Clippy, and rustfmt passed in
this pass. No commercial cloud accounts, desktop installations or Android devices
were tested.

## Requirement Evidence

### 1. Backup Reliability

`crates/mysync-engine/tests/reliability.rs` exercises incomplete scans, mutation
between planning and uploading, content-bound upload session invalidation,
archive replay after failed updates, content reversion/deletion, corrupt copy
and existing-archive rejection, verified restore fallback, destination symlinks,
failed restore preservation and dry-run index immutability.

It also tests separate-device repository isolation, refusal to recreate a lost
known repository descriptor, conservative GC with missing/corrupt/unknown
catalogs, and removal of only unreferenced expired version directories.

`crates/mysync-engine/src/tests.rs` covers the full backup/update/restore cycle,
unchanged reruns, mirror deletion, interruption/retry and missing snapshots.
`crates/mysync-core/tests/local.rs` covers capability-scoped access, no-follow
parents/targets, and reads that do not create missing directories.

The verified-upload policy is on for new jobs. Explicit legacy verification
opt-outs and unchanged size/mtime fast paths have narrower guarantees; see
[migration.md](migration.md). No test makes an uncooperative cloud service or
externally corrupted sole copy recoverable by itself.

### 2. Shared Runtime

`crates/mysync-runtime/tests/runtime.rs` covers:

- Persistent run IDs, replay rather than reexecution, and request binding.
- Manual jobs never becoming due; interval anchors and committed next-due state.
- A busy task being skipped without creating a false failed run.
- Bounded retry and no automatic retry after cancellation.
- OS-lock-protected task/account removal and competing host exclusion.
- Pre-start cancellation and cancellation from an actual child process.
- Recovery only after the old executor's OS lock is released, including startup.
- Missing sync tasks reporting failed rather than interrupted.
- Scheduled task cancellation not stopping unrelated due work or becoming failed.
- Event-persistence failure becoming failed, not falsely labelled user cancellation.
- Explicit replan preserving the journal, original and additional staged bytes,
  even after interrupted recovery or loss of the staging tree.

`crates/mysync-index/src/lib.rs` tests legacy schema migration without losing a
job, refusal to downgrade a newer schema, and an injected SQLite failure proving
that terminal run status and next schedule commit atomically.
`crates/mysync-core/tests/secrets.rs` tests independently opened file stores
observing credential rotation without overwriting each other's updates.

CLI, Tauri and FFI use this runtime, not separate schedulers. Host cancellation
uses durable run IDs; desktop and Android present the persistent run status
instead of inferring success from the absence of a current transfer.

### 3. Repository And Endpoint Model

Core models distinguish device, dataset, endpoint, replica, sync relationship and
versioned backup repository. `ByteSource` supports reopenable range/stream reads
with file, memory and stable staging implementations.

Repository identity/isolation is covered by the backup reliability tests. The
HTTP acceptance in `tools/webdav_smoke.py` creates a separate fresh installation,
discovers/imports a legacy remote repository read-only, and restores its history
without the original local index. Credentials and local execution paths are not
trusted from remote descriptors.

Remote sync baselines are stored and verified, but automatic reconstruction of a
lost sync relationship database is not part of this implementation. A fresh
relationship can conservatively join the same dataset. Do not clone device IDs
or databases into concurrent executors.

### 4. Sync Semantics

`crates/mysync-sync/tests/sync.rs` has integration tests covering:

- Bidirectional creation/edit/deletion, common baselines and tombstones.
- Edit/edit conflicts preserving both revisions and edit winning over delete.
- Separate devices sharing a dataset while retaining independent baselines.
- Cloud-to-cloud copy/mirror as actual byte transfers through memory providers.
- Interrupted publication replaying a durable journal.
- Crashed writer locks not being stolen.
- Dry runs not claiming roots or committing endpoint state.
- Missing/replaced roots, symlinks and incomplete scans not authorizing deletion.
- Root replacement during enumeration not creating a false empty snapshot.
- Case/type collisions failing before user-file mutation.
- A source file reappearing after planning or while a journal is pending, without deleting the other copy.
- Missing or wrong archive contents preventing acknowledgment of a delete/replace, retaining staged bytes until recovery.

The WebDAV HTTP test additionally runs bidirectional local/cloud edits and
archived deletion through the real CLI and provider implementation. After a
successful sync it injects a directory 404, a non-DAV success response, a
truncated 207, and a well-formed listing that omits a still-readable file.
Each must fail without removing either copy, committing a baseline, or leaving
a new journal or writer lock. A subsequent valid sync must still work. The fixture
implements conditional create and no-clobber MOVE; this does not certify every
commercial WebDAV server's implementation. Non-atomic providers remain explicit
exclusive-access mode, not distributed multi-writer storage.

### 5. Optional Hub And Workbench

`crates/mysync-hub/tests/hub.rs` covers authentication scopes, revoked devices,
strict command schemas, immutable/idempotent commands/results, execution of only
local allowlisted tasks, redacted durable summaries and result delivery after
restart. Additional cases cover cancellation with a full run queue and the
crash gap between acknowledging Running and starting local execution. The
pairing lifecycle tests are described in the 2026-10-30 follow-on record.

`tools/workbench_smoke.mjs` starts a real CLI hub and tests login, device
enrollment, safe rendering of an HTML-like task name, preview command creation,
results, token rotation, revocation/re-pairing and logout. It checks security
response headers, no browser storage of the token, no page JavaScript errors,
and no page-level horizontal
overflow at a 390px mobile viewport. Desktop and mobile screenshots are produced
with the one-time enrollment secret hidden.

This browser test uses direct protocol requests to advertise a test device and
submit results. The Rust hub/agent test separately exercises a real local sync
task; the browser itself is not a filesystem executor.

### 6. Host, Build And Documentation Integration

`tools/ffi_smoke.py` loads the built shared library and checks compatibility DTOs,
configuration validation, cancellation, due scheduling, local sync, conflict
preservation, idempotent run replay, referenced-account protection and agent
authorization boundaries.

Desktop TypeScript/Vite and the native Linux Tauri host compile. The host and
frontend changes include sync, read-only repository import, pairing, runtime
status and durable cancellation. This is not an interactive desktop installation
or Windows/macOS GUI acceptance run.

Android builds the same Rust runtime through JNI and uses a single WorkManager
foreground-service path. The verified local artifact is:

```text
apps/android/app/build/outputs/apk/debug/app-debug.apk
```

It is an ARM64-only, debug-signed APK (about 59 MiB, unstripped development Rust
library). Archive inspection confirms `lib/arm64-v8a/libmysync_ffi.so`; native
symbol inspection confirms both `Java_app_mysync_core_Native_*` JNI exports.
The Gradle build explicitly rejects a selected ABI whose MySync library is
missing, rather than packaging third-party libraries for an unusable ABI.
The expected missing-x86_64 rejection was tested locally. No device/emulator
installation or JNI execution on Android was performed.

Architecture, migration, sync/recovery, providers, security, hub protocol and
deployment examples are documented. Systemd examples were validated using
temporary copies pointing `ExecStart` to the locally built CLI, not installed
as running services. Workflow validation is static, with external shellcheck
and pyflakes integrations disabled; Python and JavaScript syntax checks were
run separately.

## Reproduce

From the repository root:

```sh
cargo fmt --all -- --check
cargo check --workspace --locked
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
cargo build --locked -p mysync-cli -p mysync-ffi
python3 tools/webdav_smoke.py
python3 tools/ffi_smoke.py

pnpm --dir apps/desktop install --frozen-lockfile
pnpm --dir apps/desktop build
cargo fmt --manifest-path apps/desktop/src-tauri/Cargo.toml -- --check
cargo check --locked --manifest-path apps/desktop/src-tauri/Cargo.toml
```

Linux native desktop compilation requires GTK/WebKitGTK 4.1 development
libraries. On Windows, pass `--binary target/debug/mysync.exe` to the WebDAV
script; the FFI script selects the platform's shared library name itself.

Browser acceptance can use an isolated tool install:

```sh
browser=$(mktemp -d)
npm install --prefix "$browser" --no-save playwright@1.56.0
"$browser/node_modules/.bin/playwright" install --with-deps chromium
PLAYWRIGHT_MODULE="$browser/node_modules/playwright/index.mjs" \
MYSYNC_SCREENSHOTS="$PWD/dist/acceptance" node tools/workbench_smoke.mjs
```

Alternatively set `CHROME` to an existing Chrome executable. `MYSYNC_BINARY` can
override the debug CLI path. Screenshots and build products are ignored rather
than committed as source assets. CI uploads browser screenshots as an artifact.

For Android, follow [the SDK/NDK instructions](../apps/android/README.md), compile
the chosen Rust ABI(s), then run the matching build:

```sh
cd apps/android
./gradlew assembleDebug -PmysyncAbis=arm64-v8a --no-daemon --stacktrace
```

Omit `mysyncAbis` only after building all three supported JNI ABIs. The Gradle
8.9 wrapper has an official distribution SHA-256 pin.

## CI Versus Local Evidence

`.github/workflows/ci.yml` configures Linux and Windows core/FFI/WebDAV checks,
Linux strict linting and browser acceptance, frontend/native desktop checks,
and an ARM64 JNI plus Kotlin APK build. CI screenshots and the CI-only APK are
optional downloads; a storage quota error does not skip the tests or APK build.

`.github/workflows/release.yml` builds the pushed tag (or an existing tag
chosen by `workflow_dispatch`), pins all jobs to its commit, and uploads the
seven packages directly to a draft GitHub Release. Only after both platform
acceptance gates and every build/upload pass does it check the exact asset set,
attach `SHA256SUMS` and publish. A failed run leaves the release unpublished;
retry with the same tag, not a moved tag. Published releases are not replaced.
Check the hosted run for a specific tag; build success does not imply signing,
notarization or manual installation testing.

## Explicitly Unverified Or Deferred

- Live Google Drive, Quark, Xunlei, Wopan and commercial WebDAV credentials,
  authentication expiry, quotas, rate limits and real-service atomicity.
- Android installation, device-side JNI, Doze/OEM background restrictions,
  notification/storage permission flows and 16 KiB page devices.
- Windows/macOS native filesystem behavior, desktop installation, long-running
  operation, signing and distribution.
- GUI OAuth, system keychains/Keystore and SAF `content://` endpoint adapters.
- Large-scale throughput, disk budgets and long-duration chaos/power-loss tests;
  the regression suite uses targeted fault injection, not exhaustive fault proof.
- Delta scans/watchers, block deduplication, automatic text merging and sync
  database reconstruction. Quark uploads over 5 MiB remain unsupported; Xunlei
  retransmits a whole interrupted file.
- Automatic age-only sync history/tombstone GC, automatic writer failover,
  multi-admin roles and command-history/retired-pairing-queue compaction.

These boundaries are also in [security.md](security.md), [sync.md](sync.md) and
[roadmap.md](roadmap.md). Before using valuable data, test an isolated account,
run a preview, and perform a verified restore into a separate directory. Keep
an independent backup; bidirectional synchronization is not one.
