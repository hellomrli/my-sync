# Security And Consistency Boundaries

## Trust Model

MySync runs with the permissions of the local user. That user, the runtime data
directory and the configured cloud service are trusted. Endpoint file contents
and filenames are not executable instructions; remote manifests and provider
listings are validated before use. This is not a sandbox for a hostile process
with the same OS account or an arbitrary malicious storage service.

Use separate OS accounts for a public-facing hub and a sync executor when
possible. Never point another sync/backup program at MySync's writable metadata
or SQLite directory. Files, paths, manifests and archives are plaintext; there
is no end-to-end encryption or encrypted filename layer.

## Credentials

- Cloud credentials stay on the execution device. The hub never receives them.
- `Secret` debug output is redacted. File-store updates re-read the latest state,
  hold a short OS transaction lock and publish a synced private temporary file
  atomically. Rotated Google/Xunlei/Wopan tokens are persisted through this store.
- POSIX data directories are restricted and newly written credential/token files
  use private tempfile permissions. On Windows, protect the directory with the
  account's ACLs; POSIX `0600` is not a Windows ACL guarantee.
- This file store is **not encrypted**. System keychain/Android Keystore support
  is future work. Anyone able to read the directory may use the credentials.
- Provider errors and detailed local events may contain filenames or service
  URLs. They are not uploaded to the hub. Inspect/redact diagnostic material
  before sharing it. No automatic telemetry is implemented.
- CLI `--secret` arguments may be visible in shell history/process arguments.
  Protect interactive input, token files, backups and screenshots accordingly.

## Remote Control

The hub uses separate high-entropy admin and device bearer tokens. It stores
token hashes, compares them in constant time and rejects revoked devices. The
admin token is loaded from a private file; device tokens are returned once at
registration/rotation and stored in the device's local secret store. Re-enabling
a revoked device requires an explicit admin re-pair and issues a new token.

Revocation and token rotation atomically retire unfinished commands and clear
advertised tasks. Old tokens cannot poll or submit results; completed history
remains immutable. Already delivered/running work has an unconfirmed outcome,
not a successful cancellation. The agent must advertise its allowlist again
before new commands can be issued.

Local re-pairing stages a separate credential, then atomically publishes its
config/reference while holding the agent's OS lock. A failure cannot attach a
new token to the previous hub URL. New credentials isolate old result queues and
cancellation cutoffs; legacy and allowlist-only updates preserve existing retry
state. Old local queues are retained, not exported to a replacement pairing.

Administration requires the admin token. Device tokens can only poll/submit
results for their own registered device. Commands contain an existing local
task ID, `run`/`cancel`, and `dry_run`; extra fields are rejected. The agent checks
its local allowlist even if the hub is compromised. There is no remote arbitrary
path, shell, account credential export, task creation or restore endpoint.

A stolen admin token **can still trigger any allowlisted task**, including a
mirror that deletes files according to its existing configuration. Authorize
only tasks whose effects you are comfortable delegating. Task display names and
device names are sent to the hub, so avoid putting secrets or sensitive paths
in their names.

The browser token lives only in page memory, not cookies/localStorage/sessionStorage.
One-time device secrets can be cleared explicitly and are removed at logout;
an in-flight credential response cannot restore them after the session ends.
UI data uses `textContent`, not HTML injection. Responses include restrictive
CSP, no-store, nosniff and framing restrictions. No permissive CORS is enabled.
Requests and poll responses are bounded; cancellation is not blocked by a full
run queue. This is a single-admin workbench, not a multi-tenant IAM system.

## Transport And Deployment

Use HTTPS through a trusted reverse proxy for non-loopback access. The agent
does not follow redirects, rejects credentials/query strings in its hub URL and
accepts plain HTTP only on loopback or with the CLI's explicit insecure opt-in.
The hub binds loopback by default; `--behind-tls-proxy` is an operator assertion,
not automatic TLS enforcement. Firewall the backend port so it is reachable
only by the proxy. Never expose a cleartext bearer-token service publicly.

Revocation prevents future authenticated polling/results; it cannot remotely
stop an already accepted transfer on an offline device. Cancel locally or fence
the executor. Replacing the admin-token file and restarting the hub rotates the
admin token. Device tokens can be rotated/re-paired from the workbench; upgrade
both hub and executor and follow [the pairing procedure](hub.md#rotate-or-re-pair-a-device).

## Data Safety Is Not Distributed Consensus

Strong sync assumes the storage service correctly implements atomic conditional
creation and no-clobber MOVE. A write lock has no time-based expiry or automatic
steal. Manual unlock requires an explicitly fenced executor and the expected
writer ID. Normal failures try to remove only their own lock.

Weak providers require `exclusive_access`: no concurrent external/device writes
are allowed. A stat-then-write cannot be upgraded into a distributed lock by a
local mutex. Copying device IDs/databases and running both copies is unsupported.

Incomplete scans do not authorize deletion. Local publication is capability-
scoped, rejects unsafe names/symlinks and stages before replacement. New backup
jobs and normal restores verify contents; legacy verification opt-outs retain
weaker guarantees, documented in [migration.md](migration.md). No software can
recover a missing/corrupted sole copy merely from a content hash.

Archive retention is intentionally conservative. Do not manually clean sync
tombstones or pending staging based only on age: a disconnected replica may not
have acknowledged a deletion. Keep independent backups and periodically perform
a verified restore to a separate directory.
