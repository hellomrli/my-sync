# Upgrade And Repository Recovery

## Before Upgrading

1. Stop CLI daemons, desktop clients, Android workers and agents using the same
   installation. Wait for transfers to stop; fence remote writers if necessary.
2. Back up the complete runtime data directory, including `mysync.db`, any WAL
   files, `secrets.json`, manifests, pending journals and staging. Do not copy
   only a live SQLite main file and assume it is a consistent backup.
3. Record actual cloud repository paths and keep an independent data backup.
4. Build the current source with its lockfiles, then open the same data directory.

Resolution order is `--data-dir`, `MYSYNC_HOME`, OS data directory plus `mysync`.
Android uses its app-private files directory. Upgrades do not move these paths.

SQLite migrations add the missing v1 `meta` table, content-bound upload sessions,
repository bindings, generic documents, durable runs and bounded events (schema
4). A database with a higher schema version is rejected. Downgrading the binary
is not a rollback plan; restore the saved directory with its matching binary
only after fencing newer writers and accounting for their remote mutations.

## Existing Backup Jobs

Old `Job` records remain versioned backup jobs. They are not converted into
bidirectional sync. Old `repository: null` records retain their original remote
root. On a supported conditional-create backend, the first write verifies a
single-writer descriptor and persists the adopted binding locally. An existing
descriptor owned by another device is never silently replaced.

Legacy shared roots without atomic conditional creation fail closed for writing.
For such cloud providers, create a new backup job with an isolated namespace and
retain the old job/repository for restore. Do not add a second writer to the
old root or edit ownership IDs to bypass this check.

New jobs allocate:

```text
<selected-parent>/mysync-<repository-id>/
  current/<relative-path>
  .mysync/repository.json
  .mysync/snapshots/<snapshot-id>.json
  .mysync/versions/<content-hash>/<relative-path>
```

Always use the actual root printed by job creation. The parent is a collection
of repositories, not a shared writable backup root. If a known repository loses
its identity descriptor, the engine stops rather than treating a replaced cloud
root as a healthy backup destination.

New jobs enable upload read-back verification. An old serialized policy with
`verify_after_upload: false` retains that setting; use a newly created verified
job or explicitly migrate the policy before relying on the stronger integrity
guarantee. The backup fast path still trusts unchanged size/mtime and an owned
repository; it is not a continuous full-content audit. `--verify-remote` checks
remote presence/size, not every file hash. Restore checksum verification is on
by default; the legacy CLI `--no-verify` opt-out removes that guarantee.

Invalid schedules, nonportable names, incomplete scans and unsafe restore paths
now fail explicitly. Review formerly accepted configuration rather than
renaming files silently. A dry run may write local runtime events/staging but
does not modify backup entries, snapshots or endpoints.

## Recover On A Fresh Installation

Add the cloud account on the new device, then discover/import:

```sh
mysync repository discover ACCOUNT_ID --root /backups
mysync repository import ACCOUNT_ID --root /backups/mysync-REPOSITORY_ID --to /safe/restore
mysync snapshot list ORIGINAL_JOB_ID
mysync job restore ORIGINAL_JOB_ID --snapshot latest --to /safe/restore
```

Discovery checks the requested directory and its direct children, not every
descendant of an account. Import reads the descriptor and complete manifest
catalog, validates identities and portable paths, then inserts the local job
and snapshots transactionally. Imports preserve the original job/snapshot IDs,
are disabled/read-only, and do not change remote ownership. A duplicate local
job ID is rejected; use a fresh data directory for a second inspection copy.

Pre-descriptor repositories with `.mysync/snapshots/*.json` are also discoverable
and importable. Their template is reconstructed from validated manifests and
remains read-only. Local paths, account IDs and credentials are never taken
from a remote descriptor as authority to execute a task.

Restore defaults to no overwrite and downloads/verifies candidates before
publishing. It checks historical content first, including after a failed update,
and can fall back to an intact current copy. Missing content is reported, not
silently skipped as a successful restore.

## Cleanup And Corruption

Backup retention runs only after a successful snapshot commit. It validates the
entire catalog before deleting stale manifests or unreferenced version folders.
Missing, corrupt, mismatched or unknown manifests stop GC. Unknown version
directory names are not deleted. `keep_snapshots=0` disables this cleanup;
`keep_version_days` adds a minimum archive-age constraint.

If GC is interrupted between a remote deletion and its local catalog update, a
later pass may conservatively stop on the missing manifest. Preserve the local
catalog/cache, inspect remote history, and reconcile or restore the exact
committed metadata before retrying cleanup. Do not delete all catalogs or turn
missing manifests into empty lists to force pruning. Restore can still use a
valid local manifest if its content revisions remain available.

Removal of a task is not remote data deletion. Referenced accounts cannot be
removed while a backup or sync task still uses them. Sync recovery and its
different GC rules are described in [sync.md](sync.md).

## Deployment Identity

Every installation has a durable device ID. Reinstalling from a copied database
does not produce a new identity. Never run the original and a cloned installation
at the same time. To add another terminal, create its own data directory, account
and relationship, and explicitly join the dataset ID.

The optional hub has its own directory/database and does not replace endpoint
backups. Back up its admin token and device enrollment records separately.
Loss of a hub does not stop standalone sync or backup, but loses its command
history unless restored from a consistent backup.

## Hub Pairing Upgrade

Upgrade both the hub and executor before rotating device tokens or re-pairing a
revoked node. Existing device IDs and pairings do not need to be recreated. The
new admin API is additive to protocol v1 and requires no SQLite schema change.

Legacy agents' `service:hub-agent` credential and URL-keyed result queue remain
readable until the URL or token changes. A changed pairing uses a separate
credential and a `hub_agent_pairing` document published atomically with its
configuration. The new agent checks that the credential matches that URL/device;
it never falls back to a legacy secret when the new reference is present.

Allowlist-only updates retain result retries. Credential changes retain the old
queue locally but no longer transmit it; old cancellations cannot apply to the
new pairing. Re-pairing does not clear runtime runs, sync journals or common
baselines. Check any unconfirmed execution locally before issuing a new command.
Older binaries do not understand the new credential reference, so downgrading
only the binary is not a pairing rollback. Keep consistent backups of the entire
data directory and follow [the rotation procedure](hub.md#rotate-or-re-pair-a-device).
