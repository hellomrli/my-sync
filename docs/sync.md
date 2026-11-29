# Sync Semantics And Recovery

`Job` is versioned backup; `SyncTask` is an endpoint-pair relationship. They use
different catalogs and must not share a writable cloud namespace. Never edit
`.mysync/` or `.mysync-sync/` with another synchronization client.

## Modes

| Mode | Source changes | Source deletion | Two different revisions |
| --- | --- | --- | --- |
| copy | Left is copied to right | Right is retained | Left wins; previous right is archived |
| mirror | Left is copied to right | Right file is archived, then removed | Left wins; previous right is archived |
| bidirectional | Either side can change | Propagated if the other side is unchanged | Preserve both; left stays at the original path |

Bidirectional decisions compare `(left, right)` against the last common baseline
**of this relationship**, using content hashes rather than device clocks:

- One side changed: propagate its revision, including a deletion.
- Both sides now match: no file operation is required.
- Both sides edited differently: copy the right revision to
  `_mysync_conflicts/<path-hash-prefix>/<content-hash>` on both endpoints, then
  retain the left revision at the original name. Reports identify the original
  conflicting path. This is preservation, not automatic text merging.
- Concurrent edit and deletion: retain the edit on both sides and report a
  conflict. No silent deletion of the offline edit.
- Initial relationship: merge the two trees conservatively; without a common
  baseline, a missing file is not evidence of a deletion.

Only file deletion is mirrored. Empty directories are created but are not
recursively deleted. Renames currently appear as deletion plus creation.
Symlinks, special files, invalid UTF-8, non-NFC names, reserved Windows names,
trailing dots/spaces, case collisions and file/directory collisions stop a sync
rather than silently renaming or dropping entries.

## Multiple Devices

1. Create a relationship on device A. Record its `dataset.id`.
2. On device B, add its own cloud account and create a **new** relationship with
   `--dataset <same-id>` and the same cloud root.
3. Each relationship keeps its own baseline. They share the dataset, not the
   executor identity or the local database.
4. Synchronize sequentially. With an atomic provider, concurrent writers receive
   a busy error and can retry. There is no automatic ownership reassignment.

Do not clone an installation's database and start both copies. It duplicates
device identity and invalidates the single-owner model. Do not sync the runtime
data directory itself. A lost database can join as a new device/relationship;
this is a conservative initial merge, not automatic adoption of an old writer.

## Storage Requirements

Strong cloud mode requires conditional create-if-absent plus atomic no-clobber
publication (`WebDAV PUT If-None-Match: *`, `MOVE Overwrite: F`). The server must
actually implement these contracts. A provider advertising an atomic operation
must not implement it as stat-then-write.

Other providers require explicit `--exclusive-access`. The operator then
guarantees no other device, cloud client or external writer modifies either
root during execution. This is a compatibility mode, **not distributed locking**.
They also need a supported server-side move for archival/publication; unsupported
operations fail explicitly. Atomic local publication requires hard-link support
for no-clobber writes; unsupported filesystems fail rather than overwrite.

The cloud roots must already exist. A missing remote source is never created and
interpreted as an empty mirror source. Once a baseline or pending journal exists,
missing dataset/relationship metadata also prevents reinitialization. Local scans
and publications use an opened directory capability, including if the ambient
root path is replaced during a scan.

## On-Disk State

```text
endpoint/
  ordinary user files
  _mysync_conflicts/<path-hash-prefix>/<content-hash>
  .mysync-sync/
    dataset.json
    relationships/<task-id>.json
    baselines/<task-id>/<generation>.json
    archives/<task-id>/<operation-id>/<original-path>
    staging/<task-id>/<operation-id>
    writer.json                  # cloud, while held
    locks/                       # local OS lock files

runtime-data/
  mysync.db                      # task, baseline, pending journal, runs, events
  sync-staging/<task-id>/<hash>   # durable inputs until baseline commit
  sync-recovery/<task-id>/<generation>/
    journal.json
    blobs/
    additional-blobs-*/           # if a recovery itself was interrupted
```

The engine journals operations before mutation. Every operation has an expected
old revision, desired new revision and unique archival/publication location.
If a scan implies a deletion, preview and execution look up that path on the
source endpoint before accepting the plan, including outstanding deletions in
a pending journal. The engine checks again just before archiving the target.
If the source file is present or the lookup fails, it does not propagate that
deletion. This catches a listing that omits a file still visible by direct lookup;
it is not an atomic snapshot across endpoints.

An archive is verified before a replacement is published. On replay, finding
the desired target contents (or no target after a deletion) is not sufficient
to acknowledge an operation that had a previous revision: its archive must
also match. Otherwise the journal and staged bytes are kept for recovery.
Publication does not overwrite a target that appeared since the scan. After applying operations, the
engine verifies the changed paths, writes/verifies immutable baseline copies on
both endpoints, then atomically commits the local baseline and removes the
journal. An ambiguous response can be retried without blindly overwriting data.

## Interruption And Explicit Recovery

First inspect the local state:

```sh
mysync sync status TASK_ID
mysync sync inspect TASK_ID --side right
```

Normal cancellation/failure releases owned cloud locks when cleanup succeeds.
Process death or an unreachable provider can leave `writer.json`. There is no
timeout-based stealing: an offline process might still finish a previously sent
request. **Fence the old executor and its in-flight uploads first.** Stopping a
local UI is not proof that a remote executor or accepted upload has stopped.

After fencing, verify the current writer ID and unlock that exact lock:

```sh
mysync sync unlock TASK_ID --side right --writer-id WRITER_ID --fenced
mysync sync run TASK_ID --dry-run
mysync sync run TASK_ID
```

Cloud-to-cloud tasks may leave locks on either endpoint. Inspect each side.
Local OS locks release on process death; never delete a live local lock file.

If user files changed while a journal was pending, its preconditions can fail.
Do not delete the database or staging directory to force progress. Preserve the
journal and staged revisions before allowing a fresh plan:

```sh
mysync sync replan TASK_ID --preserve-and-replan
mysync sync run TASK_ID --dry-run
mysync sync run TASK_ID
```

Replan does not roll back already applied operations or discard archived content.
It durably saves the journal and moves staging to `sync-recovery`, then removes
the pending journal. Review the recovery directory and endpoint archives if
manual reconstruction is needed. This advanced workflow currently uses the CLI;
desktop/Android display errors but do not provide a recovery wizard.

Remote baseline copies are recovery evidence. Automatic reconstruction of a lost
sync database/relationship from those copies is not implemented. Backup repository
discovery/import is a separate, supported workflow; see [migration.md](migration.md).

## Offline And GC Rules

Tombstones record that a path was deleted on both sides, retaining its previous
revision and deletion time. A reconnecting device compares against its own
baseline, so an unchanged stale copy can be deleted, while a real offline edit
is preserved. Nothing infers deletion from a disconnected or incomplete scan.

There is deliberately **no age-only GC** for sync tombstones, endpoint archives
or baseline history. Age alone cannot prove that an offline replica has observed
a deletion. Only unreferenced local staging after a successful baseline commit is
automatically reclaimed. Relationship removal also does not delete endpoint files
or archived history. Future GC needs explicit replica retirement/acknowledgments.

## Costs And Limits

- Full-tree scans hash local contents and download remote files, including for a
  preview. Plan for temporary disk space roughly proportional to distinct scanned
  revisions, plus pending transfers and history.
- There is a 100,000-entry scan guard and a 64 MiB baseline metadata read limit.
  No block-level transfer, watcher, remote change cursor or sparse placeholder
  implementation exists yet.
- Dry runs do not modify endpoint files, metadata or the common baseline. They
  do persist local runtime records/events and can create local staging.
- External edits to managed metadata, broken storage atomicity, disk corruption
  or two cloned executors are outside the consistency model. Keep independent
  backups of valuable data.
