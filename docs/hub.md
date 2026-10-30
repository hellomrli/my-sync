# Optional Hub: Deployment And Protocol v1

The hub is a control plane, not a file relay. Local jobs and sync relationships
work without it. An agent polls outbound and executes only allowlisted tasks
already configured on that device. A browser is an administration client, not a
replacement for the device executor.

## Local Trial

```sh
mysync --data-dir /private/hub-state hub serve --bind 127.0.0.1:8787
```

Open `http://127.0.0.1:8787` and use `hub-admin.token` from that directory. The
token is generated from 32 random bytes, is not printed in logs, and is never
stored by the browser after logout/reload. Keep the file and `hub.db` private.

On a device, run `mysync doctor` to obtain the device ID. Register that ID in the
workbench, transfer the returned device token securely, then configure locally:

```sh
mysync agent configure --url https://sync.example.com \
  --token-file /private/device.token \
  --allow LOCAL_TASK_ID --allow ANOTHER_LOCAL_TASK_ID
mysync agent run
```

The device token is **not** the admin token. The task IDs must already exist
locally. Allowlisting by display name is not supported. `agent run` also starts
the common local scheduler, so a separate `daemon` is not required. Only one
agent may own a data directory. Stop it before changing pairing/allowlist config.

Desktop settings expose pairing and agent start/stop. A configured agent starts
with the desktop host. Android pairs locally and drains commands during a
foreground WorkManager wakeup; it is not an always-online background daemon.
Schedules continue independently if the hub is unavailable.

## Rotate Or Re-Pair A Device

Upgrade both the hub and executor before using credential rotation. Existing
pairings keep working after an upgrade; older executors do not isolate their
result queues when credentials change.

1. Stop the device's agent and wait for its active work to stop. On desktop,
   use the pairing settings' stop button; on Android, wait for or stop the active
   foreground worker. Do not clone the installation or change its device ID.
2. In the workbench, choose **Rotate token** on an active registration or
   **Re-pair** on a revoked device. The device ID, name and command history remain.
3. Securely save the one-time replacement token, clear it from the browser, and
   run `mysync agent configure` again with the same URL and the intended local
   `--allow` list. Desktop/Android can save it through their existing pairing form.
4. Restart the agent. It advertises its local allowlist again. Review any
   unconfirmed local work before issuing new commands; old commands do not replay.

The old token stops authenticating immediately. Rotation does not have a grace
period and cannot retrieve an earlier secret: if the response is lost, rotate
again to obtain another token. Revoked devices require an explicit reactivation;
ordinary rotation cannot silently re-enable one.

Changing the hub URL or token creates a new local pairing with a separate durable
result queue and cancellation cutoffs. The previous queue remains local for
inspection, but is not submitted with replacement credentials. Updating only
the allowlist with the same URL/token preserves pending result delivery.
Credentials are staged separately and the config/credential reference commits
atomically, so a failed re-pair leaves the previous pairing usable. Pairing does
not replace sync baselines, repositories, cloud credentials or local run history.

## Production Layout

Use separate state directories for hub and executor, HTTPS, a least-privilege
OS user and a firewall. Examples are in `deploy/mysync-hub.service`,
`deploy/mysync-agent.service` and `deploy/Caddyfile.example`. Replace example
paths/domain/user configuration before installing them. The hub's default
loopback bind is suitable behind a proxy on the same host.

For a non-loopback backend bind the CLI requires `--behind-tls-proxy`. This flag
does not add TLS: restrict network access to your trusted proxy. Agents reject
non-loopback HTTP unless explicitly configured with `--allow-insecure-http`;
that option is for controlled testing, not Internet deployment.

Back up hub state consistently after stopping the service. Stopping/revoking a
device at the hub cannot fence an offline executor or an upload already accepted
by a cloud service. See [security.md](security.md).

## Wire Contract

All API messages are JSON. Bearer authentication uses
`Authorization: Bearer <token>`; no cookie authentication or wildcard CORS.
ULIDs identify devices, tasks and commands. Agent messages include `version: 1`.
Unknown input fields are rejected, preventing future clients from accidentally
smuggling arbitrary paths into a permissive request parser.

| Route | Auth | Purpose |
| --- | --- | --- |
| `GET /`, `/style.css`, `/workbench.js` | none | Static login/workbench shell |
| `GET /health` | none | Liveness and protocol version; no device details |
| `GET /api/devices` | admin | Device IDs, names, revoked flag, last-seen, advertised tasks |
| `POST /api/devices` | admin | `{id, name}`; returns one-time `{id, token}` |
| `POST /api/devices/{id}/revoke` | admin | Revoke future requests and retire unfinished commands |
| `POST /api/devices/{id}/rotate-token` | admin | `{reactivate: false}`; returns one-time `{id, token}`; `true` explicitly re-enables a revoked device |
| `POST /api/devices/{id}/commands` | admin | Immutable command envelope |
| `GET /api/commands` | admin | Latest 500 command records |
| `POST /agent/v1/devices/{id}/poll` | device | Heartbeat/allowlist advertisements and pending commands |
| `POST /agent/v1/devices/{id}/result` | device | Acknowledgment or terminal summary |

Create command:

```json
{
  "id": "01K00000000000000000000001",
  "task_id": "01K00000000000000000000002",
  "action": "run",
  "dry_run": true
}
```

`action` is `run` or `cancel`. There are no local-root, cloud credential, shell,
file-content or restore-destination fields. A cancel applies to prior commands
for the task and requests cancellation of its active local run; it is not an
ongoing prohibition on future manually created commands.

Poll request:

```json
{
  "version": 1,
  "tasks": [
    {"id": "01K00000000000000000000002", "name": "Documents", "kind": "sync"}
  ]
}
```

The response is `{version, commands}`. Each command contains `device_id`,
`request`, `issued_at`, `status`, and an optional `result`. Task advertisements
are informational; the device's local allowlist remains the execution boundary.

Result:

```json
{
  "id": "01K00000000000000000000001",
  "status": "succeeded",
  "code": "completed",
  "changed_files": 3,
  "conflicts": 1
}
```

Status lifecycle: `queued -> delivered -> running -> succeeded | failed |
cancelled | rejected`. Results carry protocol codes (`running`, `completed`,
`failed`, `cancelled`, `task_not_allowed`, `invalid_command`, `interrupted`), not
raw provider errors or filenames. An interrupted local run maps to a failed
command with `code: interrupted` and requires a new run command to resume.

Revocation/rotation also generate hub-only result codes `device_revoked` and
`credentials_rotated`. Queued commands become `rejected`; delivered/running
commands become `failed` because their execution outcome is unconfirmed. Their
zero counters are placeholders, **not proof that no files changed**. These codes
are not accepted as device-submitted results. The workbench shows the reason and
unconfirmed state instead of reporting successful cancellation or zero changes.

## Durability And Cancellation

- Reusing an ID with identical input returns the existing command. Reusing it
  with another device, task, action or dry-run flag is rejected.
- Delivery is at least once. The runtime binds the command ID to the operation
  fingerprint and replays terminal results instead of executing them again.
- Terminal summaries are immutable. A device cannot submit another device's
  result or downgrade a terminal command to running.
- Revocation/rotation retires all unfinished commands and clears advertised
  tasks in the same transaction as the credential change. A database failure
  commits neither. Already terminal history and other devices are unchanged.
  New commands require a fresh task advertisement from the replacement pairing.
  This cannot stop an offline executor or fence an already accepted transfer.
- Results use a device-side durable outbox. They can be retried after network
  failure without exporting local error details. If the device dies before
  writing the outbox, its durable runtime record still prevents reexecution.
- Agents keep polling cancellation while a transfer is active. Pre-start run
  cancellation and a durable per-task cutoff cover the gap between the hub's
  Running acknowledgment and the local worker's first instruction.
- A cancel terminalizes queued/delivered runs for that task on the hub. It also
  travels in a separate bounded cancellation lane, so a full run queue cannot
  block stopping work. Polling prioritizes cancels.
- No lease timeout transfers a task to another device. There is no silent
  failover, leader election or distributed multi-writer scheduling.

## Limits

Request bodies: 64 KiB. Agent response limit: 512 KiB. Registered devices: 1,000.
Advertised tasks per device: 128. Pending runs per device: 64. Pending cancels:
one per task, at most 128. Each poll returns at most 64 envelopes. Agents execute
remote run commands serially; manual/local scheduled tasks still use runtime
task/account locks.

History is retained for idempotency; automatic command-history compaction and
multi-tenant roles are not implemented. This is a small deployment's workbench,
not a large distributed job scheduler. Fleet updates and remotely editing task
configuration remain out of scope. Retired pairing queues are retained locally;
automatic cleanup/compaction is not implemented.
